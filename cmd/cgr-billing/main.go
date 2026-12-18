// SPDX-License-Identifier: AGPL-3.0-or-later

// Command cgr-billing applies a JetStream stream of billing messages to a cgr-engine running beside it, keeping
// the applied position in the engine's Redis.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"
	_ "time/tzdata" // accounts name their time zone; the image carries no zoneinfo

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/holder"
	"github.com/cgrates/cgrates/billing/telemetry"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
)

type config struct {
	natsURL, natsCreds, stream, leaseBucket, name string
	natsCA, natsCert, natsKey                     string
	leaseTTL                                      time.Duration
	engineAddr, engineCodec                       string
	redisAddr, redisUser, redisPassword, prefix   string
	redisDB                                       int
	callTimeout, maxBackoff                       time.Duration
	replayHorizon, retentionMargin                time.Duration
	countLines                                    bool
	accountLanes                                  bool
	workers, window                               int
	entitleBucket                                 string
	credit                                        holder.CreditConfig
	archiveURL                                    string
	archiveWindow                                 time.Duration
	archiveBatch                                  int64
	prepareStorDB                                 string
	debugAddr                                     string
	writeRated                                    bool
	ratedConsumer                                 string
	outStream                                     string
	ratedBatch                                    int
	acceptGap                                     bool
}

func main() {
	var c config
	host, _ := os.Hostname()
	flag.StringVar(&c.natsURL, "nats", nats.DefaultURL, "NATS server URL")
	flag.StringVar(&c.natsCreds, "nats-creds", "", "NATS credentials file")
	flag.StringVar(&c.natsCA, "nats-ca", "", "CA file the NATS server's certificate is checked against (default: the system's)")
	flag.StringVar(&c.natsCert, "nats-cert", "", "client certificate for a NATS server that requires one (with -nats-key)")
	flag.StringVar(&c.natsKey, "nats-key", "", "key of the -nats-cert client certificate")
	flag.StringVar(&c.stream, "stream", "BILLING", "JetStream stream of billing messages")
	flag.StringVar(&c.leaseBucket, "lease-bucket", "billing_holder", "key-value bucket of the holder lease")
	flag.DurationVar(&c.leaseTTL, "lease-ttl", 15*time.Second, "lease lifetime")
	flag.StringVar(&c.name, "name", host, "this holder's name in the lease")
	flag.StringVar(&c.engineAddr, "engine", "127.0.0.1:2013", "engine RPC address (the GOB listener by default)")
	flag.StringVar(&c.engineCodec, "engine-codec", holder.CodecGOB, "engine RPC codec: json or gob")
	flag.StringVar(&c.redisAddr, "redis", "127.0.0.1:6379", "the engine's DataDB Redis address")
	flag.IntVar(&c.redisDB, "redis-db", 10, "the engine's DataDB Redis database")
	flag.StringVar(&c.redisUser, "redis-user", "", "Redis user")
	flag.StringVar(&c.prefix, "prefix", "billing_holder:", "prefix of the holder's Redis keys")
	flag.DurationVar(&c.callTimeout, "call-timeout", 30*time.Second, "bound on the engine calls of one message")
	flag.DurationVar(&c.maxBackoff, "max-backoff", 30*time.Second, "longest wait between attempts at a message")
	flag.DurationVar(&c.replayHorizon, "replay-horizon", 0,
		"how long after the stream's own retention a message can come back to be applied (restored backups, kept refusals applied by hand); added to it")
	flag.DurationVar(&c.retentionMargin, "retention-margin", holder.DefaultRetentionMargin,
		"room added to the stream retention and replay horizon before the engine may forget a money record or the holder a counted line")
	flag.BoolVar(&c.accountLanes, "account-lanes", false,
		"apply each account's messages on its own worker instead of its payer tree's (children of one parent side by side)")
	flag.IntVar(&c.workers, "workers", 1, "payer trees applied side by side")
	flag.BoolVar(&c.acceptGap, "accept-gap", false,
		"go on when messages after the applied position are gone from the stream (otherwise the holder stops)")
	flag.IntVar(&c.window, "window", holder.DefaultWindow, "most messages read ahead of the stored position")
	flag.StringVar(&c.entitleBucket, "entitle-bucket", "entitle", "key-value bucket of the accounts' entitlements")
	flag.DurationVar(&c.credit.GrantWindow, "grant-window", 3*time.Minute,
		"call time one grant covers for an account with no ended call yet; else its average call length")
	flag.DurationVar(&c.credit.MinGrant, "min-grant", 30*time.Second,
		"least call time a grant cut to the account's average call length covers (past the consumer's ask-ahead)")
	flag.DurationVar(&c.credit.SetupWindow, "setup-window", 2*time.Minute,
		"how long a call granted before its answer holds its grants while it is not known answered")
	flag.Float64Var(&c.credit.Recovery, "recovery", 1.5, "share of the low threshold a low account needs to turn healthy")
	flag.DurationVar(&c.credit.SessionLease, "session-lease", 10*time.Minute,
		"how long a started session holds its lines without a sign of it (its answer, a grant, a usage line)")
	flag.BoolVar(&c.countLines, "count-lines", false,
		"count accounts' lines in the engine's ResourceS and answer billing.authorize (the engine must run ResourceS)")
	flag.DurationVar(&c.credit.SettleGrace, "settle-grace", holder.DefaultSettleGrace, "longest an ended call's estimated cost counts while its duration line is not charged")
	flag.Float64Var(&c.credit.IdleRate, "idle-rate", 0, "per-second rate the low threshold assumes for an account with no call seen")
	flag.DurationVar(&c.archiveWindow, "archive-window", 72*time.Hour,
		"how long a call's evidence stays in Redis after its last message before it moves to the archive")
	flag.Int64Var(&c.archiveBatch, "archive-batch", 20, "most calls one archive sweep moves")
	flag.StringVar(&c.prepareStorDB, "prepare-stordb", "",
		"make the engine's StorDB at CGR_BILLING_ARCHIVE_URL from the SQL files in this directory, once, and exit")
	flag.BoolVar(&c.writeRated, "write-rated", false,
		"run the rated record writer instead of the holder: keeps the published rated records in the StorDB (CGR_BILLING_ARCHIVE_URL)")
	flag.StringVar(&c.outStream, "out-stream", "BILLING_OUT", "stream holding the holder's outcomes (billing.out.outcomes), read by the rated record writer")
	flag.StringVar(&c.ratedConsumer, "rated-consumer", "rated-writer", "durable consumer of the rated record writer")
	flag.IntVar(&c.ratedBatch, "rated-batch", holder.DefaultRatedBatch, "most outcomes whose rated records one write takes")
	flag.StringVar(&c.debugAddr, "debug-addr", "",
		"address of a debug listener serving pprof and counters (Redis round trips, engine calls); empty: none")
	flag.Parse()
	c.redisPassword = os.Getenv("CGR_BILLING_REDIS_PASSWORD")
	// the engine's own Postgres database (its StorDB): finished calls' evidence; empty keeps every call in Redis
	c.archiveURL = os.Getenv("CGR_BILLING_ARCHIVE_URL")

	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	stopTelemetry, err := telemetry.Start(ctx, "cgr-billing")
	if err != nil {
		log.Error("telemetry not started", "error", err)
		os.Exit(1)
	}
	log = telemetry.Logger(log.Handler())
	if c.prepareStorDB != "" {
		err = prepareStorDB(ctx, c, log)
	} else if c.writeRated {
		err = writeRated(ctx, c, log)
	} else {
		err = run(ctx, c, log)
	}
	stop()
	flushCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	if flushErr := stopTelemetry(flushCtx); flushErr != nil {
		log.Warn("telemetry not flushed", "error", flushErr)
	}
	cancel()
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("holder stopped", "error", err)
		os.Exit(1)
	}
}

// prepareStorDB makes the engine's StorDB when it has none (holder.PrepareStorDB): run before the engine starts.
func prepareStorDB(ctx context.Context, c config, log *slog.Logger) error {
	if c.archiveURL == "" {
		return errors.New("-prepare-stordb needs CGR_BILLING_ARCHIVE_URL")
	}
	pool, err := pgxpool.New(ctx, c.archiveURL)
	if err != nil {
		return fmt.Errorf("connect to the StorDB: %w", err)
	}
	defer pool.Close()
	made, err := holder.PrepareStorDB(ctx, pool, c.prepareStorDB)
	if err != nil {
		return fmt.Errorf("prepare the StorDB: %w", err)
	}
	log.Info("StorDB ready", "made", made)
	return nil
}

// writeRated runs the rated record writer (holder.RatedWriter).
func writeRated(ctx context.Context, c config, log *slog.Logger) error {
	if c.archiveURL == "" {
		return errors.New("-write-rated needs CGR_BILLING_ARCHIVE_URL")
	}
	pool, err := pgxpool.New(ctx, c.archiveURL)
	if err != nil {
		return fmt.Errorf("connect to the StorDB: %w", err)
	}
	defer pool.Close()
	if err := holder.PrepareRated(ctx, pool); err != nil {
		return fmt.Errorf("prepare the rated record tables: %w", err)
	}
	nc, err := connectNATS(c)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	stream, err := js.Stream(ctx, c.outStream)
	if err != nil {
		return fmt.Errorf("stream %s: %w", c.outStream, err)
	}
	w := &holder.RatedWriter{Pool: pool, Stream: stream, Consumer: c.ratedConsumer, Batch: c.ratedBatch, Log: log}
	return w.Run(ctx)
}

// connectNATS connects with the configured credentials and certificates.
func connectNATS(c config) (*nats.Conn, error) {
	if (c.natsCert == "") != (c.natsKey == "") {
		return nil, errors.New("-nats-cert and -nats-key go together")
	}
	var opts []nats.Option
	if c.natsCreds != "" {
		opts = append(opts, nats.UserCredentials(c.natsCreds))
	}
	if c.natsCA != "" {
		opts = append(opts, nats.RootCAs(c.natsCA))
	}
	if c.natsCert != "" {
		opts = append(opts, nats.ClientCert(c.natsCert, c.natsKey))
	}
	nc, err := nats.Connect(c.natsURL, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}
	return nc, nil
}

func run(ctx context.Context, c config, log *slog.Logger) error {
	nc, err := connectNATS(c)
	if err != nil {
		return err
	}
	defer nc.Close()
	// the workers' charges and rated records awaiting their acknowledgements (up to 64 messages a worker, each with
	// its charges and records) stay under the client's limit, past which publishing stalls and fails; an
	// acknowledgement not come within the call timeout fails its commit, so a lost one never stalls a lane (its
	// messages are applied again)
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(1<<16),
		jetstream.WithPublishAsyncTimeout(c.callTimeout))
	if err != nil {
		return err
	}
	stream, err := js.Stream(ctx, c.stream)
	if err != nil {
		return fmt.Errorf("stream %s: %w", c.stream, err)
	}
	kv, err := js.KeyValue(ctx, c.leaseBucket)
	if err != nil {
		return fmt.Errorf("lease bucket %s: %w", c.leaseBucket, err)
	}
	if status, err := kv.Status(ctx); err != nil {
		return err
	} else if status.TTL() != c.leaseTTL {
		return fmt.Errorf("lease bucket %s has TTL %s, want %s", c.leaseBucket, status.TTL(), c.leaseTTL)
	}
	entitle, err := js.KeyValue(ctx, c.entitleBucket)
	if err != nil {
		return fmt.Errorf("entitlement bucket %s: %w", c.entitleBucket, err)
	}
	// an idle connection is checked with a PING every 30 s, not every second (the client's default); a connection in
	// use is checked by its own commands' 10 s deadline
	redis, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{c.redisAddr}, SelectDB: c.redisDB,
		Username: c.redisUser, Password: c.redisPassword, DisableCache: true,
		Dialer: net.Dialer{KeepAlive: 30 * time.Second}, ConnWriteTimeout: 10 * time.Second})
	if err != nil {
		return fmt.Errorf("connect to Redis: %w", err)
	}
	defer redis.Close()
	rpc, err := holder.NewRPCEngine(c.engineAddr, c.engineCodec)
	if err != nil {
		return err
	}
	defer rpc.Close()
	rc, eng := rueidis.Client(redis), holder.Engine(rpc)
	publisher := &holder.NATSPublisher{Conn: nc, JS: js, Entitlements: entitle, Lanes: max(c.workers, 1)}
	var out holder.Publisher = publisher
	if c.debugAddr != "" {
		if err := serveDebug(ctx, c.debugAddr, log); err != nil {
			return fmt.Errorf("debug listener: %w", err)
		}
		rc, eng, out = countingRedis{redis}, countingEngine{rpc}, countingPublisher{out}
	}
	// the engine beside the holder may still be starting: wait until it answers, then check it
	for wait := 100 * time.Millisecond; ; wait = min(2*wait, 5*time.Second) {
		err := holder.CheckEngine(ctx, eng)
		if err == nil {
			break
		}
		if !errors.Is(err, holder.ErrEngineUnanswered) {
			return err
		}
		log.WarnContext(ctx, "engine not answering yet", "error", err, "retry_in", wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	askCtx, done := context.WithTimeout(ctx, c.callTimeout)
	err = holder.CheckRecordDecimals(askCtx, nc)
	done()
	if errors.Is(err, holder.ErrRecordUnanswered) {
		// billing-api may be starting: the holder applies meanwhile (each credit says its decimals and is refused on a
		// mismatch), keeps asking, and stops once billing-api answers other decimals
		log.WarnContext(ctx, "decimals of the system of record not checked at start: asking again", "error", err)
		var stopOnMismatch context.CancelCauseFunc
		ctx, stopOnMismatch = context.WithCancelCause(ctx)
		defer stopOnMismatch(nil)
		go func() {
			if err := holder.WaitRecordDecimals(ctx, nc, recordDecimalsEvery, c.callTimeout); err != nil &&
				ctx.Err() == nil {
				stopOnMismatch(err)
			} else if err == nil {
				log.InfoContext(ctx, "decimals of the system of record checked")
			}
		}()
	} else if err != nil {
		return err
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return fmt.Errorf("stream %s: %w", c.stream, err)
	}
	if err := holder.CheckMoneyRecordRetention(ctx, eng, info.Config.MaxAge, c.replayHorizon,
		c.retentionMargin); err != nil {
		return err
	}
	// decisions are journaled on the input stream (contract.SubjectDecision): it must take them
	if !holder.SubjectsCover(info.Config.Subjects, contract.SubjectDecision) {
		return fmt.Errorf("stream %s does not take %s (subjects %v): decisions could not be journaled", c.stream,
			contract.SubjectDecision, info.Config.Subjects)
	}
	parents := &holder.RedisParents{Client: rc, Prefix: c.prefix}
	// in the engine's own Redis, so the engine's money writes check it in the same script that writes them
	fence := &holder.Fence{Client: rc, Key: c.prefix + "fence"}
	cards := &holder.RedisCards{Client: rc, Prefix: c.prefix}
	if cards.MoneyConditions, err = holder.CheckMoneyConditions(ctx, eng, c.prefix, c.redisDB); err != nil {
		return err
	}
	log.InfoContext(ctx, "engine checked", "money_conditions", cards.MoneyConditions)
	var lines holder.Lines
	if c.countLines {
		lines = &holder.EngineLines{Engine: eng}
	}
	h := &holder.Holder{
		Fence:     fence,
		Stream:    stream,
		Engine:    eng,
		Positions: &holder.RedisPositions{Client: rc, Prefix: c.prefix, Fence: fence},
		Parents:   parents,
		Calls:     &holder.RedisCallLines{Client: rc, Prefix: c.prefix},
		Cards:     cards,
		Sheets:    &holder.NATSSheets{Conn: nc},
		Credit: &holder.Credit{Config: c.credit, Engine: eng, Parents: parents, Stamps: cards,
			Remember: holder.ReplayWindow(info.Config.MaxAge, c.replayHorizon, c.retentionMargin),
			Store:    &holder.RedisCredit{Client: rc, Prefix: c.prefix, Fence: fence},
			Out:      out, Lines: lines, Journal: publisher},
		Conn:         nc,
		Lease:        &holder.Lease{KV: kv, Holder: c.name, TTL: c.leaseTTL},
		Log:          log,
		CallTimeout:  c.callTimeout,
		Workers:      c.workers,
		AcceptGap:    c.acceptGap,
		AccountLanes: c.accountLanes,
		Window:       c.window,
		MaxBackoff:   c.maxBackoff,
	}
	if c.archiveURL != "" {
		pool, err := pgxpool.New(ctx, c.archiveURL)
		if err != nil {
			return fmt.Errorf("connect to the archive: %w", err)
		}
		defer pool.Close()
		archive := &holder.PostgresArchive{Pool: pool}
		if err := archive.Prepare(ctx); err != nil {
			return fmt.Errorf("prepare the archive: %w", err)
		}
		h.Archive = &holder.Archiver{Client: rc, Prefix: c.prefix, Store: archive, Window: c.archiveWindow,
			Batch: c.archiveBatch}
	}
	// the outcomes' group commits run as long as the holder; they end after it, so none it waits for is cut off
	commitCtx, stopCommits := context.WithCancel(context.WithoutCancel(ctx))
	commits := make(chan struct{})
	go func() {
		defer close(commits)
		publisher.RunOutcomes(commitCtx)
	}()
	defer func() {
		stopCommits()
		<-commits
	}()
	err = h.Run(ctx)
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, context.Canceled) {
		return cause // the system of record keeps other decimals
	}
	return err
}

// recordDecimalsEvery is how often a holder that started before the system of record answered asks it again.
const recordDecimalsEvery = 10 * time.Second
