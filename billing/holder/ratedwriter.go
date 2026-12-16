// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/telemetry"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/engine"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric"
)

// RatedWriter keeps the rated records the holder publishes (RatedSubject) in the engine's StorDB (table cdrs), so no
// charging request waits for Postgres. It takes what is pending, up to Batch records and BatchBytes, with no fixed
// wait, writes them in one statement and one commit, and only then acknowledges them: a record is lost neither when
// the writer stops nor when Postgres is down (they wait in the stream, which refuses more once full, and the holder
// then waits too).
//
// A record is kept once per CGRID and run. The same record again changes nothing; a record whose billing fields
// (account, cost, usage, times, the balances it debited) differ from the stored one is kept in rated_conflicts and
// logged, never stored over the first. A record Postgres refuses for its content (a data or constraint error, found by
// splitting the batch) is kept in rated_rejected with the error; the rest are written. Any other error is retried.
type RatedWriter struct {
	Pool       *pgxpool.Pool
	Stream     jetstream.Stream
	Consumer   string
	Batch      int // most records per write (default 200)
	BatchBytes int // most bytes per write (default Batch x 1.5 KB)
	Log        *slog.Logger
}

// ratedColumns are the cdrs columns a record fills, in RatedWriter's order.
var ratedColumns = []string{"cgrid", "run_id", "origin_host", "source", "origin_id", "tor", "request_type", "tenant",
	"category", "account", "subject", "destination", "setup_time", "answer_time", "usage", "extra_fields",
	"cost_source", "cost", "cost_details", "extra_info", "created_at"}

// ratedBillingFields are what a record's money is: two records of one CGRID and run that differ in one conflict.
const ratedBillingFields = `(t.tenant, t.account, t.subject, t.category, t.destination, t.request_type, t.usage,
	t.cost, t.answer_time, t.cost_details->'AccountSummary') IS DISTINCT FROM (c.tenant, c.account, c.subject,
	c.category, c.destination, c.request_type, c.usage, c.cost, c.answer_time, c.cost_details->'AccountSummary')`

// PrepareRated makes the writer's own tables beside cdrs.
func PrepareRated(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
CREATE TABLE IF NOT EXISTS rated_conflicts (
    cgrid       text NOT NULL,
    run_id      text NOT NULL,
    body        jsonb NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS rated_conflicts_cgrid ON rated_conflicts (cgrid, run_id);
CREATE TABLE IF NOT EXISTS rated_rejected (
    id          text PRIMARY KEY,
    error       text NOT NULL,
    body        text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);`)
	return err
}

// Run writes records until ctx ends.
func (w *RatedWriter) Run(ctx context.Context) error {
	batch := w.Batch
	if batch <= 0 {
		batch = 200
	}
	maxBytes := w.BatchBytes
	if maxBytes <= 0 {
		maxBytes = batch * 1536
	}
	cons, err := w.Stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       w.Consumer,
		FilterSubject: RatedSubject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       time.Minute,
		MaxAckPending: 4 * batch,
	})
	if err != nil {
		return fmt.Errorf("open rated record consumer: %w", err)
	}
	gauges, err := w.observe()
	if err != nil {
		return err
	}
	defer func() {
		if err := gauges.Unregister(); err != nil {
			w.Log.Warn("rated record gauges not removed", "error", err)
		}
	}()
	for ctx.Err() == nil {
		// what is pending now, without waiting for a batch to fill; with nothing pending, wait for the first
		msgs, err := fetchRated(cons.FetchNoWait, batch)
		if err == nil && len(msgs) == 0 {
			msgs, err = fetchRated(func(n int) (jetstream.MessageBatch, error) {
				return cons.Fetch(n, jetstream.FetchMaxWait(time.Second))
			}, 1)
			if err == nil && len(msgs) > 0 {
				more, moreErr := fetchRated(cons.FetchNoWait, batch-1)
				msgs, err = append(msgs, more...), moreErr
			}
		}
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			w.Log.Error("fetch rated records failed", "error", err)
			sleepCtx(ctx, time.Second)
			continue
		}
		if len(msgs) == 0 {
			continue
		}
		for ctx.Err() == nil {
			err := w.store(ctx, msgs, maxBytes)
			if err == nil {
				break
			}
			w.Log.Error("write rated records failed; retrying", "error", err, "records", len(msgs))
			sleepCtx(ctx, time.Second)
		}
	}
	return ctx.Err()
}

func fetchRated(fetch func(int) (jetstream.MessageBatch, error), n int) ([]jetstream.Msg, error) {
	if n <= 0 {
		return nil, nil
	}
	b, err := fetch(n)
	if err != nil {
		return nil, err
	}
	var msgs []jetstream.Msg
	for m := range b.Messages() {
		msgs = append(msgs, m)
	}
	if err := b.Error(); err != nil && !errors.Is(err, jetstream.ErrNoMessages) && len(msgs) == 0 {
		return nil, err
	}
	return msgs, nil
}

// ratedRow is one record ready to write, or the reason it cannot be.
type ratedRow struct {
	msg    jetstream.Msg
	id     string
	values []any
	bad    error
}

// store writes msgs, in writes of at most maxBytes, and acknowledges them once committed.
func (w *RatedWriter) store(ctx context.Context, msgs []jetstream.Msg, maxBytes int) error {
	rows := make([]ratedRow, len(msgs))
	for i, m := range msgs {
		rows[i] = ratedRowOf(m)
	}
	var good []ratedRow
	for _, r := range rows {
		if r.bad != nil {
			if err := w.reject(ctx, r, r.bad); err != nil {
				return err
			}
			continue
		}
		good = append(good, r)
	}
	for start := 0; start < len(good); {
		end, size := start, 0
		for end < len(good) && (end == start || size+len(good[end].msg.Data()) <= maxBytes) {
			size += len(good[end].msg.Data())
			end++
		}
		if err := w.write(ctx, good[start:end]); err != nil {
			return err
		}
		start = end
	}
	written.Add(ctx, int64(len(good)))
	var ackErr error
	for _, m := range msgs {
		ackErr = errors.Join(ackErr, m.Ack()) // a lost ack sends the record again; writing it again changes nothing
	}
	if ackErr != nil {
		w.Log.Warn("rated records written but not all acknowledged", "error", ackErr)
	}
	return nil
}

// write writes rows in one transaction; a batch Postgres refuses for its content is split until the record it
// refuses is found and rejected.
func (w *RatedWriter) write(ctx context.Context, rows []ratedRow) error {
	if len(rows) == 0 {
		return nil
	}
	conflicts, err := w.writeOnce(ctx, rows)
	if err == nil {
		for _, c := range conflicts {
			ratedConflicts.Add(ctx, 1)
			w.Log.Error("rated record refused: its CGRID and run were stored with other billing fields", "id", c)
		}
		return nil
	}
	if !refusedForContent(err) {
		return err
	}
	if len(rows) == 1 {
		return w.reject(ctx, rows[0], err)
	}
	half := len(rows) / 2
	return errors.Join(w.write(ctx, rows[:half]), w.write(ctx, rows[half:]))
}

// writeOnce writes rows through a temporary table shaped like cdrs (so values compare as stored), keeps a record
// whose CGRID and run were stored with other billing fields in rated_conflicts and returns their ids.
func (w *RatedWriter) writeOnce(ctx context.Context, rows []ratedRow) ([]string, error) {
	var conflicts []string
	err := pgx.BeginFunc(ctx, w.Pool, func(tx pgx.Tx) error {
		list := strings.Join(ratedColumns, ", ")
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE rated_in ON COMMIT DROP AS SELECT `+list+
			` FROM cdrs WITH NO DATA`); err != nil {
			return err
		}
		src := make([][]any, len(rows))
		for i, r := range rows {
			src[i] = r.values
		}
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"rated_in"}, ratedColumns, pgx.CopyFromRows(src)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO cdrs (`+list+`) SELECT DISTINCT ON (cgrid, run_id) `+list+
			` FROM rated_in ON CONFLICT (cgrid, run_id) DO NOTHING`); err != nil {
			return err
		}
		res, err := tx.Query(ctx, `INSERT INTO rated_conflicts (cgrid, run_id, body)
			SELECT t.cgrid, t.run_id, to_jsonb(t) FROM rated_in t JOIN cdrs c USING (cgrid, run_id)
			WHERE `+ratedBillingFields+` RETURNING cgrid || '/' || run_id`)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(res, pgx.RowTo[string])
		conflicts = ids
		return err
	})
	return conflicts, err
}

// reject keeps a record that cannot be written in rated_rejected, with why.
func (w *RatedWriter) reject(ctx context.Context, r ratedRow, why error) error {
	if _, err := w.Pool.Exec(ctx, `INSERT INTO rated_rejected (id, error, body) VALUES ($1, $2, $3)
		ON CONFLICT (id) DO NOTHING`, r.id,
		why.Error(), string(r.msg.Data())); err != nil {
		return fmt.Errorf("keep rejected rated record %s: %w", r.id, err)
	}
	ratedRejected.Add(ctx, 1)
	w.Log.Error("rated record rejected", "id", r.id, "error", why)
	return nil
}

// refusedForContent tells whether Postgres refused the data itself (data exception, constraint): writing it again
// is refused again, unlike a lost connection.
func refusedForContent(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || len(pgErr.Code) < 2 {
		return false
	}
	switch pgErr.Code[:2] {
	case "22", "23": // data exception, integrity constraint violation
		return true
	}
	return false
}

// ratedRowOf reads a published rated record as the engine would have stored it (engine.CDR.AsCDRsql).
func ratedRowOf(m jetstream.Msg) ratedRow {
	r := ratedRow{msg: m, id: m.Headers().Get(jetstream.MsgIDHeader)}
	var ev map[string]any
	if err := json.Unmarshal(m.Data(), &ev); err != nil {
		r.bad = fmt.Errorf("not a rated event: %w", err)
		return r
	}
	cfg := config.CgrConfig()
	cdr, err := engine.NewMapEvent(ev).AsCDR(cfg, cfg.GeneralCfg().DefaultTenant, cfg.GeneralCfg().DefaultTimezone)
	if err != nil {
		r.bad = fmt.Errorf("not a rated event: %w", err)
		return r
	}
	s, err := cdr.AsCDRsql(engine.NewCodecMsgpackMarshaler())
	if err != nil {
		r.bad = fmt.Errorf("not a rated event: %w", err)
		return r
	}
	if r.id == "" {
		r.id = s.Cgrid + "/" + s.RunID
	}
	r.values = []any{s.Cgrid, s.RunID, s.OriginHost, s.Source, s.OriginID, s.TOR, s.RequestType, s.Tenant,
		s.Category, s.Account, s.Subject, s.Destination, s.SetupTime, s.AnswerTime, s.Usage, s.ExtraFields,
		s.CostSource, s.Cost, s.CostDetails, s.ExtraInfo, s.CreatedAt}
	return r
}

// observe reports how far the writer is behind: the records waiting and the age of the oldest.
func (w *RatedWriter) observe() (metric.Registration, error) {
	m := telemetry.Meter()
	pending, err := m.Int64ObservableGauge("billing.rated.pending",
		metric.WithDescription("Rated records published and not yet written to the StorDB."), metric.WithUnit("{record}"))
	if err != nil {
		return nil, err
	}
	pendingBytes, err := m.Int64ObservableGauge("billing.rated.pending_bytes",
		metric.WithDescription("Bytes of the rated records not yet written to the StorDB."), metric.WithUnit("By"))
	if err != nil {
		return nil, err
	}
	oldest, err := m.Float64ObservableGauge("billing.rated.oldest_age",
		metric.WithDescription("Age of the oldest rated record not yet written to the StorDB."), metric.WithUnit("s"))
	if err != nil {
		return nil, err
	}
	return m.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		info, err := w.Stream.Info(ctx)
		if err != nil {
			return err
		}
		o.ObserveInt64(pending, int64(info.State.Msgs))
		o.ObserveInt64(pendingBytes, int64(info.State.Bytes))
		age := 0.0
		if info.State.Msgs > 0 {
			age = time.Since(info.State.FirstTime).Seconds()
		}
		o.ObserveFloat64(oldest, age)
		return nil
	}, pending, pendingBytes, oldest)
}

var (
	written, _ = telemetry.Meter().Int64Counter("billing.rated.written",
		metric.WithDescription("Rated records written to the StorDB."), metric.WithUnit("{record}"))
	ratedConflicts, _ = telemetry.Meter().Int64Counter("billing.rated.conflicts",
		metric.WithDescription("Rated records refused: their CGRID and run were stored with other billing fields."),
		metric.WithUnit("{record}"))
	ratedRejected, _ = telemetry.Meter().Int64Counter("billing.rated.rejected",
		metric.WithDescription("Rated records the StorDB refused for their content."), metric.WithUnit("{record}"))
)

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
