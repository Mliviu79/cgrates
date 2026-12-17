// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"expvar"
	"log/slog"
	"net"
	"net/http"
	_ "net/http/pprof" // profiles on the debug listener only
	"runtime"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/holder"
	"github.com/redis/rueidis"
)

// Counts on the debug listener (/debug/vars): what the holder waits on, so a change to it can be measured.
var (
	redisTrips  = expvar.NewInt("redis_round_trips") // one per Do or DoMulti: a pipeline is one wait
	redisCmds   = expvar.NewInt("redis_commands")
	engineCalls = expvar.NewInt("engine_calls")
	redisByCmd  = expvar.NewMap("redis_round_trips_by_command") // a pipeline under its commands joined by +
	engineByFn  = expvar.NewMap("engine_calls_by_method")
	// time spent waiting, in microseconds, summed over every goroutine
	redisWait   = expvar.NewInt("redis_wait_us")
	engineWait  = expvar.NewMap("engine_wait_us_by_method")
	chargedWait = expvar.NewInt("charged_wait_us") // publishing a message's charges and rated records until stored
)

// serveDebug serves pprof and expvar on addr until ctx ends. It is for operators measuring a holder, never exposed.
func serveDebug(ctx context.Context, addr string, log *slog.Logger) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: http.DefaultServeMux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		srv.Close()
	}()
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Error("debug listener stopped", "error", err)
		}
	}()
	// contention is sampled too: which locks the holder's goroutines wait on (/debug/pprof/mutex, /block)
	runtime.SetMutexProfileFraction(5)
	runtime.SetBlockProfileRate(int(time.Millisecond))
	log.Info("debug listener", "addr", ln.Addr().String())
	return nil
}

// countingRedis counts the round trips and commands of a Redis client.
type countingRedis struct{ rueidis.Client }

func (c countingRedis) Do(ctx context.Context, cmd rueidis.Completed) rueidis.RedisResult {
	redisTrips.Add(1)
	redisCmds.Add(1)
	redisByCmd.Add(cmdName(cmd), 1)
	defer waited(redisWait, time.Now())
	return c.Client.Do(ctx, cmd)
}

func (c countingRedis) DoMulti(ctx context.Context, multi ...rueidis.Completed) []rueidis.RedisResult {
	redisTrips.Add(1)
	redisCmds.Add(int64(len(multi)))
	names := make([]string, len(multi))
	for i, m := range multi {
		names[i] = cmdName(m)
	}
	redisByCmd.Add(strings.Join(names, "+"), 1)
	defer waited(redisWait, time.Now())
	return c.Client.DoMulti(ctx, multi...)
}

// cmdName is a command's name, with a script's sha cut short so its calls add up.
func cmdName(cmd rueidis.Completed) string {
	c := cmd.Commands()
	if len(c) > 1 && (c[0] == "EVALSHA" || c[0] == "EVALSHA_RO") {
		return c[0] + ":" + c[1][:8]
	}
	if len(c) > 1 { // the key's kind: its prefix up to the first ':' after the holder's prefix
		k := c[1]
		if i := strings.Index(k, ":"); i >= 0 {
			if j := strings.IndexAny(k[i+1:], ":_"); j >= 0 {
				k = k[:i+1+j]
			}
		}
		return c[0] + " " + k
	}
	return c[0]
}

// countingEngine counts the calls made to the engine.
type countingEngine struct{ holder.Engine }

func (e countingEngine) Call(ctx context.Context, method string, args, reply any) error {
	engineCalls.Add(1)
	engineByFn.Add(method, 1)
	start := time.Now()
	defer func() { engineWait.Add(method, time.Since(start).Microseconds()) }()
	return e.Engine.Call(ctx, method, args, reply)
}

// countingPublisher times the wait for a message's outcome to be stored.
type countingPublisher struct{ holder.Publisher }

func (p countingPublisher) Charged(ctx context.Context, seq uint64, cs []contract.Charge, rated []contract.RatedRecord) (holder.Stored, error) {
	stored, err := p.Publisher.Charged(ctx, seq, cs, rated)
	if err != nil {
		return nil, err
	}
	return func(ctx context.Context) error {
		defer waited(chargedWait, time.Now())
		return stored(ctx)
	}, nil
}

func waited(v *expvar.Int, start time.Time) { v.Add(time.Since(start).Microseconds()) }
