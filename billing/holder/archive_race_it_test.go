//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/rueidis"
)

// A sweep takes no lock against messages: a call a message touched after the sweep chose it keeps its keys, a call
// whose lines wait is looked past, and a sweep that moves a full batch is due again at once.
func TestASweepLeavesACallTouchedSinceItWasChosen(t *testing.T) {
	ctx := t.Context()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	pool, err := pgxpool.New(ctx, envOr("BILLING_ARCHIVE_URL", "postgres://postgres:pg@127.0.0.1:5433/postgres"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pg := &PostgresArchive{Pool: pool}
	if err := pg.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
	prefix := "billing_race_" + run + ":"
	busy, waiting, quiet1, quiet2 := "busy-"+run, "waiting-"+run, "quiet1-"+run, "quiet2-"+run
	t.Cleanup(func() {
		pool.Exec(context.Background(), `DELETE FROM billing_calls WHERE call = ANY($1)`,
			[]string{busy, waiting, quiet1, quiet2})
	})
	now := time.Now()
	stamp := `{"card":"card-1"}`
	a := &Archiver{Client: rc, Prefix: prefix, Store: pg, Window: time.Hour, Batch: 2}
	for i, call := range []string{busy, waiting, quiet1, quiet2} {
		if err := rc.Do(ctx, rc.B().Set().Key(prefix+"stamp:"+call).Value(stamp).Build()).Error(); err != nil {
			t.Fatal(err)
		}
		if err := a.Touch(ctx, call, now.Add(-3*time.Hour+time.Duration(i)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	a.recent.clear()
	if err := rc.Do(ctx, rc.B().Zadd().Key(prefix+"waiting").ScoreMember().
		ScoreMember(float64(now.Unix()), waiting).Build()).Error(); err != nil {
		t.Fatal(err)
	}
	inRedis := func(call string) bool {
		n, err := rc.Do(ctx, rc.B().Exists().Key(prefix+"stamp:"+call).Build()).AsInt64()
		if err != nil {
			t.Fatal(err)
		}
		return n == 1
	}

	// chosen by a sweep, then a message for it comes (Restore finds it in Redis and touches it) before its keys go
	chosen := []touched{{call: busy, at: now.Add(-3 * time.Hour).Unix()}}
	if restored, err := a.Restore(ctx, busy, now); err != nil || restored {
		t.Fatalf("restored %v (%v): the call is in Redis", restored, err)
	}
	if n, err := a.move(ctx, chosen, now); err != nil || n != 0 || !inRedis(busy) {
		t.Fatalf("moved %d (%v), in Redis %v: a call touched since it was chosen stays", n, err, inRedis(busy))
	}
	if archived, err := a.Archived(ctx, busy); err != nil || archived {
		t.Fatalf("busy call listed as archived: %v (%v)", archived, err)
	}

	// the waiting call at the head is looked past: the batch of 2 takes both quiet calls, and is due again at once
	moved, next, err := a.Sweep(ctx, now)
	if err != nil || moved != 2 || !next.Equal(now) || inRedis(quiet1) || inRedis(quiet2) || !inRedis(waiting) {
		t.Fatalf("sweep moved %d, next %v (%v); quiet in Redis %v %v, waiting %v", moved, next.Sub(now), err,
			inRedis(quiet1), inRedis(quiet2), inRedis(waiting))
	}
	// nothing more past the window: next when the busy call, touched now, reaches it
	moved, next, err = a.Sweep(ctx, now)
	if want := time.Unix(now.Unix(), 0).Add(a.Window + time.Second); err != nil || moved != 0 || !next.Equal(want) {
		t.Fatalf("sweep moved %d, next %v (%v); want 0, %v", moved, next, err, want)
	}
}
