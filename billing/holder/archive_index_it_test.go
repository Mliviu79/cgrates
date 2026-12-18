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

// loadCounter counts the archive reads.
type loadCounter struct {
	CallArchive
	loads int
}

func (l *loadCounter) Load(ctx context.Context, call string) (*Evidence, error) {
	l.loads++
	return l.CallArchive.Load(ctx, call)
}

// A new call's first message reads nothing from the archive; an archived call's late line brings it back from it,
// including a call archived before the archived set came (listed from the archive once, at start).
func TestArchivedCallsAreListedSoNewCallsReadNoArchive(t *testing.T) {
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
	store := &loadCounter{CallArchive: pg}
	prefix := "billing_ai_" + run + ":"
	old, quiet, fresh := "old-"+run, "quiet-"+run, "new-"+run
	t.Cleanup(func() {
		pool.Exec(context.Background(), `DELETE FROM billing_calls WHERE call = ANY($1)`, []string{old, quiet, fresh})
	})
	now := time.Now()
	stamp := `{"card":"card-1"}`
	// archived before the archived set came: only the archive has it
	if err := pg.Save(ctx, []CallEvidence{{Call: old, Evidence: Evidence{Keys: map[string]EvidenceKey{
		"stamp:" + old: {String: &stamp}}}}}, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	a := &Archiver{Client: rc, Prefix: prefix, Store: store, Window: time.Hour, Batch: 10}
	if err := a.Index(ctx, now); err != nil {
		t.Fatal(err)
	}
	// a call quiet for the window is archived by the sweep
	if err := rc.Do(ctx, rc.B().Set().Key(prefix+"stamp:"+quiet).Value(stamp).Build()).Error(); err != nil {
		t.Fatal(err)
	}
	if err := a.Touch(ctx, quiet, now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if moved, _, err := a.Sweep(ctx, now); err != nil || moved != 1 {
		t.Fatalf("sweep moved %d, %v; want the quiet call", moved, err)
	}

	if restored, err := a.Restore(ctx, fresh, now); err != nil || restored || store.loads != 0 {
		t.Fatalf("new call: restored %v, %v, %d archive reads; want none", restored, err, store.loads)
	}
	for _, call := range []string{quiet, old} {
		a.recent.clear()
		restored, err := a.Restore(ctx, call, now)
		if err != nil || !restored {
			t.Fatalf("%s: restored %v, %v; want it back from the archive", call, restored, err)
		}
		got, err := rc.Do(ctx, rc.B().Get().Key(prefix+"stamp:"+call).Build()).ToString()
		if err != nil || got != stamp {
			t.Fatalf("%s: stamp %q, %v after restore", call, got, err)
		}
		if err := rc.Do(ctx, rc.B().Zscore().Key(prefix+"archived").Member(call).Build()).Error(); !rueidis.IsRedisNil(err) {
			t.Errorf("%s: still listed as archived once back (%v)", call, err)
		}
	}
	if store.loads != 2 {
		t.Errorf("%d archive reads, want 2 (the two archived calls)", store.loads)
	}
}
