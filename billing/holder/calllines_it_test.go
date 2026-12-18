//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

func TestRedisKeepsWaitingLinesUntilReleased(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	lines := &RedisCallLines{Client: rc, Prefix: "waiting_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	at := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	second := contract.Usage{LineID: "c1/b", CallID: "c1", Model: "m", Role: "llm", OccurredAt: at.Add(time.Second)}
	first := contract.Usage{LineID: "c1/a", CallID: "c1", Model: "m", Role: "llm", OccurredAt: at}
	for _, l := range []contract.Usage{second, first, second} { // a repeat is kept once
		if err := lines.Pend(ctx, l, at); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := lines.Model(ctx, contract.Usage{CallID: "c1", Role: "llm", Model: "m"}); err != nil {
		t.Fatal(err)
	}
	pending, err := lines.Pending(ctx, "c1")
	if err != nil || len(pending) != 2 || pending[0].LineID != "c1/a" {
		t.Fatalf("pending %+v (%v), want both lines, earliest first", pending, err)
	}
	if models, err := lines.Models(ctx, "c1"); err != nil || len(models) != 1 {
		t.Fatalf("models %+v (%v), want the model line alone", models, err)
	}
	if calls, err := lines.Waiting(ctx, at.Add(-time.Second)); err != nil || len(calls) != 0 {
		t.Fatalf("waiting before %+v (%v), want none", calls, err)
	}
	if calls, err := lines.Waiting(ctx, at); err != nil || len(calls) != 1 || calls[0] != "c1" {
		t.Fatalf("waiting %+v (%v), want c1", calls, err)
	}
	if ended, err := lines.EndedUnanswered(ctx, "c1"); err != nil || ended {
		t.Fatalf("ended %v (%v)", ended, err)
	}
	if err := lines.EndUnanswered(ctx, "c1"); err != nil {
		t.Fatal(err)
	}
	if ended, err := lines.EndedUnanswered(ctx, "c1"); err != nil || !ended {
		t.Fatalf("ended %v (%v), want true", ended, err)
	}
	if err := lines.Release(ctx, "c1", pending); err != nil {
		t.Fatal(err)
	}
	if pending, err := lines.Pending(ctx, "c1"); err != nil || len(pending) != 0 {
		t.Fatalf("pending after release %+v (%v)", pending, err)
	}
	if calls, err := lines.Waiting(ctx, at); err != nil || len(calls) != 0 {
		t.Fatalf("waiting after release %+v (%v)", calls, err)
	}
}

// A call's evidence is kept for good: its lines, its stamp and its sheets have no expiry, so a line coming any time
// later is priced as its call was.
func TestRedisKeepsACallsEvidenceForGood(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	prefix := "kept_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	lines := &RedisCallLines{Client: rc, Prefix: prefix}
	cards := &RedisCards{Client: rc, Prefix: prefix}
	at := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	if _, err := lines.Duration(ctx, contract.Usage{LineID: "c1/d", CallID: "c1", Dimension: "call_seconds",
		OccurredAt: at}); err != nil {
		t.Fatal(err)
	}
	if err := lines.EndUnanswered(ctx, "c1"); err != nil {
		t.Fatal(err)
	}
	if _, err := cards.Stamp(ctx, "c1", Stamp{At: at, Card: "card-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := cards.SetCallSheet(ctx, "c1", "t/card-1/openai/m", "sheet-1"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{lines.key("c1"), prefix + "stamp:c1", cards.callSheetsKey("c1")} {
		ttl, err := rc.Do(ctx, rc.B().Ttl().Key(key).Build()).AsInt64()
		if err != nil || ttl != -1 {
			t.Errorf("%s expires in %d s (%v), want never", key, ttl, err)
		}
	}
}

func TestRedisDurationReturnsOnlyWinningModels(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")}, SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	r := &RedisCallLines{Client: rc, Prefix: "dur" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	for _, mode := range []string{"warm", "mixed", "cold", "stale", "empty"} {
		d := contract.Usage{CallID: mode, LineID: mode + "/first", Dimension: "call_seconds", Count: "80"}
		want := 2
		if mode != "empty" {
			for _, m := range []string{"b", "a", "a"} {
				if _, e := r.Model(ctx, contract.Usage{CallID: mode, LineID: mode + "/" + m, Role: "llm", Model: m}); e != nil {
					t.Fatal(e)
				}
			}
		} else {
			want = 0
		}
		switch mode {
		case "mixed":
			if err := r.Pend(ctx, d, time.Now()); err != nil {
				t.Fatal(err)
			}
		case "cold":
			r.Forget()
		case "stale":
			r.open[mode] = map[string]bool{"model:llm/x": true, "model:llm/a": true}
		}
		for i := 0; i < 2; i++ {
			got, mm, e := r.durationAndModels(ctx, d)
			if e != nil || got.Count != "80" || len(mm) != want || (want > 0 && (mm[0].Model != "a" || mm[1].Model != "b")) {
				t.Fatal(mode, got, mm, e)
			}
			d.Count = "91"
		}
		if x, e := r.Model(ctx, contract.Usage{CallID: mode, Model: "a", Role: "llm"}); e != nil || x == nil || x.Count != "80" {
			t.Fatal(mode, x, e)
		}
	}
}
