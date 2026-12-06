//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"strconv"
	"testing"
	"time"

	"github.com/redis/rueidis"
)

func TestRedisCountsAChargeOnceAgainstABudget(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	st := &RedisCredit{Client: rc, Prefix: "budget_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	if v, err := st.Spent(ctx, "platform:a:org::day:1"); err != nil || v != 0 {
		t.Fatalf("spent before %v (%v)", v, err)
	}
	total, added, err := st.AddSpent(ctx, "platform:a:org::day:1", "k1", 1.25, time.Hour, time.Minute)
	if err != nil || !added || total != 1.25 {
		t.Fatalf("first add %v %v (%v)", total, added, err)
	}
	total, added, err = st.AddSpent(ctx, "platform:a:org::day:1", "k1", 1.25, time.Hour, time.Minute)
	if err != nil || added || total != 1.25 {
		t.Fatalf("repeated add %v %v (%v), want not added", total, added, err)
	}
	if total, _, _ = st.AddSpent(ctx, "platform:a:org::day:1", "k2", 0.5, 0, time.Minute); total != 1.75 {
		t.Fatalf("second charge total %v", total)
	}
	if v, err := st.Spent(ctx, "platform:a:org::day:1"); err != nil || v != 1.75 {
		t.Fatalf("spent %v (%v)", v, err)
	}
}

func TestRedisKeepsTheFirstStampAndACardsRates(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	cards := &RedisCards{Client: rc, Prefix: "stamp_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	if s, err := cards.Stamped(ctx, "c1"); err != nil || s != nil {
		t.Fatalf("stamp before %v (%v)", s, err)
	}
	first, err := cards.Stamp(ctx, "c1", Stamp{Card: "card-9", Rate: "0.002"})
	if err != nil || first.Card != "card-9" {
		t.Fatalf("first stamp %+v (%v)", first, err)
	}
	again, err := cards.Stamp(ctx, "c1", Stamp{Card: "card-10", Rate: "0.003"})
	if err != nil || again != first {
		t.Fatalf("second stamp %+v (%v), want the first kept", again, err)
	}
	if err := cards.PutRates(ctx, "platform", "card-9", map[string]float64{"platform": 0.05 / 60}); err != nil {
		t.Fatal(err)
	}
	rates, err := cards.Rates(ctx, "platform", "card-9")
	if err != nil || rates["platform"] != 0.05/60 {
		t.Fatalf("rates %v (%v)", rates, err)
	}
	if rates, err := cards.Rates(ctx, "platform", "card-unknown"); err != nil || len(rates) != 0 {
		t.Fatalf("rates of an unknown card %v (%v)", rates, err)
	}
}
