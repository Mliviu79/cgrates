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
