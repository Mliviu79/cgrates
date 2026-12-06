//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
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

func TestRedisKeepsTheFirstStampAndACallsSheets(t *testing.T) {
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
	if id, err := cards.CallSheet(ctx, "c1", "platform/card-9//platform"); err != nil || id != "" {
		t.Fatalf("sheet before %q (%v)", id, err)
	}
	if id, err := cards.SetCallSheet(ctx, "c1", "platform/card-9//platform", "s1"); err != nil || id != "s1" {
		t.Fatalf("first sheet %q (%v)", id, err)
	}
	if id, err := cards.SetCallSheet(ctx, "c1", "platform/card-9//platform", "s2"); err != nil || id != "s1" {
		t.Fatalf("second sheet %q (%v), want the first kept", id, err)
	}
	sheet := &contract.Sheet{V: 1, Tenant: "platform", CardVersion: "card-9", Model: "platform",
		Prices: []contract.SheetRow{{Dimension: "call_seconds", Unit: "60", UnitPrice: "0.05"}}}
	if err := cards.PutSheet(ctx, "s1", sheet); err != nil {
		t.Fatal(err)
	}
	if got, err := cards.Sheet(ctx, "s1"); err != nil || !reflect.DeepEqual(got, sheet) {
		t.Fatalf("sheet %+v (%v)", got, err)
	}
	if got, err := cards.Sheet(ctx, "s-unknown"); err != nil || got != nil {
		t.Fatalf("unknown sheet %+v (%v)", got, err)
	}
}
