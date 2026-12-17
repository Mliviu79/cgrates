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
	// a stream kept for good: a counted charge is remembered for good, never counted again however late it comes
	if _, added, err := st.AddSpent(ctx, "platform:a:org::cycle:1", "k3", 1, 0, 0); err != nil || !added {
		t.Fatalf("add remembered for good %v (%v)", added, err)
	}
	if ttl, err := rc.Do(ctx, rc.B().Pttl().Key(st.spentKey("platform:a:org::cycle:1")+":by:k3").Build()).AsInt64(); err != nil ||
		ttl != -1 {
		t.Fatalf("remembered for %d ms (%v), want for good", ttl, err)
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

// An accumulation is set once per charge, and what the charge accrued is kept for its replays.
func TestRedisAccruesAChargeOnce(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	cards := &RedisCards{Client: rc, Prefix: "accrual_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	if a, err := cards.Accrued(ctx, "acc"); err != nil || a.Count.Sign() != 0 || a.Amount.Sign() != 0 {
		t.Fatalf("accrued before %+v (%v)", a, err)
	}
	if a, err := cards.Accrual(ctx, "k1"); err != nil || a != nil {
		t.Fatalf("accrual before %+v (%v)", a, err)
	}
	total := Accrued{Count: rat(t, "1500.5"), Amount: rat(t, "0.000123")}
	first := Accrual{Amount: "0.000123", Adjustment: "-0.5"}
	if err := cards.Accrue(ctx, "acc", "k1", "call-1", total, first, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := cards.Accrue(ctx, "acc", "k1", "call-1", Accrued{Count: rat(t, "9"), Amount: rat(t, "9")}, Accrual{Amount: "9"},
		time.Hour); err != nil {
		t.Fatal(err)
	}
	a, err := cards.Accrued(ctx, "acc")
	if err != nil || a.Count.Cmp(total.Count) != 0 || a.Amount.Cmp(total.Amount) != 0 {
		t.Fatalf("accrued %s/%s (%v), want the first charge's", a.Count.FloatString(6), a.Amount.FloatString(9), err)
	}
	if got, err := cards.Accrual(ctx, "k1"); err != nil || !reflect.DeepEqual(*got, first) {
		t.Fatalf("accrual %+v (%v), want %+v", got, err, first)
	}
}

func TestRedisKeepsAnAccountsReservations(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	st := &RedisCredit{Client: rc, Prefix: "reserve_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	until := time.Now().Add(time.Minute).UTC().Truncate(time.Second)
	if err := st.PutReservation(ctx, ref, "r1", Reservation{Metric: "tool_calls", Keys: []string{"k"}, Quantity: 2,
		Until: until, Remaining: "8", Period: "cycle"}); err != nil {
		t.Fatal(err)
	}
	got, err := st.Reservations(ctx, ref)
	if err != nil || len(got) != 1 || got["r1"].Quantity != 2 || !got["r1"].Until.Equal(until) {
		t.Fatalf("reservations %+v (%v)", got, err)
	}
	ttl, err := rc.Do(ctx, rc.B().Pttl().Key(st.reservationsKey(ref)).Build()).AsInt64()
	if err != nil || ttl <= 0 || ttl > contract.ReservationLapse.Milliseconds() {
		t.Fatalf("ttl %d (%v)", ttl, err)
	}
	if err := st.DropReservation(ctx, ref, "r1"); err != nil {
		t.Fatal(err)
	}
	if got, err := st.Reservations(ctx, ref); err != nil || len(got) != 0 {
		t.Fatalf("after drop %+v (%v)", got, err)
	}
}

// A line counted against a limit keeps what it took past the limit with its count: counted again, it answers the same.
func TestRedisKeepsWhatALineTookPastALimitWithItsCount(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	st := &RedisCredit{Client: rc, Prefix: "limit_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	for _, c := range []struct {
		line         string
		count, total float64
		over         float64
		added        bool
	}{{"l1", 8, 8, 0, true}, {"l2", 4, 12, 2, true}, {"l2", 4, 12, 2, false}, {"l3", 4, 16, 4, true}} {
		total, over, added, err := st.CountLimit(ctx, "limit:t:a:m:cycle:1", c.line, c.count, 10, time.Hour, 0)
		if err != nil || total != c.total || over != c.over || added != c.added {
			t.Fatalf("%s: total %v over %v added %v (%v), want %v %v %v", c.line, total, over, added, err, c.total,
				c.over, c.added)
		}
	}
}

// An account's ended calls, their call time and credits add up in Redis; an account with none reads none.
func TestRedisKeepsAnAccountsCallTime(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	st := &RedisCredit{Client: rc, Prefix: "calltime_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	if got, err := st.CallTime(ctx, ref); err != nil || got != (CallStats{}) {
		t.Fatalf("no calls yet: %+v (%v)", got, err)
	}
	for i, ran := range []float64{20.5, 39.5} {
		if added, err := st.AddCallTime(ctx, ref, "c"+strconv.Itoa(i), ran, 0.25, time.Minute); err != nil || !added {
			t.Fatalf("call %d: added %v (%v)", i, added, err)
		}
	}
	// a call counted again is not counted twice
	if added, err := st.AddCallTime(ctx, ref, "c1", 39.5, 0.25, time.Minute); err != nil || added {
		t.Fatalf("call counted again: added %v (%v)", added, err)
	}
	if got, err := st.CallTime(ctx, ref); err != nil || got != (CallStats{Calls: 2, Seconds: 60, Credits: 0.5}) {
		t.Fatalf("two calls: %+v (%v), want 2 of 60 s and 0.50 credits", got, err)
	}
}

// TestRedisKeepsALetGoCallsDecisions: deleting a call keeps its grants' answers under its account, for keep.
func TestRedisKeepsALetGoCallsDecisions(t *testing.T) {
	ctx := t.Context()
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	store := &RedisCredit{Client: client, Prefix: "decided_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	reply := contract.GrantReply{V: 1, GrantID: "c1/0", GrantedSeconds: 60}
	call := Call{CallID: "c1", Account: ref, Rate: 0.01, Grants: map[int]contract.GrantReply{0: reply},
		GrantHashes: map[int]string{0: "h0"}}
	if err := store.PutCall(ctx, call); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteCall(ctx, call, time.Hour); err != nil {
		t.Fatal(err)
	}
	if calls, err := store.Calls(ctx); err != nil || len(calls) != 0 {
		t.Fatalf("calls %v (%v), want none", calls, err)
	}
	d, err := store.Decided(ctx, ref, "c1", 0)
	if err != nil || d == nil || d.Hash != "h0" || d.Reply != reply {
		t.Fatalf("decision %+v (%v), want the grant's", d, err)
	}
	if d, err := store.Decided(ctx, contract.AccountRef{Tenant: "other", Account: "a"}, "c1", 0); err != nil || d != nil {
		t.Fatalf("another tenant's call of the same id: %+v (%v), want none", d, err)
	}
	ttl, err := client.Do(ctx, client.B().Pttl().Key(store.decidedKey(ref, "c1")).Build()).AsInt64()
	if err != nil || ttl <= 0 || ttl > time.Hour.Milliseconds() {
		t.Fatalf("decisions kept for %d ms (%v), want at most an hour", ttl, err)
	}
}
