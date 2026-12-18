//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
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
		limit := 10.0
		got, err := st.Count(ctx, []Counter{{Key: "limit:t:a:m:cycle:1", By: c.line, Amount: c.count, Limit: &limit,
			Keep: time.Hour}}, 0)
		var total, over float64
		var added bool
		if err == nil {
			total, over, added = got[0].Total, got[0].Over, got[0].Added
		}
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
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, fenced := range []bool{false, true} {
		t.Run("fenced "+strconv.FormatBool(fenced), func(t *testing.T) {
			ctx := t.Context()
			prefix := "decided_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
			store := &RedisCredit{Client: client, Prefix: prefix}
			if fenced {
				store.Fence = &Fence{Client: client, Key: prefix + "fence"}
				if err := store.Fence.Raise(ctx, 3); err != nil {
					t.Fatal(err)
				}
			}
			ref := contract.AccountRef{Tenant: "platform", Account: "a"}
			reply := contract.GrantReply{V: 1, GrantID: "c1/0", GrantedSeconds: 60}
			call := Call{CallID: "c1", Account: ref, Rate: 0.01, Grants: map[int]contract.GrantReply{0: reply},
				GrantHashes: map[int]string{0: "h0"}}
			if err := store.PutCall(ctx, call); err != nil {
				t.Fatal(err)
			}
			if calls, err := store.Calls(ctx); err != nil || len(calls) != 1 || calls[0].Grants[0] != reply {
				t.Fatalf("calls %v (%v), want c1", calls, err)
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
			if d, err := store.Decided(ctx, contract.AccountRef{Tenant: "other", Account: "a"}, "c1", 0); err != nil ||
				d != nil {
				t.Fatalf("another tenant's call of the same id: %+v (%v), want none", d, err)
			}
			ttl, err := client.Do(ctx, client.B().Pttl().Key(store.decidedKey(ref, "c1")).Build()).AsInt64()
			if err != nil || ttl <= 0 || ttl > time.Hour.Milliseconds() {
				t.Fatalf("decisions kept for %d ms (%v), want at most an hour", ttl, err)
			}
		})
	}
}

// A holder whose lease another took writes no call: its fence generation is older than the one raised since. A fence
// that went back (Redis lost the raise) is raised again by the write of the holder whose generation it is.
func TestRedisWritesNoCallOfAnOlderLease(t *testing.T) {
	ctx := t.Context()
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	prefix := "fenced_calls_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	old := &RedisCredit{Client: client, Prefix: prefix, Fence: &Fence{Client: client, Key: prefix + "fence"}}
	if err := old.Fence.Raise(ctx, 1); err != nil {
		t.Fatal(err)
	}
	current := &RedisCredit{Client: client, Prefix: prefix, Fence: &Fence{Client: client, Key: prefix + "fence"}}
	if err := current.Fence.Raise(ctx, 2); err != nil {
		t.Fatal(err)
	}
	call := Call{CallID: "c1", Account: contract.AccountRef{Tenant: "platform", Account: "a"}, Rate: 0.01}
	if err := current.PutCall(ctx, call); err != nil {
		t.Fatal(err)
	}
	stale := call
	stale.Rate = 9
	if err := putAll(ctx, old, []Call{stale, {CallID: "c2", Account: call.Account}}, nil); !errors.Is(err,
		utils.ErrMoneyFenced) {
		t.Fatalf("older lease's write: %v, want fenced", err)
	}
	if err := old.DeleteCall(ctx, call, time.Hour); !errors.Is(err, utils.ErrMoneyFenced) {
		t.Fatalf("older lease's delete: %v, want fenced", err)
	}
	if calls, err := current.Calls(ctx); err != nil || len(calls) != 1 || calls[0].Rate != 0.01 {
		t.Fatalf("calls %+v (%v), want c1 as the current lease wrote it", calls, err)
	}
	if err := client.Do(ctx, client.B().Set().Key(prefix+"fence").Value("1").Build()).Error(); err != nil {
		t.Fatal(err) // Redis lost the raise to 2
	}
	if err := current.PutCall(ctx, call); !errors.Is(err, utils.ErrMoneyFenced) {
		t.Fatalf("current lease after the fence went back: %v, want fenced until raised again", err)
	}
	if err := client.Do(ctx, client.B().Del().Key(prefix+"fence").Build()).Error(); err != nil {
		t.Fatal(err) // Redis lost the fence altogether
	}
	if err := putAll(ctx, old, []Call{stale, {CallID: "c2", Account: call.Account}}, nil); !errors.Is(err,
		utils.ErrMoneyFenced) {
		t.Fatalf("older lease's write once Redis lost the fence: %v, want fenced", err)
	}
	if n, err := client.Do(ctx, client.B().Exists().Key(prefix+"fence").Build()).AsInt64(); err != nil || n != 0 {
		t.Fatalf("a refused write set the fence (%d, %v)", n, err)
	}
	// the current holder raises it again (Holder.raiseOwnFence, lease checked) and its writer writes
	w := newCallWriter(current, func(ctx context.Context) error { return current.Fence.Raise(ctx, 2) })
	if err := w.put(ctx, call); err != nil {
		t.Fatalf("current lease's write once raised again: %v", err)
	}
	if calls, err := current.Calls(ctx); err != nil || len(calls) != 1 || calls[0].Rate != 0.01 {
		t.Fatalf("calls %+v (%v), want c1 as the current lease wrote it", calls, err)
	}
}

// An authorization is begun once: asked again, the kept one comes back with the decision of a call let go, in one
// round trip; decided with its grant, it is stored in the call's own write, fenced or not.
func TestRedisBeginsAnAuthorizationOnceAndDecidesItWithTheCall(t *testing.T) {
	ctx := t.Context()
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, fenced := range []bool{false, true} {
		prefix := "authz_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
		r := &RedisCredit{Client: client, Prefix: prefix}
		if fenced {
			r.Fence = &Fence{Client: client, Key: prefix + "fence"}
			if err := r.Fence.Raise(ctx, 3); err != nil {
				t.Fatal(err)
			}
		}
		ref := contract.AccountRef{Tenant: "platform", Account: "a"}
		pending := Authorization{Hash: "h1", State: authorizationPending, At: time.Unix(100, 0).UTC()}
		kept, decided, err := r.BeginAuthorization(ctx, ref, "s1", 0, pending, time.Hour)
		if err != nil || kept != nil || decided != nil {
			t.Fatalf("first begin: %+v %+v (%v), want kept now", kept, decided, err)
		}
		other := pending
		other.Hash = "h2"
		if kept, _, err = r.BeginAuthorization(ctx, ref, "s1", 0, other, time.Hour); err != nil || kept == nil ||
			kept.Hash != "h1" {
			t.Fatalf("begun again: %+v (%v), want the first kept", kept, err)
		}
		if ttl, err := client.Do(ctx, client.B().Pttl().Key(r.authorizationKey(ref, "s1", 0)).Build()).AsInt64(); err != nil ||
			ttl <= 0 {
			t.Fatalf("kept for %d ms (%v), want the replay window", ttl, err)
		}
		authorized := pending
		authorized.State = authorizationAuthorized
		authorized.Reply.GrantedSeconds = 60
		call := Call{CallID: "s1", Account: ref, Rate: 0.01}
		if err := putAll(ctx, r, []Call{call}, []authorizationWrite{{ref: ref, session: "s1", z: authorized,
			keep: time.Hour}}); err != nil {
			t.Fatalf("fenced %v: %v", fenced, err)
		}
		kept, _, err = r.BeginAuthorization(ctx, ref, "s1", 0, pending, time.Hour)
		if err != nil || kept == nil || kept.State != authorizationAuthorized || kept.Reply.GrantedSeconds != 60 {
			t.Fatalf("fenced %v: after the call's write %+v (%v), want authorized", fenced, kept, err)
		}
		if ttl, err := client.Do(ctx, client.B().Pttl().Key(r.authorizationKey(ref, "s1", 0)).Build()).AsInt64(); err != nil ||
			ttl <= 0 {
			t.Fatalf("fenced %v: decided kept for %d ms (%v), want the replay window", fenced, ttl, err)
		}
		// several calls and authorizations in one write: each lands on its own key
		calls := []Call{{CallID: "s2", Account: ref, Rate: 0.02}, {CallID: "s3", Account: ref, Rate: 0.03}}
		auths := []authorizationWrite{{ref: ref, session: "s2", z: authorized, keep: time.Hour},
			{ref: ref, session: "s3", seq: 1, z: other, keep: 0}}
		if err := putAll(ctx, r, calls, auths); err != nil {
			t.Fatalf("fenced %v: %v", fenced, err)
		}
		if got, err := r.Calls(ctx); err != nil || len(got) != 3 {
			t.Fatalf("fenced %v: calls %+v (%v)", fenced, got, err)
		}
		if kept, _, err = r.BeginAuthorization(ctx, ref, "s3", 1, pending, 0); err != nil || kept == nil || kept.Hash != "h2" {
			t.Fatalf("fenced %v: s3/1 %+v (%v), want h2", fenced, kept, err)
		}
		if kept, _, err = r.BeginAuthorization(ctx, ref, "s2", 0, pending, 0); err != nil || kept == nil ||
			kept.State != authorizationAuthorized {
			t.Fatalf("fenced %v: s2 %+v (%v), want authorized", fenced, kept, err)
		}
		if fenced { // another holder's generation: nothing begun or put
			if err := client.Do(ctx, client.B().Set().Key(prefix+"fence").Value("4").Build()).Error(); err != nil {
				t.Fatal(err)
			}
			if _, _, err := r.BeginAuthorization(ctx, ref, "s9", 0, pending, 0); !errors.Is(err, utils.ErrMoneyFenced) {
				t.Fatalf("begun under another generation: %v", err)
			}
			if err := r.PutAuthorization(ctx, ref, "s9", 0, authorized, 0); !errors.Is(err, utils.ErrMoneyFenced) {
				t.Fatalf("put under another generation: %v", err)
			}
			if n, _ := client.Do(ctx, client.B().Exists().Key(r.authorizationKey(ref, "s9", 0)).Build()).AsInt64(); n != 0 {
				t.Fatal("authorization written under another generation")
			}
			if err := client.Do(ctx, client.B().Set().Key(prefix+"fence").Value("3").Build()).Error(); err != nil {
				t.Fatal(err)
			}
		}
		for _, c := range append(calls, call) {
			if err := r.DeleteCall(ctx, c, time.Hour); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// putAll writes the calls and the authorizations in one write, each call an entry and the authorizations one more; the
// first entry's failure or the write's.
func putAll(ctx context.Context, r *RedisCredit, calls []Call, auths []authorizationWrite) error {
	puts := make([]callPut, 0, len(calls)+1)
	for i := range calls {
		puts = append(puts, callPut{call: &calls[i]})
	}
	if len(auths) > 0 {
		puts = append(puts, callPut{auths: auths})
	}
	failed, err := r.PutCalls(ctx, puts)
	if err != nil {
		return err
	}
	return errors.Join(failed...)
}

// One account's call whose grant decision differs from the one kept is left out of a write, whole (its authorization
// too), and the other accounts' calls in the same write are stored; fenced or not.
func TestRedisLeavesOutOnlyTheCallInConflict(t *testing.T) {
	ctx := t.Context()
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	for _, fence := range []bool{false, true} {
		prefix := "conflict_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
		r := &RedisCredit{Client: client, Prefix: prefix}
		if fence {
			r.Fence = &Fence{Client: client, Key: prefix + "fence"}
			if err := r.Fence.Raise(ctx, 5); err != nil {
				t.Fatal(err)
			}
		}
		a, b := contract.AccountRef{Tenant: "t", Account: "a"}, contract.AccountRef{Tenant: "t", Account: "b"}
		granted := func(id string, ref contract.AccountRef, seconds int) Call {
			return Call{CallID: id, Account: ref, Indexed: 1, Grants: map[int]contract.GrantReply{
				0: {GrantedSeconds: seconds}}, GrantHashes: map[int]string{0: "h"}}
		}
		if err := r.PutCall(ctx, granted("bad", a, 60)); err != nil {
			t.Fatal(err)
		}
		other := granted("bad", a, 30) // the same grant answered otherwise
		good := granted("good", b, 60)
		failed, err := r.PutCalls(ctx, []callPut{
			{call: &other, auths: []authorizationWrite{{ref: a, session: "bad", seq: 1, z: Authorization{Hash: "x"}}}},
			{call: &good, auths: []authorizationWrite{{ref: b, session: "good", seq: 1, z: Authorization{Hash: "y"}}}}})
		if err != nil || !errors.Is(failed[0], errDecisionConflict) || failed[1] != nil {
			t.Fatalf("fence %v: failed %v (%v), want only the call in conflict left out", fence, failed, err)
		}
		calls, err := r.Calls(ctx)
		if err != nil || len(calls) != 2 {
			t.Fatalf("fence %v: calls %+v (%v)", fence, calls, err)
		}
		for _, c := range calls {
			if c.Grants[0].GrantedSeconds != 60 {
				t.Fatalf("fence %v: call %s granted %d, want 60 (the bad call as first stored)", fence, c.CallID,
					c.Grants[0].GrantedSeconds)
			}
		}
		if kept, _, err := r.BeginAuthorization(ctx, a, "bad", 1, Authorization{Hash: "z"}, 0); err != nil ||
			kept != nil {
			t.Fatalf("fence %v: the left out call's authorization %+v (%v), want none stored", fence, kept, err)
		}
		if kept, _, err := r.BeginAuthorization(ctx, b, "good", 1, Authorization{Hash: "z"}, 0); err != nil ||
			kept == nil || kept.Hash != "y" {
			t.Fatalf("fence %v: the good call's authorization %+v (%v), want stored", fence, kept, err)
		}
	}
}

// A call whose record cannot be read is moved aside and named once; the others are read.
func TestRedisReadsTheCallsItCanAndKeepsTheOthersAside(t *testing.T) {
	ctx := t.Context()
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	prefix := "unreadable_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	r := &RedisCredit{Client: client, Prefix: prefix}
	if err := r.PutCall(ctx, Call{CallID: "good", Account: contract.AccountRef{Tenant: "t", Account: "a"}}); err != nil {
		t.Fatal(err)
	}
	if err := client.Do(ctx, client.B().Hset().Key(prefix+"calls").FieldValue().FieldValue("bad", `{"call_id":`).
		Build()).Error(); err != nil {
		t.Fatal(err)
	}
	calls, err := r.Calls(ctx)
	var u *UnreadableCalls
	if !errors.As(err, &u) || len(u.IDs) != 1 || u.IDs[0] != "bad" || len(calls) != 1 || calls[0].CallID != "good" {
		t.Fatalf("calls %+v, %v; want good read and bad named", calls, err)
	}
	if s, err := client.Do(ctx, client.B().Hget().Key(prefix+"calls:unreadable").Field("bad").Build()).ToString(); err != nil ||
		s != `{"call_id":` {
		t.Fatalf("kept aside %q (%v), want the record as it was", s, err)
	}
	if calls, err := r.Calls(ctx); err != nil || len(calls) != 1 { // moved: not named again at the next load
		t.Fatalf("read again: %+v, %v; want good alone and nothing unreadable", calls, err)
	}
}

// One write counts a line against several counters, budgets and limits alike, each once: the line counted again
// adds nothing and returns the totals and the part past each limit its first count found.
func TestRedisCountsALineAgainstEveryCounterInOneWrite(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	st := &RedisCredit{Client: rc, Prefix: "count_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	day, call := 10.0, 5.0
	counts := func(line string, n float64) []Counter {
		return []Counter{
			{Key: "budget:day", By: line, Amount: n, Keep: time.Hour},
			{Key: "limit:day", By: line, Amount: n, Limit: &day, Keep: time.Hour},
			{Key: "limit:call", By: line, Amount: n, Limit: &call},
		}
	}
	for _, c := range []struct {
		line string
		n    float64
		want []Counted
	}{
		{"l1", 4, []Counted{{4, 0, true}, {4, 0, true}, {4, 0, true}}},
		{"l2", 3, []Counted{{7, 0, true}, {7, 0, true}, {7, 2, true}}},
		{"l2", 3, []Counted{{7, 0, false}, {7, 0, false}, {7, 2, false}}}, // applied again
		{"l3", 5, []Counted{{12, 0, true}, {12, 2, true}, {12, 5, true}}},
	} {
		got, err := st.Count(ctx, counts(c.line, c.n), time.Minute)
		if err != nil || fmt.Sprint(got) != fmt.Sprint(c.want) {
			t.Fatalf("%s: %v (%v), want %v", c.line, got, err, c.want)
		}
	}
}
