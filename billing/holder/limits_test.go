// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// A plan's limits count the account's usage of their metric: a request's line alone, a call's lines, or a period's.
// Each line counts once; crossing a warning percentage and reaching the limit are told once each, and nothing stops.
func TestUsageCountsOnceAgainstLimitsAndTells(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: "input_text", Period: contract.PeriodRequest, Max: "2000"},
			{Metric: "input_text", Period: contract.PeriodCall, Max: "5000", WarnAt: []int{80}},
			{Metric: "input_text", Period: contract.PeriodCycle, Max: "6000", WarnAt: []int{50}},
			{Metric: "tool_calls", Period: contract.PeriodDay, Max: "2"},
		}}); err != nil {
		t.Fatal(err)
	}
	use := func(line, call, dimension, count string) {
		t.Helper()
		if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: line, CallID: call, Tenant: "platform",
			Account: "a", OccurredAt: time.Now(), Dimension: dimension, Count: contract.Decimal(count)}); err != nil {
			t.Fatal(err)
		}
	}
	use("l1", "c1", "input_text", "2000")
	use("l1", "c1", "input_text", "2000") // applied again after a crash
	use("l2", "c1", "input_text", "2001") // over the request's limit; 4001 in the call: 80% crossed; cycle 50% crossed
	use("l3", "c2", "input_text", "1000") // another call; 5001 in the cycle
	use("l4", "", "input_text", "1500")   // no call; 6501 in the cycle: reached
	use("t1", "", "tool_calls", "1")
	use("t2", "", "tool_calls", "1") // reached
	use("t3", "", "tool_calls", "1") // over: told once already
	use("o1", "c1", "output_text", "99999")
	var got []string
	for _, n := range f.out.notices {
		if n.Kind == contract.NoticeLimitWarning || n.Kind == contract.NoticeLimitReached {
			got = append(got, fmt.Sprintf("%s %s/%s %d%% used %s of %s call %q line %q", n.Kind, n.Dimension,
				n.Period, n.Percent, n.Used, n.Limit, n.CallID, n.Line))
		}
	}
	want := []string{
		`limit_reached input_text/request 100% used 2001 of 2000 call "" line "l2"`,
		`limit_warning input_text/call 80% used 4001 of 5000 call "c1" line ""`,
		`limit_warning input_text/cycle 50% used 4001 of 6000 call "" line ""`,
		`limit_reached input_text/cycle 100% used 6501 of 6000 call "" line ""`,
		`limit_reached tool_calls/day 100% used 2 of 2 call "" line ""`,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("notices\n%v\nwant\n%v", got, want)
	}
}

// Reservations hold a metric's quantity against its limits: two services asking for the last 100 units get 100
// between them; a line naming its reservation counts once and lets it go; a release lets go of an unused one; a
// lapsed one holds nothing. A limit per line refuses a quantity over it, and a metric no limit counts is allowed.
func TestReservationsHoldTheLastUnitsOnce(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: "input_text", Period: contract.PeriodRequest, Max: "2000"},
			{Metric: "tool_calls", Period: contract.PeriodCycle, Max: "1000"},
		}}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	reserve := func(id, metric, qty string, at time.Time) contract.ReserveReply {
		t.Helper()
		r, err := f.credit.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: id, Tenant: "platform",
			Account: "a", Metric: metric, Quantity: contract.Decimal(qty)}, at)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	use := func(line, reservation, count string) {
		t.Helper()
		if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: line, Tenant: "platform", Account: "a",
			OccurredAt: now, Dimension: "tool_calls", Count: contract.Decimal(count),
			Reservation: reservation}); err != nil {
			t.Fatal(err)
		}
	}
	use("l0", "", "900")
	if r := reserve("r1", "tool_calls", "100", now); !r.Allowed || r.Remaining != "0" || r.Period != "cycle" {
		t.Fatalf("first: %+v", r)
	}
	if r := reserve("r2", "tool_calls", "100", now); r.Allowed || r.Refused != contract.RefusedLimit ||
		r.Remaining != "0" {
		t.Fatalf("second: %+v, want refused with nothing left", r)
	}
	if r := reserve("r1", "tool_calls", "100", now); !r.Allowed || r.Remaining != "0" {
		t.Fatalf("asked again: %+v, want the same answer", r)
	}
	// the line uses r1: counted once, the hold gone
	use("l1", "r1", "60")
	if r := reserve("r3", "tool_calls", "41", now); r.Allowed || r.Remaining != "40" {
		t.Fatalf("after the line: %+v, want 40 left", r)
	}
	if r := reserve("r4", "tool_calls", "40", now); !r.Allowed {
		t.Fatalf("40: %+v", r)
	}
	if err := f.credit.Release(t.Context(), &contract.ReleaseRequest{V: 1, ID: "r4", Tenant: "platform",
		Account: "a"}); err != nil {
		t.Fatal(err)
	}
	if r := reserve("r5", "tool_calls", "30", now); !r.Allowed || r.Remaining != "10" {
		t.Fatalf("after the release: %+v", r)
	}
	if r := reserve("r6", "tool_calls", "40", now.Add(contract.ReservationLapse)); !r.Allowed {
		t.Fatalf("after r5 lapsed: %+v", r)
	}
	if r := reserve("p1", "input_text", "2001", now); r.Allowed || r.Period != "request" || r.Remaining != "2000" {
		t.Fatalf("over a line's limit: %+v", r)
	}
	if r := reserve("p2", "input_text", "2000", now); !r.Allowed || r.Remaining != "0" {
		t.Fatalf("a line's limit: %+v", r)
	}
	if r := reserve("o1", "output_text", "99999", now); !r.Allowed || r.Remaining != "" {
		t.Fatalf("no limit: %+v", r)
	}
}

// fakeLimits says how much of each line was past its limits.
type fakeLimits map[string]float64

func (l fakeLimits) Count(_ context.Context, u contract.Usage, _ bool, _ []contract.Charge) (float64, error) {
	return l[u.LineID], nil
}

// The part of a line past its limits is charged a second time at the account's own card's burst price of the
// metric (key <line>/limit), as the seller's charge; a card with no burst price adds nothing and is told.
func TestUsagePastALimitIsChargedAtTheCardsBurstPrice(t *testing.T) {
	for _, priced := range []bool{true, false} {
		t.Run(fmt.Sprint("priced ", priced), func(t *testing.T) {
			s := st(newFakeParents())
			var unpriced []contract.Notice
			s.Unpriced = &unpriced
			sheets := s.Sheets.(*fakeSheets)
			if priced {
				sheets.prices["*/"+ownModel] = append(sheets.prices["*/"+ownModel],
					row(contract.BurstDimension(contract.DimensionCallSeconds), "60", "0.20"))
			}
			acme := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
			s.Settings.(*fakeCreditStore).settings[acme] = Settings{Status: contract.AccountActive,
				CardVersion: "card-9"}
			eng := &fakeEngine{cost: 0.01}
			answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json")
			if _, err := apply(t.Context(), eng, s, answered); err != nil {
				t.Fatal(err)
			}
			duration := decodeFixture(t, contract.SubjectUsage, "usage_call_seconds.json").(*contract.Usage)
			duration.CallID, duration.LineID, duration.Tenant, duration.Account = "01JF8Z5Q3U",
				"01JF8Z5Q3U/call_seconds", "platform", "acc-acme"
			duration.CardVersion, duration.KeyOwner = "", contract.KeyOwnerCustomer
			s.Limits = fakeLimits{duration.LineID: 7.42}
			charges, err := apply(t.Context(), eng, s, duration)
			if err != nil {
				t.Fatal(err)
			}
			var past []contract.Charge
			for _, c := range charges {
				if c.Dimension == "call_seconds_burst" {
					past = append(past, c)
				}
			}
			if !priced {
				if len(past) != 0 || len(unpriced) != 1 || unpriced[0].Line != "01JF8Z5Q3U/call_seconds/limit" {
					t.Fatalf("charges %+v, notices %+v, want none charged and one told", past, unpriced)
				}
				return
			}
			if len(past) != 1 || past[0].Key != "01JF8Z5Q3U/call_seconds/limit" || !past[0].Billed ||
				past[0].Count != "7.42" || past[0].Layer != contract.LayerOwn || len(unpriced) != 0 {
				t.Fatalf("charges %+v, want 7.42 seconds past the limit, billed once", past)
			}
		})
	}
}

// A limit's burst is taken past its Max: the line's part past the Max is kept to be charged, reaching the Max plus
// the burst is told as exhausted, and reservations hold up to the Max plus the burst. A line applied for the first
// time is answered from its count, with no read; one applied again reads what its first count kept, also once the
// account's limits are gone.
func TestABurstIsTakenPastTheMaxUntilExhausted(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: "tool_calls", Period: contract.PeriodCycle, Max: "10", Burst: "5"},
			{Metric: "input_text", Period: contract.PeriodRequest, Max: "100", Burst: "50"},
		}}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	seen := map[string]bool{}
	use := func(line, dimension, count string) float64 {
		t.Helper()
		u := contract.Usage{V: 1, LineID: line, Tenant: "platform", Account: "a", OccurredAt: now,
			Dimension: dimension, Count: contract.Decimal(count)}
		first := !seen[line]
		seen[line] = true
		past, err := f.credit.Count(t.Context(), u, first, nil)
		if err != nil {
			t.Fatal(err)
		}
		return past
	}
	for _, tc := range []struct {
		line, dimension, count string
		past                   float64
	}{
		{"t1", "tool_calls", "8", 0},
		{"t2", "tool_calls", "4", 2}, // 12: 2 past the max
		{"t2", "tool_calls", "4", 2}, // applied again: the same
		{"t3", "tool_calls", "4", 4}, // 16: past the burst too, still taken
		{"i1", "input_text", "120", 20},
		{"i2", "input_text", "160", 60},
	} {
		if got := use(tc.line, tc.dimension, tc.count); got != tc.past {
			t.Fatalf("%s past its limits %v, want %v", tc.line, got, tc.past)
		}
	}
	store := f.credit.Store.(*fakeCreditStore)
	if store.seen["beyond:platform:a:t1|line"] {
		t.Fatal("t1, applied once and past nothing, kept an answer")
	}
	// a crash between t3's counts and its kept answer: applied again, it is past them as its counts found
	delete(store.seen, "beyond:platform:a:t3|line")
	delete(store.spent, "beyond:platform:a:t3")
	if got := use("t3", "tool_calls", "4"); got != 4 {
		t.Fatalf("t3 applied again after its answer was lost: past %v, want 4", got)
	}
	var got []string
	for _, n := range f.out.notices {
		if n.Kind == contract.NoticeLimitReached || n.Kind == contract.NoticeLimitExhausted {
			got = append(got, fmt.Sprintf("%s %s/%s used %s of %s+%s", n.Kind, n.Dimension, n.Period, n.Used,
				n.Limit, n.Burst))
		}
	}
	want := []string{
		"limit_reached tool_calls/cycle used 12 of 10+5",
		"limit_exhausted tool_calls/cycle used 16 of 10+5",
		"limit_reached input_text/request used 120 of 100+50",
		"limit_reached input_text/request used 160 of 100+50",
		"limit_exhausted input_text/request used 160 of 100+50",
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("notices\n%v\nwant\n%v", got, want)
	}
	reserve := func(metric, qty string) contract.ReserveReply {
		t.Helper()
		r, err := f.credit.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: metric + qty, Tenant: "platform",
			Account: "a", Metric: metric, Quantity: contract.Decimal(qty)}, now)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := reserve("tool_calls", "1"); r.Allowed || r.Refused != contract.RefusedLimit {
		t.Fatalf("past the burst: %+v, want refused", r)
	}
	if r := reserve("input_text", "150"); !r.Allowed {
		t.Fatalf("a line within its max and burst: %+v", r)
	}
	if r := reserve("input_text", "151"); r.Allowed {
		t.Fatalf("a line past its max and burst: %+v", r)
	}
	// the account's limits are gone: the line applied again is past them as its first count found
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive}); err != nil {
		t.Fatal(err)
	}
	if got := use("t2", "tool_calls", "4"); got != 2 {
		t.Fatalf("t2 applied again with no limits: %v past, want the 2 its first count kept", got)
	}
}

// A plan's call time of a day, Max plus Burst, spent by its calls (counted lines and the time the running ones ran)
// exhausts the account: running calls are stopped and grants refused for the limit. A call's own limit stops it alone,
// once.
func TestCallTimePastItsLimitAndBurstStopsCalls(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 1000
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, TimeZone: "UTC", Limits: []contract.Limit{
			{Metric: contract.DimensionCallSeconds, Period: contract.PeriodDay, Max: "100", Burst: "50"},
		}}); err != nil {
		t.Fatal(err)
	}
	f.eng.balances["platform/b"] = 1000 // before its account comes: an account read with no credit is exhausted
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "b",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: contract.DimensionCallSeconds, Period: contract.PeriodCall, Max: "60"},
		}}); err != nil {
		t.Fatal(err)
	}
	// an earlier call of a's counted 90 s today
	if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: "old/call_seconds", CallID: "old",
		Tenant: "platform", Account: "a", OccurredAt: f.start, Dimension: contract.DimensionCallSeconds,
		Count: "90"}); err != nil {
		t.Fatal(err)
	}
	f.answer("ca", "platform", "a", "0.001")
	f.answer("cb", "platform", "b", "0.001")
	f.at(30) // a: 120 of 150; b: 30 of 60
	if f.state("platform.a") == StateExhausted || len(f.out.commands) != 0 {
		t.Fatalf("within the burst: state %s, commands %v", f.state("platform.a"), f.out.commands)
	}
	grant := func(call, account string, at float64) contract.GrantReply {
		t.Helper()
		r, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: call, Seq: int(at), Tenant: "platform",
			Account: account, Rate: "0.001", WantSeconds: 60}, f.start.Add(time.Duration(at)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := grant("ca", "a", 30); r.GrantedSeconds != 30 || !r.Final {
		t.Fatalf("grant within the burst: %+v, want the 30 s left", r)
	}
	f.at(61) // a: 151 of 150, and cb past its own 60
	if f.state("platform.a") != StateExhausted {
		t.Fatalf("a's day spent: state %s", f.state("platform.a"))
	}
	if r := grant("cx", "a", 61); r.Refused != contract.RefusedLimit {
		t.Fatalf("grant past the limit: %+v", r)
	}
	f.at(62)
	f.at(63)
	stops := map[string]int{}
	for i, c := range f.out.commands {
		if c.cmd == CmdStop && f.out.reasons[i] == contract.RefusedLimit {
			stops[c.callID]++
		}
	}
	if stops["ca"] != 1 || stops["cb"] != 1 {
		t.Fatalf("stops %v, want each call stopped once", stops)
	}
	// the call's duration line counts it once: its running time no longer does
	if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: "ca/call_seconds", CallID: "ca",
		Tenant: "platform", Account: "a", OccurredAt: f.start, Dimension: contract.DimensionCallSeconds,
		Count: "63"}); err != nil {
		t.Fatal(err)
	}
	left, _, err := f.credit.callSecondsLeft(t.Context(), contract.AccountRef{Tenant: "platform", Account: "a"},
		f.credit.accounts[contract.AccountRef{Tenant: "platform", Account: "a"}], f.start.Add(100*time.Second), false)
	if err != nil || left != -3 {
		t.Fatalf("left %v (%v), want 150 - 153", left, err)
	}
}

// A reservation's release, its lapse and the line that uses it come in any order: whichever comes first lets the hold
// go, the line is counted once whenever it comes, and what comes after changes nothing (doc 36 § 8.3 R2, T26).
func TestAReservationsReleaseLapseAndLineInEveryOrder(t *testing.T) {
	events := []string{"release", "lapse", "line"}
	orders := [][]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}}
	for _, order := range orders {
		var names []string
		for _, i := range order {
			names = append(names, events[i])
		}
		t.Run(strings.Join(names, "-"), func(t *testing.T) {
			f := newCreditFixture(t)
			f.eng.balances["platform/a"] = 100
			if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
				Status: contract.AccountActive, Limits: []contract.Limit{
					{Metric: "tool_calls", Period: contract.PeriodCycle, Max: "1000"},
				}}); err != nil {
				t.Fatal(err)
			}
			now := time.Now()
			at := now
			use := func(line, reservation, count string) {
				t.Helper()
				if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: line, Tenant: "platform",
					Account: "a", OccurredAt: now, Dimension: "tool_calls", Count: contract.Decimal(count),
					Reservation: reservation}); err != nil {
					t.Fatal(err)
				}
			}
			// left is what the cycle still has room for: a reservation of more than the limit is refused with it
			left := func() string {
				t.Helper()
				r, err := f.credit.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: "probe", Tenant: "platform",
					Account: "a", Metric: "tool_calls", Quantity: "1001"}, at)
				if err != nil {
					t.Fatal(err)
				}
				if r.Allowed {
					t.Fatalf("probe allowed: %+v", r)
				}
				return string(r.Remaining)
			}
			use("l0", "", "900")
			r, err := f.credit.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: "r1", Tenant: "platform",
				Account: "a", Metric: "tool_calls", Quantity: "100"}, now)
			if err != nil || !r.Allowed {
				t.Fatalf("reserve: %+v %v", r, err)
			}
			if got := left(); got != "0" {
				t.Fatalf("while held: %s left, want 0", got)
			}
			used := false
			for _, i := range order {
				switch events[i] {
				case "release":
					if err := f.credit.Release(t.Context(), &contract.ReleaseRequest{V: 1, ID: "r1", Tenant: "platform",
						Account: "a"}); err != nil {
						t.Fatal(err)
					}
				case "lapse":
					at = now.Add(contract.ReservationLapse)
				case "line":
					use("l1", "r1", "60")
					used = true
				}
				want := 100 // the hold is gone after any of them
				if used {
					want = 40
				}
				if got := left(); got != strconv.Itoa(want) {
					t.Fatalf("after %s: %s left, want %d", events[i], got, want)
				}
			}
		})
	}
}

// A call_seconds limit counts what every call's grants hold, not only the asking call's: two calls are never granted
// the same seconds of a day, answered or not.
func TestCallTimeLimitCountsEveryCallsGrants(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 1000
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, TimeZone: "UTC", Limits: []contract.Limit{
			{Metric: contract.DimensionCallSeconds, Period: contract.PeriodDay, Max: "100"},
		}}); err != nil {
		t.Fatal(err)
	}
	grant := func(call string, want int, at time.Duration) contract.GrantReply {
		t.Helper()
		r, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: call, Tenant: "platform",
			Account: "a", Rate: "0.001", WantSeconds: want}, f.start.Add(at))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := grant("c1", 60, 0); r.GrantedSeconds != 60 {
		t.Fatalf("first call %+v, want 60 s", r)
	}
	if r := grant("c2", 100, 30*time.Second); r.GrantedSeconds != 40 {
		t.Fatalf("second call %+v, want the 40 s the first call's grant leaves of the day", r)
	}
	if r := grant("c3", 100, 31*time.Second); r.Refused != contract.RefusedLimit {
		t.Fatalf("third call %+v, want refused: the day's seconds are all granted", r)
	}
}

// An account a day's call time limit exhausted is judged again when the day ends, though it has no call running.
func TestAnIdleAccountsLimitIsJudgedAgainWhenItsPeriodEnds(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 1000
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, TimeZone: "UTC", Limits: []contract.Limit{
			{Metric: contract.DimensionCallSeconds, Period: contract.PeriodDay, Max: "100"},
		}}); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: "old/call_seconds", CallID: "old",
		Tenant: "platform", Account: "a", OccurredAt: f.start, Dimension: contract.DimensionCallSeconds,
		Count: "100"}); err != nil {
		t.Fatal(err)
	}
	f.at(1)
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("day spent: state %s, want exhausted", got)
	}
	next := f.start.UTC().Truncate(24 * time.Hour).Add(24*time.Hour + time.Second)
	f.at(next.Sub(f.start).Seconds())
	if got := f.state("platform.a"); got == StateExhausted {
		t.Fatal("still exhausted once the day ended")
	}
}

// An account with limits and budgets but no call is judged when one of their periods begins, not on every tick, and
// what its periods spent is read from the store once: ticks read nothing, also for an account with a call. A day's limit spent yesterday frees it at
// midnight.
func TestIdleLimitedAccountsAreJudgedWhenAPeriodBegins(t *testing.T) {
	f := newCreditFixture(t)
	store := f.credit.Store.(*fakeCreditStore)
	day := time.Date(2026, 12, 18, 23, 59, 0, 0, time.UTC)
	f.start = day
	for _, acc := range []string{"a", "b", "c"} {
		f.eng.balances["platform/"+acc] = 1000
		if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: acc,
			Status: contract.AccountActive, TimeZone: "UTC",
			Budgets: []contract.Budget{{Scope: contract.ScopeAccount, Period: contract.PeriodWeek, Amount: "500"}},
			Limits: []contract.Limit{
				{Metric: contract.DimensionCallSeconds, Period: contract.PeriodDay, Max: "100"},
			}}); err != nil {
			t.Fatal(err)
		}
	}
	// a spends its day's call time with a call that ended
	if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: "old/call_seconds", CallID: "old",
		Tenant: "platform", Account: "a", OccurredAt: day, Dimension: contract.DimensionCallSeconds,
		Count: "100"}); err != nil {
		t.Fatal(err)
	}
	f.answer("cb", "platform", "b", "0.001") // b has a call: judged on every tick
	f.at(1)
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("a spent its day: %s", got)
	}
	if next := f.credit.accounts[contract.AccountRef{Tenant: "platform", Account: "c"}].nextPeriod; !next.Equal(
		day.Add(time.Minute)) {
		t.Errorf("c is judged again at %s, want the next day", next)
	}
	reads := store.reads
	for s := 2.0; s < 50; s++ {
		f.at(s)
	}
	if store.reads != reads {
		t.Errorf("ticks read the store %d times", store.reads-reads)
	}
	f.at(61) // past midnight: a new day frees a
	if got := f.state("platform.a"); got == StateExhausted {
		t.Errorf("a new day did not free a: %s", got)
	}
}

// A call_seconds reservation counts the time running calls spent that no duration line has counted yet, as grants do:
// a day limit of 100 s with a call answered 30 s ago has 70 s to reserve, not 100.
func TestACallSecondsReservationCountsTheRunningCalls(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 1000
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: contract.DimensionCallSeconds, Period: contract.PeriodDay, Max: "100"},
		}}); err != nil {
		t.Fatal(err)
	}
	f.answer("ca", "platform", "a", "0.001")
	reserve := func(id, qty string) contract.ReserveReply {
		t.Helper()
		r, err := f.credit.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: id, Tenant: "platform",
			Account: "a", Metric: contract.DimensionCallSeconds, Quantity: contract.Decimal(qty)},
			f.start.Add(30*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := reserve("r1", "71"); r.Allowed || r.Refused != contract.RefusedLimit || r.Remaining != "70" {
		t.Fatalf("71 s with 30 s run: %+v, want refused with 70 left", r)
	}
	if r := reserve("r2", "70"); !r.Allowed || r.Remaining != "0" {
		t.Fatalf("70 s: %+v", r)
	}
}

// A usage line's limits and the budgets of its charges are counted in one write; the charges told afterwards
// (OnCharge) are not counted again.
func TestALinesLimitsAndItsChargesBudgetsCountInOneWrite(t *testing.T) {
	f := newCreditFixture(t)
	f.budgets("platform", "a", 100,
		contract.Budget{Scope: contract.ScopeAccount, Amount: "10", Period: contract.PeriodCycle})
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Budgets: []contract.Budget{
			{Scope: contract.ScopeAccount, Amount: "10", Period: contract.PeriodCycle}},
		Limits: []contract.Limit{{Metric: "input_text", Period: contract.PeriodCycle, Max: "100"}}}); err != nil {
		t.Fatal(err)
	}
	store := f.credit.Store.(*fakeCreditStore)
	writes := len(store.seenFor)
	ch := contract.Charge{V: 1, Key: "l1/input_text", Layer: contract.LayerOwn, Tenant: "platform", Account: "a",
		Billed: true, AppliedAt: time.Now(), Cost: "2"}
	u := contract.Usage{V: 1, LineID: "l1", Tenant: "platform", Account: "a", OccurredAt: time.Now(),
		Dimension: "input_text", Count: "40"}
	if _, err := f.credit.Count(t.Context(), u, true, []contract.Charge{ch}); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.OnCharge(t.Context(), ch); err != nil {
		t.Fatal(err)
	}
	if got := len(store.seenFor) - writes; got != 1 {
		t.Fatalf("%d writes, want one for the limit and the budget together", got)
	}
	var budget, limit float64
	for k, v := range store.spent {
		switch {
		case strings.HasPrefix(k, "limit"):
			limit += v
		default:
			budget += v
		}
	}
	if budget != 2 || limit != 40 {
		t.Fatalf("budget spent %v, limit used %v (%v), want 2 and 40", budget, limit, store.spent)
	}
}
