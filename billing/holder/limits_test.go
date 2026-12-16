// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"fmt"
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
