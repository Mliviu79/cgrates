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
