// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

func TestBudgetWindowsFollowTheAnchorInItsTimeZone(t *testing.T) {
	anchor := time.Date(2026, 1, 31, 9, 30, 0, 0, time.UTC) // 11:30 in Bucharest, a Saturday
	zone := "Europe/Bucharest"
	loc, _ := time.LoadLocation(zone)
	at := func(y int, m time.Month, d, h, min int) time.Time { return time.Date(y, m, d, h, min, 0, 0, loc) }
	cases := []struct {
		period     string
		t          time.Time
		start, end time.Time
	}{
		{contract.PeriodDay, at(2026, 3, 10, 12, 0), at(2026, 3, 10, 11, 30), at(2026, 3, 11, 11, 30)},
		{contract.PeriodDay, at(2026, 3, 10, 11, 0), at(2026, 3, 9, 11, 30), at(2026, 3, 10, 11, 30)},
		// across the spring clock change the day still starts at 11:30 local
		{contract.PeriodDay, at(2026, 3, 29, 12, 0), at(2026, 3, 29, 11, 30), at(2026, 3, 30, 11, 30)},
		{contract.PeriodWeek, at(2026, 3, 10, 12, 0), at(2026, 3, 7, 11, 30), at(2026, 3, 14, 11, 30)},
		{contract.PeriodWeek, at(2026, 3, 14, 11, 0), at(2026, 3, 7, 11, 30), at(2026, 3, 14, 11, 30)},
		// the 31st clamps to February's last day
		{contract.PeriodCycle, at(2026, 3, 10, 12, 0), at(2026, 2, 28, 11, 30), at(2026, 3, 31, 11, 30)},
		{contract.PeriodCycle, at(2026, 2, 28, 11, 0), at(2026, 1, 31, 11, 30), at(2026, 2, 28, 11, 30)},
	}
	for _, c := range cases {
		start, end, err := budgetWindow(c.period, zone, &anchor, nil, c.t)
		if err != nil || !start.Equal(c.start) || !end.Equal(c.end) {
			t.Errorf("%s at %s: %s..%s (%v), want %s..%s", c.period, c.t, start, end, err, c.start, c.end)
		}
	}
	if start, end, err := budgetWindow(contract.PeriodOverall, zone, &anchor, nil, at(2026, 3, 10, 0, 0)); err != nil ||
		!start.IsZero() || !end.IsZero() {
		t.Errorf("overall: %s..%s (%v)", start, end, err)
	}
	// without a subscription days start at midnight UTC and cycles are calendar months
	start, end, _ := budgetWindow(contract.PeriodCycle, "", nil, nil, time.Date(2026, 3, 10, 5, 0, 0, 0, time.UTC))
	if !start.Equal(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)) || !end.Equal(time.Date(2026, 4, 1, 0, 0, 0, 0,
		time.UTC)) {
		t.Errorf("cycle without a subscription: %s..%s", start, end)
	}
}

func (f *creditFixture) budgets(tenant, acc string, balance float64, budgets ...contract.Budget) {
	f.t.Helper()
	f.eng.balances[tenant+"/"+acc] = balance
	if err := f.credit.OnAccount(f.t.Context(), &contract.Account{V: 1, Tenant: tenant, Account: acc,
		Status: contract.AccountActive, Budgets: budgets}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *creditFixture) answerIn(callID string, rate string, resources ...contract.Resource) {
	f.t.Helper()
	if err := f.credit.OnAnswered(f.t.Context(), &contract.CallAnswered{V: 1, CallID: callID, Tenant: "platform",
		Account: "a", Resources: resources, CardVersion: "c", Rate: contract.Decimal(rate),
		AnsweredAt: f.start}); err != nil {
		f.t.Fatal(err)
	}
}

func TestAnOrgBudgetStopsTheAccountWithCreditLeft(t *testing.T) {
	f := newCreditFixture(t)
	f.budgets("platform", "a", 100, contract.Budget{Scope: contract.ScopeAccount, Amount: "1",
		Period: contract.PeriodOverall})
	f.answer("c1", "platform", "a", "0.01")
	f.at(50)
	if got := f.state("platform.a"); got != StateLow { // 0.5 left of the budget, under 2 x 0.6
		t.Fatalf("at 50 s: %s, want low", got)
	}
	f.at(101)
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("at 101 s: %s, want exhausted by the budget", got)
	}
	if n := len(f.out.commands); n != 2 || f.out.commands[1] != (command{"c1", CmdStop}) {
		t.Fatalf("commands %v", f.out.commands)
	}
}

var (
	campX  = contract.Resource{Kind: "campaign", ID: "x"}
	campY  = contract.Resource{Kind: "campaign", ID: "y"}
	agentA = contract.Resource{Kind: "assistant", ID: "x"}
)

func stateOf(e contract.Entitlement, r contract.Resource) string {
	for _, s := range e.Resources {
		if s.Resource == r {
			return s.State
		}
	}
	return ""
}

// A resource's budget stops only the calls belonging to that resource; a call belonging to several resources is held
// to the worst of them, and a resource of another kind with the same id is another resource.
func TestAResourceBudgetStopsOnlyItsCalls(t *testing.T) {
	f := newCreditFixture(t)
	f.budgets("platform", "a", 100, contract.Budget{Scope: contract.ScopeResource, Kind: "campaign", ID: "x",
		Amount: "0.5", Period: contract.PeriodDay})
	f.answerIn("in-x", "0.01", campX)
	f.answerIn("in-y", "0.01", campY)
	f.answerIn("in-a", "0.01", agentA)
	f.answerIn("in-ya", "0.01", agentA, campX)
	// 0.5 < 3 x 0.6: low
	if e := f.out.last["platform.a"]; e.CreditState != StateHealthy || stateOf(e, campX) != StateLow ||
		len(e.Resources) != 1 {
		t.Fatalf("entitlement %+v, want healthy with campaign x low", e)
	}
	f.at(26)
	e := f.out.last["platform.a"]
	if e.CreditState != StateHealthy || stateOf(e, campX) != StateExhausted {
		t.Fatalf("entitlement %+v, want healthy with campaign x exhausted", e)
	}
	stopped := map[string]bool{}
	for _, c := range f.out.commands {
		if c.cmd == CmdStop {
			stopped[c.callID] = true
		}
	}
	if !stopped["in-x"] || !stopped["in-ya"] || stopped["in-y"] || stopped["in-a"] {
		t.Fatalf("commands %v, want in-x and in-ya stopped only", f.out.commands)
	}
	var notice bool
	for _, n := range f.out.notices {
		notice = notice || (n.Resource != nil && *n.Resource == campX && n.State == StateExhausted)
	}
	if !notice {
		t.Fatalf("notices %+v, want campaign x exhausted", f.out.notices)
	}
}

func TestChargesCountOnceAgainstBudgetsAndWarn(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Config.GrantWindow = 3 * time.Minute // a grant may cover all the call time the credits leave
	f.budgets("platform", "a", 100,
		contract.Budget{Scope: contract.ScopeAccount, Amount: "10", Period: contract.PeriodCycle, WarnAt: []int{50, 90}},
		contract.Budget{Scope: contract.ScopeResource, Kind: "campaign", ID: "x", Amount: "4",
			Period: contract.PeriodOverall, WarnAt: []int{50}})
	charge := func(key, cost string, resources ...contract.Resource) {
		t.Helper()
		if err := f.credit.OnCharge(t.Context(), contract.Charge{V: 1, Key: key, Layer: contract.LayerOwn,
			Tenant: "platform", Account: "a", Resources: resources, Billed: true,
			// a late line: spend counts in the budget period it is deducted in, not the one it happened in
			OccurredAt: time.Now().Add(-90 * 24 * time.Hour), AppliedAt: time.Now(),
			Cost: contract.Decimal(cost)}); err != nil {
			t.Fatal(err)
		}
	}
	charge("k1", "3", campX)
	charge("k1", "3", campX) // applied again after a crash
	charge("k2", "3", agentA)
	warnings := map[string]int{}
	for _, n := range f.out.notices {
		if n.Kind == contract.NoticeBudgetWarning {
			about := ""
			if n.Resource != nil {
				about = n.Resource.Key()
			}
			warnings[n.Scope+"/"+about+"/"+n.Period+"/"+string(rune('0'+n.Percent/10))]++
		}
	}
	if len(warnings) != 2 || warnings["resource/campaign/x/overall/5"] != 1 || warnings["account//cycle/5"] != 1 {
		t.Fatalf("warnings %v, want campaign x at 50%% and the account at 50%%, once each", warnings)
	}
	// 6 of 10 spent: a call at 0.01/s has 4 left of the account budget, 1 of campaign x's
	reply, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "g", Tenant: "platform",
		Account: "a", Resources: []contract.Resource{agentA, campX}, CardVersion: "c", Rate: "0.01",
		WantSeconds: 300}, time.Now())
	if err != nil || reply.GrantedSeconds != 100 || !reply.Final {
		t.Fatalf("grant %+v (%v), want the 100 s campaign x's budget leaves", reply, err)
	}
	charge("k3", "1", campX)
	reply, err = f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "g2", Tenant: "platform",
		Account: "a", Resources: []contract.Resource{campX}, CardVersion: "c", Rate: "0.01",
		WantSeconds: 60}, time.Now())
	if err != nil || reply.Refused != contract.RefusedBudget {
		t.Fatalf("grant %+v (%v), want refused: budget", reply, err)
	}
}

func TestCreditExpiringWithinAWindowDoesNotKeepAnAccountHealthy(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.soon = map[string]float64{"platform/a": 50}
	f.account("platform", "a", 1, nil) // 51 in all, 50 of it gone in 30 s
	f.answer("c1", "platform", "a", "0.01")
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("state %s, want low: 1 lasting < 2 x 0.6", got)
	}
}

func TestAnAccountWithNoCallIsLowAtTheIdleRate(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Config.IdleRate = 0.01
	f.account("platform", "a", 0.5, nil) // under 1 x 0.01 x 60
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("state %s, want low", got)
	}
}

// A cycle budget follows the account's billing cycle: every Count units from the anchor, or on the calendar from the
// first boundary after it, the part before that boundary a cycle of its own.
func TestCycleBudgetsFollowTheAccountsCycle(t *testing.T) {
	loc, err := time.LoadLocation("Europe/Bucharest")
	if err != nil {
		t.Fatal(err)
	}
	anchor := time.Date(2026, 2, 10, 15, 30, 0, 0, loc)
	at := func(mo time.Month, d, h, mi int) time.Time { return time.Date(2026, mo, d, h, mi, 0, 0, loc) }
	for _, c := range []struct {
		cycle      contract.Cycle
		t          time.Time
		start, end time.Time
	}{
		{contract.Cycle{Unit: contract.UnitHour, Count: 6, BillingTime: contract.BillingAnniversary},
			at(2, 11, 4, 0), at(2, 11, 3, 30), at(2, 11, 9, 30)},
		{contract.Cycle{Unit: contract.UnitWeek, Count: 2, BillingTime: contract.BillingCalendar},
			at(2, 12, 0, 0), anchor, at(2, 16, 0, 0)},
		{contract.Cycle{Unit: contract.UnitWeek, Count: 2, BillingTime: contract.BillingCalendar},
			at(3, 2, 0, 0), at(3, 2, 0, 0), at(3, 16, 0, 0)},
		{contract.Cycle{Unit: contract.UnitQuarter, Count: 1, BillingTime: contract.BillingCalendar},
			at(5, 20, 0, 0), at(4, 1, 0, 0), at(7, 1, 0, 0)},
		{contract.Cycle{Unit: contract.UnitMonth, Count: 1, BillingTime: contract.BillingAnniversary},
			at(1, 20, 0, 0), at(1, 10, 15, 30), anchor},
	} {
		start, end, err := budgetWindow(contract.PeriodCycle, "Europe/Bucharest", &anchor, &c.cycle, c.t)
		if err != nil || !start.Equal(c.start) || !end.Equal(c.end) {
			t.Errorf("%+v at %s: %s .. %s %v, want %s .. %s", c.cycle, c.t, start, end, err, c.start, c.end)
		}
	}
}

func TestALateChargeCountsInTheBudgetPeriodItIsDeductedIn(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Config.GrantWindow = 3 * time.Minute // a grant may cover all the call time the credits leave
	f.budgets("platform", "a", 100,
		contract.Budget{Scope: contract.ScopeAccount, Amount: "10", Period: contract.PeriodDay})
	if err := f.credit.OnCharge(t.Context(), contract.Charge{V: 1, Key: "late", Layer: contract.LayerOwn,
		Tenant: "platform", Account: "a", Billed: true, Cost: "9",
		OccurredAt: time.Now().Add(-48 * time.Hour), AppliedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	// 9 of today's 10 spent: a call at 0.01/s gets the 100 s the 1 left pays for
	reply, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "g", Tenant: "platform",
		Account: "a", CardVersion: "c", Rate: "0.01", WantSeconds: 300}, time.Now())
	if err != nil || reply.GrantedSeconds != 100 {
		t.Fatalf("grant %+v (%v), want 100 s: the late charge counts today", reply, err)
	}
}

// A charge counted in a budget is remembered as counted for the replay window, not a fixed week: a replay later than a
// week (a stream kept 30 days) must not count it twice and stop an account with budget left.
func TestACountedChargeIsRememberedForTheReplayWindow(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Remember = ReplayWindow(30*24*time.Hour, 0, DefaultRetentionMargin)
	f.budgets("platform", "a", 100,
		contract.Budget{Scope: contract.ScopeAccount, Amount: "10", Period: contract.PeriodCycle})
	if err := f.credit.OnCharge(t.Context(), contract.Charge{V: 1, Key: "k1", Layer: contract.LayerOwn,
		Tenant: "platform", Account: "a", Billed: true, OccurredAt: time.Now(), AppliedAt: time.Now(),
		Cost: "3"}); err != nil {
		t.Fatal(err)
	}
	store := f.credit.Store.(*fakeCreditStore)
	if len(store.seenFor) == 0 {
		t.Fatal("the charge was not counted")
	}
	for _, seen := range store.seenFor {
		if seen != 44*24*time.Hour {
			t.Fatalf("a counted charge remembered for %s, want the replay window 1056h", seen)
		}
	}
}

// A billed charge told again (its message retried or replayed) counts once in what its call took: the call's
// statistics, which size later grants, are what its charges took, not twice that.
func TestAChargeToldAgainCountsOnceInItsCall(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 100, nil)
	f.answer("c1", "platform", "a", "0.01")
	for range 2 {
		if err := f.credit.OnCharge(t.Context(), contract.Charge{V: 1, Key: "c1/tokens", Layer: contract.LayerOwn,
			Tenant: "platform", Account: "a", CallID: "c1", Billed: true, OccurredAt: f.start,
			AppliedAt: f.start, Cost: "3"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "c1",
		EndedAt: f.start.Add(100 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.OnSettled(t.Context(), "c1", nil); err != nil {
		t.Fatal(err)
	}
	f.at(100 + testCreditConfig.SettleGrace.Seconds() + 1)
	store := f.credit.Store.(*fakeCreditStore)
	if got := store.callTime[contract.AccountRef{Tenant: "platform", Account: "a"}]; got.Credits != 3 {
		t.Fatalf("call statistics %+v, want the charge's 3 credits once", got)
	}
}
