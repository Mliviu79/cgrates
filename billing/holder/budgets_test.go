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
		start, end, err := budgetWindow(c.period, zone, &anchor, c.t)
		if err != nil || !start.Equal(c.start) || !end.Equal(c.end) {
			t.Errorf("%s at %s: %s..%s (%v), want %s..%s", c.period, c.t, start, end, err, c.start, c.end)
		}
	}
	if start, end, err := budgetWindow(contract.PeriodOverall, zone, &anchor, at(2026, 3, 10, 0, 0)); err != nil ||
		!start.IsZero() || !end.IsZero() {
		t.Errorf("overall: %s..%s (%v)", start, end, err)
	}
	// without a subscription days start at midnight UTC and cycles are calendar months
	start, end, _ := budgetWindow(contract.PeriodCycle, "", nil, time.Date(2026, 3, 10, 5, 0, 0, 0, time.UTC))
	if !start.Equal(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)) || !end.Equal(time.Date(2026, 4, 1, 0, 0, 0, 0,
		time.UTC)) {
		t.Errorf("cycle without a subscription: %s..%s", start, end)
	}
}

func (f *creditFixture) budgets(tenant, acc string, balance float64, budgets ...contract.Budget) {
	f.t.Helper()
	f.eng.balances[tenant+"/"+acc] = balance
	if err := f.credit.OnAccount(f.t.Context(), &contract.Account{V: 1, Tenant: tenant, Account: acc,
		Currency: "EUR", Status: contract.AccountActive, Budgets: budgets}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *creditFixture) answerIn(callID, campaign, rate string) {
	f.t.Helper()
	if err := f.credit.OnAnswered(f.t.Context(), &contract.CallAnswered{V: 1, CallID: callID, Tenant: "platform",
		Account: "a", OrgID: "o", CampaignID: campaign, CardVersion: "c", Rate: contract.Decimal(rate),
		AnsweredAt: f.start}); err != nil {
		f.t.Fatal(err)
	}
}

func TestAnOrgBudgetStopsTheAccountWithCreditLeft(t *testing.T) {
	f := newCreditFixture(t)
	f.budgets("platform", "a", 100, contract.Budget{Scope: contract.ScopeOrg, Amount: "1",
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

func TestACampaignBudgetStopsOnlyItsCampaign(t *testing.T) {
	f := newCreditFixture(t)
	f.budgets("platform", "a", 100, contract.Budget{Scope: contract.ScopeCampaign, ID: "x", Amount: "0.5",
		Period: contract.PeriodDay})
	f.answerIn("in-x", "x", "0.01")
	f.answerIn("in-y", "y", "0.01")
	if e := f.out.last["platform.a"]; e.CreditState != StateHealthy || e.Campaigns["x"] != StateLow {
		t.Fatalf("entitlement %+v, want healthy with campaign x low (0.5 < 2 x 0.6)", e)
	}
	f.at(51)
	e := f.out.last["platform.a"]
	if e.CreditState != StateHealthy || e.Campaigns["x"] != StateExhausted {
		t.Fatalf("entitlement %+v, want healthy with campaign x exhausted", e)
	}
	for _, c := range f.out.commands {
		if c.callID == "in-y" {
			t.Fatalf("the other campaign's call got %s", c.cmd)
		}
	}
	if last := f.out.commands[len(f.out.commands)-1]; last != (command{"in-x", CmdStop}) {
		t.Fatalf("commands %v, want in-x stopped", f.out.commands)
	}
	var campaignNotice bool
	for _, n := range f.out.notices {
		campaignNotice = campaignNotice || (n.CampaignID == "x" && n.State == StateExhausted)
	}
	if !campaignNotice {
		t.Fatalf("notices %+v, want campaign x exhausted", f.out.notices)
	}
}

func TestChargesCountOnceAgainstBudgetsAndWarn(t *testing.T) {
	f := newCreditFixture(t)
	f.budgets("platform", "a", 100,
		contract.Budget{Scope: contract.ScopeOrg, Amount: "10", Period: contract.PeriodCycle, WarnAt: []int{50, 90}},
		contract.Budget{Scope: contract.ScopeCampaign, ID: "x", Amount: "4", Period: contract.PeriodOverall,
			WarnAt: []int{50}})
	charge := func(key, campaign, cost string) {
		t.Helper()
		if err := f.credit.OnCharge(t.Context(), contract.Charge{V: 1, Key: key, Layer: contract.LayerOwn,
			Tenant: "platform", Account: "a", CampaignID: campaign, OccurredAt: time.Now(), Billed: true,
			Cost: contract.Decimal(cost)}); err != nil {
			t.Fatal(err)
		}
	}
	charge("k1", "x", "3")
	charge("k1", "x", "3") // applied again after a crash
	charge("k2", "", "3")
	warnings := map[string]int{}
	for _, n := range f.out.notices {
		if n.Kind == contract.NoticeBudgetWarning {
			warnings[n.Scope+"/"+n.CampaignID+"/"+n.Period+"/"+string(rune('0'+n.Percent/10))]++
		}
	}
	if len(warnings) != 2 || warnings["campaign/x/overall/5"] != 1 || warnings["org//cycle/5"] != 1 {
		t.Fatalf("warnings %v, want campaign x at 50%% and the org at 50%%, once each", warnings)
	}
	// 6 of 10 spent: a call at 0.01/s has 4 left of the org budget, 1 of campaign x's
	reply, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "g", Tenant: "platform",
		Account: "a", OrgID: "o", CampaignID: "x", CardVersion: "c", Rate: "0.01", WantSeconds: 300}, time.Now())
	if err != nil || reply.GrantedSeconds != 100 || !reply.Final {
		t.Fatalf("grant %+v (%v), want the 100 s campaign x's budget leaves", reply, err)
	}
	charge("k3", "x", "1")
	reply, err = f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "g2", Tenant: "platform",
		Account: "a", OrgID: "o", CampaignID: "x", CardVersion: "c", Rate: "0.01", WantSeconds: 60}, time.Now())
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
