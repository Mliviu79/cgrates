// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

var testCreditConfig = CreditConfig{GrantWindow: time.Minute, Recovery: 1.5, SettleGrace: 2 * time.Minute, WarnAt: 0.9}

type fakeCreditStore struct {
	calls    map[string]Call
	settings map[contract.AccountRef]Settings
}

func newFakeCreditStore() *fakeCreditStore {
	return &fakeCreditStore{calls: map[string]Call{}, settings: map[contract.AccountRef]Settings{}}
}

func (s *fakeCreditStore) Calls(context.Context) ([]Call, error) {
	var out []Call
	for _, c := range s.calls {
		out = append(out, c)
	}
	return out, nil
}

func (s *fakeCreditStore) PutCall(_ context.Context, c Call) error {
	s.calls[c.CallID] = c
	return nil
}

func (s *fakeCreditStore) DeleteCall(_ context.Context, id string) error {
	delete(s.calls, id)
	return nil
}

func (s *fakeCreditStore) Settings(_ context.Context, a contract.AccountRef) (*Settings, error) {
	if v, ok := s.settings[a]; ok {
		return &v, nil
	}
	return nil, nil
}

func (s *fakeCreditStore) PutSettings(_ context.Context, a contract.AccountRef, v Settings) error {
	s.settings[a] = v
	return nil
}

type command struct{ callID, cmd string }

type fakePublisher struct {
	entitled map[string]string // credit state by tenant.account
	last     map[string]Entitlement
	notices  []Notice
	commands []command
	charges  []contract.Charge
}

func (p *fakePublisher) Charged(_ context.Context, c contract.Charge) error {
	p.charges = append(p.charges, c)
	return nil
}

func (p *fakePublisher) Entitle(_ context.Context, e Entitlement) error {
	if p.last == nil {
		p.last = map[string]Entitlement{}
	}
	p.last[e.Tenant+"."+e.Account] = e
	if p.entitled == nil {
		p.entitled = map[string]string{}
	}
	p.entitled[e.Tenant+"."+e.Account] = e.CreditState
	return nil
}

func (p *fakePublisher) Notify(_ context.Context, n Notice) error {
	p.notices = append(p.notices, n)
	return nil
}

func (p *fakePublisher) Command(_ context.Context, callID, cmd, _ string) error {
	p.commands = append(p.commands, command{callID, cmd})
	return nil
}

type creditFixture struct {
	t          *testing.T
	eng        *fakeEngine
	parents    fakeParents
	allowances *fakeAllowances
	out        *fakePublisher
	credit     *Credit
	start      time.Time
}

func newCreditFixture(t *testing.T) *creditFixture {
	f := &creditFixture{t: t, eng: &fakeEngine{balances: map[string]float64{}}, parents: newFakeParents(),
		allowances: newFakeAllowances(), out: &fakePublisher{}, start: time.Now()}
	f.credit = &Credit{Config: testCreditConfig, Engine: f.eng, Parents: f.parents, Allowances: f.allowances,
		Store: newFakeCreditStore(), Out: f.out}
	if err := f.credit.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *creditFixture) account(tenant, acc, limit string, balance float64, parent *contract.AccountRef) {
	f.t.Helper()
	f.eng.balances[tenant+"/"+acc] = balance
	if parent != nil {
		f.parents[contract.AccountRef{Tenant: tenant, Account: acc}] = *parent
	}
	if err := f.credit.OnAccount(f.t.Context(), &contract.Account{V: 1, Tenant: tenant, Account: acc,
		Currency: "EUR", Status: contract.AccountActive, CreditLimit: contract.Decimal(limit), Parent: parent}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *creditFixture) answer(callID, tenant, acc, rate string) {
	f.t.Helper()
	if err := f.credit.OnAnswered(f.t.Context(), &contract.CallAnswered{V: 1, CallID: callID, Tenant: tenant,
		Account: acc, OrgID: "o", CardVersion: "c", Rate: contract.Decimal(rate), AnsweredAt: f.start}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *creditFixture) at(seconds float64) {
	f.t.Helper()
	if err := f.credit.Tick(f.t.Context(), f.start.Add(time.Duration(seconds*float64(time.Second)))); err != nil {
		f.t.Fatal(err)
	}
}

func (f *creditFixture) state(key string) string { return f.out.entitled[key] }

func TestRunningCallDrainsAnAccountToLowThenExhausted(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", "0", 10, nil)
	f.answer("c1", "platform", "a", "0.01") // 10 left at 0.01/s; low below 2 x 0.01 x 60 = 1.2
	if got := f.state("platform.a"); got != StateHealthy {
		t.Fatalf("state %s, want healthy", got)
	}
	f.at(870) // 1.30 left
	if got := f.state("platform.a"); got != StateHealthy {
		t.Fatalf("at 870 s: %s, want healthy", got)
	}
	f.at(890) // 1.10 left
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("at 890 s: %s, want low", got)
	}
	f.at(1001) // spent
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("at 1001 s: %s, want exhausted", got)
	}
	want := []command{{"c1", CmdGrantRequired}, {"c1", CmdStop}}
	if len(f.out.commands) != 2 || f.out.commands[0] != want[0] || f.out.commands[1] != want[1] {
		t.Fatalf("commands %v, want %v", f.out.commands, want)
	}
}

func TestLowAccountNeedsMoreThanTheThresholdToRecover(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", "0", 1, nil) // threshold for a new call: 1 x 0.01 x 60 = 0.6
	f.answer("c1", "platform", "a", "0.01") // with one running: 1.2
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("state %s, want low", got)
	}
	f.eng.balances["platform/a"] = 1.5 // above 1.2, below 1.5 x 1.2
	if err := f.credit.OnMoney(t.Context(), contract.AccountRef{Tenant: "platform", Account: "a"}); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("after 1.5: %s, want still low", got)
	}
	f.eng.balances["platform/a"] = 2
	if err := f.credit.OnMoney(t.Context(), contract.AccountRef{Tenant: "platform", Account: "a"}); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateHealthy {
		t.Fatalf("after 2: %s, want healthy", got)
	}
}

func TestParentOutOfCreditStopsItsChildren(t *testing.T) {
	f := newCreditFixture(t)
	reseller := &contract.AccountRef{Tenant: "platform", Account: "r"}
	f.account("platform", "r", "5", 0, nil) // postpaid, limit 5
	f.account("r-x", "cust", "0", 100, reseller)
	f.answer("c1", "r-x", "cust", "0.01")
	f.answer("c2", "platform", "r", "0.01") // the reseller's own spend, standing in for its customers' wholesale charges
	if got := f.state("r-x.cust"); got != StateHealthy {
		t.Fatalf("child %s, want healthy", got)
	}
	f.at(501) // the reseller's limit is spent
	if got := f.state("platform.r"); got != StateExhausted {
		t.Fatalf("reseller %s, want exhausted", got)
	}
	if got := f.state("r-x.cust"); got != StateExhausted {
		t.Fatalf("child %s, want exhausted with its parent", got)
	}
	stopped := map[string]bool{}
	for _, c := range f.out.commands {
		if c.cmd == CmdStop {
			stopped[c.callID] = true
		}
	}
	if !stopped["c1"] || !stopped["c2"] {
		t.Fatalf("commands %v, want both calls stopped", f.out.commands)
	}
}

func TestSuspendedAccountIsExhausted(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Currency: "EUR", Status: contract.AccountSuspended, CreditLimit: "0"}); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("state %s, want exhausted", got)
	}
}

func TestPostpaidAccountIsWarnedOnceNearItsLimit(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", "100", 0, nil)
	f.answer("c1", "platform", "a", "0.1")
	f.at(800) // 80 used
	f.at(910) // 91 used: warned
	f.at(920) // still over: not again
	warnings := 0
	for _, n := range f.out.notices {
		if n.Kind == "limit_warning" {
			warnings++
		}
	}
	if warnings != 1 {
		t.Fatalf("%d warnings, want 1", warnings)
	}
}

func TestChildCallsDrainTheParentAtTheWholesaleRate(t *testing.T) {
	f := newCreditFixture(t)
	reseller := &contract.AccountRef{Tenant: "platform", Account: "r"}
	f.account("platform", "r", "5", 0, nil)
	f.account("r-x", "cust", "0", 100, reseller)
	if err := f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: "c1", Tenant: "r-x",
		Account: "cust", OrgID: "o", CardVersion: "c", Rate: "0.02", WholesaleRate: "0.01",
		AnsweredAt: f.start}); err != nil {
		t.Fatal(err)
	}
	f.at(499)
	if got := f.state("platform.r"); got == StateExhausted {
		t.Fatal("reseller exhausted before its limit")
	}
	f.at(501) // 5.01 of wholesale cost on a limit of 5
	if got := f.state("platform.r"); got != StateExhausted {
		t.Fatalf("reseller %s, want exhausted", got)
	}
	if got := f.state("r-x.cust"); got != StateExhausted {
		t.Fatalf("customer %s, want exhausted with its reseller", got)
	}
}

func grantRequest(seq, want int) *contract.GrantRequest {
	return &contract.GrantRequest{V: 1, CallID: "g1", Seq: seq, Tenant: "platform", Account: "a", OrgID: "o",
		CardVersion: "c", Rate: "0.01", WantSeconds: want}
}

func TestGrantHoldsCallTimeAndARepeatGetsTheSameGrant(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", "0", 1, nil) // 100 s at 0.01/s
	first, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil || first.GrantedSeconds != 60 || first.Final {
		t.Fatalf("first grant %+v (%v), want 60 s, not final", first, err)
	}
	again, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start.Add(time.Second))
	if err != nil || again != first {
		t.Fatalf("repeated grant %+v (%v), want %+v", again, err, first)
	}
	second, err := f.credit.Grant(t.Context(), grantRequest(1, 60), f.start)
	if err != nil || second.GrantedSeconds != 40 || !second.Final {
		t.Fatalf("second grant %+v (%v), want the 40 s left, final", second, err)
	}
	if !second.ValidUntil.Equal(f.start.Add(100 * time.Second)) {
		t.Fatalf("second grant valid until %s, want 100 s after the first started", second.ValidUntil)
	}
	third, err := f.credit.Grant(t.Context(), grantRequest(2, 60), f.start)
	if err != nil || third.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("third grant %+v (%v), want refused", third, err)
	}
}

func TestFinalReportReleasesTheRestOfAGrant(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", "0", 1, nil)
	if _, err := f.credit.Grant(t.Context(), grantRequest(0, 100), f.start); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.Report(t.Context(), &contract.GrantReport{V: 1, GrantID: "g1/0", CallID: "g1",
		UsedSeconds: 0, Final: true}, f.start); err != nil {
		t.Fatal(err)
	}
	other := grantRequest(0, 50)
	other.CallID = "g2"
	reply, err := f.credit.Grant(t.Context(), other, f.start)
	if err != nil || reply.GrantedSeconds != 50 {
		t.Fatalf("grant after release %+v (%v), want 50 s", reply, err)
	}
}

func TestSuspendedAccountGetsNoGrant(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Currency: "EUR", Status: contract.AccountSuspended, CreditLimit: "0"}); err != nil {
		t.Fatal(err)
	}
	reply, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil || reply.Refused != contract.RefusedSuspended {
		t.Fatalf("grant %+v (%v), want refused as suspended", reply, err)
	}
}

func TestEntitlementCarriesBillingMethodsAndConcurrency(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	lines := 12
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Currency: "EUR", Status: contract.AccountActive, CreditLimit: "0", Concurrency: &lines,
		BillingMethods: map[string]string{"llm": contract.MethodUsage}}); err != nil {
		t.Fatal(err)
	}
	e := f.out.last["platform.a"]
	if e.Concurrency == nil || *e.Concurrency != 12 || e.BillingMethods["llm"] != contract.MethodUsage {
		t.Fatalf("entitlement %+v", e)
	}
}

func (f *creditFixture) include(tenant, acc, seconds string) {
	f.t.Helper()
	if err := f.allowances.Add(f.t.Context(), contract.Allowance{V: 1, AllowanceID: tenant + acc + seconds,
		Tenant: tenant, Account: acc, Seconds: contract.Decimal(seconds), Roles: []string{"base"},
		StartsAt: f.start.Add(-time.Hour), ExpiresAt: f.start.Add(30 * 24 * time.Hour)}); err != nil {
		f.t.Fatal(err)
	}
	if err := f.credit.OnMoney(f.t.Context(), contract.AccountRef{Tenant: tenant, Account: acc}); err != nil {
		f.t.Fatal(err)
	}
}

// Included seconds pay the included part of a call while they last, so they slow the drain.
func TestIncludedSecondsSlowTheDrain(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", "0", 1, nil)
	f.include("platform", "a", "1000")
	if err := f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: "c1", Tenant: "platform",
		Account: "a", OrgID: "o", CardVersion: "c", Rate: "0.002", IncludedRate: "0.001",
		AnsweredAt: f.start}); err != nil {
		t.Fatal(err)
	}
	f.at(800) // 0.8 spent at 0.001/s net; at the full rate it would be 0.6 past zero
	if got := f.state("platform.a"); got == StateExhausted {
		t.Fatalf("at 800 s: %s, want money left", got)
	}
	f.at(1001) // 1.0 spent net
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("at 1001 s: %s, want exhausted", got)
	}
}

// An account with no money but included seconds is low, not exhausted: a call whose whole rate the seconds pay is
// granted; a call that would also need money is refused.
func TestIncludedSecondsWithoutMoneyGrantOnlyWhatTheyPay(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", "0", 0, nil)
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("no money, no seconds: %s, want exhausted", got)
	}
	f.include("platform", "a", "600")
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("seconds left: %s, want low", got)
	}
	grant := func(callID, rate, included string) contract.GrantReply {
		t.Helper()
		reply, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: callID, Tenant: "platform",
			Account: "a", OrgID: "o", CardVersion: "c", Rate: contract.Decimal(rate),
			IncludedRate: contract.Decimal(included), WantSeconds: 60}, f.start)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	if r := grant("byok", "0.001", "0.001"); r.Refused != "" || r.GrantedSeconds != 60 {
		t.Fatalf("own key call: %+v, want 60 s granted", r)
	}
	if r := grant("model", "0.003", "0.001"); r.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("call needing money: %+v, want refused", r)
	}
}

func TestGrantable(t *testing.T) {
	for _, tc := range []struct {
		avail, rate, included, pool float64
		want                        int
	}{
		{avail: 1, rate: 0.01, want: 100},
		{avail: 0, rate: 0.001, included: 0.001, pool: 600, want: 600},
		{avail: 0.6, rate: 0.002, included: 0.001, pool: 1000, want: 600},
		{avail: 1.2, rate: 0.002, included: 0.001, pool: 1000, want: 1100}, // 1000 at 0.001, then 100 at 0.002
		{avail: 0, rate: 0.003, included: 0.001, pool: 600, want: 0},
	} {
		if got := grantable(tc.avail, tc.rate, tc.included, tc.pool); got != tc.want {
			t.Errorf("grantable(%v) = %d, want %d", tc, got, tc.want)
		}
	}
}
