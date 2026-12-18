// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

var testCreditConfig = CreditConfig{GrantWindow: time.Minute, Recovery: 1.5, SettleGrace: 2 * time.Minute,
	SetupWindow: 2 * time.Minute}

type fakeCreditStore struct {
	calls    map[string]Call
	settings map[contract.AccountRef]Settings
	spent    map[string]float64
	seen     map[string]bool
	over     map[string]float64
	reserved map[contract.AccountRef]map[string]Reservation
	// reads counts the Spent reads
	reads int
	// seenFor is how long each counted charge is remembered, as asked
	seenFor []time.Duration
	// callTime is how many answered calls of each account ended and their call time in all
	callTime map[contract.AccountRef]CallStats
	// decided are the decisions of calls let go, by tenant:account:call/seq
	decided map[string]Decision
	// failDeletes is how many call deletes fail next
	failDeletes int
	failPuts    int // combined writes (PutCalls) still to fail
	// lostReservationReplies is how many reservation writes still to make but answer failed (the reply was lost)
	lostReservationReplies int
	// failReservationDrops is how many reservation drops still to fail
	failReservationDrops int
	// unreadable are calls whose records cannot be read: Calls names them
	unreadable []string
	// conflicts are the calls whose combined writes are left out, their decisions differing from the ones kept
	conflicts    map[string]bool
	failCallTime int // fail the next n AddCallTime
	// authorizations are the sessions' authorizations, by tenant:account:session/seq
	authorizations map[string]Authorization
}

func newFakeCreditStore() *fakeCreditStore {
	return &fakeCreditStore{calls: map[string]Call{}, settings: map[contract.AccountRef]Settings{},
		spent: map[string]float64{}, seen: map[string]bool{}, over: map[string]float64{},
		reserved: map[contract.AccountRef]map[string]Reservation{}, callTime: map[contract.AccountRef]CallStats{}}
}

func (s *fakeCreditStore) CallTime(_ context.Context, a contract.AccountRef) (CallStats, error) {
	return s.callTime[a], nil
}

func (s *fakeCreditStore) AddCallTime(_ context.Context, a contract.AccountRef, callID string, seconds,
	credits float64, _ time.Duration) (bool, error) {
	if s.failCallTime > 0 {
		s.failCallTime--
		return false, errors.New("redis unreachable")
	}
	if s.seen["calltime:"+callID] {
		return false, nil
	}
	s.seen["calltime:"+callID] = true
	t := s.callTime[a]
	s.callTime[a] = CallStats{Calls: t.Calls + 1, Seconds: t.Seconds + seconds, Credits: t.Credits + credits}
	return true, nil
}

func (s *fakeCreditStore) Spent(_ context.Context, key string) (float64, error) {
	s.reads++
	return s.spent[key], nil
}

func (s *fakeCreditStore) AddSpent(_ context.Context, key, chargeKey string, amount float64, _,
	seen time.Duration) (float64, bool, error) {
	s.seenFor = append(s.seenFor, seen)
	if s.seen[key+"|"+chargeKey] {
		return s.spent[key], false, nil
	}
	s.seen[key+"|"+chargeKey] = true
	s.spent[key] += amount
	return s.spent[key], true, nil
}

func (s *fakeCreditStore) Count(_ context.Context, counts []Counter, seen time.Duration) ([]Counted, error) {
	s.seenFor = append(s.seenFor, seen)
	out := make([]Counted, len(counts))
	for i, c := range counts {
		if c.Limit == nil {
			if s.seen[c.Key+"|"+c.By] {
				out[i] = Counted{Total: s.spent[c.Key]}
				continue
			}
			s.seen[c.Key+"|"+c.By] = true
			s.spent[c.Key] += c.Amount
			out[i] = Counted{Total: s.spent[c.Key], Added: true}
			continue
		}
		if over, ok := s.over[c.Key+"|"+c.By]; ok {
			out[i] = Counted{Total: s.spent[c.Key], Over: over}
			continue
		}
		before := s.spent[c.Key]
		s.spent[c.Key] += c.Amount
		over := max(s.spent[c.Key]-*c.Limit, 0) - max(before-*c.Limit, 0)
		s.over[c.Key+"|"+c.By] = over
		out[i] = Counted{Total: s.spent[c.Key], Over: over, Added: true}
	}
	return out, nil
}

func (s *fakeCreditStore) PastLines(_ context.Context, a contract.AccountRef, callID string, lines *int) (bool,
	error) {
	if c, ok := s.calls[callID]; ok && len(c.Lines) != 0 {
		return c.Burst, nil
	}
	if lines == nil {
		return false, nil
	}
	n := 0
	for id, c := range s.calls {
		if c.Account == a && id != callID && c.EndedAt.IsZero() && (!c.AnsweredAt.IsZero() || !c.GrantedFrom.IsZero()) {
			n++
		}
	}
	return n >= *lines, nil
}

func (s *fakeCreditStore) Calls(context.Context) ([]Call, error) {
	var out []Call
	for _, c := range s.calls {
		out = append(out, c)
	}
	if len(s.unreadable) > 0 {
		u := &UnreadableCalls{IDs: s.unreadable}
		for range s.unreadable {
			u.Errs = append(u.Errs, errors.New("unexpected end of JSON input"))
		}
		return out, u
	}
	return out, nil
}

func (s *fakeCreditStore) PutCall(_ context.Context, c Call) error {
	s.calls[c.CallID] = c
	return nil
}

// PutCalls is the write of calls with the authorizations decided with them (callPutter): each entry whole or not at
// all, the entries of a call in conflict left out.
func (s *fakeCreditStore) PutCalls(ctx context.Context, puts []callPut) ([]error, error) {
	if s.failPuts > 0 {
		s.failPuts--
		return nil, errors.New("redis unreachable")
	}
	failed := make([]error, len(puts))
	for i, p := range puts {
		if p.call != nil && s.conflicts[p.call.CallID] {
			failed[i] = errDecisionConflict
			continue
		}
		if p.call != nil {
			s.calls[p.call.CallID] = *p.call
		}
		for _, a := range p.auths {
			if err := s.PutAuthorization(ctx, a.ref, a.session, a.seq, a.z, a.keep); err != nil {
				return nil, err
			}
		}
	}
	return failed, nil
}

func (s *fakeCreditStore) DeleteCall(_ context.Context, c Call, _ time.Duration) error {
	if s.failDeletes > 0 {
		s.failDeletes--
		return errors.New("redis unreachable")
	}
	for seq, d := range c.decisions() {
		if s.decided == nil {
			s.decided = map[string]Decision{}
		}
		s.decided[c.Account.Tenant+":"+c.Account.Account+":"+c.CallID+"/"+strconv.Itoa(seq)] = d
	}
	delete(s.calls, c.CallID)
	return nil
}

func (s *fakeCreditStore) BeginAuthorization(ctx context.Context, a contract.AccountRef, session string, seq int,
	z Authorization, keep time.Duration) (*Authorization, *Decision, error) {
	decided, _ := s.Decided(ctx, a, session, seq)
	if kept, ok := s.authorizations[a.Tenant+":"+a.Account+":"+session+"/"+strconv.Itoa(seq)]; ok {
		return &kept, decided, nil
	}
	return nil, decided, s.PutAuthorization(ctx, a, session, seq, z, keep)
}

func (s *fakeCreditStore) PutAuthorization(_ context.Context, a contract.AccountRef, session string, seq int,
	z Authorization, _ time.Duration) error {
	if s.authorizations == nil {
		s.authorizations = map[string]Authorization{}
	}
	s.authorizations[a.Tenant+":"+a.Account+":"+session+"/"+strconv.Itoa(seq)] = z
	return nil
}

func (s *fakeCreditStore) Decided(_ context.Context, a contract.AccountRef, callID string, seq int) (*Decision,
	error) {
	if d, ok := s.decided[a.Tenant+":"+a.Account+":"+callID+"/"+strconv.Itoa(seq)]; ok {
		return &d, nil
	}
	return nil, nil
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
	last     map[string]contract.Entitlement
	notices  []contract.Notice
	commands []command
	// commandAccounts are the accounts the commands named, in order
	commandAccounts []contract.AccountRef
	reasons         []string // each command's reason
	charges         []contract.Charge
	rated           []contract.RatedRecord
	fills           []contract.Fill
	pushes          int // entitlements written
	failCharged     int // the first publishes of charges that fail
	failStored      int // the first publishes of charges sent but never stored
	failNotices     int // the first notices that fail
}

func (p *fakePublisher) Filled(_ context.Context, f contract.Fill) error {
	p.fills = append(p.fills, f)
	return nil
}

func (p *fakePublisher) Charged(_ context.Context, _ uint64, cs []contract.Charge, rated []contract.RatedRecord) (Stored, error) {
	if p.failCharged > 0 {
		p.failCharged--
		return nil, errors.New("stream unreachable")
	}
	if p.failStored > 0 {
		p.failStored--
		return func(context.Context) error { return errors.New("stream lost the charges") }, nil
	}
	p.charges = append(p.charges, cs...)
	p.rated = append(p.rated, rated...)
	return func(context.Context) error { return nil }, nil
}

func (p *fakePublisher) Entitle(_ context.Context, e contract.Entitlement) error {
	if p.last == nil {
		p.last = map[string]contract.Entitlement{}
	}
	p.last[e.Tenant+"."+e.Account] = e
	if p.entitled == nil {
		p.entitled = map[string]string{}
	}
	p.entitled[e.Tenant+"."+e.Account] = e.CreditState
	p.pushes++
	return nil
}

func (p *fakePublisher) Notify(_ context.Context, n contract.Notice) error {
	if p.failNotices > 0 {
		p.failNotices--
		return errors.New("notice unreachable")
	}
	p.notices = append(p.notices, n)
	return nil
}

func (p *fakePublisher) NotifyAsync(ctx context.Context, n contract.Notice) (Stored, error) {
	return func(context.Context) error { return nil }, p.Notify(ctx, n)
}

func (p *fakePublisher) Command(_ context.Context, account contract.AccountRef, callID, cmd, reason string) error {
	p.commands = append(p.commands, command{callID, cmd})
	p.commandAccounts = append(p.commandAccounts, account)
	p.reasons = append(p.reasons, reason)
	return nil
}

type creditFixture struct {
	t       *testing.T
	eng     *fakeEngine
	parents fakeParents
	out     *fakePublisher
	credit  *Credit
	start   time.Time
}

func newCreditFixture(t *testing.T) *creditFixture {
	f := &creditFixture{t: t, eng: &fakeEngine{balances: map[string]float64{}}, parents: newFakeParents(),
		out: &fakePublisher{}, start: time.Now()}
	f.credit = &Credit{Config: testCreditConfig, Engine: f.eng, Parents: f.parents, Store: newFakeCreditStore(),
		Out: f.out}
	if err := f.credit.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *creditFixture) account(tenant, acc string, balance float64, parent *contract.AccountRef) {
	f.t.Helper()
	f.eng.balances[tenant+"/"+acc] = balance
	if parent != nil {
		f.parents[contract.AccountRef{Tenant: tenant, Account: acc}] = *parent
	}
	if err := f.credit.OnAccount(f.t.Context(), &contract.Account{V: 1, Tenant: tenant, Account: acc,
		Status: contract.AccountActive, Parent: parent}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *creditFixture) answer(callID, tenant, acc, rate string) {
	f.t.Helper()
	if err := f.credit.OnAnswered(f.t.Context(), &contract.CallAnswered{V: 1, CallID: callID, Tenant: tenant,
		Account: acc, CardVersion: "c", Rate: contract.Decimal(rate), AnsweredAt: f.start}); err != nil {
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
	f.account("platform", "a", 10, nil)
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
	// each command names the call's account, so a reader limited to some accounts passes on only theirs
	for _, a := range f.out.commandAccounts {
		if a != (contract.AccountRef{Tenant: "platform", Account: "a"}) {
			t.Fatalf("command accounts %v, want platform/a", f.out.commandAccounts)
		}
	}
}

func TestLowAccountNeedsMoreThanTheThresholdToRecover(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 1, nil)      // threshold for a new call: 1 x 0.01 x 60 = 0.6
	f.answer("c1", "platform", "a", "0.01") // with one running: 1.2
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("state %s, want low", got)
	}
	f.eng.balances["platform/a"] = 1.5 // above 1.2, below 1.5 x 1.2
	if err := f.credit.OnMoney(t.Context(), contract.AccountRef{Tenant: "platform", Account: "a"}, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("after 1.5: %s, want still low", got)
	}
	f.eng.balances["platform/a"] = 2
	if err := f.credit.OnMoney(t.Context(), contract.AccountRef{Tenant: "platform", Account: "a"}, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateHealthy {
		t.Fatalf("after 2: %s, want healthy", got)
	}
}

func TestParentOutOfCreditStopsItsChildren(t *testing.T) {
	f := newCreditFixture(t)
	reseller := &contract.AccountRef{Tenant: "platform", Account: "r"}
	f.account("platform", "r", 5, nil)
	f.account("r-x", "cust", 100, reseller)
	f.answer("c1", "r-x", "cust", "0.01")
	f.answer("c2", "platform", "r", "0.01") // the reseller's own spend, standing in for its customers' wholesale charges
	if got := f.state("r-x.cust"); got != StateHealthy {
		t.Fatalf("child %s, want healthy", got)
	}
	f.at(501) // the reseller's credit is spent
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

func TestChildEntitlementCarriesItsParentsLines(t *testing.T) {
	f := newCreditFixture(t)
	reseller := contract.AccountRef{Tenant: "platform", Account: "r"}
	lines := func(n int, options string) {
		t.Helper()
		if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "r",
			Status: contract.AccountActive, Concurrency: &n, Options: json.RawMessage(options)}); err != nil {
			t.Fatal(err)
		}
	}
	f.account("platform", "r", 100, nil)
	f.account("r-x", "cust", 100, &reseller)
	if got := f.out.last["r-x.cust"].Parent; got != nil {
		t.Fatalf("parent lines %+v, want none while the reseller sets no limit", got)
	}

	lines(20, `{"burst":{"enabled":true,"max_lines":5}}`)
	got := f.out.last["r-x.cust"].Parent
	if got == nil || got.AccountRef != reseller || got.Concurrency != 20 || string(got.Options) != `{"burst":{"enabled":true,"max_lines":5}}` {
		t.Fatalf("parent lines %+v, want the reseller's 20 lines and its options", got)
	}
	if f.out.last["platform.r"].Parent != nil {
		t.Fatal("the reseller's own entitlement names a parent")
	}

	lines(30, `{"burst":{"enabled":true,"max_lines":5}}`)
	if got := f.out.last["r-x.cust"].Parent; got == nil || got.Concurrency != 30 {
		t.Fatalf("parent lines %+v, want the reseller's new 30 lines", got)
	}
}

func TestSuspendedAccountIsExhausted(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountSuspended}); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("state %s, want exhausted", got)
	}
}

// TestSuspendingTellsTheOwnerNoCreditChange: a suspended account is refused for its status, which its entitlement
// carries; its credit did not run out, so its owner gets no credit notice (which would ask for a top-up).
func TestSuspendingTellsTheOwnerNoCreditChange(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 100, nil)
	before := len(f.out.notices)
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountSuspended}); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("state %s, want exhausted", got)
	}
	if got := f.out.last["platform.a"].Status; got != contract.AccountSuspended {
		t.Fatalf("entitlement status %q, want suspended", got)
	}
	if extra := f.out.notices[before:]; len(extra) != 0 {
		t.Fatalf("notices %+v, want none for a suspension", extra)
	}
}

func TestChildCallsDrainTheParentAtTheWholesaleRate(t *testing.T) {
	f := newCreditFixture(t)
	reseller := &contract.AccountRef{Tenant: "platform", Account: "r"}
	f.account("platform", "r", 5, nil)
	f.account("r-x", "cust", 100, reseller)
	if err := f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: "c1", Tenant: "r-x",
		Account: "cust", CardVersion: "c", Rate: "0.02", WholesaleRate: "0.01",
		AnsweredAt: f.start}); err != nil {
		t.Fatal(err)
	}
	f.at(499)
	if got := f.state("platform.r"); got == StateExhausted {
		t.Fatal("reseller exhausted before its credit ran out")
	}
	f.at(501) // 5.01 of wholesale cost on a credit of 5
	if got := f.state("platform.r"); got != StateExhausted {
		t.Fatalf("reseller %s, want exhausted", got)
	}
	if got := f.state("r-x.cust"); got != StateExhausted {
		t.Fatalf("customer %s, want exhausted with its reseller", got)
	}
}

func grantRequest(seq, want int) *contract.GrantRequest {
	return &contract.GrantRequest{V: 1, CallID: "g1", Seq: seq, Tenant: "platform", Account: "a",
		CardVersion: "c", Rate: "0.01", WantSeconds: want}
}

func TestGrantHoldsCallTimeAndARepeatGetsTheSameGrant(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 1, nil) // 100 s at 0.01/s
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
	f.account("platform", "a", 1, nil)
	if _, err := f.credit.Grant(t.Context(), grantRequest(0, 100), f.start); err != nil {
		t.Fatal(err)
	}
	// a reporter limited to other accounts cannot release it
	if err := f.credit.Report(t.Context(), &contract.GrantReport{V: 1, GrantID: "g1/0", CallID: "g1",
		Final: true, Accounts: []string{"b"}}, f.start); !errors.Is(err, contract.ErrInvalid) {
		t.Fatalf("a report limited to account b: %v, want refused", err)
	}
	if err := f.credit.Report(t.Context(), &contract.GrantReport{V: 1, GrantID: "g1/0", CallID: "g1",
		UsedSeconds: 0, Final: true, Accounts: []string{"a"}}, f.start); err != nil {
		t.Fatal(err)
	}
	other := grantRequest(0, 50)
	other.CallID = "g2"
	reply, err := f.credit.Grant(t.Context(), other, f.start)
	if err != nil || reply.GrantedSeconds != 50 {
		t.Fatalf("grant after release %+v (%v), want 50 s", reply, err)
	}
	// call ids reach the holder under their tenant ("<tenant>/<id>"): a grant id is the call id, then its seq
	if err := f.credit.Report(t.Context(), &contract.GrantReport{V: 1, GrantID: "platform/g3/0",
		CallID: "platform/g3", Final: true}, f.start); err != nil {
		t.Fatalf("a call id holding '/': %v", err)
	}
	if err := f.credit.Report(t.Context(), &contract.GrantReport{V: 1, GrantID: "platform/g3/0",
		CallID: "platform", Final: true}, f.start); err == nil {
		t.Fatal("a grant reported for another call")
	}
}

func TestSuspendedAccountGetsNoGrant(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountSuspended}); err != nil {
		t.Fatal(err)
	}
	reply, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil || reply.Refused != contract.RefusedSuspended {
		t.Fatalf("grant %+v (%v), want refused as suspended", reply, err)
	}
}

func TestEntitlementCarriesConcurrency(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	lines := 12
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Concurrency: &lines,
		BillingMethod: contract.MethodUsage}); err != nil {
		t.Fatal(err)
	}
	e := f.out.last["platform.a"]
	if e.Concurrency == nil || *e.Concurrency != 12 {
		t.Fatalf("entitlement %+v", e)
	}
}

func TestANewPlanReachesTheEntitlementThoughTheStateStays(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 100
	send := func(lines int, options string) {
		t.Helper()
		if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
			Status: contract.AccountActive, Concurrency: &lines,
			Options: json.RawMessage(options)}); err != nil {
			t.Fatal(err)
		}
	}
	send(5, `{"burst":{"enabled":false,"max_lines":0}}`)
	send(10, `{"burst":{"enabled":true,"max_lines":3}}`)
	e := f.out.last["platform.a"]
	if e.CreditState != StateHealthy || e.Concurrency == nil || *e.Concurrency != 10 ||
		string(e.Options) != `{"burst":{"enabled":true,"max_lines":3}}` {
		t.Fatalf("entitlement %+v options %s, want the second plan's lines and options", e, e.Options)
	}
}

func TestACallRunsOutTheGrantThatTookTheLastCredit(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Config.GrantWindow = 3 * time.Minute // a grant may cover all the call time the credits leave
	f.account("platform", "a", 1, nil)            // 100 s at 0.01/s
	f.answer("g1", "platform", "a", "0.01")
	reply, err := f.credit.Grant(t.Context(), grantRequest(0, 100), f.start)
	if err != nil || reply.GrantedSeconds != 100 {
		t.Fatalf("grant %+v (%v), want all 100 s", reply, err)
	}
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("state %s, want exhausted: the grant holds all the credit", got)
	}
	stops := func() int {
		n := 0
		for _, c := range f.out.commands {
			if c.cmd == CmdStop {
				n++
			}
		}
		return n
	}
	f.at(50)
	if stops() != 0 {
		t.Fatalf("commands %v while the call runs on its own grant, want no stop", f.out.commands)
	}
	f.at(101)
	if stops() != 1 {
		t.Fatalf("commands %v after the grant ran out, want one stop", f.out.commands)
	}
	f.at(102)
	if stops() != 1 {
		t.Fatalf("commands %v, want the stop sent once", f.out.commands)
	}
}

func TestADurationLineSettlesTheEndedCall(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 10, nil)
	f.answer("c1", "platform", "a", "0.01")
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "c1",
		EndedAt: f.start.Add(950 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	f.at(950) // the estimate (9.50) counts until the duration line is charged: 0.50 left
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("state %s before the line, want low", got)
	}
	f.eng.balances["platform/a"] = 0.5 // charged 9.50
	notices := len(f.out.notices)
	if err := f.credit.OnSettled(t.Context(), "c1", nil); err != nil {
		t.Fatal(err)
	}
	// judged on the balance before the charge it would flash healthy and go low again: two notices for one drop
	if got := f.state("platform.a"); got != StateLow || len(f.out.notices) != notices {
		t.Fatalf("state %s, notices %v once the call settled, want low and no new notice", got,
			f.out.notices[notices:])
	}
	if err := f.credit.OnMoney(t.Context(), contract.AccountRef{Tenant: "platform", Account: "a"}, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateLow {
		t.Fatalf("state %s after the line, want low: the call counted once", got)
	}
}

func TestFinalReportEndsTheCall(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 1, nil)
	if _, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.Report(t.Context(), &contract.GrantReport{V: 1, GrantID: "g1/0", CallID: "g1",
		UsedSeconds: 10, Final: true}, f.start.Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	call := f.credit.accounts[contract.AccountRef{Tenant: "platform", Account: "a"}].calls["g1"]
	if call == nil || call.EndedAt.IsZero() {
		t.Fatalf("call %+v after its final report, want ended", call)
	}
}

func (s *fakeCreditStore) Reservations(_ context.Context, a contract.AccountRef) (map[string]Reservation, error) {
	return maps.Clone(s.reserved[a]), nil
}

func (s *fakeCreditStore) PutReservation(_ context.Context, a contract.AccountRef, id string, r Reservation) error {
	if s.reserved[a] == nil {
		s.reserved[a] = map[string]Reservation{}
	}
	s.reserved[a][id] = r
	if s.lostReservationReplies > 0 {
		s.lostReservationReplies--
		return errors.New("reservation reply lost")
	}
	return nil
}

func (s *fakeCreditStore) DropReservation(_ context.Context, a contract.AccountRef, id string) error {
	if s.failReservationDrops > 0 {
		s.failReservationDrops--
		return errors.New("reservation drop failed")
	}
	delete(s.reserved[a], id)
	return nil
}

// fakeStamps gives calls' stamps by call id.
type fakeStamps map[string]Stamp

func (s fakeStamps) Stamped(_ context.Context, callID string) (*Stamp, error) {
	if st, ok := s[callID]; ok {
		return &st, nil
	}
	return nil, nil
}

// A customer moved to another reseller during a call: the call keeps draining the reseller stamped on it, its grants
// are checked against that reseller's credit, and the new reseller pays nothing for it.
func TestAMovedCustomersCallStaysWithItsStampedParent(t *testing.T) {
	f := newCreditFixture(t)
	oldParent := &contract.AccountRef{Tenant: "platform", Account: "r1"}
	newParent := &contract.AccountRef{Tenant: "platform", Account: "r2"}
	f.credit.Stamps = fakeStamps{"c1": {Parent: oldParent}, "c2": {Parent: newParent}}
	f.account("platform", "r1", 5, nil)
	f.account("platform", "r2", 5, nil)
	f.account("r-x", "cust", 100, oldParent)
	if err := f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: "c1", Tenant: "r-x",
		Account: "cust", CardVersion: "c", Rate: "0.02", WholesaleRate: "0.01", AnsweredAt: f.start}); err != nil {
		t.Fatal(err)
	}
	f.account("r-x", "cust", 100, newParent) // moved while c1 runs
	f.at(501)                                // 5.01 of wholesale cost: past r1's credit of 5
	if got := f.state("platform.r1"); got != StateExhausted {
		t.Fatalf("old reseller %s, want exhausted by the call stamped on it", got)
	}
	if got := f.state("platform.r2"); got == StateExhausted {
		t.Fatal("new reseller exhausted by a call stamped on the old one")
	}
	reply, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "c1", Seq: 1, Tenant: "r-x",
		Account: "cust", CardVersion: "c", Rate: "0.02", WholesaleRate: "0.01", WantSeconds: 60}, f.start.Add(501*time.Second))
	if err != nil || reply.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("grant for the moved call %+v (%v), want refused: its stamped reseller is out of credit", reply, err)
	}
	reply, err = f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "c2", Seq: 0, Tenant: "r-x",
		Account: "cust", CardVersion: "c", Rate: "0.02", WholesaleRate: "0.01", WantSeconds: 60}, f.start.Add(501*time.Second))
	if err != nil || reply.GrantedSeconds != 60 {
		t.Fatalf("grant for a new call %+v (%v), want 60 s at the new reseller", reply, err)
	}
}

// A holder starting again over the same stores answers the grants and reservations it gave as before, and counts
// them against what is left: it refuses nothing it granted and gives nothing twice (doc 36 § 8.3 R5, T27).
func TestARestartKeepsTheGrantsAndReservationsItGave(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 1 // 100 s at 0.01/s
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: "tool_calls", Period: contract.PeriodCycle, Max: "1000"},
		}}); err != nil {
		t.Fatal(err)
	}
	reserve := func(c *Credit, id, qty string) contract.ReserveReply {
		t.Helper()
		r, err := c.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: id, Tenant: "platform", Account: "a",
			Metric: "tool_calls", Quantity: contract.Decimal(qty)}, f.start)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	granted, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil || granted.GrantedSeconds != 60 {
		t.Fatalf("grant %+v (%v)", granted, err)
	}
	reserved := reserve(f.credit, "r1", "100")
	if !reserved.Allowed {
		t.Fatalf("reserve %+v", reserved)
	}

	again := &Credit{Config: testCreditConfig, Engine: f.eng, Parents: f.parents, Store: f.credit.Store, Out: f.out}
	if err := again.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reply, err := again.Grant(t.Context(), grantRequest(0, 60), f.start); err != nil || reply != granted {
		t.Fatalf("the grant asked again after the restart: %+v (%v), want %+v", reply, err, granted)
	}
	if r := reserve(again, "r1", "100"); r != reserved {
		t.Fatalf("the reservation asked again after the restart: %+v, want %+v", r, reserved)
	}
	other := grantRequest(0, 60)
	other.CallID = "g2"
	if reply, err := again.Grant(t.Context(), other, f.start); err != nil || reply.GrantedSeconds != 40 {
		t.Fatalf("another call's grant after the restart: %+v (%v), want the 40 s left", reply, err)
	}
	if r := reserve(again, "probe", "1001"); r.Allowed || r.Remaining != "900" {
		t.Fatalf("after the restart: %+v, want 900 left with r1 held", r)
	}
}

// A parent's money moving without changing its state writes no child's entitlement again: a child's entitlement
// follows its parent's state, and a parent with many children must not push them all on every debit. Once the
// parent's state changes, every child is pushed with it.
func TestAParentsDebitPushesItsChildrenOnlyWhenItsStateChanges(t *testing.T) {
	f := newCreditFixture(t)
	parent := contract.AccountRef{Tenant: "r-acme", Account: "reseller"}
	f.account("r-acme", "reseller", 100, nil)
	for _, child := range []string{"c1", "c2", "c3"} {
		f.account("r-acme", child, 10, &parent)
	}
	f.out.pushes = 0
	f.eng.balances["r-acme/reseller"] = 90
	if err := f.credit.OnMoney(t.Context(), parent, nil); err != nil {
		t.Fatal(err)
	}
	if f.out.pushes != 0 {
		t.Fatalf("a debit that left the parent healthy wrote %d entitlements, want none", f.out.pushes)
	}
	f.eng.balances["r-acme/reseller"] = 0
	if err := f.credit.OnMoney(t.Context(), parent, nil); err != nil {
		t.Fatal(err)
	}
	for _, child := range []string{"c1", "c2", "c3"} {
		if s := f.state("r-acme." + child); s != StateExhausted {
			t.Fatalf("child %s is %q once its parent is exhausted", child, s)
		}
	}
}

// A call granted time is held all it was granted until it is known answered: its answer can come later than it
// happened, so time that passed before then is no time another call may be granted (Liviu's 3,841 of 3,840 s).
func TestGrantedTimeIsHeldUntilTheCallIsKnownAnswered(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 1, nil) // 100 s at 0.01/s
	if r, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start); err != nil || r.GrantedSeconds != 60 {
		t.Fatalf("first call's grant %+v (%v), want 60 s", r, err)
	}
	other := grantRequest(0, 100)
	other.CallID = "g2"
	r, err := f.credit.Grant(t.Context(), other, f.start.Add(30*time.Second))
	if err != nil || r.GrantedSeconds != 40 {
		t.Fatalf("second call's grant 30 s later %+v (%v), want the 40 s the first call's grant leaves", r, err)
	}
	// the first call was answered a second after its grant: the 60 s it was granted run from its answer
	if err := f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: "g1", Tenant: "platform",
		Account: "a", CardVersion: "c", Rate: "0.01", AnsweredAt: f.start.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	third := grantRequest(0, 100)
	third.CallID = "g3"
	r, err = f.credit.Grant(t.Context(), third, f.start.Add(31*time.Second))
	if err != nil || r.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("third call's grant once the first is answered %+v (%v), want none: the first call holds its 60 s "+
			"from its answer, the second its 40", r, err)
	}
}

// A call granted before its answer holds its grants for its setup only: one never known answered within the setup
// window (it rang out, or its end was lost) gives them back. A call answered within it runs its granted time from its
// answer.
func TestAGrantHeldForASetupThatNeverAnsweredIsGivenBack(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 1, nil) // 100 s at 0.01/s
	if r, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start); err != nil || r.GrantedSeconds != 60 {
		t.Fatalf("ringing call's grant %+v (%v), want 60 s", r, err)
	}
	other := grantRequest(0, 100)
	other.CallID = "g2"
	setupEnd := f.start.Add(testCreditConfig.SetupWindow)
	r, err := f.credit.Grant(t.Context(), other, setupEnd.Add(-time.Second))
	if err != nil || r.GrantedSeconds != 40 {
		t.Fatalf("grant within the first call's setup %+v (%v), want the 40 s it leaves", r, err)
	}
	third := grantRequest(0, 100)
	third.CallID = "g3"
	r, err = f.credit.Grant(t.Context(), third, setupEnd)
	if err != nil || r.GrantedSeconds != 60 {
		t.Fatalf("grant once the first call's setup ended %+v (%v), want the 60 s it held back", r, err)
	}
}

// One grant covers the account's typical call: its average call length once answered calls of it ended, else the
// configured window. A grant cut to it is not final: the call asks again. The low threshold counts the same window.
// A call is counted with the credits its charges took when the credit lets it go.
func TestAGrantCoversTheAccountsTypicalCall(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 10, nil) // 1,000 s at 0.01/s
	if r, err := f.credit.Grant(t.Context(), grantRequest(0, 600), f.start); err != nil || r.GrantedSeconds != 60 ||
		r.Final {
		t.Fatalf("grant with no call history %+v (%v), want the 60 s window, not final", r, err)
	}
	// two answered calls ended after 20 s and 40 s: the account's calls run 30 s
	for i, ran := range []int{20, 40} {
		id := "done" + strconv.Itoa(i)
		f.answer(id, "platform", "a", "0.01")
		if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: id,
			EndedAt: f.start.Add(time.Duration(ran) * time.Second)}); err != nil {
			t.Fatal(err)
		}
		if err := f.credit.OnCharge(t.Context(), contract.Charge{Tenant: "platform", Account: "a", CallID: id,
			Key: id + "/call_seconds", Cost: "0.25", Billed: true, AppliedAt: f.start}); err != nil {
			t.Fatal(err)
		}
		if err := f.credit.OnSettled(t.Context(), id, nil); err != nil {
			t.Fatal(err)
		}
	}
	other := grantRequest(0, 600)
	other.CallID = "g2"
	if r, err := f.credit.Grant(t.Context(), other, f.start); err != nil || r.GrantedSeconds != 30 || r.Final {
		t.Fatalf("grant after two calls of 20 and 40 s %+v (%v), want 30 s, not final", r, err)
	}
	if st, _ := f.credit.Store.CallTime(t.Context(), contract.AccountRef{Tenant: "platform", Account: "a"}); st !=
		(CallStats{Calls: 2, Seconds: 60, Credits: 0.5}) {
		t.Fatalf("calls kept %+v; want 2 of 60 s and 0.50 credits in all", st)
	}
}

// Calls that ended within a second of their answer do not cut grants to a second: a grant cut to the average call
// length still covers MinGrant, so the consumer is not asked to come back at every second.
func TestShortCallsDoNotCutGrantsBelowTheLeast(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Config.MinGrant = 30 * time.Second
	f.account("platform", "a", 10, nil) // 1,000 s at 0.01/s
	for i := range 3 {
		id := "done" + strconv.Itoa(i)
		f.answer(id, "platform", "a", "0.01")
		if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: id,
			EndedAt: f.start.Add(200 * time.Millisecond)}); err != nil {
			t.Fatal(err)
		}
		if err := f.credit.OnCharge(t.Context(), contract.Charge{Tenant: "platform", Account: "a", CallID: id,
			Key: id + "/call_seconds", Cost: "0", Billed: true, AppliedAt: f.start}); err != nil {
			t.Fatal(err)
		}
		if err := f.credit.OnSettled(t.Context(), id, nil); err != nil {
			t.Fatal(err)
		}
	}
	if r, err := f.credit.Grant(t.Context(), grantRequest(0, 600), f.start); err != nil || r.GrantedSeconds != 30 ||
		r.Final {
		t.Fatalf("grant after three calls of 0.2 s %+v (%v), want the 30 s least, not final", r, err)
	}
}

// A stop is one published command: it is sent again every StopAgain while the call still runs, and no more once it
// ended.
func TestAStopIsSentAgainUntilTheCallEnds(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 10, nil)
	f.answer("c1", "platform", "a", "0.01")
	stops := func() int {
		n := 0
		for _, c := range f.out.commands {
			if c == (command{"c1", CmdStop}) {
				n++
			}
		}
		return n
	}
	f.at(1001) // spent
	if stops() != 1 {
		t.Fatalf("commands %v, want one stop", f.out.commands)
	}
	f.at(1003)
	if stops() != 1 {
		t.Fatalf("commands %v: sent again within %s", f.out.commands, StopAgain)
	}
	f.at(1001 + StopAgain.Seconds())
	if stops() != 2 {
		t.Fatalf("commands %v, want the stop sent again", f.out.commands)
	}
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "c1", Tenant: "platform", Account: "a",
		EndedAt: f.start.Add(1010 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	f.at(1030)
	if stops() != 2 {
		t.Fatalf("commands %v: a stop sent after the call ended", f.out.commands)
	}
}

// A call that comes to be known while its account is exhausted or low already is told at once: the entitlement it
// was admitted on may not have shown that state yet.
func TestACallAnsweredOnALowOrExhaustedAccountIsToldAtOnce(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "spent", 0, nil)
	f.answer("c1", "platform", "spent", "0.01")
	f.account("platform", "low", 1, nil)
	f.answer("c2", "platform", "low", "0.01") // 1 left, low below 2 x 0.01 x 60
	if got := f.state("platform.low"); got != StateLow {
		t.Fatalf("state %s, want low", got)
	}
	f.answer("c3", "platform", "low", "0.01") // the account is low already
	want := []command{{"c1", CmdStop}, {"c2", CmdGrantRequired}, {"c3", CmdGrantRequired}}
	if !slices.Equal(f.out.commands, want) {
		t.Fatalf("commands %v, want %v", f.out.commands, want)
	}
}

// An account with no call running is judged at what its ended calls took per second, which the store keeps: a
// restarted holder, which has seen no call of it yet, does not take it for healthy on any credit.
func TestAnIdleAccountIsJudgedAtWhatItsCallsTook(t *testing.T) {
	f := newCreditFixture(t)
	for _, acc := range []string{"poor", "rich"} {
		// one ended call: 600 s for 6 credits, so 0.01 a second over a 600 s window = 6 needed
		if _, err := f.credit.Store.AddCallTime(t.Context(), contract.AccountRef{Tenant: "platform", Account: acc},
			"done-"+acc, 600, 6, 0); err != nil {
			t.Fatal(err)
		}
	}
	f.account("platform", "poor", 5, nil)
	f.account("platform", "rich", 10, nil)
	if got := f.state("platform.poor"); got != StateLow {
		t.Fatalf("poor: %s, want low", got)
	}
	if got := f.state("platform.rich"); got != StateHealthy {
		t.Fatalf("rich: %s, want healthy", got)
	}
}

// Credit that expires leaves the account's balance when it expires: an idle account whose only credit expired is
// exhausted at the next tick, without waiting for a debit or a top-up.
func TestExpiredCreditLeavesTheBalanceAtTheNextTick(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 0, nil)
	expires := f.start.Add(10 * time.Minute)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	if err := f.credit.OnMoney(t.Context(), ref, Debited{ref: Money{{Value: 50, Expires: &expires}}}); err != nil {
		t.Fatal(err)
	}
	if got := f.state("platform.a"); got != StateHealthy {
		t.Fatalf("with 50 to spend: %s, want healthy", got)
	}
	f.at(11 * 60)
	if got := f.state("platform.a"); got != StateExhausted {
		t.Fatalf("after the credit expired: %s, want exhausted", got)
	}
}

// A grant asked again with its call and sequence gets the reply it got, but with other content it is refused, not
// answered with a reply to another request.
func TestAGrantAskedAgainWithOtherContentIsRefused(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 10, nil)
	first, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil || first.GrantedSeconds == 0 {
		t.Fatalf("grant %+v (%v)", first, err)
	}
	if again, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start); err != nil || again != first {
		t.Fatalf("repeat %+v (%v), want %+v", again, err, first)
	}
	other := grantRequest(0, 30)
	r, err := f.credit.Grant(t.Context(), other, f.start)
	if !errors.Is(err, ErrGrantReused) || r.Refused != contract.RefusedInvalid {
		t.Fatalf("other content %+v (%v), want refused invalid with ErrGrantReused", r, err)
	}
}

// A grant without a rate for a call the credit does not hold, one it let go of included, is told so: grant prices it
// then, rather than failing on the missing rate.
func TestAGrantForACallNotHeldAsksForItsPrice(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 10, nil)
	req := grantRequest(0, 60)
	req.Rate = ""
	if _, err := f.credit.Grant(t.Context(), req, f.start); !errors.Is(err, errNotHeld) {
		t.Fatalf("grant without a rate: %v, want errNotHeld", err)
	}
}

// An answered call's estimate counts while a usage backlog holds back its duration line, hours after it ended; a call
// that ended unanswered holds nothing and is let go at once.
func TestAnEndedCallsEstimateCountsUntilItsDurationLineComes(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Config.SettleGrace = DefaultSettleGrace
	f.account("platform", "a", 10, nil)
	f.answer("c1", "platform", "a", "0.01")
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "c1",
		EndedAt: f.start.Add(950 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "g1",
		EndedAt: f.start.Add(time.Second)}); err != nil {
		t.Fatal(err)
	}
	f.at(3 * 3600)
	later := grantRequest(0, 60)
	later.CallID = "g3"
	r, err := f.credit.Grant(t.Context(), later, f.start.Add(3*time.Hour))
	if err != nil || r.GrantedSeconds != 50 {
		t.Fatalf("grant three hours after the call ended unsettled %+v (%v), want the 50 s its 9.50 leaves", r, err)
	}
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	if _, ok := f.credit.accounts[ref].calls["g1"]; ok {
		t.Fatal("a call that ended unanswered is still kept")
	}
}

// A call is held at what its account's calls take per second, models, recording, transfers and burst included, not
// at its call time rate alone, less what its charges took already: its grants are cut to that rate as well.
func TestACallIsHeldAtWhatItsAccountsCallsTake(t *testing.T) {
	f := newCreditFixture(t)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	// ended calls took 0.02 a second, twice the call time rate
	if _, err := f.credit.Store.AddCallTime(t.Context(), ref, "done", 600, 12, 0); err != nil {
		t.Fatal(err)
	}
	f.account("platform", "a", 10, nil)
	f.credit.Config.GrantWindow = 10 * time.Minute
	r, err := f.credit.Grant(t.Context(), grantRequest(0, 1000), f.start)
	if err != nil || r.GrantedSeconds != 500 {
		t.Fatalf("grant %+v (%v), want the 500 s 10 credits cover at 0.02/s", r, err)
	}
	f.answer("g1", "platform", "a", "0.01")
	// 100 s in, its model lines took 1.20 (debited), so 8.80 left; the call holds 0.02 x 500 - 1.20 = 8.80
	f.eng.balances["platform/a"] = 8.8
	if err := f.credit.OnCharge(t.Context(), contract.Charge{CallID: "g1", Tenant: "platform", Account: "a",
		Cost: "1.2", Billed: true, AppliedAt: f.start.Add(100 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.OnMoney(t.Context(), ref, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.credit.accounts[ref].credit; math.Abs(got) > 1e-9 {
		t.Fatalf("credit left %v, want 0: the charge taken counts once, in the balance", got)
	}
	other := grantRequest(0, 100)
	other.CallID = "g2"
	if r, err := f.credit.Grant(t.Context(), other, f.start.Add(100*time.Second)); err != nil ||
		r.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("second call's grant %+v (%v), want refused: the first call holds what is left", r, err)
	}
}

// A grant asked again after its call was let go, its setup lapsed or its usage settled, gets the answer it got: not
// a new grant. Other content under its sequence is refused.
func TestAGrantAskedAgainAfterItsCallWasLetGoGetsItsAnswer(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 10, nil)
	first, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil || first.GrantedSeconds != 60 {
		t.Fatalf("grant %+v (%v)", first, err)
	}
	f.at(testCreditConfig.SetupWindow.Seconds() + 1) // never answered: let go
	if _, ok := f.credit.accounts[contract.AccountRef{Tenant: "platform", Account: "a"}].calls["g1"]; ok {
		t.Fatal("the call is still held after its setup lapsed")
	}
	at := f.start.Add(testCreditConfig.SetupWindow + 2*time.Second)
	if again, err := f.credit.Grant(t.Context(), grantRequest(0, 60), at); err != nil || again != first {
		t.Fatalf("late repeat %+v (%v), want the first answer %+v", again, err, first)
	}
	if r, err := f.credit.Grant(t.Context(), grantRequest(0, 30), at); !errors.Is(err, ErrGrantReused) ||
		r.Refused != contract.RefusedInvalid {
		t.Fatalf("late repeat with other content %+v (%v), want refused invalid", r, err)
	}
}

// A child with plenty of credit is granted only what its parent's credit covers at the wholesale rate: the parent pays
// the wholesale part of every second, so its credit cuts the grant short, as the child's own would: final.
func TestAParentsCreditCutsAChildsGrantShort(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Config.GrantWindow = 3 * time.Minute // the window does not cut the grant first
	reseller := &contract.AccountRef{Tenant: "platform", Account: "r"}
	f.account("platform", "r", 0.5, nil) // 50 s at a wholesale 0.01/s
	f.account("r-x", "cust", 100, reseller)
	req := &contract.GrantRequest{V: 1, CallID: "g1", Tenant: "r-x", Account: "cust", CardVersion: "c",
		Rate: "0.02", WholesaleRate: "0.01", WantSeconds: 120}
	r, err := f.credit.Grant(t.Context(), req, f.start)
	if err != nil || r.Refused != "" || r.GrantedSeconds != 50 || !r.Final {
		t.Fatalf("grant %+v (%v), want the 50 s the parent's credit covers, final", r, err)
	}
}

// Two children of one parent share its credit: the second child's grant is cut to what the first left of it at the
// wholesale rate, whatever credit the children have of their own.
func TestChildrenShareTheirParentsCreditForTheirGrants(t *testing.T) {
	f := newCreditFixture(t)
	f.credit.Config.GrantWindow = 3 * time.Minute // the window does not cut the grants first
	reseller := &contract.AccountRef{Tenant: "platform", Account: "r"}
	f.account("platform", "r", 0.8, nil) // 80 s at a wholesale 0.01/s
	f.account("r-x", "one", 100, reseller)
	f.account("r-x", "two", 100, reseller)
	grant := func(call, account string) contract.GrantReply {
		t.Helper()
		r, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: call, Tenant: "r-x",
			Account: account, CardVersion: "c", Rate: "0.02", WholesaleRate: "0.01", WantSeconds: 50}, f.start)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := grant("g1", "one"); r.Refused != "" || r.GrantedSeconds != 50 {
		t.Fatalf("first child's grant %+v, want the 50 s asked", r)
	}
	if r := grant("g2", "two"); r.Refused != "" || r.GrantedSeconds != 30 || !r.Final {
		t.Fatalf("second child's grant %+v, want the 30 s the parent's credit has left, final", r)
	}
	if r := grant("g3", "one"); r.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("a third call's grant %+v, want refused: the parent's credit is held whole", r)
	}
}

// A refused credit's notice is one stream message however often its message is applied: its id names the credit or
// withdrawal; other notices are each their own.
func TestARefusedCreditsNoticeIsOneMessage(t *testing.T) {
	credit := contract.Notice{Kind: contract.NoticeCreditRefused, Tenant: "t", CreditID: "c1"}
	withdrawal := contract.Notice{Kind: contract.NoticeCreditRefused, Tenant: "t", WithdrawalID: "c1"}
	if noticeID(credit) == "" || noticeID(credit) == noticeID(withdrawal) {
		t.Fatalf("ids %q and %q, want one each, apart", noticeID(credit), noticeID(withdrawal))
	}
	if id := noticeID(contract.Notice{Kind: contract.NoticeUsageUnpriced, Tenant: "t"}); id != "" {
		t.Fatalf("an unpriced line's notice has id %q, want none", id)
	}
}
