// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// fakeJournal keeps what is journaled; fail is how many journals fail next.
type fakeJournal struct {
	kept []contract.Decision
	fail int
}

func (j *fakeJournal) Journal(_ context.Context, d contract.Decision) (Stored, error) {
	if j.fail > 0 {
		j.fail--
		return func(context.Context) error { return errors.New("no stream acknowledgement") }, nil
	}
	j.kept = append(j.kept, d)
	return func(context.Context) error { return nil }, nil
}

// journaled is a credit fixture whose decisions are journaled.
func journaled(t *testing.T) (*creditFixture, *fakeJournal) {
	f := newCreditFixture(t)
	j := &fakeJournal{}
	f.credit.Journal, f.credit.writer = j, nil
	return f, j
}

// restarted is the fixture's credit as it loads again from a store as it was before (lost holds the store's state
// then): Redis came back without its last writes.
func (f *creditFixture) restarted(t *testing.T, lost *fakeCreditStore) *Credit {
	t.Helper()
	c := &Credit{Config: testCreditConfig, Engine: f.eng, Parents: f.parents, Store: lost, Out: f.out}
	if err := c.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c
}

// snapshot is the store as it is now, as Redis would be restored to it.
func snapshot(s CreditStore) *fakeCreditStore {
	src := s.(*fakeCreditStore)
	c := newFakeCreditStore()
	c.calls, c.settings, c.callTime = maps.Clone(src.calls), maps.Clone(src.settings), maps.Clone(src.callTime)
	c.decided, c.authorizations = maps.Clone(src.decided), maps.Clone(src.authorizations)
	return c
}

// A grant is answered only once the stream holds its decision: one whose journal fails is not answered, and is
// written and journaled again before it is answered. A write that decides nothing (an answer) is not journaled.
func TestAGrantIsAnsweredOnlyOnceItsDecisionIsJournaled(t *testing.T) {
	f, j := journaled(t)
	f.account("platform", "a", 10, nil)
	j.fail = 1
	if _, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start); err == nil {
		t.Fatal("grant answered while its decision was not journaled")
	}
	r, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil || r.GrantedSeconds != 60 {
		t.Fatalf("grant asked again %+v (%v), want its 60 s", r, err)
	}
	if len(j.kept) != 1 || j.kept[0].CallID != "g1" || j.kept[0].Tenant != "platform" || j.kept[0].Account != "a" {
		t.Fatalf("journaled %+v, want the grant of g1 once", j.kept)
	}
	f.answer("g1", "platform", "a", "0.01")
	if len(j.kept) != 1 {
		t.Fatalf("an answer journaled: %d decisions", len(j.kept))
	}
}

// A decision Redis lost with its last writes comes back when the stream is applied again: the call is held again with
// its grant, and the grant asked again gets the same answer without being decided again.
func TestADecisionRedisLostComesBackFromTheJournal(t *testing.T) {
	f, j := journaled(t)
	f.account("platform", "a", 10, nil)
	before := snapshot(f.credit.Store)
	first, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil {
		t.Fatal(err)
	}
	if !f.credit.HoldsDecision(&j.kept[0]) {
		t.Fatal("the credit that decided does not hold its decision")
	}
	c := f.restarted(t, before)
	if _, ok := before.calls["g1"]; ok {
		t.Fatal("the store kept the grant: nothing was lost")
	}
	if c.HoldsDecision(&j.kept[0]) {
		t.Fatal("a credit loaded without the grant holds its decision")
	}
	done, err := c.OnDecision(t.Context(), &j.kept[0])
	if err != nil || !done.restored || len(done.conflicts) != 0 {
		t.Fatalf("decision applied: %+v (%v); want restored", done, err)
	}
	if got := before.calls["g1"]; !sameGrant(got.Grants[0], first) {
		t.Fatalf("call stored %+v, want its grant %+v", got, first)
	}
	if !c.HoldsDecision(&j.kept[0]) {
		t.Fatal("the decision applied is not held")
	}
	again, err := c.Grant(t.Context(), grantRequest(0, 60), f.start.Add(time.Second))
	if err != nil || !sameGrant(again, first) {
		t.Fatalf("grant asked again %+v (%v), want %+v", again, err, first)
	}
	if done, err := c.OnDecision(t.Context(), &j.kept[0]); err != nil || done.restored {
		t.Fatalf("decision applied twice: %+v (%v)", done, err)
	}
}

// A call that kept its first grant but lost its second gets the second back, with the time it holds.
func TestALostSecondGrantIsMergedIntoItsCall(t *testing.T) {
	f, j := journaled(t)
	f.account("platform", "a", 10, nil)
	f.answer("g1", "platform", "a", "0.01")
	if _, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start); err != nil {
		t.Fatal(err)
	}
	before := snapshot(f.credit.Store)
	second, err := f.credit.Grant(t.Context(), grantRequest(1, 60), f.start.Add(50*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	until := f.credit.Store.(*fakeCreditStore).calls["g1"].GrantedUntil
	c := f.restarted(t, before)
	done, err := c.OnDecision(t.Context(), &j.kept[len(j.kept)-1])
	if err != nil || !done.restored {
		t.Fatalf("second grant applied: %+v (%v)", done, err)
	}
	got := before.calls["g1"]
	if !sameGrant(got.Grants[1], second) || !got.GrantedUntil.Equal(until) || got.AnsweredAt.IsZero() {
		t.Fatalf("call stored %+v; want grant 1 %+v, granted until %v, its answer kept", got, second, until)
	}
}

// A decision of a call let go since is not held again: its decisions are kept.
func TestADecisionOfACallLetGoIsNotHeldAgain(t *testing.T) {
	f, j := journaled(t)
	f.account("platform", "a", 10, nil)
	if _, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start); err != nil {
		t.Fatal(err)
	}
	store := f.credit.Store.(*fakeCreditStore)
	call := store.calls["g1"]
	if err := store.DeleteCall(t.Context(), call, 0); err != nil {
		t.Fatal(err)
	}
	c := f.restarted(t, store)
	if done, err := c.OnDecision(t.Context(), &j.kept[0]); err != nil || done.restored {
		t.Fatalf("decision of a call let go: %+v (%v)", done, err)
	}
	if _, ok := store.calls["g1"]; ok {
		t.Fatal("call let go held again")
	}
}

// A journaled grant held with another answer keeps the answer held: the conflict is told.
func TestAJournaledGrantAnsweredOtherwiseKeepsTheStoredAnswer(t *testing.T) {
	f, j := journaled(t)
	f.account("platform", "a", 10, nil)
	first, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil {
		t.Fatal(err)
	}
	var rec Call
	if err := json.Unmarshal(j.kept[0].Call, &rec); err != nil {
		t.Fatal(err)
	}
	rec.GrantHashes[0] = "other"
	rec.Grants[0] = contract.GrantReply{V: 1, GrantID: "g1/0", GrantedSeconds: 5}
	other := j.kept[0]
	if other.Call, err = json.Marshal(rec); err != nil {
		t.Fatal(err)
	}
	done, err := f.credit.OnDecision(t.Context(), &other)
	if err != nil || done.restored || len(done.conflicts) != 1 || done.conflicts[0] != 0 {
		t.Fatalf("conflicting decision: %+v (%v); want grant 0 told", done, err)
	}
	if got := f.credit.Store.(*fakeCreditStore).calls["g1"].Grants[0]; !sameGrant(got, first) {
		t.Fatalf("stored grant %+v, want %+v kept", got, first)
	}
}

func TestStreamSubjectsCoverTheJournal(t *testing.T) {
	for _, c := range []struct {
		subjects []string
		want     bool
	}{
		{[]string{"billing.in.>"}, true},
		{[]string{"billing.in.*"}, true},
		{[]string{"billing.in.decision"}, true},
		{[]string{"billing.in.usage", "billing.in.call.*"}, false},
		{[]string{"billing.>"}, true},
		{[]string{"billing.in.decision.>"}, false},
	} {
		if got := SubjectsCover(c.subjects, contract.SubjectDecision); got != c.want {
			t.Errorf("%v takes %s: %v, want %v", c.subjects, contract.SubjectDecision, got, c.want)
		}
	}
}

// sameGrant compares grants as stored: their times without the clock's monotonic reading.
func sameGrant(a, b contract.GrantReply) bool {
	at, bt := a.ValidUntil, b.ValidUntil
	a.ValidUntil, b.ValidUntil = time.Time{}, time.Time{}
	return a == b && at.Equal(bt)
}

// An authorized session the store lost holds its line again when its decision is applied again: the engine's
// resources lost the line with the store.
func TestALostSessionClaimsItsLineAgain(t *testing.T) {
	f, _, now := authorizeFixture(t, 10, 1)
	j := &fakeJournal{}
	f.credit.Journal, f.credit.writer = j, nil
	before := snapshot(f.credit.Store)
	if r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now); err != nil ||
		r.Refused != "" {
		t.Fatalf("authorize %+v (%v)", r, err)
	}
	if len(j.kept) == 0 {
		t.Fatal("authorization journaled nothing")
	}
	lost := newFakeLines(func() time.Time { return *now })
	c := f.restarted(t, before)
	c.Lines = lost
	c.Config.SessionLease = f.credit.Config.SessionLease
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	lines := 1
	if err := lost.Set(t.Context(), ref, &lines, 0); err != nil {
		t.Fatal(err)
	}
	for i := range j.kept {
		done, err := c.OnDecision(t.Context(), &j.kept[i])
		if err != nil || done.claim != nil {
			t.Fatalf("decision %d applied: %+v (%v)", i, done, err)
		}
	}
	if lost.inUse(ref, "") != 1 {
		t.Fatalf("%d lines held after the decisions came back, want the session's 1", lost.inUse(ref, ""))
	}
	if got := before.calls["s1"]; len(got.Lines) != 1 || got.Grants[0].GrantedSeconds != 60 {
		t.Fatalf("session stored %+v, want its line and grant", got)
	}
}

// A refused authorization the store lost is refused again when its decision is applied again, though a line is free
// by then: the same request gets the first answer.
func TestALostRefusalIsRefusedAgain(t *testing.T) {
	f, fl, now := authorizeFixture(t, 10, 1)
	j := &fakeJournal{}
	f.credit.Journal, f.credit.writer = j, nil
	if r, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s1", 60), *now); err != nil ||
		r.Refused != "" {
		t.Fatalf("authorize s1 %+v (%v)", r, err)
	}
	before := snapshot(f.credit.Store)
	refused, err := authorize(t.Context(), f.eng, state{}, f.credit, authorizeRequest("s2", 60), *now)
	if err != nil || refused.Refused != contract.RefusedLines {
		t.Fatalf("authorize s2 %+v (%v), want refused at full lines", refused, err)
	}
	last := j.kept[len(j.kept)-1]
	if len(last.Call) != 0 || len(last.Auths) == 0 {
		t.Fatalf("refusal journaled as %+v, want its authorization alone", last)
	}
	c := f.restarted(t, before)
	c.Lines, c.Config.SessionLease = fl, f.credit.Config.SessionLease
	if done, err := c.OnDecision(t.Context(), &last); err != nil || !done.restored {
		t.Fatalf("refusal applied: %+v (%v)", done, err)
	}
	if err := fl.Release(t.Context(), []contract.AccountRef{{Tenant: "platform", Account: "a"}}, "s1"); err != nil {
		t.Fatal(err)
	}
	again, err := authorize(t.Context(), f.eng, state{}, c, authorizeRequest("s2", 60), *now)
	if err != nil || again.Refused != contract.RefusedLines {
		t.Fatalf("s2 asked again %+v (%v), want its refusal", again, err)
	}
}
