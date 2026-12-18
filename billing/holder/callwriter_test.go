// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// writeTogether enqueues the writes so they go in one batch, then lets the writer run; their results, in order.
func writeTogether(t *testing.T, w *callWriter, writes ...callWrite) []error {
	t.Helper()
	w.mu.Lock()
	w.busy = true // the writes wait for the run below: one batch
	w.mu.Unlock()
	done := make([]<-chan error, len(writes))
	for i, cw := range writes {
		done[i] = w.enqueue(cw)
	}
	go w.run()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	errs := make([]error, len(writes))
	for i, ch := range done {
		errs[i] = wait(ctx, ch)
	}
	return errs
}

// One account's call that cannot be written (its decisions conflict with the ones kept) fails alone: another account's
// call in the same write is stored and answered, and only the failed one is held as unstored.
func TestACallThatCannotBeWrittenFailsOnlyItself(t *testing.T) {
	s := newFakeCreditStore()
	s.conflicts = map[string]bool{"bad": true}
	w := newCallWriter(s, nil)
	a, b := contract.AccountRef{Tenant: "t", Account: "a"}, contract.AccountRef{Tenant: "t", Account: "b"}
	auth := authorizationWrite{ref: b, session: "good", z: Authorization{Hash: "h"}}
	errs := writeTogether(t, w, callWrite{call: Call{CallID: "bad", Account: a}},
		callWrite{call: Call{CallID: "good", Account: b}, auths: []authorizationWrite{auth}},
		callWrite{call: Call{CallID: "other", Account: b}})
	if !errors.Is(errs[0], errDecisionConflict) || errs[1] != nil || errs[2] != nil {
		t.Fatalf("results %v, want only the bad call failed", errs)
	}
	if _, ok := s.calls["good"]; !ok {
		t.Fatal("the good call was not stored")
	}
	if _, ok := s.authorizations["t:b:good/0"]; !ok {
		t.Fatalf("authorizations %v, want the good call's stored with it", s.authorizations)
	}
	if _, ok := s.calls["bad"]; ok {
		t.Fatal("the bad call was stored")
	}
	if !w.unstored("bad") || w.unstored("good") || w.unstored("other") {
		t.Fatal("want only the bad call held as unstored")
	}
}

// A call that cannot be let go fails alone: the other calls let go in the same write are.
func TestACallThatCannotBeLetGoFailsOnlyItself(t *testing.T) {
	s := newFakeCreditStore()
	ref := contract.AccountRef{Tenant: "t", Account: "a"}
	for _, id := range []string{"c1", "c2", "c3"} {
		s.calls[id] = Call{CallID: id, Account: ref}
	}
	s.failDeletes = 1
	w := newCallWriter(s, nil)
	errs := writeTogether(t, w, callWrite{call: s.calls["c1"], delete: true},
		callWrite{call: s.calls["c2"], delete: true}, callWrite{call: s.calls["c3"], delete: true})
	if errs[0] == nil || errs[1] != nil || errs[2] != nil {
		t.Fatalf("results %v, want only the first delete failed", errs)
	}
	if _, ok := s.calls["c1"]; !ok || len(s.calls) != 1 {
		t.Fatalf("calls %v, want only c1 left", s.calls)
	}
}

// A write that fails as a whole (Redis unreachable) fails each of its calls.
func TestAWriteThatFailsWholeFailsEachOfItsCalls(t *testing.T) {
	s := newFakeCreditStore()
	s.failPuts = 1
	w := newCallWriter(s, nil)
	ref := contract.AccountRef{Tenant: "t", Account: "a"}
	errs := writeTogether(t, w, callWrite{call: Call{CallID: "c1", Account: ref}},
		callWrite{call: Call{CallID: "c2", Account: ref}})
	if errs[0] == nil || errs[1] == nil || !w.unstored("c1") || !w.unstored("c2") {
		t.Fatalf("results %v, want both failed and held as unstored", errs)
	}
}

// A call whose record cannot be read is left out of the load, the other accounts' calls loaded.
func TestACallThatCannotBeReadIsLeftOutOfTheLoad(t *testing.T) {
	f := newCreditFixture(t)
	s := f.credit.Store.(*fakeCreditStore)
	ref := contract.AccountRef{Tenant: "t", Account: "a"}
	s.calls["c1"] = Call{CallID: "c1", Account: ref}
	s.unreadable = []string{"bad"}
	err := f.credit.Load(t.Context())
	var u *UnreadableCalls
	if !errors.As(err, &u) || len(u.IDs) != 1 || u.IDs[0] != "bad" {
		t.Fatalf("load: %v, want the bad call named", err)
	}
	if a := f.credit.accounts[ref]; a == nil || a.calls["c1"] == nil {
		t.Fatal("the readable call was not loaded")
	}
}
