package holder

import (
	"testing"

	"github.com/cgrates/cgrates/billing/contract"
)

// A payer sees the calls of other accounts stamped with it, each once however often the call is kept again, and
// not after the call is settled; a call stamped with its own account is no other account's to pay.
func TestAPayerFindsTheCallsStampedWithIt(t *testing.T) {
	c := &Credit{accounts: map[contract.AccountRef]*account{}, calls: newCallIndex()}
	reseller := contract.AccountRef{Tenant: "platform", Account: "r-1"}
	child := contract.AccountRef{Tenant: "r-1", Account: "acme"}
	c.accounts[child] = &account{calls: map[string]*Call{}}
	call := &Call{CallID: "c1", Account: child, Parent: &reseller, WholesaleRate: 0.01}
	c.calls.put(child, call)
	c.calls.put(child, call)
	c.calls.put(reseller, &Call{CallID: "c2", Account: reseller, Parent: &reseller})
	if got := c.paidBy(reseller); len(got) != 1 || got[0] != call {
		t.Fatalf("paid by the reseller: %v, want call c1 once", got)
	}
	if in, ok := c.calls.owner["c1"]; !ok || in.account != child {
		t.Fatalf("owner of c1: %+v %v", in, ok)
	}
	c.calls.drop("c1")
	if got := c.paidBy(reseller); len(got) != 0 {
		t.Fatalf("paid by the reseller after the call settled: %v", got)
	}
	if _, ok := c.calls.paid[reseller]; ok {
		t.Fatal("an empty payer is kept")
	}
}

// A call with a wholesale rate and no stamped parent is paid by its account's parent of the moment: moving the
// account moves the call with it.
func TestAnUnstampedCallFollowsItsAccountsParent(t *testing.T) {
	c := &Credit{accounts: map[contract.AccountRef]*account{}, calls: newCallIndex()}
	first := contract.AccountRef{Tenant: "platform", Account: "r-1"}
	second := contract.AccountRef{Tenant: "platform", Account: "r-2"}
	child := contract.AccountRef{Tenant: "r-1", Account: "acme"}
	a := &account{calls: map[string]*Call{}, parent: &first}
	c.accounts[child] = a
	call := &Call{CallID: "c1", Account: child, WholesaleRate: 0.01}
	a.calls[call.CallID] = call
	c.calls.put(child, call)
	if got := c.paidBy(first); len(got) != 1 {
		t.Fatalf("paid by the first parent: %v", got)
	}
	a.parent = &second
	if got := c.paidBy(first); len(got) != 0 {
		t.Fatalf("paid by the old parent after the move: %v", got)
	}
	if got := c.paidBy(second); len(got) != 1 {
		t.Fatalf("paid by the new parent: %v", got)
	}
}
