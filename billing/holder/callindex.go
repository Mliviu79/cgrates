package holder

import "github.com/cgrates/cgrates/billing/contract"

// callIndex finds a running call's account by the call's id, and the calls of other accounts whose wholesale part
// an account pays, without going through every account's calls.
type callIndex struct {
	// owner is the account of each running call, and the payer it is kept under in paid, if any.
	owner map[string]indexed
	// paid holds, by payer, the calls of other accounts that name the payer as their stamped parent.
	paid map[contract.AccountRef]map[string]*Call
	// unstamped holds the calls with a wholesale rate that name no parent: their payer is their account's parent of
	// the moment (payerOf), so they are matched to a payer when it is evaluated.
	unstamped map[string]*Call
}

type indexed struct {
	account contract.AccountRef
	payer   *contract.AccountRef
}

func newCallIndex() callIndex {
	return callIndex{owner: map[string]indexed{}, paid: map[contract.AccountRef]map[string]*Call{},
		unstamped: map[string]*Call{}}
}

// put keeps call, running on its account ref, in the index, in place of a call of the same id. A call's parent and
// wholesale rate stay as they were first seen (stampedParent), so its place under a payer does not change.
func (x callIndex) put(ref contract.AccountRef, call *Call) {
	x.drop(call.CallID)
	in := indexed{account: ref}
	switch {
	case call.Parent != nil && *call.Parent != ref:
		payer := *call.Parent
		in.payer = &payer
		byID, ok := x.paid[payer]
		if !ok {
			byID = map[string]*Call{}
			x.paid[payer] = byID
		}
		byID[call.CallID] = call
	case call.Parent == nil && call.WholesaleRate > 0:
		x.unstamped[call.CallID] = call
	}
	x.owner[call.CallID] = in
}

// drop takes a call out of the index; an unknown call is already out.
func (x callIndex) drop(callID string) {
	in, ok := x.owner[callID]
	if !ok {
		return
	}
	delete(x.owner, callID)
	delete(x.unstamped, callID)
	if in.payer == nil {
		return
	}
	byID := x.paid[*in.payer]
	delete(byID, callID)
	if len(byID) == 0 {
		delete(x.paid, *in.payer)
	}
}
