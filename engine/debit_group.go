// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"slices"
	"sync"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/guardian"
)

// debitGroups queue the debits that share a top account (debitGroupKey): the debits of one account tree, which all
// take that account's lock anyway and so never run side by side. The first debit to find its queue idle leads: it
// takes the queue as it stands and runs each debit in it, one after another, under one acquisition of the locks of
// every account they name, then hands the lead to the first debit queued since. Each debit is still its own
// all-or-nothing write, refused alone, under the locks of all its accounts; only the acquisition is shared, so a tree's
// debits do not hand the top account's lock from one to the next (TigerBeetle's batching, as flat combining). A leader
// runs one batch and leaves: no debit waits on others queued after it.
var debitGroups sync.Map // top account lock id -> *debitGroup

// debitGroup is one top account's queue.
type debitGroup struct {
	mu      sync.Mutex
	queue   []*queuedDebit
	running bool
}

// queuedDebit is one debit in a queue: the account locks and allowances it needs, what it runs under them (given its
// steps' resources) and what that answered.
type queuedDebit struct {
	group      *debitGroup // the group q joined
	lockIDs    []string
	allowances allowanceSet
	run        func([]Resources) (*AmountDebited, error)
	out        *AmountDebited
	err        error
	lead       bool          // set before done is closed: the debit leads the next batch rather than being answered
	done       chan struct{} // closed once answered, or made the leader
}

// debitGroupKey is the top account of a debit taking legs, its last leg's, which groups it with the other debits of
// its tree; empty for a debit without legs, or when money is stored with each debit (the locks are then held across a
// round trip, which a batch would only lengthen). accIDs are the debit's accounts (debitAccountIDs).
func debitGroupKey(d AmountDebit, accIDs []string) string {
	if len(d.Legs) == 0 {
		return ""
	}
	if mw, ok := dm.moneyWriter(); !ok || !defersMoney(mw) {
		return ""
	}
	return accIDs[len(accIDs)-1]
}

// runGrouped runs run under lockIDs and the allowances' locks in key's queue (debitGroups) and answers what it
// answered.
func runGrouped(key string, lockIDs []string, allowances allowanceSet,
	run func([]Resources) (*AmountDebited, error)) (*AmountDebited, error) {
	q := &queuedDebit{lockIDs: lockIDs, allowances: allowances, run: run, done: make(chan struct{})}
	if !joinDebitGroup(key, q) {
		<-q.done
		if !q.lead {
			return q.out, q.err
		}
		q.group.mu.Lock()
	}
	g := q.group
	batch := g.queue // the group is locked and running: take what is queued, q among it
	g.queue = nil
	g.mu.Unlock()
	runDebitBatch(batch, q)
	g.mu.Lock()
	if len(g.queue) == 0 {
		g.running = false
		debitGroups.CompareAndDelete(key, g)
	} else {
		next := g.queue[0]
		next.lead = true
		close(next.done)
	}
	g.mu.Unlock()
	return q.out, q.err
}

// joinDebitGroup queues q in key's group (q.group). It answers true when q leads, the group then locked and marked
// running; false when q waits.
func joinDebitGroup(key string, q *queuedDebit) bool {
	for {
		v, _ := debitGroups.LoadOrStore(key, &debitGroup{})
		g := v.(*debitGroup)
		g.mu.Lock()
		if cur, _ := debitGroups.Load(key); cur != g { // dropped once idle: join the group now in its place
			g.mu.Unlock()
			continue
		}
		q.group = g
		g.queue = append(g.queue, q)
		if g.running {
			g.mu.Unlock()
			return false
		}
		g.running = true
		return true
	}
}

// runDebitBatch runs each debit of batch under the locks of all of them, taken once (the allowances' first, then the
// accounts': nothing takes an account's lock and then a resource's), and answers every one but self, which its own
// caller answers. A debit whose allowances are refused is answered so, alone.
func runDebitBatch(batch []*queuedDebit, self *queuedDebit) {
	answer := func(q *queuedDebit) {
		if q != self {
			close(q.done)
		}
	}
	var sets []allowanceSet
	var stepping []*queuedDebit // the debits with allowance steps, in sets' order
	for _, q := range batch {
		if len(q.allowances.steps) != 0 {
			sets = append(sets, q.allowances)
			stepping = append(stepping, q)
		}
	}
	allowances := make(map[*queuedDebit][]Resources, len(stepping))
	if len(sets) != 0 {
		per, errs, unlock, err := lockAllowanceSets(sets)
		if err != nil {
			for _, q := range batch {
				q.err = err
				answer(q)
			}
			return
		}
		defer unlock()
		for i, q := range stepping {
			if errs[i] != nil {
				q.err = errs[i]
				continue
			}
			allowances[q] = per[i]
		}
	}
	var lockIDs []string
	for _, q := range batch {
		lockIDs = append(lockIDs, q.lockIDs...)
	}
	slices.Sort(lockIDs)
	lockIDs = slices.Compact(lockIDs)
	_ = guardian.Guardian.Guard(func() error {
		for _, q := range batch {
			if q.err == nil {
				q.out, q.err = q.run(allowances[q])
			}
			answer(q)
		}
		return nil
	}, config.CgrConfig().GeneralCfg().LockingTimeout, lockIDs...)
}
