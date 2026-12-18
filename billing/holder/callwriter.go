// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// maxCallWrites bounds the calls one write takes; the rest go in the next.
const maxCallWrites = 256

// callWriteTimeout bounds one write of the calls.
const callWriteTimeout = 10 * time.Second

// callWriter writes the credit's calls (CreditStore.PutCall, DeleteCall) as a group commit: a write waits until one
// holding it is stored, and the writes asked while one is under way go together in the next, with no timer. A call
// written again before its write went keeps only its last state, so the calls are stored in the order they changed.
type callWriter struct {
	store CreditStore
	// refence raises the fence again once a write was refused as fenced (Credit.Refence); nil: the write fails
	refence func(context.Context) error
	// journal puts each stored write that carries a decision on the stream before its write is done (Credit.Journal)
	journal Journal

	mu      sync.Mutex
	pending map[string]callWrite // by call id
	order   []string             // pending call ids, in the order first asked
	busy    bool                 // the loop runs (run), or writes wait for their journal (inflight)
	running bool                 // the loop runs
	// inflight are the batches stored and waiting for their journal; last is closed once the last of them is done, so
	// they are done in the order they were stored
	inflight int
	last     chan struct{}
	// writing are the calls of the writes under way (stored, or waiting for their journal), by how many
	writing map[string]int
	// idle are closed once nothing is pending or under way (drain)
	idle []chan struct{}
	// failed are the calls whose last write failed: their state in the credit may be ahead of what is stored
	failed map[string]bool
}

type callWrite struct {
	call   Call
	delete bool
	keep   time.Duration
	done   []chan error // the writes this one stores: a call's later state holds its earlier one
	// auths are authorizations stored in the same write as the call (Authorize's decision with its grant)
	auths []authorizationWrite
	// journaled: the write carries a decision about to be answered (a grant, the lines an authorization holds): it is
	// done once journaled too
	journaled bool
}

// Journal puts a decision on the input stream (contract.SubjectDecision); the Stored it returns waits until the
// stream holds it.
type Journal interface {
	Journal(ctx context.Context, d contract.Decision) (Stored, error)
}

// journalAuth is an authorization as a decision journals it.
type journalAuth struct {
	Ref     contract.AccountRef `json:"ref"`
	Session string              `json:"session"`
	Seq     int                 `json:"seq"`
	Z       Authorization       `json:"z"`
	KeepMS  int64               `json:"keep_ms,omitempty"`
}

// decisionOf is the journal record of a write: the call as written and its authorizations.
func decisionOf(cw callWrite) (contract.Decision, error) {
	call, err := json.Marshal(cw.call)
	if err != nil {
		return contract.Decision{}, err
	}
	d := contract.Decision{V: contract.Version, Tenant: cw.call.Account.Tenant, Account: cw.call.Account.Account,
		CallID: cw.call.CallID, Call: call}
	if len(cw.auths) > 0 {
		as := make([]journalAuth, len(cw.auths))
		for i, a := range cw.auths {
			as[i] = journalAuth{Ref: a.ref, Session: a.session, Seq: a.seq, Z: a.z, KeepMS: max(a.keep.Milliseconds(), 0)}
		}
		if d.Auths, err = json.Marshal(as); err != nil {
			return contract.Decision{}, err
		}
	}
	return d, nil
}

// authsOf reads the authorizations a decision journaled.
func authsOf(d *contract.Decision) ([]authorizationWrite, error) {
	if len(d.Auths) == 0 {
		return nil, nil
	}
	var as []journalAuth
	if err := json.Unmarshal(d.Auths, &as); err != nil {
		return nil, err
	}
	out := make([]authorizationWrite, len(as))
	for i, a := range as {
		out[i] = authorizationWrite{ref: a.Ref, session: a.Session, seq: a.Seq, z: a.Z,
			keep: time.Duration(a.KeepMS) * time.Millisecond}
	}
	return out, nil
}

// authorizationWrite is a session's authorization to keep (CreditStore.PutAuthorization).
type authorizationWrite struct {
	ref     contract.AccountRef
	session string
	seq     int
	z       Authorization
	keep    time.Duration
}

// callPut is one entry of a combined write (callPutter): a call to store (nil for none, as for a call let go) and the
// authorizations decided with it, written together or not at all.
type callPut struct {
	call  *Call
	auths []authorizationWrite
}

// callPutter is a CreditStore that writes many entries in one round trip, each whole or not at all on its own: one
// entry left out (failed, one error per entry asked, nil when written) leaves the others written, so an account's
// calls never fail for another's. err is the round trip's own failure: nothing was written.
type callPutter interface {
	PutCalls(ctx context.Context, puts []callPut) (failed []error, err error)
}

func newCallWriter(store CreditStore, refence func(context.Context) error) *callWriter {
	return &callWriter{store: store, refence: refence, pending: map[string]callWrite{}, writing: map[string]int{},
		failed: map[string]bool{}}
}

func (w *callWriter) put(ctx context.Context, c Call) error { return w.write(ctx, callWrite{call: c}) }

// putJournaled writes a call holding a decision about to be answered: done once stored and journaled.
func (w *callWriter) putJournaled(ctx context.Context, c Call) error {
	return w.write(ctx, callWrite{call: c, journaled: true})
}

func (w *callWriter) delete(ctx context.Context, c Call, keep time.Duration) error {
	return w.write(ctx, callWrite{call: c, delete: true, keep: keep})
}

// unstored tells whether what the credit holds of a call may not be stored yet: its write is pending, under way or
// failed. A decision asked again is answered only once it is stored, so it is written again (and waited for) first.
func (w *callWriter) unstored(callID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, pending := w.pending[callID]
	return pending || w.writing[callID] > 0 || w.failed[callID]
}

// stored says every call's state in the credit is what is stored, as once the calls are read back (Credit.Load):
// none is behind its write any more.
func (w *callWriter) stored() {
	w.mu.Lock()
	clear(w.failed)
	w.mu.Unlock()
}

// drain waits until every write asked so far is stored or failed. One draining under the lock writes are enqueued
// under (Credit.mu) sees no new ones start meanwhile.
func (w *callWriter) drain(ctx context.Context) error {
	w.mu.Lock()
	if !w.busy {
		w.mu.Unlock()
		return nil
	}
	idle := make(chan struct{})
	w.idle = append(w.idle, idle)
	w.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *callWriter) write(ctx context.Context, cw callWrite) error {
	return wait(ctx, w.enqueue(cw))
}

// wait waits for a write enqueued; nil is none.
func wait(ctx context.Context, done <-chan error) error {
	if done == nil {
		return nil
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// enqueue asks for a write without waiting for it: the order calls are enqueued in is the order of their states,
// so one enqueues under the lock its state was changed under, and waits after letting it go.
func (w *callWriter) enqueue(cw callWrite) <-chan error {
	done := make(chan error, 1)
	w.mu.Lock()
	if was, ok := w.pending[cw.call.CallID]; ok {
		cw.done = was.done
		cw.auths = append(was.auths, cw.auths...)
		cw.journaled = cw.journaled || was.journaled && !cw.delete
	} else {
		w.order = append(w.order, cw.call.CallID)
	}
	cw.done = append(cw.done, done)
	w.pending[cw.call.CallID] = cw
	if !w.running {
		w.busy, w.running = true, true
		go w.run()
	}
	w.mu.Unlock()
	return done
}

// maxJournalWaits bounds the batches stored and waiting for their journal: the next batch is stored meanwhile.
const maxJournalWaits = 16

// run writes what is pending until nothing is. A batch stored waits for its journal apart, in order, while the next
// is stored.
func (w *callWriter) run() {
	for {
		w.mu.Lock()
		if len(w.order) == 0 {
			w.running = false
			w.idleIfDone()
			w.mu.Unlock()
			return
		}
		n := min(len(w.order), maxCallWrites)
		ids := w.order[:n:n]
		w.order = w.order[n:]
		batch := make([]callWrite, len(ids))
		for i, id := range ids {
			batch[i] = w.pending[id]
			delete(w.pending, id)
			w.writing[id]++
		}
		w.mu.Unlock()
		errs := w.store1(batch)
		if w.refence != nil && slices.ContainsFunc(errs, fenced) { // Redis lost the fence: raised again only while the lease is ours
			if err := w.refence(context.Background()); err == nil {
				var again []callWrite
				var at []int
				for i, err := range errs {
					if fenced(err) {
						again, at = append(again, batch[i]), append(at, i)
					}
				}
				for j, err := range w.store1(again) {
					errs[at[j]] = err
				}
			}
		}
		sent := w.journal1(batch, errs)
		w.mu.Lock()
		for w.inflight >= maxJournalWaits {
			last := w.last
			w.mu.Unlock()
			<-last
			w.mu.Lock()
		}
		prev, mine := w.last, make(chan struct{})
		w.last = mine
		w.inflight++
		w.mu.Unlock()
		go w.finish(batch, errs, sent, prev, mine)
	}
}

// finish waits for a batch's journal, then, once the batch stored before it is done, tells its writes.
func (w *callWriter) finish(batch []callWrite, errs []error, sent []Stored, prev <-chan struct{},
	mine chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), callWriteTimeout)
	for i, s := range sent {
		if s == nil {
			continue
		}
		if err := s(ctx); err != nil {
			errs[i] = fmt.Errorf("journal the decision of call %s: %w", batch[i].call.CallID, err)
		}
	}
	cancel()
	if prev != nil {
		<-prev
	}
	w.mu.Lock()
	for i, cw := range batch {
		id := cw.call.CallID
		if w.writing[id]--; w.writing[id] <= 0 {
			delete(w.writing, id)
		}
		if errs[i] != nil {
			w.failed[id] = true
		} else {
			delete(w.failed, id)
		}
	}
	w.inflight--
	close(mine)
	if w.last == mine {
		w.last = nil
	}
	w.idleIfDone()
	w.mu.Unlock()
	for i, cw := range batch {
		for _, done := range cw.done {
			done <- errs[i]
		}
	}
}

// idleIfDone ends busy once the loop stopped and no batch waits for its journal: drain's waits end. Under w.mu.
func (w *callWriter) idleIfDone() {
	if w.running || w.inflight > 0 {
		return
	}
	w.busy = false
	for _, ch := range w.idle {
		close(ch)
	}
	w.idle = nil
}

// journal1 sends the decisions of a batch's writes stored (errs nil), all together; finish waits for them: a write
// whose decision the stream does not hold fails, so it is not answered, and is written and journaled again before it
// is answered again (unstored).
func (w *callWriter) journal1(batch []callWrite, errs []error) []Stored {
	if w.journal == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), callWriteTimeout)
	defer cancel()
	sent := make([]Stored, len(batch))
	for i, cw := range batch {
		if errs[i] != nil || !cw.journaled || cw.delete {
			continue
		}
		d, err := decisionOf(cw)
		if err == nil {
			sent[i], err = w.journal.Journal(ctx, d)
		}
		if err != nil {
			errs[i] = fmt.Errorf("journal the decision of call %s: %w", cw.call.CallID, err)
		}
	}
	return sent
}

// store1 stores one batch and says how each of its writes went: the puts in one round trip when the store can, then
// the deletes. Each write fails on its own: one call's failure never fails another's.
func (w *callWriter) store1(batch []callWrite) []error {
	ctx, cancel := context.WithTimeout(context.Background(), callWriteTimeout)
	defer cancel()
	errs := make([]error, len(batch))
	var puts []callPut
	var at []int // puts' writes in the batch
	calls, auths := 0, false
	for i, cw := range batch {
		if cw.delete && len(cw.auths) == 0 {
			continue
		}
		p := callPut{auths: cw.auths}
		auths = auths || len(cw.auths) > 0
		if !cw.delete {
			c := cw.call
			p.call = &c
			calls++
		}
		puts, at = append(puts, p), append(at, i)
	}
	if pp, ok := w.store.(callPutter); ok && (calls > 1 || auths) {
		failed, err := pp.PutCalls(ctx, puts)
		for j, i := range at {
			if err != nil {
				errs[i] = err
			} else {
				errs[i] = failed[j]
			}
		}
	} else {
		for j, i := range at {
			if c := puts[j].call; c != nil {
				errs[i] = w.store.PutCall(ctx, *c)
			}
			for _, a := range puts[j].auths { // after the call: an authorization stored stands for its grant stored
				if errs[i] != nil {
					break
				}
				errs[i] = w.store.PutAuthorization(ctx, a.ref, a.session, a.seq, a.z, a.keep)
			}
		}
	}
	for i, cw := range batch {
		if cw.delete && errs[i] == nil {
			errs[i] = w.store.DeleteCall(ctx, cw.call, cw.keep)
		}
	}
	return errs
}
