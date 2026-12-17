// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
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

	mu      sync.Mutex
	pending map[string]callWrite // by call id
	order   []string             // pending call ids, in the order first asked
	busy    bool
	// writing are the calls of the write under way
	writing map[string]bool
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
}

// authorizationWrite is a session's authorization to keep (CreditStore.PutAuthorization).
type authorizationWrite struct {
	ref     contract.AccountRef
	session string
	seq     int
	z       Authorization
	keep    time.Duration
}

// callPutter is a CreditStore that writes many calls, and authorizations with them, in one atomic round trip.
type callPutter interface {
	PutCalls(ctx context.Context, calls []Call, auths []authorizationWrite) error
}

func newCallWriter(store CreditStore, refence func(context.Context) error) *callWriter {
	return &callWriter{store: store, refence: refence, pending: map[string]callWrite{}, writing: map[string]bool{},
		failed: map[string]bool{}}
}

func (w *callWriter) put(ctx context.Context, c Call) error { return w.write(ctx, callWrite{call: c}) }

func (w *callWriter) delete(ctx context.Context, c Call, keep time.Duration) error {
	return w.write(ctx, callWrite{call: c, delete: true, keep: keep})
}

// unstored tells whether what the credit holds of a call may not be stored yet: its write is pending, under way or
// failed. A decision asked again is answered only once it is stored, so it is written again (and waited for) first.
func (w *callWriter) unstored(callID string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, pending := w.pending[callID]
	return pending || w.writing[callID] || w.failed[callID]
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

// wait waits for a write enqueued.
func wait(ctx context.Context, done <-chan error) error {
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
	} else {
		w.order = append(w.order, cw.call.CallID)
	}
	cw.done = append(cw.done, done)
	w.pending[cw.call.CallID] = cw
	if !w.busy {
		w.busy = true
		go w.run()
	}
	w.mu.Unlock()
	return done
}

// run writes what is pending until nothing is.
func (w *callWriter) run() {
	for {
		w.mu.Lock()
		if len(w.order) == 0 {
			w.busy = false
			for _, ch := range w.idle {
				close(ch)
			}
			w.idle = nil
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
			w.writing[id] = true
		}
		w.mu.Unlock()
		err := w.store1(batch)
		if fenced(err) && w.refence != nil { // Redis lost the fence: raised again only while the lease is ours
			if err = w.refence(context.Background()); err == nil {
				err = w.store1(batch)
			}
		}
		w.mu.Lock()
		for _, cw := range batch {
			delete(w.writing, cw.call.CallID)
			if err != nil {
				w.failed[cw.call.CallID] = true
			} else {
				delete(w.failed, cw.call.CallID)
			}
		}
		w.mu.Unlock()
		for _, cw := range batch {
			for _, done := range cw.done {
				done <- err
			}
		}
	}
}

// store1 stores one batch: the puts in one round trip when the store can, then the deletes.
func (w *callWriter) store1(batch []callWrite) error {
	ctx, cancel := context.WithTimeout(context.Background(), callWriteTimeout)
	defer cancel()
	var puts []Call
	var auths []authorizationWrite
	for _, cw := range batch {
		if !cw.delete {
			puts = append(puts, cw.call)
		}
		auths = append(auths, cw.auths...)
	}
	if p, ok := w.store.(callPutter); ok && (len(puts) > 1 || len(auths) > 0) {
		if err := p.PutCalls(ctx, puts, auths); err != nil {
			return err
		}
	} else {
		for _, c := range puts {
			if err := w.store.PutCall(ctx, c); err != nil {
				return err
			}
		}
		for _, a := range auths { // after the calls: an authorization stored stands for its grant stored
			if err := w.store.PutAuthorization(ctx, a.ref, a.session, a.seq, a.z, a.keep); err != nil {
				return err
			}
		}
	}
	for _, cw := range batch {
		if cw.delete {
			if err := w.store.DeleteCall(ctx, cw.call, cw.keep); err != nil {
				return err
			}
		}
	}
	return nil
}
