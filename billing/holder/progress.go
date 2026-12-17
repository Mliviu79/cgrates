// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// DefaultGrantWait is how long a grant or reservation waits for the usage published before it to apply: half the
// runtime's 3 s bound on a grant request, so a refusal with RefusedRetry comes back in time to be asked again.
const DefaultGrantWait = 1500 * time.Millisecond

// progress is the stream position the holder applied up to, which credit decisions wait on.
type progress struct {
	mu      sync.Mutex
	applied uint64
	moved   chan struct{} // closed when applied moves
}

// set records seq as applied: after each message, and when the stream is read again from a stored position.
func (p *progress) set(seq uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applied = seq
	if p.moved != nil {
		close(p.moved)
		p.moved = nil
	}
}

// reach waits until the holder applied up to seq, and reports whether it did before ctx ended.
func (p *progress) reach(ctx context.Context, seq uint64) bool {
	for {
		p.mu.Lock()
		if p.applied >= seq {
			p.mu.Unlock()
			return true
		}
		if p.moved == nil {
			p.moved = make(chan struct{})
		}
		moved := p.moved
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-moved:
		}
	}
}

// caughtUp waits until every input message published before it was called has applied, for at most the holder's
// grant wait (R1 of doc 36 § 8: a credit decision sees the usage queued before it). It reports false when the
// holder is behind for longer, as when the message at its head keeps failing: the decision is then refused with
// RefusedRetry, never answered from a state that queued usage may already have spent.
func (h *Holder) caughtUp(ctx context.Context) (bool, error) {
	wait := h.GrantWait
	if wait <= 0 {
		wait = DefaultGrantWait
	}
	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	last, err := h.Stream.GetLastMsgForSubject(ctx, InputSubjects)
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return true, nil
	}
	if err != nil {
		if ctx.Err() != nil {
			return false, nil
		}
		return false, err
	}
	return h.progress.reach(ctx, last.Sequence), nil
}
