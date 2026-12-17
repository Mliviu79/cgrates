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

// progress is how far the holder read and applied the stream, overall and by payer tree, which credit decisions wait
// on: a decision for a tree waits for that tree's messages, not for the whole stream (doc 36 § 8.3 R1).
type progress struct {
	mu      sync.Mutex
	applied uint64 // every message up to it applied
	read    uint64 // every message up to it read and handed to a worker
	// pending holds by tree the sequences read and not applied yet, in stream order; alone holds those of messages
	// whose trees are not known, which every tree waits for.
	pending map[string][]uint64
	alone   []uint64
	moved   chan struct{} // closed when anything above changes
}

// start begins a reading of the stream from seq, everything up to which is applied.
func (p *progress) start(seq uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applied, p.read, p.pending, p.alone = seq, seq, map[string][]uint64{}, nil
	p.changed()
}

// readOne records a message read, with its trees (none: not known).
func (p *progress) readOne(seq uint64, trees []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pending == nil {
		p.pending = map[string][]uint64{}
	}
	if len(trees) == 0 {
		p.alone = append(p.alone, seq)
	}
	for _, t := range trees {
		p.pending[t] = append(p.pending[t], seq)
	}
	p.read = max(p.read, seq)
	p.changed()
}

// applyOne records a message read with readOne as applied.
func (p *progress) applyOne(seq uint64, trees []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(trees) == 0 {
		p.alone = drop(p.alone, seq)
	}
	for _, t := range trees {
		if p.pending[t] = drop(p.pending[t], seq); len(p.pending[t]) == 0 {
			delete(p.pending, t)
		}
	}
	p.changed()
}

// drop takes seq out of seqs: a tree's messages apply in order, so it is nearly always the first.
func drop(seqs []uint64, seq uint64) []uint64 {
	for i, s := range seqs {
		if s == seq {
			return append(seqs[:i], seqs[i+1:]...)
		}
	}
	return seqs
}

// set records everything up to seq as applied.
func (p *progress) set(seq uint64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.applied = seq
	p.changed()
}

func (p *progress) changed() {
	if p.moved != nil {
		close(p.moved)
		p.moved = nil
	}
}

// waitFor waits until done holds, checked with p.mu held each time progress changes, and reports whether it did
// before ctx ended.
func (p *progress) waitFor(ctx context.Context, done func() bool) bool {
	for {
		p.mu.Lock()
		if done() {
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

// reach waits until the holder applied up to seq, and reports whether it did before ctx ended.
func (p *progress) reach(ctx context.Context, seq uint64) bool {
	return p.waitFor(ctx, func() bool { return p.applied >= seq })
}

// readUpTo waits until the holder read up to seq, or applied it.
func (p *progress) readUpTo(ctx context.Context, seq uint64) bool {
	return p.waitFor(ctx, func() bool { return p.read >= seq || p.applied >= seq })
}

// treesReach waits until every message up to seq of trees, and every one up to seq whose trees are not known, has
// applied; the messages up to seq must have been read (readUpTo).
func (p *progress) treesReach(ctx context.Context, seq uint64, trees []string) bool {
	return p.waitFor(ctx, func() bool {
		if p.applied >= seq {
			return true
		}
		if len(p.alone) > 0 && p.alone[0] <= seq {
			return false
		}
		for _, t := range trees {
			if q := p.pending[t]; len(q) > 0 && q[0] <= seq {
				return false
			}
		}
		return true
	})
}

// caughtUp waits until every input message of trees published before it was called has applied, for at most the
// holder's grant wait (R1 of doc 36 § 8: a credit decision sees the usage queued before it for its payers). trees
// names the decision's payer trees once the messages before it are read (with no trees, the whole stream is waited
// for). It reports false when the holder is behind for longer, as when the message at a tree's head keeps failing:
// the decision is then refused with RefusedRetry, never answered from a state that queued usage may already have
// spent.
func (h *Holder) caughtUp(ctx context.Context, trees func(context.Context) ([]string, error)) (bool, error) {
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
	if trees == nil {
		return h.progress.reach(ctx, last.Sequence), nil
	}
	// the trees are named once the messages before are read: a change of parent among them is applied by then
	if !h.progress.readUpTo(ctx, last.Sequence) {
		return false, nil
	}
	names, err := trees(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return false, nil
		}
		return false, err
	}
	if len(names) == 0 {
		return h.progress.reach(ctx, last.Sequence), nil
	}
	return h.progress.treesReach(ctx, last.Sequence, names), nil
}
