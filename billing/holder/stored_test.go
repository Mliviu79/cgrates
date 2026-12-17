// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// heldPublisher holds the first message's charges unstored until release closes, and tells each send.
type heldPublisher struct {
	*fakePublisher
	release chan struct{}
	sent    chan struct{}
	first   bool
}

func (p *heldPublisher) Charged(ctx context.Context, seq uint64, cs []contract.Charge,
	rated []contract.RatedRecord) (Stored, error) {
	stored, err := p.fakePublisher.Charged(ctx, seq, cs, rated)
	if err != nil {
		return nil, err
	}
	held := !p.first
	p.first = true
	p.sent <- struct{}{}
	if !held {
		return stored, nil
	}
	return func(ctx context.Context) error {
		select {
		case <-p.release:
			return stored(ctx)
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

// A worker applies its next message while the charges of the one before are still being stored, and the position
// passes neither until they are.
func TestTheNextMessageAppliesWhileChargesAreStoredAndThePositionWaitsForThem(t *testing.T) {
	pos := &fakePositions{}
	h := newTestHolder(&fakeEngine{cost: 0.1}, pos)
	out := &heldPublisher{fakePublisher: h.Credit.Out.(*fakePublisher), release: make(chan struct{}),
		sent: make(chan struct{}, 2)}
	h.Credit.Out = out
	d := h.newDispatch(t.Context(), 0)
	defer d.stop()
	for seq, line := range []string{"a", "b"} {
		var m map[string]any
		if err := json.Unmarshal(readFixture(t, "usage.json"), &m); err != nil {
			t.Fatal(err)
		}
		m["line_id"] = "01JF8Z5Q3T/llm/" + line
		data, _ := json.Marshal(m)
		if err := d.submit(job{seq: uint64(seq + 1), subject: contract.SubjectUsage, data: data}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		select {
		case <-out.sent:
		case <-time.After(5 * time.Second):
			t.Fatal("the second message was not applied while the first's charges were unstored")
		}
	}
	mark := func() uint64 {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.mark
	}
	if m := mark(); m != 0 {
		t.Fatalf("mark %d before the first message's charges are stored, want 0", m)
	}
	close(out.release)
	for deadline := time.Now().Add(5 * time.Second); mark() != 2; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("mark %d once stored, want 2", mark())
		}
	}
}

// Charges sent but lost before they were stored are sent again before the message counts as applied.
func TestChargesSentButNotStoredAreSentAgain(t *testing.T) {
	pos := &fakePositions{}
	h := newTestHolder(&fakeEngine{cost: 0.1}, pos)
	out := h.Credit.Out.(*fakePublisher)
	out.failStored = 1
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, readFixture(t, "usage.json")); err != nil {
		t.Fatal(err)
	}
	if len(out.charges) != 1 || pos.applied != 1 {
		t.Fatalf("charges %d, applied %d; want the charge stored once and 1 applied", len(out.charges), pos.applied)
	}
}

// lostAckPublisher never hears the acknowledgement of the first outcome it sends.
type lostAckPublisher struct {
	*fakePublisher
	sends int
}

func (p *lostAckPublisher) Charged(ctx context.Context, seq uint64, cs []contract.Charge,
	rated []contract.RatedRecord) (Stored, error) {
	p.sends++
	stored, err := p.fakePublisher.Charged(ctx, seq, cs, rated)
	if err != nil || p.sends > 1 {
		return stored, err
	}
	return func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}, nil
}

// An outcome whose acknowledgement never comes is sent again after the call timeout, not waited for forever.
func TestAnOutcomeWhoseAckIsLostIsSentAgain(t *testing.T) {
	pos := &fakePositions{}
	h := newTestHolder(&fakeEngine{cost: 0.1}, pos)
	out := &lostAckPublisher{fakePublisher: h.Credit.Out.(*fakePublisher)}
	h.Credit.Out = out
	done := make(chan error, 1)
	go func() { done <- h.handle(t.Context(), 0, 1, contract.SubjectUsage, readFixture(t, "usage.json")) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the holder still waits for an acknowledgement that never comes")
	}
	if out.sends != 2 || pos.applied != 1 {
		t.Fatalf("sends %d, applied %d; want the outcome sent again and 1 applied", out.sends, pos.applied)
	}
}

// lostNoticeAckPublisher never hears the acknowledgement of the first notice it publishes without waiting.
type lostNoticeAckPublisher struct {
	*fakePublisher
	async int
}

func (p *lostNoticeAckPublisher) NotifyAsync(ctx context.Context, n contract.Notice) (Stored, error) {
	p.async++
	if _, err := p.fakePublisher.NotifyAsync(ctx, n); err != nil || p.async > 1 {
		return func(context.Context) error { return nil }, err
	}
	return func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}, nil
}

// An unpriced line's notice is published without waiting, and the message is applied only once it is stored: one
// whose acknowledgement never comes is published again after the call timeout.
func TestANoticeWhoseAckIsLostIsSentAgainBeforeTheMessageIsApplied(t *testing.T) {
	pos := &fakePositions{}
	h := newTestHolder(&fakeEngine{cost: 0.1}, pos)
	h.Sheets.(*fakeSheets).unpriced["card-7/gpt-4o-mini|text_in"] = true
	out := &lostNoticeAckPublisher{fakePublisher: h.Credit.Out.(*fakePublisher)}
	h.Credit.Out = out
	done := make(chan error, 1)
	go func() { done <- h.handle(t.Context(), 0, 1, contract.SubjectUsage, readFixture(t, "usage.json")) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the holder still waits for a notice acknowledgement that never comes")
	}
	var unpriced int
	for _, n := range out.notices {
		if n.Kind == contract.NoticeUsageUnpriced {
			unpriced++
		}
	}
	if out.async != 1 || unpriced != 2 || pos.applied != 1 {
		t.Fatalf("published %d async, %d unpriced notices, applied %d; want the notice sent again and 1 applied",
			out.async, unpriced, pos.applied)
	}
}
