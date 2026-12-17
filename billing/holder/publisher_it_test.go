//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func outcomesStream(t *testing.T, name string) (*nats.Conn, jetstream.JetStream, jetstream.Stream) {
	t.Helper()
	ctx := context.Background()
	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{"billing.out.>"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = js.DeleteStream(context.Background(), name) })
	return nc, js, stream
}

// storedOutcomes reads every outcome the stream holds, by sequence, and how many messages held them.
func storedOutcomes(t *testing.T, stream jetstream.Stream) (map[uint64]contract.Outcome, int) {
	t.Helper()
	ctx := context.Background()
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	out := map[uint64]contract.Outcome{}
	for seq := info.State.FirstSeq; info.State.Msgs > 0 && seq <= info.State.LastSeq; seq++ {
		m, err := stream.GetMsg(ctx, seq)
		if err != nil {
			t.Fatal(err)
		}
		var os contract.Outcomes
		if err := json.Unmarshal(m.Data, &os); err != nil {
			t.Fatalf("message %d: %v", seq, err)
		}
		for _, o := range os.Outcomes {
			if _, ok := out[o.Seq]; ok {
				t.Fatalf("outcome %d stored twice", o.Seq)
			}
			out[o.Seq] = o
		}
	}
	return out, int(info.State.Msgs)
}

// Outcomes sent side by side are stored in fewer messages than outcomes, each once and whole, and each one's wait
// ends once its message is stored; a lone outcome is stored at once, alone.
func TestOutcomesAreStoredTogetherAndEachOnce(t *testing.T) {
	nc, js, stream := outcomesStream(t, "BILLING_OUT_GROUP_IT")
	p := running(t, &NATSPublisher{Conn: nc, JS: js})
	ctx := context.Background()

	lone, err := p.Charged(ctx, 1, []contract.Charge{{V: 1, Key: "lone", Cost: "1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := lone(ctx); err != nil {
		t.Fatal(err)
	}
	if got, msgs := storedOutcomes(t, stream); len(got) != 1 || msgs != 1 {
		t.Fatalf("a lone outcome: %d outcomes in %d messages, want 1 in 1", len(got), msgs)
	}

	const n = 2000
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for w := range 16 {
		wg.Go(func() {
			for seq := uint64(2 + w); seq < 2+n; seq += 16 {
				stored, err := p.Charged(ctx, seq, []contract.Charge{{V: 1, Key: "c", Cost: "1"}},
					[]contract.RatedRecord{{ID: "r", Data: json.RawMessage(`{"a":1}`)}})
				if err == nil {
					err = stored(ctx)
				}
				if err != nil {
					errs <- err
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	got, msgs := storedOutcomes(t, stream)
	if len(got) != n+1 {
		t.Fatalf("%d outcomes stored, want %d", len(got), n+1)
	}
	if msgs >= n {
		t.Fatalf("%d outcomes in %d messages: not stored together", n+1, msgs)
	}
	for seq := uint64(2); seq < 2+n; seq++ {
		if o := got[seq]; len(o.Charges) != 1 || len(o.Rated) != 1 || string(o.Rated[0].Data) != `{"a":1}` {
			t.Fatalf("outcome %d stored as %+v", seq, o)
		}
	}
	t.Logf("%d outcomes in %d messages", n+1, msgs)
}

// An outcome whose commits stopped before it was stored is never told stored: its message is applied again.
func TestAnOutcomeNotCommittedIsNotStored(t *testing.T) {
	nc, js, _ := outcomesStream(t, "BILLING_OUT_STOP_IT")
	p := &NATSPublisher{Conn: nc, JS: js} // no commits running
	ctx := context.Background()
	stored, err := p.Charged(ctx, 1, []contract.Charge{{V: 1, Key: "k", Cost: "1"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := stored(waitCtx); err == nil {
		t.Fatal("an outcome never committed was told stored")
	}
}

// A commit whose outcomes differ from one stored before is stored too, even with the same sequences: after a restart
// a message decided again (or a lane holding other messages) gives other outcomes, and dropping them as duplicates
// would lose charges. The very same commit sent again is stored once.
func TestACommitIsADuplicateOnlyWhenItsOutcomesAreTheSame(t *testing.T) {
	nc, js, stream := outcomesStream(t, "BILLING_OUT_SAME_IT")
	p := &NATSPublisher{Conn: nc, JS: js}
	ctx := context.Background()
	batch := func(key string) []queuedOutcome {
		var b []queuedOutcome
		for seq := uint64(1); seq <= 3; seq++ {
			data, err := json.Marshal(contract.Outcome{V: contract.Version, Seq: seq,
				Charges: []contract.Charge{{V: 1, Key: key, Cost: "1"}}})
			if err != nil {
				t.Fatal(err)
			}
			b = append(b, queuedOutcome{seq: seq, data: data, done: make(chan error, 1)})
		}
		return b
	}
	slots := make(chan struct{}, 1)
	for _, key := range []string{"first", "first", "decided again"} {
		b := batch(key)
		var acks sync.WaitGroup
		slots <- struct{}{}
		p.commit(ctx, b, slots, &acks)
		acks.Wait()
		for _, o := range b {
			if err := <-o.done; err != nil {
				t.Fatal(err)
			}
		}
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.Msgs != 2 {
		t.Fatalf("%d commits stored, want 2 (the first once, the one decided again)", info.State.Msgs)
	}
}
