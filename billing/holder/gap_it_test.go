//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// A holder whose next message is gone from the stream stops rather than skipping it: messages 1 and 2 were dropped,
// so a holder that applied none or only 1 stops with ErrStreamGap, one that applied 2 goes on.
func TestAHolderStopsWhenItsNextMessageIsGone(t *testing.T) {
	ctx := t.Context()
	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	const name = "BILLING_GAP_IT"
	if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{"gapit.>"}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), name)
	for range 3 {
		if _, err := js.Publish(ctx, "gapit.m", []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	if err := stream.Purge(ctx, jetstream.WithPurgeSequence(3)); err != nil { // 1 and 2 are gone
		t.Fatal(err)
	}
	for applied, want := range map[uint64]uint64{0: 3, 1: 3, 2: 0, 3: 0} {
		first, err := streamGap(ctx, stream, applied)
		if err != nil || first != want {
			t.Fatalf("applied %d: gap at %d (%v), want %d", applied, first, err, want)
		}
	}
	if first, err := streamGap(ctx, stream, 5); err != nil || first != 3 { // a stream made again under position 5
		t.Fatalf("applied 5 of a stream ending at 3: gap at %d (%v), want 3", first, err)
	}
	h := &Holder{Stream: stream, Positions: &fakePositions{}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := h.consume(ctx); !errors.Is(err, ErrStreamGap) {
		t.Fatalf("consume = %v, want %v", err, ErrStreamGap)
	}
}
