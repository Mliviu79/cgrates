//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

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
		first, _, err := streamGap(ctx, stream, applied, "")
		if err != nil || first != want {
			t.Fatalf("applied %d: gap at %d (%v), want %d", applied, first, err, want)
		}
	}
	if first, _, err := streamGap(ctx, stream, 5, ""); err != nil || first != 3 { // a stream made again under position 5
		t.Fatalf("applied 5 of a stream ending at 3: gap at %d (%v), want 3", first, err)
	}
	h := &Holder{Stream: stream, Positions: &fakePositions{}, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := h.consume(ctx); !errors.Is(err, ErrStreamGap) {
		t.Fatalf("consume = %v, want %v", err, ErrStreamGap)
	}
}

// gapStream makes the stream name on the holder's input subjects anew with n messages the holder refuses (a subject
// it does not know), so a holder reads and passes them with nothing else set up.
func gapStream(t *testing.T, js jetstream.JetStream, name string, n int) jetstream.Stream {
	t.Helper()
	ctx := t.Context()
	if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{InputSubjects}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { js.DeleteStream(context.Background(), name) })
	for range n {
		if _, err := js.Publish(ctx, "billing.in.gapit", []byte("{}")); err != nil {
			t.Fatal(err)
		}
	}
	return stream
}

func gapJetStream(t *testing.T) jetstream.JetStream {
	t.Helper()
	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	return js
}

// consumeUntil runs h.consume until the position reaches applied or the holder stops, and returns why it stopped
// (nil when it reached applied).
func consumeUntil(t *testing.T, h *Holder, pos *fakePositions, applied uint64) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.consume(ctx) }()
	for {
		select {
		case err := <-done:
			return err
		case <-time.After(20 * time.Millisecond):
		}
		if got, _ := pos.Applied(ctx); got >= applied {
			cancel()
			<-done
			return nil
		}
	}
}

// A position kept with another stream (the stream was made again while the holder was down) stops the holder, even
// though the new stream reaches past the position: its messages up to the position were never applied. With
// -accept-gap the holder starts at the new stream's first message, not after the old position.
func TestAHolderStopsOnAStreamMadeAgainUnderItsPosition(t *testing.T) {
	js := gapJetStream(t)
	stream := gapStream(t, js, "BILLING_REMADE_IT", 5)
	pos := &fakePositions{applied: 3, stream: "1"} // kept with a stream made at another time
	h := &Holder{Stream: stream, Positions: pos, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := h.consume(t.Context()); !errors.Is(err, ErrStreamGap) {
		t.Fatalf("consume = %v, want %v", err, ErrStreamGap)
	}
	h.AcceptGap = true
	if err := consumeUntil(t, h, pos, 5); err != nil {
		t.Fatal(err)
	}
	pos.mu.Lock()
	defer pos.mu.Unlock()
	if len(pos.refused) != 5 || pos.refused[0].Seq != 1 {
		t.Fatalf("with -accept-gap the holder read %d messages from %v, want all 5 from 1", len(pos.refused),
			pos.refused)
	}
	if info, err := stream.Info(t.Context()); err != nil || pos.stream != streamID(info) {
		t.Fatalf("kept stream %q, want %v (%v)", pos.stream, info, err)
	}
}

// A stream made again under a running holder stops it: the reader would go on at the next sequence of the new
// stream and skip its first messages.
func TestARunningHolderStopsWhenItsStreamIsMadeAgain(t *testing.T) {
	js := gapJetStream(t)
	stream := gapStream(t, js, "BILLING_REMADE_RUN_IT", 3)
	pos := &fakePositions{}
	h := &Holder{Stream: stream, Positions: pos, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.consume(ctx) }()
	for got, _ := pos.Applied(ctx); got < 3; got, _ = pos.Applied(ctx) {
		time.Sleep(20 * time.Millisecond)
	}
	gapStream(t, js, "BILLING_REMADE_RUN_IT", 5)
	if err := <-done; !errors.Is(err, ErrStreamGap) {
		t.Fatalf("consume = %v, want %v", err, ErrStreamGap)
	}
	if got, _ := pos.Applied(ctx); got != 3 {
		t.Fatalf("applied %d of the new stream's messages, want none (position 3 of the old)", got-3)
	}
}

// A message gone from the middle of the stream (deleted, or past its limits before it was read) stops the holder
// when it reads the one after; with -accept-gap it goes on.
func TestAHolderStopsAtAMessageGoneFromTheMiddle(t *testing.T) {
	js := gapJetStream(t)
	stream := gapStream(t, js, "BILLING_HOLE_IT", 5)
	if err := stream.DeleteMsg(t.Context(), 3); err != nil {
		t.Fatal(err)
	}
	pos := &fakePositions{}
	h := &Holder{Stream: stream, Positions: pos, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := consumeUntil(t, h, pos, 5); !errors.Is(err, ErrStreamGap) {
		t.Fatalf("consume = %v, want %v", err, ErrStreamGap)
	}
	if got, _ := pos.Applied(t.Context()); got != 2 {
		t.Fatalf("applied up to %d, want 2 (the message before the hole)", got)
	}
	h.AcceptGap = true
	if err := consumeUntil(t, h, pos, 5); err != nil {
		t.Fatal(err)
	}
}
