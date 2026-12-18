//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nats.go"
)

// A holder starts only with the system of record keeping credits to the engine's decimals; one that does not answer
// is told apart, as each credit then says its decimals.
func TestAHolderChecksTheRecordsDecimals(t *testing.T) {
	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := CheckRecordDecimals(ctx, nc); !errors.Is(err, ErrRecordUnanswered) {
		t.Fatalf("no answerer: %v, want %v", err, ErrRecordUnanswered)
	}
	var answer atomic.Int32
	answer.Store(4)
	sub, err := nc.Subscribe(contract.SubjectDecimals, func(m *nats.Msg) {
		_ = m.Respond([]byte(`{"v":1,"credit_decimals":` + strconv.Itoa(int(answer.Load())) + `}`))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	if err := CheckRecordDecimals(t.Context(), nc); err == nil || errors.Is(err, ErrRecordUnanswered) {
		t.Fatalf("4 decimals against the engine's %d: %v, want refused", RoundingDecimals, err)
	}
	answer.Store(int32(RoundingDecimals))
	if err := CheckRecordDecimals(t.Context(), nc); err != nil {
		t.Fatalf("the engine's decimals: %v", err)
	}
}

// A holder that started before the system of record answered keeps asking, and is told the mismatch once it answers
// other decimals (it then stops, rather than refusing every credit from then on).
func TestAHolderKeepsAskingTheRecordsDecimalsUntilItAnswers(t *testing.T) {
	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	done := make(chan error, 1)
	go func() { done <- WaitRecordDecimals(t.Context(), nc, 20*time.Millisecond, 100*time.Millisecond) }()
	time.Sleep(300 * time.Millisecond) // several asks go unanswered
	select {
	case err := <-done:
		t.Fatalf("returned %v with no answerer", err)
	default:
	}
	sub, err := nc.Subscribe(contract.SubjectDecimals, func(m *nats.Msg) {
		_ = m.Respond([]byte(`{"v":1,"credit_decimals":` + strconv.Itoa(RoundingDecimals+1) + `}`))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	select {
	case err := <-done:
		if err == nil || errors.Is(err, ErrRecordUnanswered) {
			t.Fatalf("other decimals: %v, want the mismatch", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("still asking after the system of record answered")
	}
}
