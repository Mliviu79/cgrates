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
