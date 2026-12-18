//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
)

// A holder stopped from outside with a cause (the system of record keeps other decimals) returns that cause and lets
// its lease go, so a standby takes over at once rather than after the lease's lifetime.
func TestAHolderStoppedWithACauseLetsItsLeaseGo(t *testing.T) {
	ctx := t.Context()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	name := "BILLING_LEASE_IT_" + run
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{"lease-it." + run + ".>"}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), name)
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "billing_lease_" + run, TTL: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "billing_lease_"+run)
	entitle, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "entitle_lease_" + run})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "entitle_lease_"+run)
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE", "127.0.0.1:2012"), CodecJSON)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	prefix := "billing_lease_" + run + ":"
	positions := &RedisPositions{Client: rc, Prefix: prefix}
	parents := &RedisParents{Client: rc, Prefix: prefix}
	h := &Holder{Stream: stream, Engine: eng, Positions: positions, Parents: parents,
		Calls: &RedisCallLines{Client: rc, Prefix: prefix}, Cards: &RedisCards{Client: rc, Prefix: prefix},
		Sheets: &NATSSheets{Conn: nc},
		Credit: &Credit{Config: testCreditConfig, Engine: eng, Parents: parents,
			Store: &RedisCredit{Client: rc, Prefix: prefix},
			Out:   running(t, &NATSPublisher{Conn: nc, JS: js, Entitlements: entitle})},
		TickEvery: 100 * time.Millisecond, Conn: nc,
		Lease: &Lease{KV: kv, Holder: "lease-it", TTL: 30 * time.Second},
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)), CallTimeout: 5 * time.Second,
		MaxBackoff: 50 * time.Millisecond}
	runCtx, stop := context.WithCancelCause(ctx)
	done := make(chan error, 1)
	go func() { done <- h.Run(runCtx) }()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if _, err := kv.Get(ctx, leaseKey); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the holder took no lease")
		}
	}
	mismatch := errors.New("the system of record keeps other decimals")
	stop(mismatch)
	select {
	case err := <-done:
		if !errors.Is(err, mismatch) {
			t.Fatalf("Run returned %v, want the cause it was stopped with", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the holder did not stop")
	}
	if e, err := kv.Get(ctx, leaseKey); !errors.Is(err, jetstream.ErrKeyNotFound) && !errors.Is(err, jetstream.ErrKeyDeleted) {
		t.Fatalf("lease %v (%v) after the holder stopped, want it let go", e, err)
	}
}

// A lease renewed since it was taken is let go at its latest revision: the bucket refuses a delete at the revision
// of the take once a renewal moved it.
func TestALeaseRenewedIsLetGo(t *testing.T) {
	ctx := t.Context()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "billing_lease_renew_" + run, TTL: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "billing_lease_renew_"+run)
	l := &Lease{KV: kv, Holder: "renewed", TTL: 3 * time.Second}
	rev, err := l.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	keepCtx, stop := context.WithCancel(ctx)
	kept := make(chan error, 1)
	go func() { kept <- l.Keep(keepCtx, rev) }()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(50 * time.Millisecond) {
		if e, err := kv.Get(ctx, leaseKey); err == nil && e.Revision() != rev {
			break // renewed
		}
		if time.Now().After(deadline) {
			t.Fatal("the lease was never renewed")
		}
	}
	stop()
	<-kept
	if err := l.Release(ctx); err != nil {
		t.Fatalf("release after a renewal: %v", err)
	}
	if _, err := kv.Get(ctx, leaseKey); !errors.Is(err, jetstream.ErrKeyNotFound) {
		t.Fatalf("lease still held after its release: %v", err)
	}
}
