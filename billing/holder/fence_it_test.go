//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
)

// TestAHolderOfAnOlderLeaseChangesNoMoney: once a newer lease generation raised the fence, the holder of the older
// one changes no money and moves no position, neither a usage line's debit nor a credit; it stops, and the holder of
// the newer lease applies what it left. A fence that went back (Redis lost the write) is raised again by the holder
// whose lease it is. Same services as TestHolderAppliesTheStreamOnceAndReplays.
func TestAHolderOfAnOlderLeaseChangesNoMoney(t *testing.T) {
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
	for _, name := range []string{"BILLING_FENCE_IT", "BILLING_OUT_FENCE_IT"} {
		if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatal(err)
		}
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_FENCE_IT", Subjects: []string{InputSubjects}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_FENCE_IT")
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_OUT_FENCE_IT",
		Subjects: []string{"billing.out.>"}}); err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_OUT_FENCE_IT")
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "billing_fence_" + run, TTL: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "billing_fence_"+run)
	entitle, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "entitle_fence_" + run})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "entitle_fence_"+run)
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
	fake := newFakeSheets()
	sub, err := nc.Subscribe(contract.SubjectSheet, func(m *nats.Msg) {
		req, err := contract.DecodeSheetRequest(m.Data)
		if err != nil {
			t.Errorf("sheet request: %v", err)
			return
		}
		sheet, _ := fake.Sheet(ctx, *req)
		data, _ := json.Marshal(sheet)
		if err := m.Respond(data); err != nil {
			t.Errorf("answer sheet request: %v", err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sub.Unsubscribe() }()

	account := "acc-" + run
	publish := func(subject, fixture string, edit func(map[string]any)) uint64 {
		t.Helper()
		var m map[string]any
		if err := json.Unmarshal(readFixture(t, fixture), &m); err != nil {
			t.Fatal(err)
		}
		m["account"] = account
		if edit != nil {
			edit(m)
		}
		data, _ := json.Marshal(m)
		ack, err := js.Publish(ctx, subject, data)
		if err != nil {
			t.Fatal(err)
		}
		return ack.Sequence
	}
	id := func(field, value string) func(map[string]any) {
		return func(m map[string]any) { m[field] = run + "/" + value }
	}
	prefix := "billing_fence_" + run + ":"
	newHolder := func(name string) (*Holder, *Fence) {
		fence := &Fence{Client: rc, Key: prefix + "fence"}
		parents := &RedisParents{Client: rc, Prefix: prefix}
		return &Holder{Stream: stream, Engine: eng, Fence: fence,
			Positions: &RedisPositions{Client: rc, Prefix: prefix, Fence: fence}, Parents: parents,
			Calls: &RedisCallLines{Client: rc, Prefix: prefix}, Cards: &RedisCards{Client: rc, Prefix: prefix},
			Sheets: &NATSSheets{Conn: nc},
			Credit: &Credit{Config: testCreditConfig, Engine: eng, Parents: parents,
				Store: &RedisCredit{Client: rc, Prefix: prefix},
				Out:   running(t, &NATSPublisher{Conn: nc, JS: js, Entitlements: entitle})},
			TickEvery: 100 * time.Millisecond, Conn: nc,
			Lease: &Lease{KV: kv, Holder: name, TTL: 3 * time.Second},
			Log:   slog.New(slog.NewTextHandler(io.Discard, nil)), CallTimeout: 5 * time.Second,
			MaxBackoff: 100 * time.Millisecond}, fence
	}
	positions := &RedisPositions{Client: rc, Prefix: prefix}
	waitApplied := func(name string, upTo uint64, done <-chan error) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; {
			applied, err := positions.Applied(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if applied == upTo {
				return
			}
			select {
			case err := <-done:
				t.Fatalf("%s stopped at %d of %d: %v", name, applied, upTo, err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s applied up to %d of %d", name, applied, upTo)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	publish(contract.SubjectAccount, "account_billing_method.json", nil)
	publish(contract.SubjectCredit, "credit_topup.json", id("credit_id", "tu-1"))
	publish(contract.SubjectCallAnswered, "call_answered.json", func(m map[string]any) {
		m["answered_at"] = time.Now().UTC().Format(time.RFC3339)
	})
	applied := publish(contract.SubjectUsage, "usage.json", id("line_id", "line-1"))
	old, oldFence := newHolder("old")
	oldCtx, stopOld := context.WithCancel(ctx)
	defer stopOld()
	oldDone := make(chan error, 1)
	go func() { oldDone <- old.Run(oldCtx) }()
	waitApplied("old", applied, oldDone)
	before := balanceOf(t, eng, account)
	if before >= 50 {
		t.Fatalf("balance %v: the first usage line took nothing", before)
	}

	// Redis lost the fence's last write: the holder whose lease it is raises it again and goes on.
	gen := oldFence.gen.Load()
	if err := rc.Do(ctx, rc.B().Set().Key(prefix+"fence").Value(strconv.FormatUint(gen-1, 10)).Build()).
		Error(); err != nil {
		t.Fatal(err)
	}
	applied = publish(contract.SubjectUsage, "usage.json", id("line_id", "line-2"))
	waitApplied("old", applied, oldDone)
	before = balanceOf(t, eng, account)

	// A newer lease generation raised the fence: the old holder's next debit and next credit change nothing.
	if err := (&Fence{Client: rc, Key: prefix + "fence"}).Raise(ctx, gen+1); err != nil {
		t.Fatal(err)
	}
	publish(contract.SubjectUsage, "usage.json", id("line_id", "line-3"))
	last := publish(contract.SubjectCredit, "credit_topup.json", id("credit_id", "tu-2"))
	select {
	case err := <-oldDone:
		if !errors.Is(err, ErrStaleGeneration) {
			t.Fatalf("the old holder stopped with %v, want %v", err, ErrStaleGeneration)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the old holder did not stop")
	}
	if got := balanceOf(t, eng, account); math.Abs(got-before) > 1e-12 {
		t.Fatalf("balance %v after the old holder was fenced, want %v", got, before)
	}
	if got, err := positions.Applied(ctx); err != nil || got != applied {
		t.Fatalf("position %d (%v) after the old holder was fenced, want %d", got, err, applied)
	}

	// The holder of a newer lease applies both.
	newer, newFence := newHolder("new")
	newCtx, stopNew := context.WithCancel(ctx)
	defer stopNew()
	newDone := make(chan error, 1)
	go func() { newDone <- newer.Run(newCtx) }()
	waitApplied("new", last, newDone)
	if g := newFence.gen.Load(); g <= gen+1 {
		t.Fatalf("the new lease's generation %d is not past the fence's %d", g, gen+1)
	}
	lineCost := 50 - before // two lines and nothing else so far
	if got, want := balanceOf(t, eng, account), before-lineCost/2+50; math.Abs(got-want) > 1e-9 {
		t.Fatalf("balance %v after the new holder, want %v (one more line, one more top-up)", got, want)
	}

	// Another holder took the lease and Redis then lost the fence: the holder whose lease it was does not raise the
	// fence again for its own generation; it stops and changes no money.
	if _, err := kv.Put(ctx, leaseKey, []byte("thief")); err != nil {
		t.Fatal(err)
	}
	if err := rc.Do(ctx, rc.B().Del().Key(prefix+"fence").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	before = balanceOf(t, eng, account)
	publish(contract.SubjectUsage, "usage.json", id("line_id", "line-4"))
	select {
	case err := <-newDone:
		if !errors.Is(err, ErrLeaseLost) {
			t.Fatalf("the holder whose lease was taken stopped with %v, want %v", err, ErrLeaseLost)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the holder whose lease was taken did not stop")
	}
	if got := balanceOf(t, eng, account); math.Abs(got-before) > 1e-12 {
		t.Fatalf("balance %v after the lease was taken, want %v", got, before)
	}
	if got, err := positions.Applied(ctx); err != nil || got != last {
		t.Fatalf("position %d (%v) after the lease was taken, want %d", got, err, last)
	}
}
