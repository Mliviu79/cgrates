//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
)

// gatedEngine delays each usage line's engine call, or fails it while blocked.
type gatedEngine struct {
	Engine
	delay   time.Duration
	blocked atomic.Bool
}

func (e *gatedEngine) Call(ctx context.Context, method string, args, reply any) error {
	if method == utils.CDRsV2ProcessEvent || method == utils.APIerSv1DebitAmount {
		if e.blocked.Load() {
			return errors.New("engine unreachable")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(e.delay):
		}
	}
	return e.Engine.Call(ctx, method, args, reply)
}

// TestACreditDecisionSeesTheUsagePublishedBeforeIt: a grant asked for while usage lines are still queued is answered
// only once they applied (R1 of doc 36 § 8); while the message at the stream's head keeps failing, grants and
// reservations are refused with retry, and granted again once it applies (R3). Same services as
// TestHolderAppliesTheStreamOnceAndReplays.
func TestACreditDecisionSeesTheUsagePublishedBeforeIt(t *testing.T) {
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
	for _, name := range []string{"BILLING_DECIDE_IT", "BILLING_OUT_DECIDE_IT"} {
		if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatal(err)
		}
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_DECIDE_IT",
		Subjects: []string{InputSubjects}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_DECIDE_IT")
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_OUT_DECIDE_IT",
		Subjects: []string{"billing.out.>"}}); err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_OUT_DECIDE_IT")
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "billing_decide_" + run, TTL: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "billing_decide_"+run)
	entitle, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "entitle_decide_" + run})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "entitle_decide_"+run)
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	real, err := NewRPCEngine(envOr("BILLING_ENGINE", "127.0.0.1:2012"), CodecJSON)
	if err != nil {
		t.Fatal(err)
	}
	defer real.Close()
	eng := &gatedEngine{Engine: real, delay: 150 * time.Millisecond}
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
	line := func(n int) func(map[string]any) {
		return func(m map[string]any) { m["line_id"] = run + "/line-" + strconv.Itoa(n) }
	}
	prefix := "billing_decide_" + run + ":"
	positions := &RedisPositions{Client: rc, Prefix: prefix}
	parents := &RedisParents{Client: rc, Prefix: prefix}
	h := &Holder{Stream: stream, Engine: eng, Positions: positions, Parents: parents,
		Calls: &RedisCallLines{Client: rc, Prefix: prefix}, Cards: &RedisCards{Client: rc, Prefix: prefix},
		Sheets: &NATSSheets{Conn: nc},
		Credit: &Credit{Config: testCreditConfig, Engine: real, Parents: parents,
			Store: &RedisCredit{Client: rc, Prefix: prefix},
			Out:   running(t, &NATSPublisher{Conn: nc, JS: js, Entitlements: entitle})},
		TickEvery: 100 * time.Millisecond, Conn: nc,
		Lease: &Lease{KV: kv, Holder: "decide", TTL: 3 * time.Second},
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)), CallTimeout: 5 * time.Second,
		MaxBackoff: 50 * time.Millisecond, GrantWait: time.Second}
	other := "other-" + run // another payer tree
	publish(contract.SubjectAccount, "account_billing_method.json", nil)
	publish(contract.SubjectCredit, "credit_topup.json", func(m map[string]any) { m["credit_id"] = run + "/tu" })
	publish(contract.SubjectAccount, "account_billing_method.json", func(m map[string]any) { m["account"] = other })
	publish(contract.SubjectCredit, "credit_topup.json", func(m map[string]any) {
		m["account"], m["credit_id"] = other, run+"/tu-other"
	})
	answered := publish(contract.SubjectCallAnswered, "call_answered.json", func(m map[string]any) {
		m["answered_at"] = time.Now().UTC().Format(time.RFC3339)
	})
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- h.Run(runCtx) }()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) { // grants are answered
		if applied, err := positions.Applied(ctx); err == nil && applied >= answered {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the holder did not apply the account, credit and answer")
		}
	}

	grantOf := func(acc string, seq int) (contract.GrantReply, time.Duration) {
		t.Helper()
		req, _ := json.Marshal(contract.GrantRequest{V: 1, CallID: "grant-" + acc, Seq: seq, Tenant: "r-acme",
			Account: acc, CardVersion: "card-7", Rate: "0.001", WantSeconds: 60})
		start := time.Now()
		msg, err := nc.Request(contract.SubjectGrant, req, 10*time.Second)
		if err != nil {
			t.Fatalf("grant request: %v", err)
		}
		var reply contract.GrantReply
		if err := json.Unmarshal(msg.Data, &reply); err != nil {
			t.Fatal(err)
		}
		return reply, time.Since(start)
	}
	grant := func(seq int) (contract.GrantReply, time.Duration) { t.Helper(); return grantOf(account, seq) }

	// R1: four lines queued, 150 ms each at the engine, within the grant's wait of 1 s: the grant waits for them
	var last uint64
	for n := range 4 {
		last = publish(contract.SubjectUsage, "usage.json", line(n))
	}
	reply, _ := grant(0)
	applied, err := positions.Applied(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if reply.GrantedSeconds != 60 || applied < last {
		t.Fatalf("grant %+v answered at position %d, want 60 s once the lines up to %d applied", reply, applied, last)
	}

	// R3: the head message keeps failing; grants are refused with retry within the wait, and the reservation too
	eng.blocked.Store(true)
	last = publish(contract.SubjectUsage, "usage.json", line(9))
	reply, took := grant(1)
	if reply.Refused != contract.RefusedRetry || took > 3*time.Second {
		t.Fatalf("grant %+v after %s while the stream is blocked, want refused with retry", reply, took)
	}
	// grants asked at once all wait side by side: each is refused with retry after one wait, not after the others'
	var wg sync.WaitGroup
	waits := make([]time.Duration, 4)
	for i := range waits {
		wg.Go(func() {
			req, _ := json.Marshal(contract.GrantRequest{V: 1, CallID: "grant-" + run + "-" + strconv.Itoa(i), Seq: 0,
				Tenant: "r-acme", Account: account, CardVersion: "card-7", Rate: "0.001", WantSeconds: 60})
			start := time.Now()
			if _, err := nc.Request(contract.SubjectGrant, req, 10*time.Second); err != nil {
				t.Errorf("grant %d: %v", i, err)
			}
			waits[i] = time.Since(start)
		})
	}
	wg.Wait()
	for i, d := range waits {
		if d > 2*time.Second {
			t.Fatalf("grant %d of 4 asked at once answered after %s, want within one wait (1 s)", i, d)
		}
	}
	// another tree, with nothing queued, is granted at once while this one is blocked (R1 per tree, T24)
	if reply, took := grantOf(other, 0); reply.GrantedSeconds != 60 || took > 500*time.Millisecond {
		t.Fatalf("another account's grant %+v after %s while the first's tree is blocked, want 60 s at once", reply,
			took)
	}
	res, _ := json.Marshal(contract.ReserveRequest{V: 1, ID: "res-" + run, Tenant: "r-acme", Account: account,
		Metric: "test_executions", Quantity: "1"})
	msg, err := nc.Request(contract.SubjectReserve, res, 10*time.Second)
	if err != nil {
		t.Fatalf("reserve request: %v", err)
	}
	var reserved contract.ReserveReply
	if err := json.Unmarshal(msg.Data, &reserved); err != nil || reserved.Refused != contract.RefusedRetry {
		t.Fatalf("reservation %s (%v) while the stream is blocked, want refused with retry", msg.Data, err)
	}

	// the same request asked again once the head applies is granted: a retry is not kept as the request's answer
	eng.blocked.Store(false)
	reply, _ = grant(1)
	if applied, _ = positions.Applied(ctx); reply.GrantedSeconds == 0 || applied < last {
		t.Fatalf("grant %+v at position %d once unblocked, want call time after %d applied", reply, applied, last)
	}
	stop()
	<-done
}
