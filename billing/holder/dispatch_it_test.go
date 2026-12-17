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
	"sync/atomic"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
)

// accountGate fails the usage lines of one account while it is closed.
type accountGate struct {
	Engine
	account string
	closed  atomic.Bool
}

func (e *accountGate) Call(ctx context.Context, method string, args, reply any) error {
	if a, ok := args.(*engine.ArgV1ProcessEvent); ok && method == utils.CDRsV2ProcessEvent && e.closed.Load() &&
		a.Event[utils.AccountField] == e.account {
		return errors.New("engine unreachable for this account")
	}
	return e.Engine.Call(ctx, method, args, reply)
}

// TestTreesApplySideBySide: with workers, a tree whose message keeps failing holds back only itself; another tree's
// later messages apply meanwhile, the stored position stays below the failing message, and once it applies every
// balance is what applying in order gives (T10 of doc 36). Same services as TestHolderAppliesTheStreamOnceAndReplays.
func TestTreesApplySideBySide(t *testing.T) {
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
	for _, name := range []string{"BILLING_TREES_IT", "BILLING_OUT_TREES_IT"} {
		if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatal(err)
		}
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_TREES_IT", Subjects: []string{InputSubjects}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_TREES_IT")
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_OUT_TREES_IT",
		Subjects: []string{"billing.out.>"}}); err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_OUT_TREES_IT")
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "billing_trees_" + run, TTL: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "billing_trees_"+run)
	entitle, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "entitle_trees_" + run})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "entitle_trees_"+run)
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

	const workers = 4
	// two accounts whose trees are on different workers
	blocked, free := "acc-a-"+run, ""
	for i := 0; free == ""; i++ {
		name := "acc-b" + strconv.Itoa(i) + "-" + run
		if treeWorker("r-acme/"+name, workers) != treeWorker("r-acme/"+blocked, workers) {
			free = name
		}
	}
	gate := &accountGate{Engine: real, account: blocked}
	publish := func(subject, fixture, account string, edit func(map[string]any)) uint64 {
		t.Helper()
		var m map[string]any
		if err := json.Unmarshal(readFixture(t, fixture), &m); err != nil {
			t.Fatal(err)
		}
		m["account"] = account
		if _, has := m["call_id"]; has {
			m["call_id"] = run + "/" + account
		}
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
	for _, account := range []string{blocked, free} {
		publish(contract.SubjectAccount, "account_billing_method.json", account, nil)
		publish(contract.SubjectCredit, "credit_topup.json", account, func(m map[string]any) {
			m["credit_id"] = run + "/" + account
		})
		publish(contract.SubjectCallAnswered, "call_answered.json", account, func(m map[string]any) {
			m["answered_at"] = time.Now().UTC().Format(time.RFC3339)
		})
	}
	prefix := "billing_trees_" + run + ":"
	positions := &RedisPositions{Client: rc, Prefix: prefix}
	parents := &RedisParents{Client: rc, Prefix: prefix}
	h := &Holder{Stream: stream, Engine: gate, Positions: positions, Parents: parents,
		Calls: &RedisCallLines{Client: rc, Prefix: prefix}, Cards: &RedisCards{Client: rc, Prefix: prefix},
		Sheets: &NATSSheets{Conn: nc},
		Credit: &Credit{Config: testCreditConfig, Engine: real, Parents: parents,
			Store: &RedisCredit{Client: rc, Prefix: prefix},
			Out:   &NATSPublisher{Conn: nc, JS: js, Entitlements: entitle}},
		TickEvery: 100 * time.Millisecond, Conn: nc,
		Lease: &Lease{KV: kv, Holder: "trees", TTL: 3 * time.Second},
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)), CallTimeout: 5 * time.Second,
		MaxBackoff: 50 * time.Millisecond, Workers: workers}
	gate.closed.Store(true)
	line := func(account string, n int) func(map[string]any) {
		return func(m map[string]any) { m["line_id"] = run + "/" + account + "/" + strconv.Itoa(n) }
	}
	held := publish(contract.SubjectUsage, "usage.json", blocked, line(blocked, 1))
	for n := range 3 {
		publish(contract.SubjectUsage, "usage.json", free, line(free, n))
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- h.Run(runCtx) }()

	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) { // the accounts are made
		if applied, err := positions.Applied(ctx); err == nil && applied == held-1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the accounts, credits and answers did not apply")
		}
	}
	// the free tree's three lines apply while the blocked tree's line keeps failing
	for deadline := time.Now().Add(10 * time.Second); balanceIn(t, real, "r-acme", free) > 50-3*0.000375+1e-9; {
		if time.Now().After(deadline) {
			t.Fatalf("the free tree's lines did not apply while another tree was blocked: balance %v",
				balanceIn(t, real, "r-acme", free))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := balanceIn(t, real, "r-acme", blocked); got != 50 {
		t.Fatalf("blocked account balance %v, want 50", got)
	}
	if applied, err := positions.Applied(ctx); err != nil || applied >= held {
		t.Fatalf("position %d (%v), want below the blocked line at %d", applied, err, held)
	}

	gate.closed.Store(false)
	last := publish(contract.SubjectUsage, "usage.json", blocked, line(blocked, 2))
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		if applied, err := positions.Applied(ctx); err == nil && applied == last {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("the holder stopped: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("the stream did not apply once the tree was unblocked")
		}
	}
	for account, lines := range map[string]float64{blocked: 2, free: 3} {
		if got, want := balanceIn(t, real, "r-acme", account), 50-lines*0.000375; got < want-1e-9 || got > want+1e-9 {
			t.Errorf("%s balance %v, want %v", account, got, want)
		}
	}
	stop()
	<-done
}
