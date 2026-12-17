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
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
)

// TestHolderAppliesTheStreamOnceAndReplays needs, besides the engine of TestEngineAppliesTheFixtures, a NATS server
// with JetStream at BILLING_NATS (default 127.0.0.1:4222) and the engine's Redis at BILLING_REDIS (default
// 127.0.0.1:6379, database 11).
func TestHolderAppliesTheStreamOnceAndReplays(t *testing.T) {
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
	// a stream left by an earlier run that stopped half way
	if err := js.DeleteStream(ctx, "BILLING_IT"); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_IT", Subjects: []string{InputSubjects}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_IT")
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "billing_holder_" + run, TTL: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "billing_holder_"+run)
	entitle, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "entitle_" + run})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "entitle_"+run)
	if err := js.DeleteStream(ctx, "BILLING_OUT_IT"); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatal(err)
	}
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_OUT_IT",
		Subjects: []string{"billing.out.>"}}); err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_OUT_IT")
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

	account := "acc-" + run
	publish := func(subject, fixture string, edit func(map[string]any)) uint64 {
		var m map[string]any
		if err := json.Unmarshal(readFixture(t, fixture), &m); err != nil {
			t.Fatal(err)
		}
		if _, has := m["account"]; has {
			m["account"] = account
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
	key := func(field string) func(map[string]any) {
		return func(m map[string]any) { m[field] = run + "/" + m[field].(string) }
	}
	publish(contract.SubjectAccount, "account_billing_method.json", nil) // per usage: the usage lines take money
	publish(contract.SubjectCredit, "credit_topup.json", key("credit_id"))
	publish(contract.SubjectCredit, "credit_topup.json", key("credit_id"))
	// its lines are priced at its answer; answered now, so its running cost leaves the account room for a grant
	publish(contract.SubjectCallAnswered, "call_answered.json", func(m map[string]any) {
		m["answered_at"] = time.Now().UTC().Format(time.RFC3339)
	})
	publish(contract.SubjectUsage, "refused/usage_unknown_key_owner.json", nil)
	publish(contract.SubjectUsage, "usage.json", key("line_id"))
	publish(contract.SubjectUsage, "usage.json", key("line_id"))
	last := publish(contract.SubjectUsage, "usage_seconds.json", key("line_id"))
	want := 50 - 1250*0.30/1e6 - 0.0272

	// the system of record answers the holder's price requests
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

	positions := &RedisPositions{Client: rc, Prefix: "billing_holder_" + run + ":"}
	newHolder := func(name string, log io.Writer) *Holder {
		parents := &RedisParents{Client: rc, Prefix: positions.Prefix}
		h := &Holder{Stream: stream, Engine: eng, Positions: positions, Parents: parents,
			Calls: &RedisCallLines{Client: rc, Prefix: positions.Prefix}, Cards: &RedisCards{Client: rc, Prefix: positions.Prefix},
			Sheets: &NATSSheets{Conn: nc},
			Credit: &Credit{Config: testCreditConfig, Engine: eng, Parents: parents,
				Store: &RedisCredit{Client: rc, Prefix: positions.Prefix},
				Out:   running(t, &NATSPublisher{Conn: nc, JS: js, Entitlements: entitle})},
			TickEvery: 100 * time.Millisecond, Conn: nc,
			Lease: &Lease{KV: kv, Holder: name, TTL: 3 * time.Second},
			Log:   slog.New(slog.NewTextHandler(log, nil)), CallTimeout: 5 * time.Second,
			MaxBackoff: 100 * time.Millisecond}
		return h
	}
	waitApplied := func(name string, upTo uint64, done <-chan error) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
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
	runHolder := func(name string) {
		t.Helper()
		h := newHolder(name, io.Discard)
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- h.Run(runCtx) }()
		defer cancel()
		waitApplied(name, last, done)
		// the active holder answers grants
		req, err := json.Marshal(contract.GrantRequest{V: 1, CallID: "grant-" + name + run, Tenant: "r-acme",
			Account: account, CardVersion: "card-7", Rate: "0.001", WantSeconds: 60})
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		msg, err := nc.Request(contract.SubjectGrant, req, 5*time.Second)
		if err != nil {
			cancel()
			t.Fatalf("grant request: %v", err)
		}
		var reply contract.GrantReply
		if err := json.Unmarshal(msg.Data, &reply); err != nil || reply.GrantedSeconds != 60 {
			cancel()
			t.Fatalf("grant reply %s (%v), want 60 s", msg.Data, err)
		}
		cancel()
		<-done
	}

	runHolder("first")
	if got := balanceOf(t, eng, account); math.Abs(got-want) > 1e-9 {
		t.Fatalf("balance %v, want %v", got, want)
	}
	entry, err := entitle.Get(ctx, "r-acme."+account)
	if err != nil {
		t.Fatalf("no entitlement for the account: %v", err)
	}
	var e contract.Entitlement
	if err := json.Unmarshal(entry.Value(), &e); err != nil || e.CreditState != StateHealthy {
		t.Fatalf("entitlement %s (%v), want healthy", entry.Value(), err)
	}
	out, err := js.Stream(ctx, "BILLING_OUT_IT")
	if err != nil {
		t.Fatal(err)
	}
	// 2 distinct usage lines + 1 repeat: the repeat's outcome carries the same charge again, same key and content,
	// which its readers take once
	if got := chargesIn(t, ctx, out); len(got) != 2 {
		t.Fatalf("charges %v published, want 2", got)
	}
	refused, err := rc.Do(ctx, rc.B().Llen().Key(positions.Prefix+"refused").Build()).AsInt64()
	if err != nil || refused != 1 {
		t.Fatalf("%d refused messages (%v), want 1", refused, err)
	}

	// Redis lost the position: the next holder applies the whole stream again and moves no money.
	if err := rc.Do(ctx, rc.B().Del().Key(positions.Prefix+"position").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	// in another second than the first: a replay takes each line's money as of when it was first applied
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second)))
	runHolder("second")
	if got := balanceOf(t, eng, account); math.Abs(got-want) > 1e-9 {
		t.Fatalf("balance after the replay %v, want %v", got, want)
	}

	// Redis lost its last writes while the holder runs: the holder must not carry on from where it was, it reads the
	// stream again from the position Redis kept, so what Redis lost is applied again.
	var logged syncBuffer
	h := newHolder("third", &logged)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- h.Run(runCtx) }()
	for deadline := time.Now().Add(10 * time.Second); !strings.Contains(logged.String(), "applying stream"); {
		if time.Now().After(deadline) {
			t.Fatalf("the third holder did not start:\n%s", logged.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := rc.Do(ctx, rc.B().Set().Key(positions.Prefix+"position").Value(strconv.FormatUint(last-1, 10)).
		Build()).Error(); err != nil {
		t.Fatal(err)
	}
	late := publish(contract.SubjectUsage, "usage_seconds.json", func(m map[string]any) {
		m["line_id"] = run + "/late/" + m["line_id"].(string)
	})
	waitApplied("third", late, done)
	if !strings.Contains(logged.String(), "applied position moved back") {
		t.Fatalf("the holder did not read the stream again after the position moved back:\n%s", logged.String())
	}
	// the late line is the call's second 67.42 s of the row: 134.84 s start 135 seconds, the first line took 68
	if got, want := balanceOf(t, eng, account), want-67*0.024/60; math.Abs(got-want) > 1e-9 {
		t.Fatalf("balance after the late line %v, want %v", got, want)
	}
}

// syncBuffer is a log the holder's goroutines write while the test reads it.
type syncBuffer struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// chargesIn are the charges of the outcomes stored in stream by key; a key that comes again must have the same content.
func chargesIn(t *testing.T, ctx context.Context, stream jetstream.Stream) map[string]contract.Charge {
	t.Helper()
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]contract.Charge{}
	for seq := info.State.FirstSeq; seq <= info.State.LastSeq && info.State.Msgs > 0; seq++ {
		m, err := stream.GetMsg(ctx, seq)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if m.Subject != contract.SubjectOutcomes {
			continue
		}
		var os contract.Outcomes
		if err := json.Unmarshal(m.Data, &os); err != nil {
			t.Fatalf("outcomes %d: %v", seq, err)
		}
		for _, o := range os.Outcomes {
			for _, ch := range o.Charges {
				if was, ok := out[ch.Key]; ok && !reflect.DeepEqual(was, ch) {
					t.Fatalf("charge %s came again with other content: %+v, was %+v", ch.Key, ch, was)
				}
				out[ch.Key] = ch
			}
		}
	}
	return out
}
