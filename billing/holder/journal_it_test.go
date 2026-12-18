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
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
)

// Redis comes back without the writes of a grant already answered (a crash within its once-a-second sync): the
// holder applies the stream again from the position Redis kept, the grant's decision with it, so the call is held
// again with its grant, the grant asked again gets the same answer, and asked again with other content is refused.
func TestAGrantRedisLostComesBackFromTheStream(t *testing.T) {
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
	for _, name := range []string{"BILLING_JOURNAL_IT", "BILLING_OUT_JOURNAL_IT"} {
		if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatal(err)
		}
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_JOURNAL_IT",
		Subjects: []string{InputSubjects}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_JOURNAL_IT")
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_OUT_JOURNAL_IT",
		Subjects: []string{"billing.out.>"}}); err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_OUT_JOURNAL_IT")
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "billing_journal_" + run, TTL: 3 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "billing_journal_"+run)
	entitle, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "entitle_journal_" + run})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), "entitle_journal_"+run)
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
	defer serveFakeSheets(t, ctx, nc, fake)()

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
	prefix := "billing_journal_" + run + ":"
	positions := &RedisPositions{Client: rc, Prefix: prefix}
	start := func() (stop func()) {
		parents := &RedisParents{Client: rc, Prefix: prefix}
		out := running(t, &NATSPublisher{Conn: nc, JS: js, Entitlements: entitle})
		h := &Holder{Stream: stream, Engine: eng, Positions: positions, Parents: parents,
			Calls: &RedisCallLines{Client: rc, Prefix: prefix}, Cards: &RedisCards{Client: rc, Prefix: prefix},
			Sheets: &NATSSheets{Conn: nc},
			Credit: &Credit{Config: testCreditConfig, Engine: eng, Parents: parents,
				Store: &RedisCredit{Client: rc, Prefix: prefix}, Out: out, Journal: out},
			TickEvery: 100 * time.Millisecond, Conn: nc,
			Lease: &Lease{KV: kv, Holder: "journal", TTL: 3 * time.Second},
			Log:   slog.New(slog.NewTextHandler(io.Discard, nil)), CallTimeout: 5 * time.Second,
			MaxBackoff: 50 * time.Millisecond}
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- h.Run(runCtx) }()
		return func() { cancel(); <-done }
	}
	applied := func(seq uint64) {
		t.Helper()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			if at, err := positions.Applied(ctx); err == nil && at >= seq {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("the holder did not apply the stream up to %d", seq)
			}
		}
	}
	callID := "journal-" + account
	grant := func(want int) contract.GrantReply {
		t.Helper()
		req, _ := json.Marshal(contract.GrantRequest{V: 1, CallID: callID, Seq: 0, Tenant: "r-acme",
			Account: account, CardVersion: "card-7", Rate: "0.001", WantSeconds: want})
		msg, err := nc.Request(contract.SubjectGrant, req, 10*time.Second)
		if err != nil {
			t.Fatalf("grant request: %v", err)
		}
		var reply contract.GrantReply
		if err := json.Unmarshal(msg.Data, &reply); err != nil {
			t.Fatal(err)
		}
		return reply
	}

	publish(contract.SubjectAccount, "account_billing_method.json", nil)
	credited := publish(contract.SubjectCredit, "credit_topup.json", func(m map[string]any) {
		m["credit_id"] = run + "/tu"
	})
	stop := start()
	applied(credited)
	lost := dumpKeys(t, rc, prefix) // Redis as a crash will bring it back: before the grant
	first := grant(60)
	if first.GrantedSeconds != 60 || first.Refused != "" {
		t.Fatalf("grant %+v, want 60 s", first)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.State.LastSeq <= credited {
		t.Fatalf("stream ends at %d after the grant: its decision was not journaled", info.State.LastSeq)
	}
	applied(info.State.LastSeq)
	stop()

	restoreKeys(t, rc, prefix, lost)
	if n, err := rc.Do(ctx, rc.B().Hexists().Key(prefix+"calls").Field(callID).Build()).AsBool(); err != nil || n {
		t.Fatalf("call kept after Redis lost its writes: %v (%v)", n, err)
	}
	stop = start()
	defer stop()
	applied(info.State.LastSeq)
	if n, err := rc.Do(ctx, rc.B().Hexists().Key(prefix+"calls").Field(callID).Build()).AsBool(); err != nil || !n {
		t.Fatalf("call not held again from the stream: %v (%v)", n, err)
	}
	if again := grant(60); again.GrantID != first.GrantID || again.GrantedSeconds != first.GrantedSeconds ||
		!again.ValidUntil.Equal(first.ValidUntil) {
		t.Fatalf("grant asked again %+v, want %+v", again, first)
	}
	if other := grant(30); other.Refused != contract.RefusedInvalid {
		t.Fatalf("grant asked again with other content %+v, want refused %s", other, contract.RefusedInvalid)
	}
}

type dumped struct {
	key, value string
	ttl        int64
}

// dumpKeys is every key of prefix as DUMP gives it, with its time to live.
func dumpKeys(t *testing.T, rc rueidis.Client, prefix string) []dumped {
	t.Helper()
	ctx := t.Context()
	keys, err := rc.Do(ctx, rc.B().Keys().Pattern(prefix+"*").Build()).AsStrSlice()
	if err != nil {
		t.Fatal(err)
	}
	var out []dumped
	for _, k := range keys {
		v, err := rc.Do(ctx, rc.B().Dump().Key(k).Build()).ToString()
		if err != nil {
			t.Fatal(err)
		}
		ttl, err := rc.Do(ctx, rc.B().Pttl().Key(k).Build()).AsInt64()
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, dumped{key: k, value: v, ttl: max(ttl, 0)})
	}
	return out
}

// restoreKeys puts prefix's keys back to what dumpKeys gave: the keys made since are gone.
func restoreKeys(t *testing.T, rc rueidis.Client, prefix string, keys []dumped) {
	t.Helper()
	ctx := t.Context()
	now, err := rc.Do(ctx, rc.B().Keys().Pattern(prefix+"*").Build()).AsStrSlice()
	if err != nil {
		t.Fatal(err)
	}
	if len(now) > 0 {
		if err := rc.Do(ctx, rc.B().Del().Key(now...).Build()).Error(); err != nil {
			t.Fatal(err)
		}
	}
	for _, k := range keys {
		if err := rc.Do(ctx, rc.B().Restore().Key(k.key).Ttl(k.ttl).SerializedValue(k.value).Build()).Error(); err != nil {
			t.Fatal(err)
		}
	}
}
