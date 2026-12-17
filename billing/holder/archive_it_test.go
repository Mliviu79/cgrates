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
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
)

// TestHolderArchivesAQuietCallAndBringsItBackForALateLine needs what TestHolderAppliesTheStreamOnceAndReplays does
// and a Postgres database at BILLING_ARCHIVE_URL (default postgres://postgres:pg@127.0.0.1:5433/postgres).
func TestHolderArchivesAQuietCallAndBringsItBackForALateLine(t *testing.T) {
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
	for _, name := range []string{"BILLING_AR", "BILLING_OUT_AR"} {
		if err := js.DeleteStream(ctx, name); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
			t.Fatal(err)
		}
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_AR", Subjects: []string{InputSubjects}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_AR")
	if _, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_OUT_AR",
		Subjects: []string{"billing.out.>"}}); err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_OUT_AR")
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
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	pool, err := pgxpool.New(ctx, envOr("BILLING_ARCHIVE_URL", "postgres://postgres:pg@127.0.0.1:5433/postgres"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	store := &PostgresArchive{Pool: pool}
	if err := store.Prepare(ctx); err != nil {
		t.Fatal(err)
	}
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

	account, call := "acc-"+run, "call-"+run
	defer pool.Exec(context.Background(), `DELETE FROM billing_calls WHERE call = $1`, call)
	publish := func(subject, fixture string, edit func(map[string]any)) uint64 {
		var m map[string]any
		if err := json.Unmarshal(readFixture(t, fixture), &m); err != nil {
			t.Fatal(err)
		}
		if _, has := m["account"]; has {
			m["account"] = account
		}
		if _, has := m["call_id"]; has {
			m["call_id"] = call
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
	line := func(id string) func(map[string]any) { return func(m map[string]any) { m["line_id"] = run + "/" + id } }
	publish(contract.SubjectAccount, "account_billing_method.json", nil)
	publish(contract.SubjectCredit, "credit_topup.json", func(m map[string]any) { m["credit_id"] = run + "/c" })
	publish(contract.SubjectCallAnswered, "call_answered.json", func(m map[string]any) {
		m["answered_at"] = time.Now().UTC().Format(time.RFC3339)
	})
	last := publish(contract.SubjectUsage, "usage_seconds.json", line("first"))

	prefix := "billing_holder_" + run + ":"
	positions := &RedisPositions{Client: rc, Prefix: prefix}
	archive := &Archiver{Client: rc, Prefix: prefix, Store: store, Window: time.Hour, Batch: 10}
	run1 := func(name string, upTo uint64) {
		t.Helper()
		parents := &RedisParents{Client: rc, Prefix: prefix}
		h := &Holder{Stream: stream, Engine: eng, Positions: positions, Parents: parents,
			Calls: &RedisCallLines{Client: rc, Prefix: prefix}, Cards: &RedisCards{Client: rc, Prefix: prefix},
			Sheets: &NATSSheets{Conn: nc},
			Credit: &Credit{Config: testCreditConfig, Engine: eng, Parents: parents,
				Store: &RedisCredit{Client: rc, Prefix: prefix},
				Out:   running(t, &NATSPublisher{Conn: nc, JS: js, Entitlements: entitle})},
			TickEvery: 100 * time.Millisecond, Conn: nc,
			Lease: &Lease{KV: kv, Holder: name, TTL: 3 * time.Second},
			Log:   slog.New(slog.NewTextHandler(io.Discard, nil)), CallTimeout: 5 * time.Second,
			MaxBackoff: 100 * time.Millisecond, Archive: archive}
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- h.Run(runCtx) }()
		defer func() { cancel(); <-done }()
		for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
			applied, err := positions.Applied(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if applied == upTo {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s applied up to %d of %d", name, applied, upTo)
			}
		}
	}
	exists := func(key string) bool {
		n, err := rc.Do(ctx, rc.B().Exists().Key(prefix+key).Build()).AsInt64()
		if err != nil {
			t.Fatal(err)
		}
		return n == 1
	}

	run1("first", last)
	before := balanceOf(t, eng, account)
	tiers, err := rc.Do(ctx, rc.B().Smembers().Key(callKeysKey(prefix, call)).Build()).AsStrSlice()
	if err != nil || len(tiers) == 0 || !exists("stamp:"+call) || !exists("call:"+call) {
		t.Fatalf("the call's evidence is not in Redis (tier counts %v, %v)", tiers, err)
	}
	accrual := prefix + "accrual:" + run + "/first"
	if !slices.Contains(tiers, accrual) {
		t.Fatalf("what the line accrued is not among the call's keys %v", tiers)
	}
	if ttl, err := rc.Do(ctx, rc.B().Ttl().Key(accrual).Build()).AsInt64(); err != nil || ttl != -1 {
		t.Fatalf("what the line accrued expires in %d s (%v): it is kept with the call", ttl, err)
	}

	// still busy within the window; quiet past it: its evidence moves to the archive
	if moved, err := archive.Sweep(ctx, time.Now()); err != nil || moved != 0 {
		t.Fatalf("a busy call was archived: %d, %v", moved, err)
	}
	if moved, err := archive.Sweep(ctx, time.Now().Add(2*time.Hour)); err != nil || moved != 1 {
		t.Fatalf("archived %d calls (%v), want 1", moved, err)
	}
	for _, key := range append([]string{"stamp:" + call, "call:" + call, "sheets:" + call, "applied:" + call,
		"callkeys:" + call}, tiers...) {
		if exists(key[len(prefixOf(key, prefix)):]) {
			t.Fatalf("%s still in Redis after archiving", key)
		}
	}
	if ev, err := store.Load(ctx, call); err != nil || ev == nil || ev.Keys["stamp:"+call].String == nil {
		t.Fatalf("archived evidence %+v (%v)", ev, err)
	}

	// a late line of the call: its evidence comes back and the line is priced at the call's stamp, its seconds
	// counted on from the call's running total (134.84 s start 135, the first line took 68); the first line sent
	// again is answered from what came back, and charged nothing more
	publish(contract.SubjectUsage, "usage_seconds.json", line("first"))
	late := publish(contract.SubjectUsage, "usage_seconds.json", line("late"))
	run1("second", late)
	if got, want := balanceOf(t, eng, account), before-67*0.024/60; math.Abs(got-want) > 1e-9 {
		t.Fatalf("balance after the late line %v, want %v", got, want)
	}
	if !exists("stamp:" + call) {
		t.Fatal("the call's evidence is not back in Redis")
	}
}

// prefixOf returns prefix when key starts with it, else nothing: tier keys are listed with the prefix.
func prefixOf(key, prefix string) string {
	if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
		return prefix
	}
	return ""
}

// Calls kept in Redis before the archive came are listed once, with their per-call tier counts, so they move too.
func TestArchiverListsTheCallsAlreadyInRedis(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	prefix := "billing_index_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	tier := prefix + "accrued:r-acme/acc-1/openai/gpt/4o/text_in/true/call/c-old"
	for _, cmd := range (rueidis.Commands{
		rc.B().Set().Key(prefix + "stamp:c-old").Value("{}").Build(),
		rc.B().Hset().Key(prefix+"call:c-pending").FieldValue().FieldValue("pending:l1", "{}").Build(),
		rc.B().Hset().Key(tier).FieldValue().FieldValue("count", "1").Build(),
	}) {
		if err := rc.Do(ctx, cmd).Error(); err != nil {
			t.Fatal(err)
		}
	}
	a := &Archiver{Client: rc, Prefix: prefix, Store: emptyArchive{}}
	now := time.Now()
	if err := a.Index(ctx, now); err != nil {
		t.Fatal(err)
	}
	calls, err := rc.Do(ctx, rc.B().Zrange().Key(prefix+"touched").Min("0").Max("-1").Build()).AsStrSlice()
	if err != nil || len(calls) != 2 {
		t.Fatalf("listed calls %v (%v), want c-old and c-pending", calls, err)
	}
	keys, err := rc.Do(ctx, rc.B().Smembers().Key(callKeysKey(prefix, "c-old")).Build()).AsStrSlice()
	if err != nil || len(keys) != 1 || keys[0] != tier {
		t.Fatalf("tier counts of c-old %v (%v)", keys, err)
	}
	// once only: a call removed since is not listed again
	if err := rc.Do(ctx, rc.B().Del().Key(prefix+"touched").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	if err := a.Index(ctx, now); err != nil {
		t.Fatal(err)
	}
	if n, _ := rc.Do(ctx, rc.B().Exists().Key(prefix+"touched").Build()).AsInt64(); n != 0 {
		t.Fatal("the calls were listed a second time")
	}
}

// emptyArchive is an archive holding no call.
type emptyArchive struct{}

func (emptyArchive) Save(context.Context, string, Evidence, time.Time) error { return nil }

func (emptyArchive) Load(context.Context, string) (*Evidence, error) { return nil, nil }

func (emptyArchive) Calls(context.Context, func(string, time.Time) error) error { return nil }
