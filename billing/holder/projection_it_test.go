//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

func projectionFixture(t *testing.T, index bool) (*creditFixture, *RedisCredit, *contract.GrantRequest) {
	t.Helper()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")}, SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rc.Close)
	prefix := "projection_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	st := &RedisCredit{Client: rc, Prefix: prefix, IndexGrants: index, Fence: &Fence{Client: rc, Key: prefix + "fence"}}
	if err := st.Fence.Raise(t.Context(), 1); err != nil {
		t.Fatal(err)
	}
	f := newCreditFixture(t)
	f.credit.Store = st
	f.credit.writer = nil
	f.account("platform", "a", 1e9, nil)
	return f, st, &contract.GrantRequest{V: 1, CallID: "test", Tenant: "platform", Account: "a", CardVersion: "c", Rate: "0.01", WantSeconds: 60}
}

func TestIndexedGrantRecovery(t *testing.T) {
	ctx := t.Context()
	f, s, r := projectionFixture(t, true)
	ref := contract.AccountRef{Tenant: r.Tenant, Account: r.Account}
	issue := func(i int) contract.GrantReply {
		r.Seq = i
		v, e := f.credit.Grant(ctx, r, f.start)
		if e != nil || v.Refused != "" {
			t.Fatal(i, v, e)
		}
		return v
	}
	initial := issue(0)
	issue(1)
	f.answer(r.CallID, r.Tenant, r.Account, "0.01")
	fourth := issue(4)
	issue(2)
	issue(3)
	stale := &Fence{Client: s.Client, Key: s.Fence.Key}
	if e := stale.Raise(ctx, 2); e != nil {
		t.Fatal(e)
	}
	r.Seq = 5
	if _, e := f.credit.Grant(ctx, r, f.start); e == nil {
		t.Fatal("accepted stale writer")
	}
	if d, e := s.Decided(ctx, ref, r.CallID, 5); e != nil || d != nil {
		t.Fatal(d, e)
	}
	if e := s.Fence.Raise(ctx, 3); e != nil {
		t.Fatal(e)
	}
	issue(6) // must carry the failed decision too
	for i := 7; i < 100; i++ {
		issue(i)
	}
	s.IndexGrants = false
	if e := f.credit.Load(ctx); e != nil {
		t.Fatal(e)
	}
	calls, e := s.Calls(ctx)
	if e != nil || len(calls) != 1 || calls[0].Indexed != 100 || len(calls[0].Grants) != 1 {
		t.Fatal(e, len(calls))
	}
	if issue(0).GrantID != initial.GrantID || issue(4).GrantID != fourth.GrantID || issue(5).GrantID == "" {
		t.Fatal("wrong replay")
	}
	r.WantSeconds++
	if _, e := f.credit.Grant(ctx, r, f.start); !errors.Is(e, ErrGrantReused) {
		t.Fatal(e)
	}
	r.WantSeconds--
	issue(100)
	key := s.decidedKey(ref, r.CallID)
	if e := s.Client.Do(ctx, s.Client.B().Hdel().Key(key).Field("3").Build()).Error(); e != nil {
		t.Fatal(e)
	}
	r.Seq = 3
	if _, e := f.credit.Grant(ctx, r, f.start); e == nil {
		t.Fatal("missing replay accepted")
	}
	calls, e = s.Calls(ctx)
	if e != nil || calls[0].Indexed != 101 {
		t.Fatal(e)
	}
	if e := s.DeleteCall(ctx, calls[0], time.Hour); e != nil {
		t.Fatal(e)
	}
	ttl, e := s.Client.Do(ctx, s.Client.B().Ttl().Key(key).Build()).AsInt64()
	if e != nil || ttl <= 0 {
		t.Fatal(ttl, e)
	}
	if e := f.credit.Load(ctx); e != nil {
		t.Fatal(e)
	}
	if issue(0).GrantID != initial.GrantID {
		t.Fatal("lost expired call replay")
	}
}

func TestPricingViewInvalidated(t *testing.T) {
	ctx := t.Context()
	f, s, _ := projectionFixture(t, false)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	for _, card := range []string{"one", "two"} {
		n := 10
		if e := s.PutSettings(ctx, ref, Settings{Concurrency: &n, CardVersion: card, Options: []byte(`{"large":true}`)}); e != nil {
			t.Fatal(e)
		}
		full, e := s.Settings(ctx, ref)
		if e != nil {
			t.Fatal(e)
		}
		*full.Concurrency = 20
		full.Options[0] = 0
		view, e := pricingSettings(ctx, f.credit, ref)
		if e != nil || view.CardVersion != card || *view.Concurrency != 10 || string(view.Options) != `{"large":true}` {
			t.Fatal(view, e)
		}
	}
}

func TestMeasureProjection(t *testing.T) {
	if os.Getenv("MEASURE_PROJECTION") == "" {
		t.Skip("dedicated Redis only")
	}
	ctx := t.Context()
	for _, index := range []bool{false, true, true, false, false, true} {
		f, s, r := projectionFixture(t, index)
		bytesIn := func() int64 {
			info, err := s.Client.Do(ctx, s.Client.B().Info().Section("stats").Build()).ToString()
			if err != nil {
				t.Fatal(err)
			}
			_, v, ok := strings.Cut(info, "total_net_input_bytes:")
			if !ok {
				t.Fatal(info)
			}
			n, err := strconv.ParseInt(strings.Fields(v)[0], 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		const count = 512
		var times [count]time.Duration
		var a, b runtime.MemStats
		runtime.GC()
		before := bytesIn()
		runtime.ReadMemStats(&a)
		start := time.Now()
		for i := range count {
			r.Seq = i
			now := time.Now()
			v, e := f.credit.Grant(ctx, r, f.start)
			times[i] = time.Since(now)
			if e != nil || v.Refused != "" {
				t.Fatal(i, v, e)
			}
		}
		elapsed := time.Since(start)
		runtime.ReadMemStats(&b)
		wire := bytesIn() - before
		raw, e := s.Client.Do(ctx, s.Client.B().Hget().Key(s.Prefix+"calls").Field(r.CallID).Build()).ToString()
		if e != nil {
			t.Fatal(e)
		}
		slices.Sort(times[:])
		t.Logf("index=%v grant/s=%.0f p50=%v p99=%v bytes/op=%d alloc/op=%d redis_in=%d last_json=%d", index, count/elapsed.Seconds(), times[count/2], times[count*99/100], (b.TotalAlloc-a.TotalAlloc)/count, (b.Mallocs-a.Mallocs)/count, wire, len(raw))
	}
}

func TestMeasureSettings(t *testing.T) {
	if os.Getenv("MEASURE_PROJECTION") == "" {
		t.Skip("dedicated Redis only")
	}
	ctx := t.Context()
	f, s, _ := projectionFixture(t, false)
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	for _, n := range []int{0, 8192} {
		if err := s.PutSettings(ctx, ref, Settings{CardVersion: "one", BillingMethod: "usage", Options: []byte(`"` + strings.Repeat("a", n) + `"`)}); err != nil {
			t.Fatal(err)
		}
		st := state{Settings: f.credit}
		if _, e := methodOf(ctx, st, ref); e != nil {
			t.Fatal(e)
		}
		for _, full := range []bool{true, false} {
			var a, b runtime.MemStats
			const count = 10000
			runtime.GC()
			runtime.ReadMemStats(&a)
			start := time.Now()
			for range count {
				if full {
					v, e := s.Settings(ctx, ref)
					if e != nil || v.BillingMethod != "usage" {
						t.Fatal(e)
					}
				} else {
					v, e := methodOf(ctx, st, ref)
					if e != nil || v != "usage" {
						t.Fatal(e)
					}
				}
			}
			elapsed := time.Since(start)
			runtime.ReadMemStats(&b)
			t.Logf("full=%v option=%d ns/op=%d bytes/op=%d alloc/op=%d", full, n, elapsed.Nanoseconds()/count, (b.TotalAlloc-a.TotalAlloc)/count, (b.Mallocs-a.Mallocs)/count)
		}
	}
}

// TestIndexProcess is run by the disposable Redis crash harness only.
func TestIndexProcess(t *testing.T) {
	phase := os.Getenv("INDEX_CRASH_PHASE")
	if phase == "" {
		t.Skip("external process crash harness")
	}
	ctx := t.Context()
	f, s, r := projectionFixture(t, true)
	s.Prefix = os.Getenv("INDEX_CRASH_PREFIX")
	if !strings.HasPrefix(s.Prefix, "index_crash_") {
		t.Fatal("missing dedicated prefix")
	}
	s.Fence.Key = s.Prefix + "fence"
	if phase == "write" {
		if err := s.Fence.Raise(ctx, 1); err != nil {
			t.Fatal(err)
		}
		f.account(r.Tenant, r.Account, 1e9, nil)
		var replies []contract.GrantReply
		for i := range 128 {
			r.Seq = i
			v, err := f.credit.Grant(ctx, r, f.start)
			if err != nil || v.Refused != "" {
				t.Fatal(i, v, err)
			}
			replies = append(replies, v)
		}
		b, err := json.Marshal(replies)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(os.Getenv("INDEX_PROOF"), b, 0600); err != nil {
			t.Fatal(err)
		}
		for i := 128; i < 1024; i++ {
			r.Seq = i
			if _, err := f.credit.Grant(ctx, r, f.start); err != nil {
				t.Fatal(err)
			}
		}
		time.Sleep(time.Minute)
		t.Fatal("expected SIGKILL")
	}
	if phase != "recover" {
		t.Fatal(phase)
	}
	if err := s.Fence.Raise(ctx, 2); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.Load(ctx); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(os.Getenv("INDEX_PROOF"))
	if err != nil {
		t.Fatal(err)
	}
	var replies []contract.GrantReply
	if err := json.Unmarshal(data, &replies); err != nil || len(replies) != 128 {
		t.Fatal(err, len(replies))
	}
	before, err := s.Calls(ctx)
	if err != nil || len(before) != 1 || before[0].Indexed < 128 {
		t.Fatal(err, len(before))
	}
	for i, want := range replies {
		r.Seq = i
		v, err := f.credit.Grant(ctx, r, f.start)
		if err != nil || v.GrantID != want.GrantID || !v.ValidUntil.Equal(want.ValidUntil) || v.GrantedSeconds != want.GrantedSeconds || v.Final != want.Final || v.Refused != want.Refused || v.V != want.V {
			t.Fatal(i, err, v, want)
		}
	}
	after, err := s.Calls(ctx)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal("retries changed grant", err)
	}
	t.Logf("after SIGKILL recovered prefix %d, all 128 acknowledged grants exact, no state change", before[0].Indexed)
}
