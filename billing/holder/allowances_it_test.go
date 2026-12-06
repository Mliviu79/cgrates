//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// TestRedisAllowancesCoverOnceSoonestFirst needs the engine's Redis at BILLING_REDIS (database 11).
func TestRedisAllowancesCoverOnceSoonestFirst(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	al := &RedisAllowances{Client: rc, Prefix: "allow_it_" + run + ":"}
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	add := func(id, seconds string, from, to time.Time, roles ...string) {
		t.Helper()
		if err := al.Add(ctx, contract.Allowance{V: 1, AllowanceID: run + id, Tenant: ref.Tenant, Account: ref.Account,
			Roles: roles, Seconds: contract.Decimal(seconds), StartsAt: from, ExpiresAt: to}); err != nil {
			t.Fatal(err)
		}
	}
	add("late", "100", day, day.AddDate(0, 2, 0), "base")
	add("soon", "30", day, day.AddDate(0, 1, 0), "base")
	add("soon", "999", day, day.AddDate(0, 1, 0), "base") // the same id again changes nothing
	add("llm", "500", day, day.AddDate(0, 1, 0), "llm")
	at := day.Add(time.Hour)
	cover := func(key, role string, seconds int64, when time.Time) int64 {
		t.Helper()
		got, err := al.Cover(ctx, ref, role, when, run+key, seconds*unitScale)
		if err != nil {
			t.Fatal(err)
		}
		return got / unitScale
	}
	if got := cover("l1", "base", 50, at); got != 50 { // 30 from soon, 20 from late
		t.Fatalf("covered %d, want 50", got)
	}
	if got := cover("l1", "base", 50, at); got != 50 { // a replay reads the first answer
		t.Fatalf("replay covered %d, want 50", got)
	}
	if got := cover("l2", "base", 100, at); got != 80 { // 80 left in late
		t.Fatalf("covered %d, want 80", got)
	}
	if got := cover("l3", "llm", 10, day.AddDate(0, 1, 1)); got != 0 { // the llm allowance has expired
		t.Fatalf("covered %d after expiry, want 0", got)
	}
	left := func(when time.Time) int64 {
		t.Helper()
		got, err := al.Left(ctx, ref, when)
		if err != nil {
			t.Fatal(err)
		}
		return got / unitScale
	}
	if got := left(at); got != 500 { // base all used; llm untouched
		t.Fatalf("left %d, want 500", got)
	}
	if got := left(day.AddDate(0, 1, 1)); got != 0 {
		t.Fatalf("left %d after expiry, want 0", got)
	}
	if got := left(day.Add(-time.Hour)); got != 0 { // not started yet
		t.Fatalf("left %d before start, want 0", got)
	}
}
