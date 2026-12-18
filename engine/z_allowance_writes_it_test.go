//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// commandCalls is how many times Redis ran each command so far, scripts' commands included.
func commandCalls(t *testing.T, rs *RedisStorage) map[string]int {
	t.Helper()
	info, err := rs.client.Do(context.Background(), rs.client.B().Info().Section("commandstats").Build()).ToString()
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]int)
	for _, l := range strings.Split(info, "\r\n") {
		name, rest, ok := strings.Cut(strings.TrimPrefix(l, "cmdstat_"), ":calls=")
		if !ok {
			continue
		}
		n, _ := strconv.Atoi(rest[:strings.IndexByte(rest, ',')])
		out[name] = n
	}
	return out
}

// written is what one debit made Redis do to resources: keys checked before writing (one per resource written), hash
// writes and expiries set.
func written(t *testing.T, rs *RedisStorage, d AmountDebit) (types, hset, pexpireat int) {
	t.Helper()
	before := commandCalls(t, rs)
	if _, err := DebitAmount(d, nil); err != nil {
		t.Fatal(err)
	}
	after := commandCalls(t, rs)
	return after["type"] - before["type"], after["hset"] - before["hset"], after["pexpireat"] - before["pexpireat"]
}

// A debit writes only the resources its steps changed, a resource's head only when its Posted moved, and a window's
// expiry only when the store does not have it yet: a token charge does not rewrite the call's seconds, and the same
// window's expiry is not set on every debit (D17).
func TestADebitWritesOnlyWhatChanged(t *testing.T) {
	rs, _ := allowanceDM(t)
	if err := dm.SetResourceProfile(&ResourceProfile{Tenant: "cgrates.org", ID: "tokens", Limit: -1, Stored: true,
		UsageTTL: time.Hour, ThresholdIDs: []string{utils.MetaNone}, ByID: true, WindowRetention: time.Hour,
		Recurrence: &Recurrence{Interval: "P1D", Anchor: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}, true); err != nil {
		t.Fatal(err)
	}
	both := []string{"seconds", "tokens"}
	step := func(op string, units map[string]float64) *AllowanceStep {
		return &AllowanceStep{Op: op, UsageID: "c1", ProfileIDs: both, UnitsOf: units, Time: debitAt}
	}
	d := fenced(debit("g1", 0), "7")
	d.Allowances = []*AllowanceStep{step(AllowanceClaim, map[string]float64{"seconds": 60, "tokens": 100})}
	if _, err := DebitAmount(d, nil); err != nil {
		t.Fatal(err)
	}
	d = fenced(debit("u1", 0.5), "7")
	d.Allowances = []*AllowanceStep{step(AllowanceCapture, map[string]float64{"tokens": 40})}
	if types, hset, exp := written(t, rs, d); types != 1 || hset != 1 || exp != 0 {
		t.Fatalf("a token charge wrote %d resources, %d hashes, %d expiries; want tokens only (1, 1, 0)", types, hset,
			exp)
	}
	d = fenced(debit("u2", 0.5), "7")
	d.Allowances = []*AllowanceStep{step(AllowanceCapture, map[string]float64{"seconds": 0, "tokens": 0})}
	if types, hset, exp := written(t, rs, d); types+hset+exp != 0 {
		t.Fatalf("a capture of nothing wrote %d resources, %d hashes, %d expiries; want none", types, hset, exp)
	}
}

// A repeat of a key with the same Identity is answered from its record however its amounts and steps came out this
// time (a caller that applies the same operation again after its own state moved); another Identity is refused (A26).
func TestARepeatWithTheSameIdentityIsAnsweredFromItsRecord(t *testing.T) {
	rs, rS := allowanceDM(t)
	d := stepDebit("u1", 0.5, AllowanceCapture, "c1", map[string]float64{"seconds": 60, "credit": 0})
	d.Identity = "line-1 seconds 60"
	if _, err := DebitAmount(d, nil); err != nil {
		t.Fatal(err)
	}
	again := stepDebit("u1", 0.7, AllowanceCapture, "c1", map[string]float64{"seconds": 70, "credit": 0})
	again.Identity = d.Identity
	got, err := DebitAmount(again, nil)
	if err != nil {
		t.Fatalf("the same operation again: %v", err)
	}
	if got.Fresh || got.Cost != 0.5 {
		t.Fatalf("answered %+v, want the first answer (0.5, not fresh)", got)
	}
	if m, r := inMemory(t, rS, "seconds"), inRedis(t, rs, "seconds"); m != [2]float64{0, 60} || r != m {
		t.Fatalf("seconds memory %v, Redis %v, want 60 posted once", m, r)
	}
	if s := spent(t); s != 0.5 {
		t.Fatalf("account spent %v, want 0.5 once", s)
	}
	other := again
	other.Identity = "line-1 seconds 70"
	if _, err := DebitAmount(other, nil); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("another operation under the key answered %v, want %v", err, utils.ErrIDReused)
	}
}

// A debit that takes nothing from an account (a claim or a release, credits unmoved) checks the account's version
// with its write but does not rewrite it; one that takes credits rewrites it (D17c).
func TestADebitOfNothingLeavesItsAccountUnwritten(t *testing.T) {
	rs, _ := allowanceDM(t)
	units := map[string]float64{"seconds": 60, "credit": 0}
	sets := func(d AmountDebit) int {
		t.Helper()
		before := commandCalls(t, rs)
		if _, err := DebitAmount(d, nil); err != nil {
			t.Fatal(err)
		}
		return commandCalls(t, rs)["set"] - before["set"]
	}
	if n := sets(stepDebit("g1", 0, AllowanceClaim, "c1", units)); n != 1 {
		t.Fatalf("a claim moving no credits ran %d SETs, want 1 (its record only)", n)
	}
	if n := sets(stepDebit("u1", 0.5, AllowanceCapture, "c1", units)); n != 3 {
		t.Fatalf("a charge ran %d SETs, want 3 (account, version, record)", n)
	}
	if s := spent(t); s != 0.5 {
		t.Fatalf("account spent %v, want 0.5", s)
	}
}

// An account only checked by a write is still refused when it changed since it was read, and keeps its version when
// the write passes (D17c).
func TestAnAccountOnlyCheckedStillRefusesWhenStale(t *testing.T) {
	rs, _ := allowanceDM(t)
	acc, err := dm.GetAccount("cgrates.org:1001")
	if err != nil {
		t.Fatal(err)
	}
	stale := *acc
	stale.Version--
	rec := &MoneyRecord{Key: "check-stale", unchanged: map[string]bool{acc.ID: true}}
	if err := rs.SetAccountsWithRecordDrv([]*Account{&stale}, rec); !errors.Is(err, utils.ErrAccountChanged) {
		t.Fatalf("a stale checked account: %v, want %v", err, utils.ErrAccountChanged)
	}
	rec = &MoneyRecord{Key: "check-current", unchanged: map[string]bool{acc.ID: true}}
	version := acc.Version
	if err := rs.SetAccountsWithRecordDrv([]*Account{acc}, rec); err != nil {
		t.Fatal(err)
	}
	if again, err := rs.GetAccountDrv(acc.ID); err != nil || again.Version != version || acc.Version != version {
		t.Fatalf("checked account: stored %+v (%v), kept version %d, want both %d", again, err, acc.Version, version)
	}
}
