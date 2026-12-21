//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// moneyKeys is the money state Redis holds, each key's value or hash field (key, NUL, field) as its bytes, with an
// expiry marked: the accounts, their versions, the resources and the money records, not the store's own indexes.
func moneyKeys(t *testing.T, rs *RedisStorage) map[string]string {
	t.Helper()
	ctx := context.Background()
	out := map[string]string{}
	for _, prefix := range []string{utils.AccountPrefix, redisAccountVersionPrefix, utils.ResourcesPrefix,
		redisMoneyRecordPrefix} {
		keys, err := rs.client.Do(ctx, rs.client.B().Keys().Pattern(prefix+"*").Build()).AsStrSlice()
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range keys {
			typ, err := rs.client.Do(ctx, rs.client.B().Type().Key(key).Build()).ToString()
			if err != nil {
				t.Fatal(err)
			}
			if typ == "hash" {
				fields, err := rs.client.Do(ctx, rs.client.B().Hgetall().Key(key).Build()).AsStrMap()
				if err != nil {
					t.Fatal(err)
				}
				for f, v := range fields {
					out[key+"\x00"+f] = v
				}
			} else if out[key], err = rs.client.Do(ctx, rs.client.B().Get().Key(key).Build()).ToString(); err != nil {
				t.Fatal(err)
			}
			if ttl, err := rs.client.Do(ctx, rs.client.B().Pttl().Key(key).Build()).AsInt64(); err != nil {
				t.Fatal(err)
			} else if ttl > 0 {
				out[key+"\x00expires"] = "yes"
			}
		}
	}
	return out
}

// apply puts a checkpoint's changes on copy, as moneyKeys spells the store.
func apply(copy map[string]string, state []*MoneyStateEntry) {
	for _, e := range state {
		switch {
		case e.Delete && e.Field == utils.EmptyString:
			maps.DeleteFunc(copy, func(k, _ string) bool { return k == e.Key || strings.HasPrefix(k, e.Key+"\x00") })
		case e.Delete:
			delete(copy, e.Key+"\x00"+e.Field)
		case e.Value == nil:
			copy[e.Key+"\x00expires"] = "yes"
		case e.Field != utils.EmptyString:
			copy[e.Key+"\x00"+e.Field] = string(e.Value)
		default:
			copy[e.Key] = string(e.Value)
		}
	}
}

// restoreState is copy as the entries MoneyRestore takes: each value, and each expiry at expireAt.
func restoreState(copy map[string]string, expireAt time.Time) []*MoneyStateEntry {
	var out []*MoneyStateEntry
	for k, v := range copy {
		key, field, _ := strings.Cut(k, "\x00")
		if field == "expires" {
			out = append(out, &MoneyStateEntry{Key: key, ExpireAt: expireAt.UnixMilli()})
			continue
		}
		out = append(out, &MoneyStateEntry{Key: key, Field: field, Value: []byte(v)})
	}
	return out
}

// Every checkpoint tells the changes it stored, in the store's own bytes, so a copy kept elsewhere stays equal to the
// store; after the store is lost, the copy restores it at the checkpoint's position: the balances and allowances are
// back, a repeat of a request it holds the record of is answered from it, and debits go on from there.
func TestAStoreLostIsRestoredFromTheChangesItsCheckpointsTold(t *testing.T) {
	rs, rS := allowanceDM(t)
	if err := rs.deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	copy := moneyKeys(t, rs) // what was stored before money writes were deferred
	checkpoint := func(position string, release uint64) uint64 {
		t.Helper()
		done, err := dm.MoneyCheckpointDelta(utils.EmptyString, position, 0, release, true)
		if err != nil {
			t.Fatal(err)
		}
		apply(copy, done.State)
		if have := moneyKeys(t, rs); !maps.Equal(have, copy) {
			t.Fatalf("after checkpoint %s the copy holds\n%q\nthe store\n%q", position, copy, have)
		}
		return done.Number
	}
	claim := debit("g1", 0)
	claim.Allowances = []*AllowanceStep{{Op: AllowanceClaim, UsageID: "c1", ProfileIDs: []string{"seconds", "credit",
		"daily"}, UnitsOf: map[string]float64{"seconds": 60, "credit": credits(5), "daily": 60}}}
	if _, err := DebitAmount(claim, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	n1 := checkpoint("1", 0)
	final := debit("u1", 3)
	final.Allowances = []*AllowanceStep{{Op: AllowanceFinal, UsageID: "c1", ProfileIDs: []string{"seconds", "credit",
		"daily"}, UnitsOf: map[string]float64{"seconds": 70, "credit": credits(3), "daily": 70}}}
	if _, err := DebitAmount(final, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l2", 1), nil); err != nil {
		t.Fatal(err)
	}
	checkpoint("2", n1) // releases the records of checkpoint 1
	balances := amountBalances(t, dm)
	seconds := inMemory(t, rS, "seconds")

	if err := rs.Flush(utils.EmptyString); err != nil { // the store is lost
		t.Fatal(err)
	}
	rs2, dmAfter := restarted(t, time.Minute)
	Cache.Clear(nil)
	if _, err := dmAfter.MoneyRestore("2", restoreState(copy, time.Now().Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if have := moneyKeys(t, rs2); !maps.Equal(have, copy) {
		t.Fatalf("restored store holds\n%q\nwant\n%q", have, copy)
	}
	if at, err := dmAfter.MoneyCheckpointPosition(); err != nil || at != "2" {
		t.Fatalf("restored at %q (%v), want 2", at, err)
	}
	if got := amountBalances(t, dmAfter); !mapsEqual(got, balances) {
		t.Fatalf("restored balances %v, want %v", got, balances)
	}
	if got, err := DebitAmount(debit("c1/l2", 1), nil); err != nil || got.Fresh {
		t.Fatalf("repeat of a restored record: %+v %v, want it answered from the record", got, err)
	}
	if _, err := dmAfter.MoneyRestore("2", nil); !errors.Is(err, utils.ErrExists) {
		t.Fatalf("restore over a store holding a checkpoint: %v, want EXISTS", err)
	}
	rSAfter := NewResourceService(dmAfter, rS.cgrcfg, rS.filterS, nil)
	SetAllowanceService(rSAfter)
	if got := inMemory(t, rSAfter, "seconds"); got != seconds {
		t.Fatalf("restored seconds %v, want %v", got, seconds)
	}
	if _, err := DebitAmount(debit("c1/l3", 0.5), nil); err != nil {
		t.Fatal(err)
	}
	balances["main"] -= 0.5
	if got := amountBalances(t, dmAfter); !mapsEqual(got, balances) {
		t.Fatalf("balances after a debit on the restored store %v, want %v", got, balances)
	}
}

// Each checkpoint names the one stored before it, also across a restart and after a restore, so a copy kept from
// their changes knows when it missed one; it then starts again from the whole state, which equals the store.
func TestACheckpointNamesTheOneBeforeItAndTheWholeStateEqualsTheStore(t *testing.T) {
	rs, _ := allowanceDM(t)
	if err := rs.deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	checkpoint := func(dmAt *DataManager, position string, previous uint64) uint64 {
		t.Helper()
		done, err := dmAt.MoneyCheckpointDelta(utils.EmptyString, position, 0, 0, true)
		if err != nil {
			t.Fatal(err)
		}
		if done.Previous != previous {
			t.Fatalf("checkpoint %s names %d before it, want %d", position, done.Previous, previous)
		}
		return done.Number
	}
	whole := func(dmAt *DataManager, rsAt *RedisStorage, position string, number uint64) map[string]string {
		t.Helper()
		at, n, state, err := dmAt.MoneyState()
		if err != nil {
			t.Fatal(err)
		}
		if at != position || n != number {
			t.Fatalf("whole state at %q number %d, want %q %d", at, n, position, number)
		}
		have := map[string]string{}
		apply(have, state)
		if store := moneyKeys(t, rsAt); !maps.Equal(have, store) {
			t.Fatalf("whole state\n%q\nthe store\n%q", have, store)
		}
		return have
	}
	if _, err := DebitAmount(debit("a1", 2), nil); err != nil {
		t.Fatal(err)
	}
	n1 := checkpoint(dm, "1", 0)
	if _, err := DebitAmount(debit("a2", 1), nil); err != nil {
		t.Fatal(err)
	}
	n2 := checkpoint(dm, "2", n1)
	whole(dm, rs, "2", n2)

	rs2, dm2 := restarted(t, time.Minute)
	if _, err := DebitAmount(debit("a3", 1), nil); err != nil {
		t.Fatal(err)
	}
	n3 := checkpoint(dm2, "3", n2)
	copy := whole(dm2, rs2, "3", n3)

	if err := rs2.Flush(utils.EmptyString); err != nil { // the store is lost
		t.Fatal(err)
	}
	_, dm3 := restarted(t, time.Minute)
	Cache.Clear(nil)
	n4, err := dm3.MoneyRestore("3", restoreState(copy, time.Now().Add(time.Hour)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("a4", 1), nil); err != nil {
		t.Fatal(err)
	}
	checkpoint(dm3, "4", n4)
}

// A debit whose input the caller never replays from a checkpoint at or past it (AmountDebit.Input at or before the
// checkpoint's covered place) is stored in Redis as any other, so a restart that replays from an earlier place is
// answered from its record, but the checkpoint does not tell it, nor its release: a copy kept from the changes holds
// every other record, restores the store less those, and a repeat of a told record is still answered from it. The
// whole state leaves the untold records out too.
func TestARecordOfInputACheckpointCoversIsStoredButNotTold(t *testing.T) {
	rs, _ := allowanceDM(t)
	if err := rs.deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	copy := moneyKeys(t, rs)
	told := func(state []*MoneyStateEntry, key string) bool {
		for _, e := range state {
			if e.Key == redisMoneyRecordPrefix+debitKey(key) {
				return true
			}
		}
		return false
	}
	covered := debit("c1/l1", 2) // its input, 5, is at or before the checkpoint's
	covered.Input = 5
	after := debit("c1/l2", 1) // its input, 9, is past it: a restore at the checkpoint replays it
	after.Input = 9
	for _, d := range []AmountDebit{covered, after, debit("g1", 0.5)} { // g1 names no input: always told
		if _, err := DebitAmount(d, nil); err != nil {
			t.Fatal(err)
		}
	}
	done, err := dm.MoneyCheckpointDelta(utils.EmptyString, "7", 7, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if told(done.State, "c1/l1") || !told(done.State, "c1/l2") || !told(done.State, "g1") {
		t.Fatalf("checkpoint told c1/l1 %v (want false), c1/l2 %v, g1 %v (want true)", told(done.State, "c1/l1"),
			told(done.State, "c1/l2"), told(done.State, "g1"))
	}
	if !recorded(t, rs, "c1/l1") {
		t.Fatal("a record of covered input is not in Redis")
	}
	apply(copy, done.State)
	_, _, whole, err := dm.MoneyState()
	if err != nil {
		t.Fatal(err)
	}
	if told(whole, "c1/l1") || !told(whole, "c1/l2") {
		t.Fatalf("whole state holds c1/l1 %v (want false), c1/l2 %v (want true)", told(whole, "c1/l1"),
			told(whole, "c1/l2"))
	}
	if _, err := DebitAmount(debit("c1/l3", 0.25), nil); err != nil {
		t.Fatal(err)
	}
	done2, err := dm.MoneyCheckpointDelta(utils.EmptyString, "10", 10, done.Number, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range done2.State {
		if e.Key == redisMoneyRecordPrefix+debitKey("c1/l1") {
			t.Fatalf("the release told %+v of a record it never told", e)
		}
	}
	if recorded(t, rs, "c1/l1") || recorded(t, rs, "c1/l2") {
		t.Fatal("released records are still in Redis")
	}
	apply(copy, done2.State)
	if have := moneyKeys(t, rs); !maps.Equal(have, copy) {
		t.Fatalf("after the release the copy holds\n%q\nthe store\n%q", copy, have)
	}
	balances := amountBalances(t, dm)

	if err := rs.Flush(utils.EmptyString); err != nil { // the store is lost
		t.Fatal(err)
	}
	_, dmAfter := restarted(t, time.Minute)
	Cache.Clear(nil)
	if _, err := dmAfter.MoneyRestore("10", restoreState(copy, time.Now().Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	if got := amountBalances(t, dmAfter); !mapsEqual(got, balances) {
		t.Fatalf("restored balances %v, want %v", got, balances)
	}
	if got, err := DebitAmount(debit("c1/l3", 0.25), nil); err != nil || got.Fresh {
		t.Fatalf("repeat of a told record after the restore: %+v %v, want it answered from the record", got, err)
	}
}
