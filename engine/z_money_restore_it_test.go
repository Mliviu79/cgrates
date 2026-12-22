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
	"github.com/redis/rueidis"
)

// moneyKeys is the money state Redis holds, each key's value or hash field (key, NUL, field) as its bytes, with an
// expiry marked: the accounts, their versions and the resources, not the store's own money records and indexes.
func moneyKeys(t *testing.T, rs *RedisStorage) map[string]string {
	t.Helper()
	ctx := context.Background()
	out := map[string]string{}
	for _, prefix := range []string{utils.AccountPrefix, redisAccountVersionPrefix, utils.ResourcesPrefix} {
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
// store, less its money records (no replay onto the copy asks for one); after the store is lost, the copy restores it
// at the checkpoint's position: the balances and allowances are back, and debits go on from there.
func TestAStoreLostIsRestoredFromTheChangesItsCheckpointsTold(t *testing.T) {
	rs, rS := allowanceDM(t)
	if err := rs.deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	copy := moneyKeys(t, rs) // what was stored before money writes were deferred
	checkpoint := func(position string, release uint64) uint64 {
		t.Helper()
		done, err := dm.MoneyCheckpointDelta(utils.EmptyString, position, release, true)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range done.State {
			if strings.HasPrefix(e.Key, redisMoneyRecordPrefix) {
				t.Fatalf("checkpoint %s told a money record (%s, delete %v)", position, e.Key, e.Delete)
			}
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
		done, err := dmAt.MoneyCheckpointDelta(utils.EmptyString, position, 0, true)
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

// A cut takes what was written until it and nothing after: the checkpoint stores and tells the state of the moment of
// the cut, whatever is written before it is stored, and the next checkpoint the rest. A repeat of a debit in a cut
// not stored yet is answered from its record. A cut whose checkpoint failed is stored by the next, under what the next
// cut takes.
func TestACheckpointStoresTheMomentOfItsCut(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	take := func(key string, amount float64) {
		t.Helper()
		if got, err := DebitAmount(debit(key, amount), nil); err != nil || !got.Fresh {
			t.Fatalf("debit %s: %+v %v", key, got, err)
		}
	}
	cut := func() map[string]float64 {
		t.Helper()
		if err := dmMoney.MoneyCutIn(utils.EmptyString); err != nil {
			t.Fatal(err)
		}
		return amountBalances(t, dmMoney)
	}
	stored := func(position string) map[string]float64 {
		t.Helper()
		if _, err := dmMoney.MoneyCheckpointDelta(utils.EmptyString, position, 0, true); err != nil {
			t.Fatal(err)
		}
		acc, err := redisOnly(t).GetAccountDrv("cgrates.org:1001")
		if err != nil {
			t.Fatal(err)
		}
		return balancesOf(acc)
	}
	take("c1/l1", 2.5)
	atCut := cut()
	take("c1/l2", 1)
	if got, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil || got.Fresh {
		t.Fatalf("repeat of a debit cut and not stored: %+v %v, want its record", got, err)
	}
	if have := stored("1"); !mapsEqual(have, atCut) {
		t.Fatalf("the checkpoint stored %v, want the moment of the cut %v", have, atCut)
	}
	if recorded(t, rs, "c1/l2") {
		t.Fatal("a debit after the cut is in its checkpoint")
	}
	cut()
	take("c1/l3", 1)
	exec, broken := rs.deferred.exec, errors.New("connection lost")
	rs.deferred.exec = func(rueidis.Commands, map[string]string, uint64, uint64) error { return broken }
	if err := dmMoney.MoneyCheckpoint("2"); !errors.Is(err, broken) {
		t.Fatalf("checkpoint: %v, want %v", err, broken)
	}
	rs.deferred.exec = exec
	atCut = cut()
	take("c1/l4", 1)
	if have := stored("3"); !mapsEqual(have, atCut) {
		t.Fatalf("after a failed checkpoint the next stored %v, want its own cut %v", have, atCut)
	}
	if recorded(t, rs, "c1/l4") || !recorded(t, rs, "c1/l2") || !recorded(t, rs, "c1/l3") {
		t.Fatal("the next checkpoint stores the failed one's writes and its own cut's, none after")
	}
}

// A resource's usages and head are stored without what their key and field say already, and come back whole, also from
// values that say it too.
func TestAResourceIsStoredWithoutWhatItsKeySays(t *testing.T) {
	rs := redisOnly(t)
	at := time.Now().Add(time.Hour).UTC().Truncate(time.Microsecond)
	r := &Resource{Tenant: "cgrates.org", ID: "seconds/of/an/account", Posted: 7, Usages: map[string]*ResourceUsage{
		"call/one/time": {Tenant: "cgrates.org", ID: "call/one/time", ExpiryTime: at, Units: 60, Covered: 20,
			Captured: 10, Settling: true}}}
	key := utils.ResourcesPrefix + r.TenantID()
	t.Cleanup(func() { rs.client.Do(context.Background(), rs.client.B().Del().Key(key).Build()) })
	same := func() {
		t.Helper()
		got, err := rs.GetResourceDrv(r.Tenant, r.ID)
		if err != nil {
			t.Fatal(err)
		}
		if ru := got.Usages["call/one/time"]; got.TenantID() != r.TenantID() || got.Posted != 7 || ru == nil ||
			!ru.ExpiryTime.Equal(at) || ru.Tenant != r.Tenant || ru.ID != "call/one/time" || ru.Units != 60 ||
			ru.Covered != 20 || ru.Captured != 10 || !ru.Settling {
			t.Fatalf("came back %+v holding %+v", got, ru)
		}
	}
	if err := rs.SetResourceDrv(r); err != nil {
		t.Fatal(err)
	}
	same()
	fields, err := rs.client.Do(context.Background(), rs.client.B().Hgetall().Key(key).Build()).AsStrMap()
	if err != nil {
		t.Fatal(err)
	}
	for f, v := range fields {
		if strings.Contains(v, r.Tenant) || strings.Contains(v, "call/one") {
			t.Fatalf("%s stored as %q, which repeats its key", f, v)
		}
	}
	usage, err := rs.ms.Marshal(r.Usages["call/one/time"])
	if err != nil {
		t.Fatal(err)
	}
	if err := rs.client.Do(context.Background(), rs.client.B().Hset().Key(key).FieldValue().
		FieldValue(redisUsageField+"call/one/time", rueidis.BinaryString(usage)).Build()).Error(); err != nil {
		t.Fatal(err)
	}
	same()
}
