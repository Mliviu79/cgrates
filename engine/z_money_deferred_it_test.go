//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"errors"
	"fmt"
	"github.com/cgrates/cgrates/guardian"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// deferredDM is the Redis of the money tests with money writes kept in memory until a checkpoint, a checkpointed
// record answered from memory for window, and account 1001 (amountAccount) stored by a checkpoint at position "0".
func deferredDM(t *testing.T, window time.Duration) (*RedisStorage, *DataManager) {
	t.Helper()
	mw, dmMoney := newMoneyDM(t, utils.MetaRedis)
	rs := mw.(*RedisStorage)
	if err := rs.deferMoney(window); err != nil {
		t.Fatal(err)
	}
	amountAccount(t, dmMoney)
	if err := dmMoney.MoneyCheckpoint("0"); err != nil {
		t.Fatal(err)
	}
	return rs, dmMoney
}

// restarted is a new engine on the same Redis, as after a crash: what memory held and no checkpoint stored is gone.
func restarted(t *testing.T, window time.Duration) (*RedisStorage, *DataManager) {
	t.Helper()
	rs, err := NewRedisStorage("127.0.0.1:6379", 10, "", "", utils.MsgPack, 10, 20, "", false,
		5*time.Second, 0, 5*time.Second, 0, 0, false, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := rs.deferMoney(window); err != nil {
		t.Fatal(err)
	}
	dropDebitAccounts()
	dmMoney := NewDataManager(rs, dm.cacheCfg, nil)
	prev := dm
	SetDataStorage(dmMoney)
	t.Cleanup(func() {
		SetDataStorage(prev)
		rs.Close()
	})
	return rs, dmMoney
}

// stored is the account as Redis holds it, and its version.
func stored(t *testing.T, rs *RedisStorage) (string, string) {
	t.Helper()
	return redisGet(t, rs, "GET", utils.AccountPrefix+"cgrates.org:1001"),
		redisGet(t, rs, "GET", redisAccountVersionPrefix+"cgrates.org:1001")
}

// A debit changes memory only: Redis holds the account as before and no record, until a checkpoint stores both with
// its position in one write.
func TestADeferredDebitIsStoredByTheCheckpoint(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	acc, ver := stored(t, rs)
	before := commandCalls(t, rs)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	if after := commandCalls(t, rs); after["evalsha"]+after["eval"]+after["set"]+after["exec"] !=
		before["evalsha"]+before["eval"]+before["set"]+before["exec"] {
		t.Fatalf("a deferred debit wrote to Redis: %v -> %v", before, after)
	}
	if a, v := stored(t, rs); a != acc || v != ver {
		t.Fatal("Redis holds the debit before a checkpoint")
	}
	if r := recorded(t, rs, "c1/l1"); r {
		t.Fatal("Redis holds the record before a checkpoint")
	}
	want := map[string]float64{"main": 10, "credit_c": 0.5, "credit_p": 0, "credit_old": 5}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, want) {
		t.Fatalf("balances in memory %v, want %v", b, want)
	}
	if err := dmMoney.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	if _, v := stored(t, rs); v == ver {
		t.Fatal("the checkpoint did not store the account")
	}
	if r := recorded(t, rs, "c1/l1"); !r {
		t.Fatal("the checkpoint did not store the record")
	}
	if p, err := dmMoney.MoneyCheckpointPosition(); err != nil || p != "1" {
		t.Fatalf("position %q, %v; want 1", p, err)
	}
	_, dmAfter := restarted(t, time.Minute)
	if b := amountBalances(t, dmAfter); !mapsEqual(b, want) {
		t.Fatalf("balances after a restart %v, want %v", b, want)
	}
}

// recorded is whether Redis holds the record of debit(key, ...).
func recorded(t *testing.T, rs *RedisStorage, key string) bool {
	t.Helper()
	n, err := rs.client.Do(context.Background(), rs.client.B().Exists().Key(redisMoneyRecordPrefix+debitKey(key)).
		Build()).AsInt64()
	if err != nil {
		t.Fatal(err)
	}
	return n == 1
}

// debitKey is the money record key of debit(key, ...).
func debitKey(key string) string {
	return amountKeyPrefix + utils.ConcatenatedKey("cgrates.org:1001", key)
}

// A crash loses what no checkpoint stored; a replay of the input after the checkpoint's position charges it again
// once, and a repeat of what the checkpoint covered is answered from its record, never charged twice.
func TestACrashLosesOnlyWhatAReplayRedoes(t *testing.T) {
	_, dmMoney := deferredDM(t, time.Minute)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	if err := dmMoney.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l2", 1), nil); err != nil {
		t.Fatal(err)
	}
	_, dmAfter := restarted(t, time.Minute)
	if p, err := dmAfter.MoneyCheckpointPosition(); err != nil || p != "1" {
		t.Fatalf("position %q, %v; want 1", p, err)
	}
	if b := amountBalances(t, dmAfter); !mapsEqual(b, map[string]float64{"main": 10, "credit_c": 0.5,
		"credit_p": 0, "credit_old": 5}) {
		t.Fatalf("balances after the crash %v, want l1 only", b)
	}
	got, err := DebitAmount(debit("c1/l2", 1), nil) // the replay from position 1
	if err != nil {
		t.Fatal(err)
	}
	if !got.Fresh {
		t.Fatal("the lost debit was answered as a repeat")
	}
	if got, err = DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	if got.Fresh {
		t.Fatal("a debit the checkpoint stored was charged again after the restart")
	}
	want := map[string]float64{"main": 9.5, "credit_c": 0, "credit_p": 0, "credit_old": 5}
	if b := amountBalances(t, dmAfter); !mapsEqual(b, want) {
		t.Fatalf("balances %v, want %v", b, want)
	}
}

// After its checkpoint memory knows a record by its key alone (a stored record is history): a repeat within the
// window is known as one without a read, and answered from the record Redis stores.
func TestACheckpointedRepeatIsAnsweredFromItsStoredRecord(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	if err := dmMoney.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	if rec, data, found := rs.deferred.record(debitKey("c1/l1")); !found || rec != nil || data != nil {
		t.Fatalf("memory keeps record %v, %d bytes, found %v; want its key alone", rec, len(data), found)
	}
	got, err := DebitAmount(debit("c1/l1", 2.5), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Fresh || got.Cost != 2.5 {
		t.Fatalf("repeat answered %+v, want the record's answer", got)
	}
	if _, err := DebitAmount(debit("c1/l1", 3), nil); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("other content under the key: %v, want %v", err, utils.ErrIDReused)
	}
}

// A checkpoint of many records takes their keys into memory a share at a time: a debit looking up a record meanwhile
// waits for one share, never for the whole checkpoint.
func TestACheckpointOfManyRecordsHoldsNoDebitUp(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	d := rs.deferred
	d.exec = func(rueidis.Commands, map[string]string, uint64, uint64) error { return nil } // stored: Redis is not what is measured
	const n = 400_000
	d.mu.Lock()
	for i := range n {
		key := fmt.Sprintf("r%d", i)
		d.pending.records[key] = pendingRecord{rec: &MoneyRecord{Key: key, Hash: "h"}}
	}
	d.mu.Unlock()
	done := make(chan error, 1)
	go func() { done <- dmMoney.MoneyCheckpoint("1") }()
	var longest time.Duration
	for checkpointing := true; checkpointing; {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
			checkpointing = false
		default:
		}
		start := time.Now()
		d.record("absent")
		longest = max(longest, time.Since(start))
	}
	if _, _, found := d.record(fmt.Sprintf("r%d", n-1)); !found {
		t.Fatal("a checkpointed record is not known")
	}
	t.Logf("longest lookup wait %v", longest)
	if longest > 150*time.Millisecond {
		t.Fatalf("a lookup waited %v during a checkpoint of %d records; want one share's wait", longest, n)
	}
}

// Writes of one account between two checkpoints build on each other: a top-up and the debits around it all land,
// and the checkpoint stores the account once, as the last left it.
func TestWritesBetweenCheckpointsAllLand(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := TopUpOnce("cgrates.org", "1001", "main", 4, "top-1", NewBalance{}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l2", 1), nil); err != nil {
		t.Fatal(err)
	}
	before := commandCalls(t, rs)
	if err := dmMoney.MoneyCheckpoint("3"); err != nil {
		t.Fatal(err)
	}
	if n := commandCalls(t, rs)["set"] - before["set"]; n != 2+3+2 {
		t.Fatalf("the checkpoint ran %d SETs, want 7: the account and its version once, 3 records, the position "+
			"and the checkpoint's number",
			n)
	}
	_, dmAfter := restarted(t, time.Minute)
	want := map[string]float64{"main": 13.5, "credit_c": 0, "credit_p": 0, "credit_old": 5}
	if b := amountBalances(t, dmAfter); !mapsEqual(b, want) {
		t.Fatalf("balances after a restart %v, want %v", b, want)
	}
}

// A checkpoint that fails loses nothing: its writes go back under those made since, and the next stores them all.
func TestAFailedCheckpointIsStoredByTheNext(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	exec := rs.deferred.exec
	broken := errors.New("connection lost")
	rs.deferred.exec = func(rueidis.Commands, map[string]string, uint64, uint64) error { return broken }
	if err := dmMoney.MoneyCheckpoint("1"); !errors.Is(err, broken) {
		t.Fatalf("checkpoint: %v, want %v", err, broken)
	}
	rs.deferred.exec = exec
	if _, err := DebitAmount(debit("c1/l2", 1), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil { // its record is still known
		t.Fatal(err)
	}
	if err := dmMoney.MoneyCheckpoint("2"); err != nil {
		t.Fatal(err)
	}
	_, dmAfter := restarted(t, time.Minute)
	want := map[string]float64{"main": 9.5, "credit_c": 0, "credit_p": 0, "credit_old": 5}
	if b := amountBalances(t, dmAfter); !mapsEqual(b, want) {
		t.Fatalf("balances after a restart %v, want %v", b, want)
	}
	for _, k := range []string{"c1/l1", "c1/l2"} {
		if r := recorded(t, rs, k); !r {
			t.Fatalf("record %s not stored", k)
		}
	}
}

// redisOnly reads Redis as it is, without what memory holds.
func redisOnly(t *testing.T) *RedisStorage {
	t.Helper()
	rs, err := NewRedisStorage("127.0.0.1:6379", 10, "", "", utils.MsgPack, 10, 20, "", false,
		5*time.Second, 0, 5*time.Second, 0, 0, false, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rs.Close)
	return rs
}

// An allowance step's resources change in memory with its debit and are stored by the checkpoint with it; a read
// while they are not stored yet (the resource left the cache) sees them.
func TestADeferredAllowanceStepIsStoredWithItsDebit(t *testing.T) {
	rs, rS := allowanceDM(t)
	if err := rs.deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := dm.MoneyCheckpoint("0"); err != nil {
		t.Fatal(err)
	}
	plain := redisOnly(t)
	claim := debit("g1", 0)
	claim.Allowances = []*AllowanceStep{{Op: AllowanceClaim, UsageID: "c1", ProfileIDs: []string{"seconds", "credit"},
		UnitsOf: map[string]float64{"seconds": 60, "credit": credits(5)}}}
	if _, err := DebitAmount(claim, nil); err != nil {
		t.Fatal(err)
	}
	if m, r := inMemory(t, rS, "seconds"), inRedis(t, plain, "seconds"); m != [2]float64{60, 0} || r != [2]float64{} {
		t.Fatalf("seconds memory %v, Redis %v; want 60 held in memory only", m, r)
	}
	if err := dm.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	if r := inRedis(t, plain, "seconds"); r != [2]float64{60, 0} {
		t.Fatalf("seconds in Redis %v after the checkpoint, want 60 held", r)
	}
	final := debit("u1", 3)
	final.Allowances = []*AllowanceStep{{Op: AllowanceFinal, UsageID: "c1", ProfileIDs: []string{"seconds", "credit"},
		UnitsOf: map[string]float64{"seconds": 70, "credit": credits(3)}}}
	if _, err := DebitAmount(final, nil); err != nil {
		t.Fatal(err)
	}
	Cache.Clear(nil) // read again from the DataDB: Redis and what is not stored yet
	if m, r := inMemory(t, rS, "seconds"), inRedis(t, plain, "seconds"); m != [2]float64{0, 70} ||
		r != [2]float64{60, 0} {
		t.Fatalf("seconds memory %v, Redis %v; want 70 posted in memory, 60 held in Redis", m, r)
	}
	if err := dm.MoneyCheckpoint("2"); err != nil {
		t.Fatal(err)
	}
	if r := inRedis(t, plain, "seconds"); r != [2]float64{0, 70} {
		t.Fatalf("seconds in Redis %v after the checkpoint, want 70 posted", r)
	}
}

// countingMarshaler counts the accounts, resource heads and usages it encodes.
type countingMarshaler struct {
	Marshaler
	accounts, heads, usages int
}

func (m *countingMarshaler) Marshal(v any) ([]byte, error) {
	switch v.(type) {
	case *Account:
		m.accounts++
	case *resourceHead:
		m.heads++
	case *resourceUsage:
		m.usages++
	}
	return m.Marshaler.Marshal(v)
}

// An account debited many times between two checkpoints is encoded once, by the checkpoint: never by a debit, under
// its lock.
func TestAnAccountIsEncodedOncePerCheckpoint(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	m := &countingMarshaler{Marshaler: rs.ms}
	rs.ms = m
	for _, k := range []string{"c1/l1", "c1/l2", "c1/l3"} {
		if _, err := DebitAmount(debit(k, 1), nil); err != nil {
			t.Fatal(err)
		}
	}
	if m.accounts != 0 {
		t.Fatalf("debits encoded the account %d times, want none", m.accounts)
	}
	if err := dmMoney.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	if m.accounts != 1 {
		t.Fatalf("the checkpoint encoded the account %d times, want once", m.accounts)
	}
}

// A claim captured many times between two checkpoints is encoded once, by the checkpoint: each resource's head and
// the claim's usage once each, never by a debit under the resources' locks; what lands is the last state.
func TestAResourceIsEncodedOncePerCheckpoint(t *testing.T) {
	rs, rS := allowanceDM(t)
	if err := rs.deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	if err := dm.MoneyCheckpoint("0"); err != nil {
		t.Fatal(err)
	}
	m := &countingMarshaler{Marshaler: rs.ms}
	rs.ms = m
	step := func(key string, amount float64, op string, seconds, credit float64) {
		t.Helper()
		d := debit(key, amount)
		d.Allowances = []*AllowanceStep{{Op: op, UsageID: "c1", ProfileIDs: []string{"seconds", "credit"},
			UnitsOf: map[string]float64{"seconds": seconds, "credit": credits(credit)}}}
		if _, err := DebitAmount(d, nil); err != nil {
			t.Fatal(err)
		}
	}
	step("g1", 0, AllowanceClaim, 60, 5)
	for i, used := range []float64{10, 20, 30} {
		step(fmt.Sprintf("u%d", i), 1, AllowanceCapture, used, used/10)
	}
	if m.heads != 0 || m.usages != 0 {
		t.Fatalf("debits encoded %d heads and %d usages, want none", m.heads, m.usages)
	}
	if err := dm.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	if m.heads > 2 || m.usages != 2 { // seconds and credit: a head each when it changed, the claim's usage each
		t.Fatalf("the checkpoint encoded %d heads and %d usages, want at most 2 and 2", m.heads, m.usages)
	}
	plain := redisOnly(t)
	if m, r := inMemory(t, rS, "seconds"), inRedis(t, plain, "seconds"); r != m {
		t.Fatalf("seconds in Redis %v after the checkpoint, want the memory's %v", r, m)
	}
}

// deferredLegsDM is legsDM with money writes kept in memory until a checkpoint.
func deferredLegsDM(t *testing.T) (*RedisStorage, *ResourceService) {
	t.Helper()
	rs, rS := legsDM(t)
	if err := rs.deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	return rs, rS
}

// unfenced is d without its fence: deferred money writes have no other writer to fence off.
func unfenced(d AmountDebit) AmountDebit {
	d.APIOpts = nil
	return d
}

// A tree's debits with an allowance in common queue on its top account together: none holds the allowance while it
// waits for its batch, so the batch takes all of them, the allowance locked once for the batch.
func TestATreesDebitsWithAnAllowanceInCommonShareABatch(t *testing.T) {
	_, rS := deferredLegsDM(t)
	held := guardian.Guardian.GuardIDs("", 0, utils.AccountPrefix+"cgrates.org:2001") // busy top account
	release := sync.OnceFunc(func() { guardian.Guardian.UnguardIDs(held) })
	t.Cleanup(release)
	const n = 5
	errs := make(chan error, n)
	for i := range n {
		go func() {
			d := debit(fmt.Sprint("g", i), 0.1)
			d.Legs = []*AmountLeg{{Account: "2001", Amount: 0.1}}
			d.Allowances = []*AllowanceStep{{Op: AllowanceClaim, UsageID: fmt.Sprint("c", i),
				ProfileIDs: []string{"seconds"}, UnitsOf: map[string]float64{"seconds": 10}}}
			_, err := DebitAmount(d, nil)
			errs <- err
		}()
	}
	waitUntil(t, "the tree's debits queued", func() bool { return queuedOn("cgrates.org:2001") == n-1 })
	release()
	for range n {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if m := inMemory(t, rS, "seconds"); m != [2]float64{10 * n, 0} {
		t.Fatalf("seconds %v, want %v held", m, 10*n)
	}
}

// A debit in a batch whose allowance is refused fails alone: the batch's other debits take theirs.
func TestADebitRefusedItsAllowanceInABatchFailsAlone(t *testing.T) {
	_, rS := deferredLegsDM(t)
	held := guardian.Guardian.GuardIDs("", 0, utils.AccountPrefix+"cgrates.org:2001")
	release := sync.OnceFunc(func() { guardian.Guardian.UnguardIDs(held) })
	t.Cleanup(release)
	profiles := []string{"seconds", "none", "seconds"}
	errs := make([]chan error, len(profiles))
	for i, p := range profiles {
		errs[i] = make(chan error, 1)
		go func() {
			d := debit(fmt.Sprint("g", i), 0.1)
			d.Legs = []*AmountLeg{{Account: "2001", Amount: 0.1}}
			d.Allowances = []*AllowanceStep{{Op: AllowanceClaim, UsageID: fmt.Sprint("c", i),
				ProfileIDs: []string{p}, UnitsOf: map[string]float64{p: 10}}}
			_, err := DebitAmount(d, nil)
			errs[i] <- err
		}()
		waitUntil(t, "debit queued", func() bool { return queuedOn("cgrates.org:2001") == i })
	}
	release()
	for i, p := range profiles {
		err := <-errs[i]
		if (p == "none") != errors.Is(err, utils.ErrNotFound) {
			t.Fatalf("debit %d on %s: %v", i, p, err)
		}
	}
	if m := inMemory(t, rS, "seconds"); m != [2]float64{20, 0} {
		t.Fatalf("seconds %v, want 20 held", m)
	}
}

// A child's charge and its parent's leg are one operation: both move, a repeat is answered from the record with both
// and moves nothing.
func TestADeferredDebitTakesItsLegs(t *testing.T) {
	deferredLegsDM(t)
	got, err := DebitAmount(unfenced(legDebit("l1", 2, 1.5, "", "", nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Fresh || got.Cost != 2 || len(got.Legs) != 1 || got.Legs[0].Cost != 1.5 {
		t.Fatalf("answered %+v", got)
	}
	again, err := DebitAmount(unfenced(legDebit("l1", 2, 1.5, "", "", nil)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fresh || len(again.Legs) != 1 || again.Legs[0].Cost != 1.5 {
		t.Fatalf("repeat answered %+v", again)
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 11 || parentMain(t) != 2.5 {
		t.Fatalf("child %v, parent %v; want 11 and 2.5, each taken once", b, parentMain(t))
	}
}

// A step refused after the parent's leg was taken takes nothing: neither account is charged.
func TestARefusedDeferredStepTakesNoLeg(t *testing.T) {
	_, rS := deferredLegsDM(t)
	if _, err := DebitAmount(unfenced(legDebit("g1", 1, 1, AllowanceClaim, "c1",
		map[string]float64{"credit": credits(5), "parent_credit": credits(5)})), nil); !errors.Is(err,
		utils.ErrResourceUnavailable) {
		t.Fatalf("claim of 5 on a parent of 4 less 1: %v, want ErrResourceUnavailable", err)
	}
	if p := parentMain(t); p != 4 {
		t.Fatalf("parent %v after a refused debit, want 4", p)
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 13 {
		t.Fatalf("child %v after a refused debit, want 13", b)
	}
	if h := inMemory(t, rS, "parent_credit"); h != [2]float64{} {
		t.Fatalf("parent credit holds %v after a refused debit", h)
	}
	if _, err := DebitAmount(unfenced(legDebit("g2", 1, 1, AllowanceClaim, "c1",
		map[string]float64{"credit": credits(5), "parent_credit": credits(3)})), nil); err != nil {
		t.Fatal(err)
	}
	if p := parentMain(t); p != 3 {
		t.Fatalf("parent %v, want 3", p)
	}
}

// treeDM is a Redis with money writes kept in memory until a checkpoint, a parent 2001 holding 1000 and children
// c0..c(n-1) holding 100 each.
func treeDM(t *testing.T, children int) *DataManager {
	t.Helper()
	mw, dmMoney := newMoneyDM(t, utils.MetaRedis)
	if err := mw.(*RedisStorage).deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	dropDebitAccounts()
	accs := map[string]float64{"cgrates.org:2001": 1000}
	for i := range children {
		accs[fmt.Sprintf("cgrates.org:c%d", i)] = 100
	}
	for id, v := range accs {
		if err := dmMoney.SetAccount(&Account{ID: id, BalanceMap: map[string]Balances{
			utils.MetaMonetary: {&Balance{Uuid: id + "-main", ID: "main", Value: v}}}}); err != nil {
			t.Fatal(err)
		}
	}
	return dmMoney
}

func mainOf(t *testing.T, dmMoney *DataManager, id string) float64 {
	t.Helper()
	acc, err := dmMoney.GetAccount(id)
	if err != nil {
		t.Fatal(err)
	}
	return acc.BalanceMap[utils.MetaMonetary][0].GetValue()
}

// A tree's debits queue on its top account while it is busy and land exactly, beside the children's own debits.
func TestATreesDebitsQueueOnItsTopAccount(t *testing.T) {
	dmMoney := treeDM(t, 4)
	held := guardian.Guardian.GuardIDs("", 0, utils.AccountPrefix+"cgrates.org:2001") // busy top account
	release := sync.OnceFunc(func() { guardian.Guardian.UnguardIDs(held) })
	t.Cleanup(release) // a failed test does not leave the lock held for the next
	const n = 9
	errs := make(chan error, 2*n)
	for i := range n {
		go func() {
			_, err := DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: fmt.Sprintf("c%d", i%4),
				Key: fmt.Sprint("leg", i), Category: "call", Amount: 1, At: debitAt,
				Legs: []*AmountLeg{{Account: "2001", Amount: 2}}}, nil)
			errs <- err
		}()
	}
	waitUntil(t, "the tree's debits queued", func() bool { return queuedOn("cgrates.org:2001") == n-1 })
	for i := range n { // a child's own debit is not queued: it takes its lock as it always did
		go func() {
			_, err := DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: fmt.Sprintf("c%d", i%4),
				Key: fmt.Sprint("own", i), Category: "call", Amount: 0.5, At: debitAt}, nil)
			errs <- err
		}()
	}
	for i := range n {
		if err := <-errs; err != nil {
			t.Fatalf("own debit %d: %v", i, err)
		}
	}
	release()
	for i := range n {
		if err := <-errs; err != nil {
			t.Fatalf("leg debit %d: %v", i, err)
		}
	}
	if p := mainOf(t, dmMoney, "cgrates.org:2001"); p != 1000-2*n {
		t.Fatalf("parent %v, want %v", p, 1000-2*n)
	}
	for c := range 4 {
		took := 0.0
		for i := c; i < n; i += 4 {
			took += 1.5
		}
		if v := mainOf(t, dmMoney, fmt.Sprintf("cgrates.org:c%d", c)); v != 100-took {
			t.Fatalf("child c%d %v, want %v", c, v, 100-took)
		}
	}
}

// Many debits of one tree at once, with the children's own: every one lands once and the balances are exact, as when
// each takes its locks alone.
func TestATreesConcurrentDebitsAreExact(t *testing.T) {
	const children, workers, each = 8, 32, 50
	dmMoney := treeDM(t, children)
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range each {
				d := AmountDebit{Tenant: "cgrates.org", Account: fmt.Sprintf("c%d", (w+k)%children),
					Key: fmt.Sprintf("w%d/%d", w, k), Category: "call", Amount: 0.25, At: debitAt}
				if w%4 != 0 { // one worker in four debits the children alone
					d.Legs = []*AmountLeg{{Account: "2001", Amount: 0.5}}
				}
				if _, err := DebitAmount(d, nil); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if err := dmMoney.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	dropDebitAccounts()
	legs := workers * 3 / 4 * each
	if p := mainOf(t, dmMoney, "cgrates.org:2001"); p != 1000-0.5*float64(legs) {
		t.Fatalf("parent %v, want %v", p, 1000-0.5*float64(legs))
	}
	total := 0.0
	for c := range children {
		total += mainOf(t, dmMoney, fmt.Sprintf("cgrates.org:c%d", c))
	}
	if want := 100*children - 0.25*workers*each; total != float64(want) {
		t.Fatalf("children hold %v, want %v", total, want)
	}
}

// A batch holds the lock of every account in it, not only its leader's: a debit queued behind a leader of another
// child waits while its own child is busy.
func TestABatchHoldsTheLocksOfEveryDebitInIt(t *testing.T) {
	dmMoney := treeDM(t, 3)
	hold := func(id string) func() {
		ref := guardian.Guardian.GuardIDs("", 0, utils.AccountPrefix+id)
		release := sync.OnceFunc(func() { guardian.Guardian.UnguardIDs(ref) })
		t.Cleanup(release)
		return release
	}
	debitOf := func(child string) chan error {
		errs := make(chan error, 1)
		go func() {
			_, err := DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: child, Key: "leg-" + child,
				Category: "call", Amount: 1, At: debitAt, Legs: []*AmountLeg{{Account: "2001", Amount: 2}}}, nil)
			errs <- err
		}()
		return errs
	}
	releaseTop := hold("cgrates.org:2001")
	a := debitOf("c2") // leads a batch of itself, waiting for the top account
	waitUntil(t, "c2 leading", func() bool { return queuedOn("cgrates.org:2001") == 0 })
	b := debitOf("c1") // leads the next batch
	waitUntil(t, "c1 queued", func() bool { return queuedOn("cgrates.org:2001") == 1 })
	c := debitOf("c0") // in c1's batch
	waitUntil(t, "c0 queued", func() bool { return queuedOn("cgrates.org:2001") == 2 })
	releaseChild := hold("cgrates.org:c0")
	releaseTop()
	if err := <-a; err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-c:
		t.Fatalf("c0 debited while its lock was held (%v)", err)
	case err := <-b:
		t.Fatalf("c1's batch ran while c0, in it, was locked (%v)", err)
	case <-time.After(200 * time.Millisecond):
	}
	releaseChild()
	for _, errs := range []chan error{b, c} {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if p := mainOf(t, dmMoney, "cgrates.org:2001"); p != 994 {
		t.Fatalf("parent %v, want 994", p)
	}
}

// A checkpoint is stored whole or not at all: a write Redis refuses while running the transaction (a key of another
// type) stores nothing, the position included, so a restart replays from the last whole checkpoint.
func TestACheckpointRedisRefusesPartlyStoresNothing(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	before, version := stored(t, rs)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	other := redisOnly(t)
	if err := other.Cmd(nil, "SET", redisMoneyRecentKey, "not a sorted set"); err != nil {
		t.Fatal(err)
	}
	if err := dmMoney.MoneyCheckpoint("1"); err == nil {
		t.Fatal("checkpoint stored over a key of another type")
	}
	if pos, err := other.MoneyCheckpointPosition(); err != nil || pos != "0" {
		t.Fatalf("position %q (%v), want 0", pos, err)
	}
	if after, v := stored(t, rs); after != before || v != version {
		t.Fatalf("account stored by a refused checkpoint: version %s, was %s", v, version)
	}
	if recorded(t, rs, "c1/l1") {
		t.Fatal("record stored by a refused checkpoint")
	}
	if err := other.Cmd(nil, "DEL", redisMoneyRecentKey); err != nil {
		t.Fatal(err)
	}
	if err := dmMoney.MoneyCheckpoint("1"); err != nil { // nothing lost: the next checkpoint stores it
		t.Fatal(err)
	}
	if !recorded(t, rs, "c1/l1") {
		t.Fatal("record not stored once the key is right")
	}
}

// An allowance changed in place by a checkpoint must still be a hash: one of another type refuses the whole
// checkpoint, its debit's account and position included.
func TestACheckpointOverAnAllowanceOfAnotherTypeStoresNothing(t *testing.T) {
	rs, _ := allowanceDM(t)
	if err := rs.deferMoney(time.Minute); err != nil {
		t.Fatal(err)
	}
	claim := debit("g1", 0)
	claim.Allowances = []*AllowanceStep{{Op: AllowanceClaim, UsageID: "c1", ProfileIDs: []string{"seconds", "credit"},
		UnitsOf: map[string]float64{"seconds": 60, "credit": credits(5)}}}
	if _, err := DebitAmount(claim, nil); err != nil {
		t.Fatal(err)
	}
	if err := dm.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	before, version := stored(t, rs)
	final := debit("u1", 3)
	final.Allowances = []*AllowanceStep{{Op: AllowanceFinal, UsageID: "c1", ProfileIDs: []string{"seconds", "credit"},
		UnitsOf: map[string]float64{"seconds": 70, "credit": credits(3)}}}
	if _, err := DebitAmount(final, nil); err != nil {
		t.Fatal(err)
	}
	plain := redisOnly(t)
	if err := plain.Cmd(nil, "SET", utils.ResourcesPrefix+"cgrates.org:seconds", "not a hash"); err != nil {
		t.Fatal(err)
	}
	if err := dm.MoneyCheckpoint("2"); err == nil {
		t.Fatal("checkpoint stored over an allowance of another type")
	}
	if pos, err := plain.MoneyCheckpointPosition(); err != nil || pos != "1" {
		t.Fatalf("position %q (%v), want 1", pos, err)
	}
	if after, v := stored(t, rs); after != before || v != version {
		t.Fatalf("account stored by a refused checkpoint: version %s, was %s", v, version)
	}
	if recorded(t, rs, "u1") {
		t.Fatal("record stored by a refused checkpoint")
	}
}

// A checkpoint asked of the memory its caller wrote to is refused once the engine restarted: the caller's writes to the
// earlier memory are gone, and storing its later position would skip them for good. The restarted engine stores
// nothing for it (the position stays where the earlier engine left it) until the caller asks with the new name.
func TestACheckpointAskedOfAnEarlierEngineStoresNothing(t *testing.T) {
	_, dmMoney := deferredDM(t, time.Minute)
	before, err := dmMoney.MoneyIncarnation()
	if err != nil || before == "" {
		t.Fatalf("incarnation %q (%v)", before, err)
	}
	if _, err := dmMoney.MoneyCheckpointIn(before, "1", 0); err != nil { // the same engine: stored
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil { // lost with the engine below
		t.Fatal(err)
	}
	rs, dmAfter := restarted(t, time.Minute)
	after, err := dmAfter.MoneyIncarnation()
	if err != nil || after == "" || after == before {
		t.Fatalf("restarted engine's incarnation %q (%v), earlier %q", after, err, before)
	}
	if _, err := dmAfter.MoneyCheckpointIn(before, "2", 0); !errors.Is(err, utils.ErrMoneyMemoryLost) {
		t.Fatalf("checkpoint of the earlier engine's memory: %v, want %v", err, utils.ErrMoneyMemoryLost)
	}
	if pos, err := dmAfter.MoneyCheckpointPosition(); err != nil || pos != "1" {
		t.Fatalf("position %q (%v), want 1", pos, err)
	}
	if recorded(t, rs, "c1/l1") {
		t.Fatal("a debit of the earlier engine's memory stored")
	}
	if _, err := dmAfter.MoneyCheckpointIn(after, "2", 0); err != nil {
		t.Fatal(err)
	}
	if pos, err := dmAfter.MoneyCheckpointPosition(); err != nil || pos != "2" {
		t.Fatalf("position %q (%v), want 2", pos, err)
	}
}

// Two engines on one store: what the second stored is never written over by the first, whose memory does not follow
// from it. The first is refused for good and stores nothing; a checkpoint whose answer was lost is stored again by the
// engine that made it.
func TestACheckpointOverAnotherEnginesStoresNothing(t *testing.T) {
	first, dmFirst := deferredDM(t, time.Minute)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	_, dmSecond := restarted(t, time.Minute) // while the first still runs
	if _, err := DebitAmount(debit("c1/l2", 1), nil); err != nil {
		t.Fatal(err)
	}
	if err := dmSecond.MoneyCheckpoint("2"); err != nil {
		t.Fatal(err)
	}
	acc, ver := stored(t, first)
	for range 2 {
		if err := dmFirst.MoneyCheckpoint("1"); !errors.Is(err, utils.ErrMoneyFenced) {
			t.Fatalf("the first engine's checkpoint: %v, want %v", err, utils.ErrMoneyFenced)
		}
	}
	if a, v := stored(t, first); a != acc || v != ver || recorded(t, first, "c1/l1") {
		t.Fatal("the first engine wrote over the second's checkpoint")
	}
	if pos, err := dmSecond.MoneyCheckpointPosition(); err != nil || pos != "2" {
		t.Fatalf("position %q (%v), want 2", pos, err)
	}

	d := dmSecond.DataDB().(*RedisStorage).deferred
	exec := d.exec
	d.exec = func(cmds rueidis.Commands, typed map[string]string, last, number uint64) error {
		return errors.Join(exec(cmds, typed, last, number), utils.ErrDisconnected) // stored, the answer lost
	}
	if err := dmSecond.MoneyCheckpoint("3"); !errors.Is(err, utils.ErrDisconnected) {
		t.Fatal(err)
	}
	d.exec = exec
	if err := dmSecond.MoneyCheckpoint("4"); err != nil {
		t.Fatalf("after a lost answer: %v", err)
	}
}

// A repeat arriving after its record left memory (stored and past the window) is answered from the record Redis
// keeps, child and parent each charged once; so is one after a restart (A55). Within half the window of its request
// memory alone answers: Redis is not read for a request that cannot have left memory.
func TestARepeatPastTheWindowIsAnsweredFromRedis(t *testing.T) {
	const window = 150 * time.Millisecond
	rs, _ := legsDM(t)
	if err := rs.deferMoney(window); err != nil {
		t.Fatal(err)
	}
	at := time.Now()
	charge := func() AmountDebit {
		d := unfenced(legDebit("l1", 2, 1.5, "", "", nil))
		d.At = at
		return d
	}
	child := func() float64 {
		var sum float64
		for _, v := range amountBalances(t, dm) {
			sum += v
		}
		return math.Round(sum*1e6) / 1e6
	}
	before := child()
	if got, err := DebitAmount(charge(), nil); err != nil || !got.Fresh {
		t.Fatalf("first: %+v, %v", got, err)
	}
	once := child()
	if before-once != 2 || parentMain(t) != 2.5 {
		t.Fatalf("first took %v from the child, parent left %v; want 2 and 2.5", before-once, parentMain(t))
	}
	if err := dm.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * window)
	again, err := DebitAmount(charge(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fresh || len(again.Legs) != 1 || again.Legs[0].Cost != 1.5 {
		t.Fatalf("repeat past the window answered %+v, want the record's answer", again)
	}
	if c := child(); c != once || parentMain(t) != 2.5 {
		t.Fatalf("child %v, parent %v past the window; want %v and 2.5, each taken once", c, parentMain(t), once)
	}
	if err := dm.MoneyCheckpoint("2"); err != nil {
		t.Fatal(err)
	}
	restarted(t, window)
	after, err := DebitAmount(charge(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if after.Fresh || len(after.Legs) != 1 {
		t.Fatalf("repeat after a restart answered %+v, want the record's answer", after)
	}
	if c := child(); c != once || parentMain(t) != 2.5 {
		t.Fatalf("child %v, parent %v after a restart; want %v and 2.5", c, parentMain(t), once)
	}
}

// A request stamped ahead of the engine's clock is known new by memory until its time plus half the window, so
// memory keeps its record that long, also after a restart, though the record was stored earlier.
func TestARequestStampedAheadIsChargedOnce(t *testing.T) {
	const window = 200 * time.Millisecond
	rs, _ := legsDM(t)
	if err := rs.deferMoney(window); err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(time.Second) // the sender's clock runs ahead by more than half the window
	charge := func() AmountDebit {
		d := unfenced(legDebit("l1", 2, 1.5, "", "", nil))
		d.At = at
		return d
	}
	if got, err := DebitAmount(charge(), nil); err != nil || !got.Fresh {
		t.Fatalf("first: %+v, %v", got, err)
	}
	if err := dm.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * window) // past the window since stored, before the request's time
	again, err := DebitAmount(charge(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fresh || parentMain(t) != 2.5 {
		t.Fatalf("repeat past the window answered %+v, parent left %v; want the record's answer and 2.5", again,
			parentMain(t))
	}
	if err := dm.MoneyCheckpoint("2"); err != nil {
		t.Fatal(err)
	}
	restarted(t, window)
	after, err := DebitAmount(charge(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if after.Fresh || parentMain(t) != 2.5 {
		t.Fatalf("repeat after a restart answered %+v, parent left %v; want the record's answer and 2.5", after,
			parentMain(t))
	}
}

// A request within half the window of its time is known new by memory alone: no record read from Redis.
func TestARecentRequestIsNeverLookedUpInRedis(t *testing.T) {
	d := &deferredMoney{window: time.Hour}
	now := time.Now()
	for _, c := range []struct {
		at   time.Time
		want bool
	}{{now, false}, {now.Add(-29 * time.Minute), false}, {now.Add(-30 * time.Minute), true},
		{now.Add(-2 * time.Hour), true}, {time.Time{}, true}, {now.Add(time.Minute), false}} {
		if got := d.mayPredate(c.at, now); got != c.want {
			t.Errorf("a request at %v: may predate %v, want %v", now.Sub(c.at), got, c.want)
		}
	}
}

// A checkpoint's records stay in Redis until a later checkpoint releases its number, whatever time passed: the
// caller's input their writes came from may be asked again until then. Released records go with the next checkpoint,
// a failed checkpoint releases nothing, and a restarted engine numbers after every record still held.
func TestACheckpointsRecordsStayUntilReleased(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	n1, err := dmMoney.MoneyCheckpointIn("", "1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l2", 1), nil); err != nil {
		t.Fatal(err)
	}
	exec := rs.deferred.exec
	broken := errors.New("connection lost")
	rs.deferred.exec = func(rueidis.Commands, map[string]string, uint64, uint64) error { return broken }
	if _, err := dmMoney.MoneyCheckpointIn("", "2", n1); !errors.Is(err, broken) {
		t.Fatalf("checkpoint: %v, want %v", err, broken)
	}
	rs.deferred.exec = exec
	if !recorded(t, rs, "c1/l1") {
		t.Fatal("a failed checkpoint released a record")
	}
	n2, err := dmMoney.MoneyCheckpointIn("", "2", n1)
	if err != nil {
		t.Fatal(err)
	}
	if n2 <= n1 {
		t.Fatalf("checkpoint numbers %d then %d", n1, n2)
	}
	if recorded(t, rs, "c1/l1") {
		t.Fatal("a released record is still in Redis")
	}
	if !recorded(t, rs, "c1/l2") {
		t.Fatal("a record not released is gone")
	}
	if n := redisGet(t, rs, "ZSCORE", redisMoneyRecentKey, debitKey("c1/l1")); n != "" {
		t.Fatalf("a released record is still indexed as recent (%s)", n)
	}
	_, dmAfter := restarted(t, time.Minute)
	n3, err := dmAfter.MoneyCheckpointIn("", "3", 0)
	if err != nil {
		t.Fatal(err)
	}
	if n3 <= n2 {
		t.Fatalf("a restarted engine numbered %d after %d", n3, n2)
	}
	if !recorded(t, rs, "c1/l2") {
		t.Fatal("a restart released a record")
	}
}

// Deferred money records are kept until the caller releases them: a record lifetime on top is refused at start, as a
// record the caller may still ask for would expire under it.
func TestDeferredMoneyRefusesARecordLifetime(t *testing.T) {
	rs := redisOnly(t)
	rs.moneyRecordTTL = time.Hour
	if err := rs.deferMoney(time.Minute); !errors.Is(err, utils.ErrNotImplemented) {
		t.Fatalf("deferred money with a record lifetime: %v, want %v", err, utils.ErrNotImplemented)
	}
}
