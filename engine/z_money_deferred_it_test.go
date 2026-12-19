//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"errors"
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

// Within the window after its checkpoint a repeat is answered from memory: Redis is not asked.
func TestACheckpointedRepeatIsAnsweredFromMemory(t *testing.T) {
	rs, dmMoney := deferredDM(t, time.Minute)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil {
		t.Fatal(err)
	}
	if err := dmMoney.MoneyCheckpoint("1"); err != nil {
		t.Fatal(err)
	}
	if err := rs.Cmd(nil, redis_DEL, redisMoneyRecordPrefix+debitKey("c1/l1")); err != nil {
		t.Fatal(err)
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
	if n := commandCalls(t, rs)["set"] - before["set"]; n != 2+3+1 {
		t.Fatalf("the checkpoint ran %d SETs, want 6: the account and its version once, 3 records, the position",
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
	rs.deferred.exec = func(rueidis.Commands) error { return broken }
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

// countingMarshaler counts the accounts it encodes.
type countingMarshaler struct {
	Marshaler
	accounts int
}

func (m *countingMarshaler) Marshal(v any) ([]byte, error) {
	if _, ok := v.(*Account); ok {
		m.accounts++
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
