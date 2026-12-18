//go:build integration
// +build integration

// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// conditionDM is the Redis of TestMoneyWrite with an account of 10 (amountAccount), a fence at generation 7 under the
// caller's prefix, and conditions allowed under that prefix.
func conditionDM(t *testing.T) (*RedisStorage, *DataManager) {
	t.Helper()
	mw, dmMoney := newMoneyDM(t, utils.MetaRedis)
	rs := mw.(*RedisStorage)
	if err := rs.setMoneyConditionPrefixes([]string{"holder:"}); err != nil {
		t.Fatal(err)
	}
	if err := rs.client.Do(context.Background(), rs.client.B().Set().Key("holder:fence").Value("7").Build()).
		Error(); err != nil {
		t.Fatal(err)
	}
	amountAccount(t, dmMoney)
	return rs, dmMoney
}

func fenced(d AmountDebit, generation string) AmountDebit {
	d.APIOpts = map[string]any{utils.OptsMoneyFenceKey: "holder:fence", utils.OptsMoneyFence: generation}
	return d
}

// countCondition counts a charge in an accumulation that holds count before: what a billing holder sends.
func countCondition(before, after string) *MoneyCondition {
	return &MoneyCondition{
		Checks: []KeyCheck{
			{Kind: CheckAbsent, Key: "holder:accrual:c1/l1"},
			{Kind: CheckFieldEqualsOrAbsent, Key: "holder:accrued:c1", Field: "count", Value: before},
		},
		Writes: []KeyWrite{
			{Kind: WriteHashSet, Key: "holder:accrued:c1", Field: "count", Value: after},
			{Kind: WritePersist, Key: "holder:accrued:c1"},
			{Kind: WriteSet, Key: "holder:accrual:c1/l1", Value: "receipt"},
			{Kind: WriteSetAdd, Key: "holder:callkeys:c1", Value: "holder:accrual:c1/l1"},
		},
	}
}

func redisGet(t *testing.T, rs *RedisStorage, cmd ...string) string {
	t.Helper()
	s, err := rs.client.Do(context.Background(), rs.client.B().Arbitrary(cmd...).Build()).ToString()
	if err != nil && !rueidis.IsRedisNil(err) {
		t.Fatal(err)
	}
	return s
}

// A debit whose condition holds stores the money and the writes in one step, and says so; its repeat is answered from
// the record and writes nothing again.
func TestRedisMoneyConditionHolds(t *testing.T) {
	rs, dmMoney := conditionDM(t)
	d := fenced(debit("c1/l1", 1.5), "7")
	d.Condition = countCondition("0", "1")
	got, err := DebitAmount(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Fresh || !got.ConditionWritten || got.Cost != 1.5 {
		t.Fatalf("debit %+v, want fresh, written, 1.5", got)
	}
	if c := redisGet(t, rs, "HGET", "holder:accrued:c1", "count"); c != "1" {
		t.Fatalf("count %q, want 1", c)
	}
	if r := redisGet(t, rs, "GET", "holder:accrual:c1/l1"); r != "receipt" {
		t.Fatalf("receipt %q", r)
	}
	n, err := rs.client.Do(context.Background(), rs.client.B().Scard().Key("holder:callkeys:c1").Build()).AsInt64()
	if err != nil || n != 1 {
		t.Fatalf("call keys %d (%v), want 1", n, err)
	}
	// asked again (the reply was lost): answered from the record, nothing written again
	if err := rs.client.Do(context.Background(), rs.client.B().Hset().Key("holder:accrued:c1").FieldValue().
		FieldValue("count", "5").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	again, err := DebitAmount(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fresh || again.ConditionWritten || again.Cost != 1.5 {
		t.Fatalf("repeat %+v, want the record's answer", again)
	}
	if c := redisGet(t, rs, "HGET", "holder:accrued:c1", "count"); c != "5" {
		t.Fatalf("count %q after the repeat, want 5 (untouched)", c)
	}
	if b := amountBalances(t, dmMoney); b["credit_c"] != 1.5 || b["credit_p"] != 0 {
		t.Fatalf("balances %v: 1.5 taken once from credit_p then credit_c", b)
	}
}

// A condition that does not hold changes nothing: no money, no record, no write. The same key then debits.
func TestRedisMoneyConditionFails(t *testing.T) {
	rs, dmMoney := conditionDM(t)
	before := amountBalances(t, dmMoney)
	if err := rs.client.Do(context.Background(), rs.client.B().Hset().Key("holder:accrued:c1").FieldValue().
		FieldValue("count", "2").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	d := fenced(debit("c1/l1", 1.5), "7")
	d.Condition = countCondition("1", "2") // the holder read 1; Redis holds 2
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrMoneyCondition) {
		t.Fatalf("stale count: %v, want %v", err, utils.ErrMoneyCondition)
	}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, before) {
		t.Fatalf("balances %v after a failed condition, want %v", b, before)
	}
	if r := redisGet(t, rs, "GET", "holder:accrual:c1/l1"); r != "" {
		t.Fatalf("receipt %q written", r)
	}
	// a key of the wrong type for its write fails the condition before anything is written
	if err := rs.client.Do(context.Background(), rs.client.B().Set().Key("holder:callkeys:c1").Value("x").Build()).
		Error(); err != nil {
		t.Fatal(err)
	}
	d.Condition = countCondition("2", "3")
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrMoneyCondition) {
		t.Fatalf("wrong type: %v, want %v", err, utils.ErrMoneyCondition)
	}
	if c := redisGet(t, rs, "HGET", "holder:accrued:c1", "count"); c != "2" {
		t.Fatalf("count %q after a refused write, want 2", c)
	}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, before) {
		t.Fatalf("balances %v after a refused write, want %v", b, before)
	}
	// the record was never written: the same key debits once without the condition
	d.Condition = nil
	got, err := DebitAmount(d, nil)
	if err != nil || !got.Fresh || got.ConditionWritten {
		t.Fatalf("same key without the condition: %+v, %v", got, err)
	}
}

// A stale fence writes neither the money nor the condition.
func TestRedisMoneyConditionIsFenced(t *testing.T) {
	rs, dmMoney := conditionDM(t)
	before := amountBalances(t, dmMoney)
	d := fenced(debit("c1/l1", 1.5), "6")
	d.Condition = countCondition("0", "1")
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrMoneyFenced) {
		t.Fatalf("stale fence: %v, want %v", err, utils.ErrMoneyFenced)
	}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, before) {
		t.Fatalf("balances %v, want %v", b, before)
	}
	if c := redisGet(t, rs, "HGET", "holder:accrued:c1", "count"); c != "" {
		t.Fatalf("count %q written under a stale fence", c)
	}
}

// The engine takes a condition only on keys under an allowed prefix that does not cover its own keys, only with a
// fence, and only when its DataDB allows any.
func TestRedisMoneyConditionIsChecked(t *testing.T) {
	rs, dmMoney := conditionDM(t)
	before := amountBalances(t, dmMoney)
	for name, c := range map[string]*MoneyCondition{
		"outside": {Writes: []KeyWrite{{Kind: WriteSet, Key: "other:x", Value: "1"}}},
		"account": {Writes: []KeyWrite{{Kind: WriteSet, Key: utils.AccountPrefix + "cgrates.org:1001", Value: "1"}}},
		"bare":    {Writes: []KeyWrite{{Kind: WriteSet, Key: "holder:", Value: "1"}}},
		"kind":    {Writes: []KeyWrite{{Kind: "del", Key: "holder:x"}}},
		"field":   {Checks: []KeyCheck{{Kind: CheckFieldEquals, Key: "holder:x", Value: "1"}}},
		"empty":   {},
	} {
		d := fenced(debit("c1/"+name, 1), "7")
		d.Condition = c
		if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrMoneyConditionInvalid) {
			t.Errorf("%s: %v, want %v", name, err, utils.ErrMoneyConditionInvalid)
		}
	}
	d := debit("c1/nofence", 1)
	d.Condition = countCondition("0", "1")
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrMoneyConditionInvalid) {
		t.Errorf("no fence: %v, want %v", err, utils.ErrMoneyConditionInvalid)
	}
	d = fenced(debit("c1/fencewrite", 1), "7")
	d.Condition = &MoneyCondition{Writes: []KeyWrite{{Kind: WriteSet, Key: "holder:fence", Value: "8"}}}
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrMoneyConditionInvalid) {
		t.Errorf("a write of the fence: %v, want %v", err, utils.ErrMoneyConditionInvalid)
	}
	d = debit("c1/otherfence", 1)
	d.APIOpts = map[string]any{utils.OptsMoneyFenceKey: "elsewhere", utils.OptsMoneyFence: "1"}
	d.Condition = countCondition("0", "1")
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrMoneyConditionInvalid) {
		t.Errorf("a fence outside the prefixes: %v, want %v", err, utils.ErrMoneyConditionInvalid)
	}
	// two writes that would give one key two types: refused before anything is read
	d = fenced(debit("c1/types", 1), "7")
	d.Condition = &MoneyCondition{Writes: []KeyWrite{{Kind: WriteSet, Key: "holder:x", Value: "1"},
		{Kind: WriteHashSet, Key: "holder:x", Field: "f", Value: "1"}}}
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrMoneyConditionInvalid) {
		t.Errorf("one key as a string and a hash: %v, want %v", err, utils.ErrMoneyConditionInvalid)
	}
	// a prefix that overlaps the engine's own keys, either way, is refused when set
	for _, p := range []string{"acc", "acc_cgrates.org:", "mnyrec_amount:", "accver_", "act_", "versions", ""} {
		if err := rs.setMoneyConditionPrefixes([]string{"holder:", p}); err == nil {
			t.Errorf("prefix %q overlapping the engine's keys was taken", p)
		}
	}
	if got := rs.moneyConditionPrefixes(); len(got) != 1 || got[0] != "holder:" {
		t.Errorf("a refused list changed the prefixes: %v", got)
	}
	if err := rs.setMoneyConditionPrefixes(nil); err != nil {
		t.Fatal(err)
	}
	d.Condition = countCondition("0", "1")
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrNotImplemented) {
		t.Errorf("no prefixes allowed: %v, want %v", err, utils.ErrNotImplemented)
	}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, before) {
		t.Fatalf("balances %v after refused conditions, want %v", b, before)
	}
}
