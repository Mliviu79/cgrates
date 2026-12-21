//go:build integration
// +build integration

// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// Needs the same MongoDB and Redis as TestMoneyWrite.
func TestDebitAmount(t *testing.T) {
	tests := map[string]func(*testing.T, string){
		"SpendsInOrderThenGoesNegative": testDebitAmountSpendsInOrderThenGoesNegative,
		"RepeatIsAnsweredFromItsRecord": testDebitAmountRepeatIsAnsweredFromItsRecord,
		"RefusesWhatItCannotSpend":      testDebitAmountRefusesWhatItCannotSpend,
		"TellsACreditExpiredSince":      testDebitAmountTellsACreditExpiredSince,
		"StartsFromAWriteElsewhere":     testDebitAmountStartsFromAWriteElsewhere,
	}
	for _, backend := range []string{utils.MetaMongo, utils.MetaRedis} {
		for name, test := range tests {
			t.Run(backend+"/"+name, func(t *testing.T) { test(t, backend) })
		}
	}
}

// debitAt is ahead of now, so no balance the tests expect expired at it has expired by the time they run
var debitAt = time.Now().Add(24 * time.Hour).Truncate(time.Second)

// amountAccount has a plan credit (weight 30), an expired credit (weight 40), a credit (weight 20) and top-ups (0).
func amountAccount(t *testing.T, dmMoney *DataManager) {
	t.Helper()
	if err := dmMoney.SetAccount(&Account{ID: "cgrates.org:1001", BalanceMap: map[string]Balances{
		utils.MetaMonetary: {
			&Balance{Uuid: "u-main", ID: "main", Value: 10},
			&Balance{Uuid: "u-credit", ID: "credit_c", Value: 2, Weight: 20},
			&Balance{Uuid: "u-plan", ID: "credit_p", Value: 1, Weight: 30,
				ExpirationDate: debitAt.Add(time.Hour)},
			&Balance{Uuid: "u-old", ID: "credit_old", Value: 5, Weight: 40,
				ExpirationDate: debitAt.Add(-time.Second)},
		}}}); err != nil {
		t.Fatal(err)
	}
}

func amountBalances(t *testing.T, dmMoney *DataManager) map[string]float64 {
	t.Helper()
	acc, err := dmMoney.GetAccount("cgrates.org:1001")
	if err != nil {
		t.Fatal(err)
	}
	return balancesOf(acc)
}

func balancesOf(acc *Account) map[string]float64 {
	out := map[string]float64{}
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		out[b.ID] = b.GetValue()
	}
	return out
}

func debit(key string, amount float64) AmountDebit {
	return AmountDebit{Tenant: "cgrates.org", Account: "1001", Key: key, Category: "output_text", Amount: amount,
		At: debitAt}
}

// An amount is taken from the balances by weight, an expired one skipped, each down to zero, then from the top-ups,
// and what is left below zero from the default balance; the answer tells the account before and after.
func testDebitAmountSpendsInOrderThenGoesNegative(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	amountAccount(t, dmMoney)
	got, err := DebitAmount(debit("c1/l1", 2.5), nil)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Fresh || got.Cost != 2.5 {
		t.Fatalf("debit %+v, want fresh at 2.5", got)
	}
	want := map[string]float64{"main": 10, "credit_c": 0.5, "credit_p": 0, "credit_old": 5}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, want) {
		t.Fatalf("balances %v, want %v", b, want)
	}
	taken := map[string]float64{}
	for _, b := range got.AccountSummary.BalanceSummaries {
		taken[b.ID] = utils.Round(b.Initial-b.Value, 9, utils.MetaRoundingMiddle)
	}
	if !mapsEqual(taken, map[string]float64{"main": 0, "credit_c": 1.5, "credit_p": 1, "credit_old": 0}) {
		t.Fatalf("summary tells taken %v", taken)
	}
	if _, err := DebitAmount(debit("c1/l2", 11.00001), nil); err != nil {
		t.Fatal(err)
	}
	want = map[string]float64{"main": 0, "credit_c": 0, "credit_p": 0, "credit_old": 5, utils.MetaDefault: -0.50001}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, want) {
		t.Fatalf("balances %v, want %v", b, want)
	}
	// an amount finer than the engine's rounding is refused: the balances would round it and the record would hold
	// another amount than the account moved
	if _, err := DebitAmount(debit("c1/l3", 0.0000001), nil); !errors.Is(err, utils.ErrInvalidAmount) {
		t.Fatalf("finer amount: %v, want ErrInvalidAmount", err)
	}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, want) {
		t.Fatalf("finer amount: balances %v, want %v", b, want)
	}
}

func mapsEqual(a, b map[string]float64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// A repeat of a key is answered from its record, taking nothing and telling the account as the first debit left it;
// the key with another amount is refused.
func testDebitAmountRepeatIsAnsweredFromItsRecord(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	amountAccount(t, dmMoney)
	first, err := DebitAmount(debit("c1/l1", 1.25), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l2", 1), nil); err != nil {
		t.Fatal(err)
	}
	again, err := DebitAmount(debit("c1/l1", 1.25), nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fresh || again.Cost != 1.25 || len(again.AccountSummary.BalanceSummaries) !=
		len(first.AccountSummary.BalanceSummaries) {
		t.Fatalf("repeat %+v, want the first debit's answer, not fresh", again)
	}
	for i, b := range again.AccountSummary.BalanceSummaries {
		if f := first.AccountSummary.BalanceSummaries[i]; b.ID != f.ID || b.Value != f.Value || b.Initial != f.Initial {
			t.Fatalf("repeat summary %+v, first %+v", b, f)
		}
	}
	want := map[string]float64{"main": 10, "credit_c": 0.75, "credit_p": 0, "credit_old": 5}
	if b := amountBalances(t, dmMoney); !mapsEqual(b, want) {
		t.Fatalf("balances %v, want %v (2.25 taken once)", b, want)
	}
	if _, err := DebitAmount(debit("c1/l1", 1.5), nil); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("the key with another amount: %v, want %v", err, utils.ErrIDReused)
	}
}

func testDebitAmountRefusesWhatItCannotSpend(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	if _, err := DebitAmount(debit("c1/l1", 1), nil); !errors.Is(err, utils.ErrAccountNotFound) {
		t.Fatalf("missing account: %v", err)
	}
	if err := dmMoney.SetAccount(&Account{ID: "cgrates.org:1001", Disabled: true, BalanceMap: map[string]Balances{
		utils.MetaMonetary: {&Balance{Uuid: "u", ID: "main", Value: 3}}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l1", 1), nil); !errors.Is(err, utils.ErrAccountDisabled) {
		t.Fatalf("disabled account: %v", err)
	}
}

// A late charge spends a credit that was spendable when it was applied and has expired since: the engine drops the
// spent credit when it writes the account, and the answer, first and repeated, still tells what it gave.
func testDebitAmountTellsACreditExpiredSince(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	at := time.Now().Add(-time.Hour)
	if err := dmMoney.SetAccount(&Account{ID: "cgrates.org:1001", BalanceMap: map[string]Balances{
		utils.MetaMonetary: {
			&Balance{Uuid: "u-main", ID: "main", Value: 10},
			&Balance{Uuid: "u-promo", ID: "credit_promo", Value: 1, Weight: 20,
				ExpirationDate: at.Add(30 * time.Minute)},
		}}}); err != nil {
		t.Fatal(err)
	}
	d := debit("c1/l1", 1.25)
	d.At = at
	for run := range 2 {
		got, err := DebitAmount(d, nil)
		if err != nil {
			t.Fatal(err)
		}
		taken := map[string]float64{}
		for _, b := range got.AccountSummary.BalanceSummaries {
			taken[b.ID] = utils.Round(b.Initial-b.Value, 9, utils.MetaRoundingMiddle)
		}
		if !mapsEqual(taken, map[string]float64{"main": 0.25, "credit_promo": 1}) {
			t.Fatalf("run %d: summary tells taken %v, want 1 from the expired credit and 0.25 from main", run, taken)
		}
	}
	if b := amountBalances(t, dmMoney); b["main"] != 9.75 || len(b) != 1 {
		t.Fatalf("balances %v, want main 9.75 and the expired credit dropped", b)
	}
}

// A debit starts from the account the last debit of it stored (debitAccounts); an account written since by another
// writer (here straight to the DataDB, as a replica or another engine writes it) is read again: the debit is taken
// from what that writer stored, never from the kept copy.
func testDebitAmountStartsFromAWriteElsewhere(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	amountAccount(t, dmMoney)
	if _, err := DebitAmount(debit("c1/l1", 2.5), nil); err != nil { // kept: credit_c 0.5 left
		t.Fatal(err)
	}
	acc, err := dmMoney.GetAccount("cgrates.org:1001")
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if b.ID == "credit_c" {
			b.Value = 4
		}
	}
	acc.Version++
	if err := dmMoney.DataDB().SetAccountDrv(acc); err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(debit("c1/l2", 1), nil); err != nil {
		t.Fatal(err)
	}
	if b := amountBalances(t, dmMoney); b["credit_c"] != 3 || b["main"] != 10 {
		t.Fatalf("balances %v, want credit_c 3 (the 4 written elsewhere less 1) and main 10", b)
	}
}
