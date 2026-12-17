// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"testing"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// amountTestDM gives the engine an in-memory DataDB that keeps money records, for the test only.
func amountTestDM(t *testing.T, accounts ...*Account) {
	t.Helper()
	cfg := config.NewDefaultCGRConfig()
	idb, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	prev := dm
	t.Cleanup(func() { SetDataStorage(prev) })
	SetDataStorage(NewDataManager(&memMoneyDB{InternalDB: idb, recs: map[string]*MoneyRecord{}}, cfg.CacheCfg(), nil))
	Cache.Clear(nil)
	for _, acc := range accounts {
		if err := dm.SetAccount(acc); err != nil {
			t.Fatal(err)
		}
	}
}

func monetary(id string, value, weight float64) *Balance {
	return &Balance{Uuid: id, ID: id, Value: value, Weight: weight}
}

// balanceLeft is what the account's monetary balance id holds.
func balanceLeft(t *testing.T, accID, id string) float64 {
	t.Helper()
	acc, err := dm.GetAccount(accID)
	if err != nil {
		t.Fatal(err)
	}
	return acc.GetBalanceWithID(utils.MetaMonetary, id).GetValue()
}

func debitNow(t *testing.T, account, key, category string, amount float64) *AmountDebited {
	t.Helper()
	out, err := DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: account, Key: key, Category: category,
		Amount: amount, At: time.Now()}, nil)
	if err != nil {
		t.Fatalf("debit %s of %v: %v", key, amount, err)
	}
	return out
}

// A plan credit smaller than the charge is spent down to zero and the rest of the charge comes from the top-ups:
// one charge paid by two balances, nothing left behind on the plan credit.
func TestASmallPlanCreditIsSpentAndTheRestComesFromTheTopUps(t *testing.T) {
	amountTestDM(t, &Account{ID: "cgrates.org:plan", BalanceMap: map[string]Balances{utils.MetaMonetary: {
		monetary("plan", 0.0004, 30), monetary(utils.MetaDefault, 1, 0)}}})
	if got := debitNow(t, "plan", "k1", "call", 0.001); got.Cost != 0.001 {
		t.Fatalf("cost %v, want 0.001", got.Cost)
	}
	if plan, top := balanceLeft(t, "cgrates.org:plan", "plan"), balanceLeft(t, "cgrates.org:plan",
		utils.MetaDefault); plan != 0 || top != 0.9994 {
		t.Fatalf("plan credit %v, top-ups %v left, want 0 and 0.9994", plan, top)
	}
}

// One charge key on two accounts is two debits: a key is the account's own (a parent and its child are charged the
// same line under the same key).
func TestTheSameKeyOnTwoAccountsDebitsEachOnce(t *testing.T) {
	amountTestDM(t,
		&Account{ID: "cgrates.org:child", BalanceMap: map[string]Balances{utils.MetaMonetary: {
			monetary(utils.MetaDefault, 1, 0)}}},
		&Account{ID: "cgrates.org:parent", BalanceMap: map[string]Balances{utils.MetaMonetary: {
			monetary(utils.MetaDefault, 1, 0)}}})
	for range 2 { // the second time each is answered from its own record
		debitNow(t, "child", "line-1", "call", 0.3)
		debitNow(t, "parent", "line-1", "call", 0.2)
	}
	if c, p := balanceLeft(t, "cgrates.org:child", utils.MetaDefault),
		balanceLeft(t, "cgrates.org:parent", utils.MetaDefault); c != 0.7 || p != 0.8 {
		t.Fatalf("child %v, parent %v left, want 0.7 and 0.8: each debited once", c, p)
	}
}

// Credits of equal weight are spent by balance id, whatever order they were stored in.
func TestCreditsOfEqualWeightAreSpentByID(t *testing.T) {
	amountTestDM(t, &Account{ID: "cgrates.org:tied", BalanceMap: map[string]Balances{utils.MetaMonetary: {
		monetary("credit_b", 0.5, 10), monetary("credit_a", 0.5, 10), monetary(utils.MetaDefault, 1, 0)}}})
	debitNow(t, "tied", "k1", "call", 0.6)
	if a, b := balanceLeft(t, "cgrates.org:tied", "credit_a"), balanceLeft(t, "cgrates.org:tied",
		"credit_b"); a != 0 || b != 0.4 {
		t.Fatalf("credit_a %v, credit_b %v left, want 0 and 0.4: credit_a first", a, b)
	}
}

// A balance kept for one category pays only charges of that category.
func TestABalanceOfOneCategoryPaysOnlyThatCategory(t *testing.T) {
	sms := monetary("sms_only", 1, 20)
	sms.Categories = utils.StringMap{"sms": true}
	amountTestDM(t, &Account{ID: "cgrates.org:cat", BalanceMap: map[string]Balances{utils.MetaMonetary: {
		sms, monetary(utils.MetaDefault, 1, 0)}}})
	debitNow(t, "cat", "call-1", "call", 0.25)
	if s, top := balanceLeft(t, "cgrates.org:cat", "sms_only"), balanceLeft(t, "cgrates.org:cat",
		utils.MetaDefault); s != 1 || top != 0.75 {
		t.Fatalf("after a call: sms balance %v, top-ups %v, want 1 and 0.75", s, top)
	}
	debitNow(t, "cat", "sms-1", "sms", 0.25)
	if s := balanceLeft(t, "cgrates.org:cat", "sms_only"); s != 0.75 {
		t.Fatalf("after an sms: sms balance %v, want 0.75", s)
	}
}

// A withdrawal after a debit takes back only what the balance still holds: what was spent stays spent, and the
// balance never goes below zero for it.
func TestAWithdrawalAfterADebitTakesOnlyWhatIsLeft(t *testing.T) {
	amountTestDM(t, &Account{ID: "cgrates.org:refund", BalanceMap: map[string]Balances{utils.MetaMonetary: {
		monetary("credit_x", 0.5, 10), monetary(utils.MetaDefault, 0, 0)}}})
	debitNow(t, "refund", "k1", "call", 0.2)
	taken, err := WithdrawOnce("cgrates.org", "refund", "credit_x", 0.5, "w1", nil)
	if err != nil {
		t.Fatal(err)
	}
	if taken != 0.3 {
		t.Fatalf("withdrew %v, want 0.3: what the credit still held", taken)
	}
	if x := balanceLeft(t, "cgrates.org:refund", "credit_x"); x != 0 {
		t.Fatalf("credit_x %v left, want 0", x)
	}
	if again, err := WithdrawOnce("cgrates.org", "refund", "credit_x", 0.5, "w1", nil); err != nil || again != 0 {
		t.Fatalf("asked again: %v (%v), want nothing taken again", again, err)
	}
}

// An account with a shared balance is refused as such, not as a DataDB without money records: asked again it is
// refused again until the account changes.
func TestAnAccountWithASharedBalanceIsRefusedAsSuch(t *testing.T) {
	shared := monetary("shared", 1, 10)
	shared.SharedGroups = utils.StringMap{"group": true}
	amountTestDM(t, &Account{ID: "cgrates.org:shared", BalanceMap: map[string]Balances{utils.MetaMonetary: {shared}}})
	_, err := DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: "shared", Key: "k1", Category: "call",
		Amount: 0.1, At: time.Now()}, nil)
	if !errors.Is(err, utils.ErrSharedBalance) {
		t.Fatalf("debit: %v, want %v", err, utils.ErrSharedBalance)
	}
}
