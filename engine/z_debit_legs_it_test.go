//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// legsDM is allowanceDM with a parent account, 2001, of 4 credits, and a Ledger resource, parent_credit, on it.
func legsDM(t *testing.T) (*RedisStorage, *ResourceService) {
	t.Helper()
	rs, rS := allowanceDM(t)
	if err := dm.SetAccount(&Account{ID: "cgrates.org:2001", BalanceMap: map[string]Balances{
		utils.MetaMonetary: {&Balance{Uuid: "p-main", ID: "main", Value: 4}}}}); err != nil {
		t.Fatal(err)
	}
	if err := dm.SetResourceProfile(&ResourceProfile{Tenant: "cgrates.org", ID: "parent_credit",
		ThresholdIDs: []string{utils.MetaNone}, Ledger: true, LedgerAccount: "2001", Weight: 5,
		UsageTTL: time.Hour, Stored: true}, true); err != nil {
		t.Fatal(err)
	}
	return rs, rS
}

func parentMain(t *testing.T) float64 {
	t.Helper()
	acc, err := dm.GetAccount("cgrates.org:2001")
	if err != nil {
		t.Fatal(err)
	}
	return acc.BalanceMap[utils.MetaMonetary][0].GetValue()
}

// legDebit is a debit of amount from 1001 and parent from 2001, with a step on credit and parent_credit.
func legDebit(key string, amount, parent float64, op, usage string, units map[string]float64) AmountDebit {
	d := fenced(debit(key, amount), "7")
	d.Legs = []*AmountLeg{{Account: "2001", Amount: parent}}
	if op != utils.EmptyString {
		d.Allowances = []*AllowanceStep{{Op: op, UsageID: usage, ProfileIDs: []string{"credit", "parent_credit"},
			UnitsOf: units}}
	}
	return d
}

// A child's charge and its parent's are one write: both accounts move, the repeat is answered from the record with
// both, and the same key with the parent's amount changed is refused.
func TestADebitTakesEveryLegInOneWrite(t *testing.T) {
	legsDM(t)
	got, err := DebitAmount(legDebit("l1", 2, 1.5, "", "", nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Cost != 2 || len(got.Legs) != 1 || got.Legs[0].Account != "2001" || got.Legs[0].Cost != 1.5 {
		t.Fatalf("answered %+v", got)
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 11 {
		t.Fatalf("child balances %v, want 11 after 2", b)
	}
	if p := parentMain(t); p != 2.5 {
		t.Fatalf("parent %v, want 2.5", p)
	}
	again, err := DebitAmount(legDebit("l1", 2, 1.5, "", "", nil), nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fresh || len(again.Legs) != 1 || again.Legs[0].Cost != 1.5 || parentMain(t) != 2.5 {
		t.Fatalf("repeat answered %+v, parent %v", again, parentMain(t))
	}
	if _, err := DebitAmount(legDebit("l1", 2, 1, "", "", nil), nil); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("same key, other parent amount: %v, want ErrIDReused", err)
	}
}

// A claim on the parent's credit is judged on the parent's account, whatever the child holds: past the parent's
// spendable it is refused and neither account moves.
func TestAParentCreditClaimIsJudgedOnTheParent(t *testing.T) {
	_, rS := legsDM(t)
	if _, err := DebitAmount(legDebit("g1", 0, 0, AllowanceClaim, "c1",
		map[string]float64{"credit": credits(5), "parent_credit": credits(5)}), nil); !errors.Is(err,
		utils.ErrResourceUnavailable) {
		t.Fatalf("claim of 5 on a parent of 4: %v, want ErrResourceUnavailable", err)
	}
	if got, err := DebitAmount(legDebit("g2", 1, 1, AllowanceClaim, "c1",
		map[string]float64{"credit": credits(5), "parent_credit": credits(3)}), nil); err != nil || len(got.Legs) != 1 {
		t.Fatalf("claim of 3 on a parent of 4 less 1: %+v, %v", got, err)
	}
	if h := inMemory(t, rS, "parent_credit"); h != [2]float64{credits(3), 0} {
		t.Fatalf("parent credit holds %v", h)
	}
	if p := parentMain(t); p != 3 {
		t.Fatalf("parent %v, want 3", p)
	}
}

// A leg whose account does not exist refuses the whole debit: the child is not charged.
func TestALegThatFailsTakesNothing(t *testing.T) {
	legsDM(t)
	d := debit("x1", 2)
	d.Legs = []*AmountLeg{{Account: "missing", Amount: 1}}
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrAccountNotFound) {
		t.Fatalf("leg on a missing account: %v, want ErrAccountNotFound", err)
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 13 {
		t.Fatalf("child balances %v, want 13: nothing taken", b)
	}
}

// A Ledger resource on an account the debit does not debit has no credit to be judged on: refused.
func TestALedgerResourceOfAnotherAccountIsRefused(t *testing.T) {
	legsDM(t)
	d := stepDebit("y1", 0, AllowanceClaim, "c1", nil)
	d.Allowances[0].ProfileIDs = []string{"parent_credit"}
	d.Allowances[0].UnitsOf = map[string]float64{"parent_credit": 1}
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrInvalidAmount) {
		t.Fatalf("parent ledger without the parent's leg: %v, want ErrInvalidAmount", err)
	}
	if p := parentMain(t); p != 4 {
		t.Fatalf("parent %v, want 4", p)
	}
}
