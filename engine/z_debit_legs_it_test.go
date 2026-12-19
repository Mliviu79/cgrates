//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"strings"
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

// upToClaim is a claim of up to upTo seconds on seconds, the child's credit and the parent's, at their rates.
func upToClaim(key, usage string, upTo, childRate, parentRate float64, optional bool) AmountDebit {
	d := legDebit(key, 0, 0, AllowanceClaim, usage, map[string]float64{"seconds": 1,
		"credit": credits(childRate), "parent_credit": credits(parentRate)})
	d.Allowances[0].ProfileIDs = []string{"seconds", "credit", "parent_credit"}
	d.Allowances[0].UpTo, d.Allowances[0].Optional = upTo, optional
	return d
}

// An up-to claim takes the largest quantity every allowance has room for, each at its own rate (RFC 8506 granted up
// to requested): the child's 13 credits at 0.25/s give 52 s, the parent's 4 at 0.10/s 40 s, the seconds 100: 40 s.
// The next one finds the parent's credit held: refused, or told as refused when optional.
func TestAnUpToClaimTakesWhatEveryAllowanceHasRoomFor(t *testing.T) {
	_, rS := legsDM(t)
	got, err := DebitAmount(upToClaim("u1", "c1", 120, 0.25, 0.1, false), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Allowances[0].Granted != 40 {
		t.Fatalf("granted %v, want 40", got.Allowances[0].Granted)
	}
	for id, want := range map[string]float64{"seconds": 40, "credit": credits(10), "parent_credit": credits(4)} {
		if h := inMemory(t, rS, id); h[0] != want {
			t.Fatalf("%s holds %v, want %v", id, h, want)
		}
	}
	again, err := DebitAmount(upToClaim("u1", "c1", 120, 0.25, 0.1, false), nil)
	if err != nil || again.Fresh || again.Allowances[0].Granted != 40 {
		t.Fatalf("repeat answered %+v, %v", again, err)
	}
	if _, err := DebitAmount(upToClaim("u1", "c1", 60, 0.25, 0.1, false), nil); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("same key up to 60: %v, want ErrIDReused", err)
	}
	if _, err := DebitAmount(upToClaim("u2", "c2", 120, 0.25, 0.1, false), nil); !errors.Is(err,
		utils.ErrResourceUnavailable) {
		t.Fatalf("a claim with the parent's credit held: %v, want refused", err)
	}
	opt, err := DebitAmount(upToClaim("u3", "c3", 120, 0.25, 0.1, true), nil)
	if err != nil || !opt.Allowances[0].Refused {
		t.Fatalf("an optional claim with no room answered %+v, %v", opt, err)
	}
	// claimed again under its own id (a renewal), what it holds counts as free: the same 40 s
	renew, err := DebitAmount(upToClaim("u4", "c1", 120, 0.25, 0.1, false), nil)
	if err != nil || renew.Allowances[0].Granted != 40 {
		t.Fatalf("the claim again under its id answered %+v, %v", renew, err)
	}
}

// A rate that does not divide the room never takes past it: 0.3 units a second on 10 units of room is 33 s (9.9,
// taken as 10), never 34.
func TestAnUpToClaimNeverTakesPastTheRoom(t *testing.T) {
	_, rS := legsDM(t)
	d := stepDebit("r1", 0, AllowanceClaim, "c1", map[string]float64{"seconds": 0.3, "credit": 0})
	d.Allowances[0].UpTo = 1000
	d.Allowances[0].ProfileIDs = []string{"seconds"}
	d.Allowances[0].UnitsOf = map[string]float64{"seconds": 0.3}
	// 90 of the 100 seconds held first
	pre := stepDebit("r0", 0, AllowanceClaim, "c0", map[string]float64{"seconds": 90, "credit": 0})
	if _, err := DebitAmount(pre, nil); err != nil {
		t.Fatal(err)
	}
	got, err := DebitAmount(d, nil)
	if err != nil || got.Allowances[0].Granted != 33 {
		t.Fatalf("answered %+v, %v; want 33", got, err)
	}
	if h := inMemory(t, rS, "seconds"); h[0] != 100 {
		t.Fatalf("seconds hold %v, want 100", h)
	}
}

// UpTo is a claim's only: on a capture it is refused, and a fraction is refused, before anything changes.
func TestAnUpToStepIsCheckedFirst(t *testing.T) {
	legsDM(t)
	d := stepDebit("v1", 0, AllowanceCapture, "c1", map[string]float64{"seconds": 1, "credit": 0})
	d.Allowances[0].UpTo = 10
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrInvalidAmount) {
		t.Fatalf("an up-to capture: %v, want ErrInvalidAmount", err)
	}
	d = stepDebit("v2", 0, AllowanceClaim, "c1", map[string]float64{"seconds": 1, "credit": 0})
	d.Allowances[0].UpTo = 10.5
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrInvalidAmount) {
		t.Fatalf("an up-to claim of 10.5: %v, want ErrInvalidAmount", err)
	}
}

// A claim refused for room names the allowance without it, whether refused, told as refused when optional, or an
// up-to claim with nothing to give (A1: one refusal refuses the claim and names the allowance).
func TestARefusedClaimNamesTheAllowance(t *testing.T) {
	legsDM(t)
	_, err := DebitAmount(legDebit("n1", 0, 0, AllowanceClaim, "c1",
		map[string]float64{"credit": credits(1), "parent_credit": credits(5)}), nil)
	if !errors.Is(err, utils.ErrResourceUnavailable) || !strings.Contains(err.Error(), "parent_credit") {
		t.Fatalf("claim past the parent: %v, want unavailable naming parent_credit", err)
	}
	d := legDebit("n2", 0, 0, AllowanceClaim, "c1", map[string]float64{"credit": credits(20),
		"parent_credit": credits(1)})
	d.Allowances[0].Optional = true
	got, err := DebitAmount(d, nil)
	if err != nil || !got.Allowances[0].Refused || got.Allowances[0].Message != "credit" {
		t.Fatalf("optional claim past the child: %+v, %v; want refused naming credit", got, err)
	}
	if _, err := DebitAmount(upToClaim("n3", "c3", 10, 0.25, 5, false), nil); !errors.Is(err,
		utils.ErrResourceUnavailable) || !strings.Contains(err.Error(), "parent_credit") {
		t.Fatalf("up-to claim with no parent room: %v, want unavailable naming parent_credit", err)
	}
}

// A claim the caller was answered for before is replayed admitted after its engine lost the record with its memory:
// the decision is made, so it holds what it was granted whatever the room now (the parent's credit already held by
// another call), an UpTo claim exactly what it granted; the same key without Admitted is refused for room. Admitted
// is no part of the step's content: once the record is there a repeat with or without it is answered from it.
func TestAnAdmittedClaimHoldsWhatItWasGrantedWhateverTheRoom(t *testing.T) {
	_, rS := legsDM(t)
	if _, err := DebitAmount(upToClaim("u1", "c1", 120, 0.25, 0.1, false), nil); err != nil { // the parent full
		t.Fatal(err)
	}
	if _, err := DebitAmount(upToClaim("u2", "c2", 120, 0.25, 0.1, false), nil); !errors.Is(err,
		utils.ErrResourceUnavailable) {
		t.Fatalf("a claim with the parent's credit held: %v, want refused", err)
	}
	replay := upToClaim("u2", "c2", 120, 0.25, 0.1, false)
	replay.Allowances[0].Admitted, replay.Allowances[0].Granted = true, 30 // what it was granted before the loss
	got, err := DebitAmount(replay, nil)
	if err != nil || got.Allowances[0].Granted != 30 {
		t.Fatalf("admitted replay answered %+v, %v; want 30 granted", got, err)
	}
	for id, want := range map[string]float64{"seconds": 70, "credit": credits(17.5), "parent_credit": credits(7)} {
		if h := inMemory(t, rS, id); h[0] != want {
			t.Fatalf("%s holds %v, want %v", id, h, want)
		}
	}
	plain := upToClaim("u2", "c2", 120, 0.25, 0.1, false)
	again, err := DebitAmount(plain, nil)
	if err != nil || again.Fresh || again.Allowances[0].Granted != 30 {
		t.Fatalf("the key again without Admitted answered %+v, %v; want the record", again, err)
	}
	line := stepDebit("l1", 0, AllowanceClaim, "c3", map[string]float64{"seconds": 50, "credit": 0})
	if _, err := DebitAmount(line, nil); !errors.Is(err, utils.ErrResourceUnavailable) {
		t.Fatalf("50 s over 70 of 100 held: %v, want refused", err)
	}
	line.Allowances[0].Admitted = true
	if _, err := DebitAmount(line, nil); err != nil {
		t.Fatalf("admitted: %v", err)
	}
	if h := inMemory(t, rS, "seconds"); h[0] != 120 {
		t.Fatalf("seconds hold %v, want 120", h)
	}
}

// Granted belongs to an admitted UpTo claim, within its UpTo: anything else is refused before anything changes.
func TestGrantedIsAnAdmittedUpToClaimsOnly(t *testing.T) {
	legsDM(t)
	for name, change := range map[string]func(*AllowanceStep){
		"not admitted":  func(s *AllowanceStep) { s.Granted = 10 },
		"past UpTo":     func(s *AllowanceStep) { s.Admitted, s.Granted = true, 121 },
		"a fraction":    func(s *AllowanceStep) { s.Admitted, s.Granted = true, 1.5 },
		"without UpTo":  func(s *AllowanceStep) { s.Admitted, s.Granted, s.UpTo = true, 10, 0 },
		"admitted free": func(s *AllowanceStep) { s.Op, s.Admitted = AllowanceRelease, true },
	} {
		d := upToClaim("g-"+strings.ReplaceAll(name, " ", "-"), "c9", 120, 0.25, 0.1, false)
		change(d.Allowances[0])
		if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrInvalidAmount) {
			t.Errorf("%s: %v, want ErrInvalidAmount", name, err)
		}
	}
}
