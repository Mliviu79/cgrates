//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"math"
	"math/big"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// TestEngineHoldsACallsMoneyAndEndsAsIfEachLineWereDebited needs the engine of TestEngineAppliesTheFixtures and a Redis
// at BILLING_REDIS. A call whose billed lines are paid from money held ahead ends with the account, the charges and
// their debits exactly as when each line is its own debit; while it runs the account has given up at least what the
// lines cost, never less. The same messages applied again (a replay) change nothing, and a line after the call's end
// is debited on its own. Credit kept for one category (here the TTS line's characters, weighted first) is spent by
// the held lines of that category as by their own debits.
func TestEngineHoldsACallsMoneyAndEndsAsIfEachLineWereDebited(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE", "127.0.0.1:2012"), CodecJSON)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	run := "hold" + strconv.FormatInt(time.Now().UnixNano(), 36)

	type result struct {
		during, end float64 // balance before the call ended, and at the end
		characters  float64 // the characters credit at the end
		left        float64 // what the holds had left before the call ended
		charges     []contract.Charge
	}
	play := func(mode, topUp string, holds Holds) result {
		t.Helper()
		account := "acc-" + mode + "-" + run
		callID := run + "/" + mode + "/01JF8Z5Q3T"
		state := st(newFakeParents())
		state.Holds, state.HoldAmount = holds, 100_000_000 // 0.10
		state.Cards.(*fakeCards).stamps[callID] = state.Cards.(*fakeCards).stamps["01JF8Z5Q3T"]
		msg := func(subject, name string) any {
			m := decodeFixture(t, subject, name)
			switch v := m.(type) {
			case *contract.Usage:
				v.Account, v.LineID, v.CallID = account, run+"/"+mode+"/"+v.LineID, callID
			case *contract.Credit:
				v.Account, v.CreditID, v.Amount = account, run+"/"+mode+"/"+v.CreditID, contract.Decimal(topUp)
			case *contract.Account:
				v.Account = account
			case *contract.CallEnded:
				v.CallID = callID
			}
			return m
		}
		var r result
		steps := []struct{ subject, fixture string }{
			{contract.SubjectAccount, "account_billing_method.json"},
			{contract.SubjectCredit, "credit_topup.json"},
			{contract.SubjectUsage, "usage_call_seconds.json"},
			{contract.SubjectUsage, "usage_tts.json"},
			{contract.SubjectUsage, "usage_seconds.json"},
			{contract.SubjectCallEnded, "call_ended.json"},
			{contract.SubjectUsage, "usage_rated.json"}, // after the end
		}
		for pass := range 2 { // the second pass is a replay
			for i, s := range steps {
				if s.subject == contract.SubjectCallEnded && pass == 0 {
					r.during = balanceOf(t, eng, account)
					if holds != nil {
						left, err := holds.Left(t.Context(), callID)
						if err != nil {
							t.Fatal(err)
						}
						for _, n := range left {
							r.left += float64(n) / amountScale
						}
					}
				}
				charges, err := applyAsHolder(t, eng, state, msg(s.subject, s.fixture))
				if err != nil {
					t.Fatalf("%s pass %d step %d %s: %v", mode, pass, i, s.fixture, err)
				}
				if s.subject == contract.SubjectCredit && pass == 0 {
					var reply string
					if err := eng.Call(t.Context(), utils.APIerSv1SetBalance, &utils.AttrSetBalance{
						Tenant: "r-acme", Account: account, BalanceType: utils.MetaMonetary, Value: 0.01,
						Balance: map[string]any{utils.ID: "characters", utils.Categories: "characters",
							utils.Weight: 100}}, &reply); err != nil {
						t.Fatal(err)
					}
				}
				if pass == 0 {
					r.charges = append(r.charges, charges...)
				} else if len(charges) > 0 && !sameCharges(t, charges, r.charges) {
					t.Fatalf("%s replay of %s charged %+v, not as before", mode, s.fixture, charges)
				}
			}
			if pass == 0 {
				r.end = balanceOf(t, eng, account)
				r.characters = creditOf(t, eng, account, "characters")
			} else if b := balanceOf(t, eng, account); b != r.end {
				t.Fatalf("%s replay moved the balance from %v to %v", mode, r.end, b)
			}
		}
		return r
	}
	// with plenty, and with less than the call costs: the hold takes what there is, the rest goes below zero
	for _, topUp := range []string{"50.00", "0.05"} {
		each := play("each"+topUp, topUp, nil)
		held := play("held"+topUp, topUp, &RedisHolds{Client: rc, Prefix: run + ":"})
		if math.Abs(held.characters-each.characters) > 1e-9 || each.characters >= 0.01 {
			t.Fatalf("top-up %s: characters credit at the end %v held, %v each line on its own (of 0.01)", topUp,
				held.characters, each.characters)
		}
		if math.Abs(held.end-each.end) > 1e-9 {
			t.Fatalf("top-up %s: balance at the end %v held, %v each line on its own", topUp, held.end, each.end)
		}
		if math.Abs(held.left-(each.during-held.during)) > 1e-9 {
			t.Fatalf("top-up %s: the holds had %v left, want the %v the account gave up past the lines", topUp,
				held.left, each.during-held.during)
		}
		if held.during > each.during+1e-9 {
			t.Fatalf("top-up %s: during the call the account gave up less held (%v) than the lines cost (%v)", topUp,
				held.during, each.during)
		}
		if len(held.charges) != len(each.charges) {
			t.Fatalf("top-up %s: %d charges held, %d each", topUp, len(held.charges), len(each.charges))
		}
		for i := range each.charges {
			h, e := held.charges[i], each.charges[i]
			if h.Cost != e.Cost || h.Billed != e.Billed || debitSum(t, h) != debitSum(t, e) || h.EvidenceMissing {
				t.Fatalf("top-up %s: charge %d held %+v, each %+v", topUp, i, h, e)
			}
		}
		t.Logf("top-up %s: balance during the call %v held, %v each; at the end %v", topUp, held.during,
			each.during, held.end)
	}
}

func creditOf(t *testing.T, eng Engine, account, id string) float64 {
	t.Helper()
	var acc engine.Account
	if err := eng.Call(t.Context(), utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: "r-acme", Account: account}, &acc); err != nil {
		t.Fatal(err)
	}
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if b.ID == id {
			return b.Value
		}
	}
	t.Fatalf("account %s has no balance %s", account, id)
	return 0
}

func sameCharges(t *testing.T, got, before []contract.Charge) bool {
	t.Helper()
	for _, g := range got {
		found := false
		for _, b := range before {
			if b.Key == g.Key && b.Cost == g.Cost && debitSum(t, b) == debitSum(t, g) {
				found = true
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func debitSum(t *testing.T, c contract.Charge) string {
	t.Helper()
	sum := new(big.Rat)
	for _, d := range c.Debits {
		a, ok := new(big.Rat).SetString(string(d.Amount))
		if !ok {
			t.Fatalf("debit %q", d.Amount)
		}
		sum.Add(sum, a)
	}
	return sum.FloatString(9)
}
