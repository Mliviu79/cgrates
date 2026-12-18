//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"math/big"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// TestEngineChargesAReplayedCallNothingMore needs the engine of TestEngineAppliesTheFixtures. A call's messages applied
// again (a replay: its account, top-up, billed lines, end and a line after the end) answer the same charges and
// leave the balance and a category's credit where the first pass left them, with plenty of credit and with less than
// the call costs (the rest goes below zero).
func TestEngineChargesAReplayedCallNothingMore(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE", "127.0.0.1:2012"), CodecJSON)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := "replay" + strconv.FormatInt(time.Now().UnixNano(), 36)
	for _, topUp := range []string{"50.00", "0.05"} {
		account := "acc-" + topUp + "-" + run
		callID := run + "/" + topUp + "/01JF8Z5Q3T"
		state := st(newFakeParents())
		state.Cards.(*fakeCards).stamps[callID] = state.Cards.(*fakeCards).stamps["01JF8Z5Q3T"]
		msg := func(subject, name string) any {
			m := decodeFixture(t, subject, name)
			switch v := m.(type) {
			case *contract.Usage:
				v.Account, v.LineID, v.CallID = account, run+"/"+topUp+"/"+v.LineID, callID
			case *contract.Credit:
				v.Account, v.CreditID, v.Amount = account, run+"/"+topUp+"/"+v.CreditID, contract.Decimal(topUp)
			case *contract.Account:
				v.Account = account
			case *contract.CallEnded:
				v.CallID = callID
			}
			return m
		}
		steps := []struct{ subject, fixture string }{
			{contract.SubjectAccount, "account_billing_method.json"},
			{contract.SubjectCredit, "credit_topup.json"},
			{contract.SubjectUsage, "usage_call_seconds.json"},
			{contract.SubjectUsage, "usage_tts.json"},
			{contract.SubjectUsage, "usage_seconds.json"},
			{contract.SubjectCallEnded, "call_ended.json"},
			{contract.SubjectUsage, "usage_rated.json"}, // after the end
		}
		var first []contract.Charge
		var end, characters float64
		for pass := range 2 { // the second pass is the replay
			for i, s := range steps {
				charges, err := applyAsHolder(t, eng, state, msg(s.subject, s.fixture))
				if err != nil {
					t.Fatalf("top-up %s pass %d step %d %s: %v", topUp, pass, i, s.fixture, err)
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
					first = append(first, charges...)
				} else if len(charges) > 0 && !sameCharges(t, charges, first) {
					t.Fatalf("top-up %s: replay of %s charged %+v, not as before", topUp, s.fixture, charges)
				}
			}
			b, c := balanceOf(t, eng, account), creditOf(t, eng, account, "characters")
			if pass == 0 {
				end, characters = b, c
				if len(first) == 0 || c >= 0.01 {
					t.Fatalf("top-up %s: %d charges, characters credit %v; want lines charged and the credit spent",
						topUp, len(first), c)
				}
			} else if b != end || c != characters {
				t.Fatalf("top-up %s: the replay moved the balance %v -> %v, the characters credit %v -> %v", topUp,
					end, b, characters, c)
			}
		}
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
