// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

func rat(t *testing.T, s string) *big.Rat {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		t.Fatalf("%q is not a decimal", s)
	}
	return r
}

func tiers(pairs ...string) []contract.Tier {
	var out []contract.Tier
	for i := 0; i < len(pairs); i += 2 {
		out = append(out, contract.Tier{UpTo: contract.Decimal(pairs[i]), UnitPrice: contract.Decimal(pairs[i+1])})
	}
	return out
}

// Each model charges a line what it adds to the total of its accumulation, so the lines add up to the model's total.
func TestTieredRowsChargeWhatEachLineAdds(t *testing.T) {
	pkg := contract.SheetRow{Dimension: "call_seconds", Unit: "60", UnitPrice: "0.08", ChargeModel: contract.ChargePackage,
		Accumulate: contract.AccumulateCall}
	grad := contract.SheetRow{Dimension: "text_in", Unit: "1000", UnitPrice: "3", ChargeModel: contract.ChargeGraduated,
		Accumulate: contract.AccumulateCycle, Tiers: tiers("1000", "3", "3000", "2", "", "1")}
	vol := contract.SheetRow{Dimension: "text_out", Unit: "1000", UnitPrice: "3", ChargeModel: contract.ChargeVolume,
		Accumulate: contract.AccumulateAccount, Tiers: tiers("1000", "3", "3000", "2", "", "1")}
	for _, tc := range []struct {
		name               string
		row                contract.SheetRow
		before, beforeAmt  string
		count              string
		amount, adjustment string
	}{
		{"package starts the first block", pkg, "0", "0", "1", "0.08", "0"},
		{"package within a started block", pkg, "1", "0.08", "59", "0", "0"},
		{"package starts two more blocks", pkg, "60", "0.08", "61", "0.16", "0"},
		{"graduated within the first tier", grad, "0", "0", "500", "1.5", "0"},
		{"graduated across two tiers", grad, "500", "1.5", "1000", "2.5", "0"}, // 500 at 3 + 500 at 2 per 1000
		{"graduated into the last tier", grad, "2500", "5", "1500", "2", "0"},  // 500 at 2 + 1000 at 1
		{"volume within the first tier", vol, "0", "0", "500", "1.5", "0"},
		// the count reaches 1500: the line pays 1000 at 2, the earlier 500 come to 1 at 2 and were charged 1.5
		{"volume moves a tier", vol, "500", "1.5", "1000", "2", "0.5"},
		{"volume within a later tier", vol, "1500", "3", "500", "1", "0"},
		{"volume to the last tier from its boundary", vol, "2000", "4", "1000", "1", "2"}, // 3000 at 1: 3, was 4
		// a tier priced higher: 1500 at 4 is 6, the earlier 500 paid 1.5 of it, so the line pays 4.5 and none is owed
		{"volume moves to a higher price", contract.SheetRow{Dimension: "x", Unit: "1000", UnitPrice: "3",
			ChargeModel: contract.ChargeVolume, Accumulate: contract.AccumulateCall,
			Tiers: tiers("1000", "3", "", "4")}, "500", "1.5", "1000", "4.5", "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			amount, adj, err := tieredCharge(tc.row, Accrued{Count: rat(t, tc.before), Amount: rat(t, tc.beforeAmt)},
				rat(t, tc.count))
			if err != nil {
				t.Fatal(err)
			}
			if amount.Cmp(rat(t, tc.amount)) != 0 || adj.Cmp(rat(t, tc.adjustment)) != 0 {
				t.Fatalf("amount %s adjustment %s, want %s and %s", amount.FloatString(9), adj.FloatString(9),
					tc.amount, tc.adjustment)
			}
		})
	}
}

// tieredState prices gpt-4o-mini's text_in at a volume row counted over the payer's billing cycle.
func tieredState(t *testing.T, accumulate string) state {
	t.Helper()
	s := stMethod(contract.MethodUsage)
	anchor := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC)
	ref := contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}
	set := s.Settings.(*fakeCreditStore).settings[ref]
	set.Anchor = &anchor
	set.Cycle = &contract.Cycle{Unit: contract.UnitWeek, Count: 1, BillingTime: contract.BillingAnniversary}
	s.Settings.(*fakeCreditStore).settings[ref] = set
	s.Sheets.(*fakeSheets).prices["*/gpt-4o-mini"] = []contract.SheetRow{{Dimension: "text_in", Unit: "1000",
		UnitPrice: "3", ChargeModel: contract.ChargeVolume, Accumulate: accumulate,
		Tiers: tiers("2000", "3", "", "1")}}
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	return s
}

func usageLine(t *testing.T, line, count string) *contract.Usage {
	t.Helper()
	m := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
	m.LineID, m.Count = line, contract.Decimal(count)
	return m
}

// A tiered row's line is debited the amount it adds at the row's amount plan, the charge keeps the line's count, and
// a tier change tells the earlier lines' adjustment; a replay charges what the line was charged the first time.
func TestATieredLineIsDebitedItsAmount(t *testing.T) {
	eng := &fakeEngine{}
	s := tieredState(t, contract.AccumulateCycle)
	var got []contract.Charge
	for _, l := range []struct{ line, count, cost string }{
		{"c1/llm/text_in/1", "1500", "4.5"}, // 1500 at 3 per 1000
		{"c1/llm/text_in/2", "1000", "2.5"}, // reaches 2500: 1000 at 1, the earlier 1500 owed 4.5 - 1.5
		{"c1/llm/text_in/1", "1500", "4.5"}, // a replay
	} {
		eng.cost = l.cost
		charges, err := apply(t.Context(), eng, s, usageLine(t, l.line, l.count))
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, charges[0])
	}
	pe := eng.charges()
	for i, want := range []time.Duration{4_500_000_000, 1_000_000_000, 4_500_000_000} {
		if u := pe[i].args.(*engine.ArgV1ProcessEvent).Event[utils.Usage]; u != want {
			t.Errorf("line %d rated usage %v, want %v", i, u, want)
		}
	}
	if got[1].Count != "1000" || got[1].Adjustment != "3.000000000" || got[0].Adjustment != "" ||
		got[2].Adjustment != "" {
		t.Fatalf("charges %+v, want the second to keep its count and owe 3 back", got)
	}
	cards := s.Cards.(*fakeCards)
	for key, a := range cards.accrued {
		// the cycle holding 12-05 started on the 12-04 anniversary of a weekly cycle from 11-20
		if !strings.HasSuffix(key, "/cycle/"+itoa(time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC).Unix())) {
			t.Errorf("accumulation %s is not the cycle's", key)
		}
		if a.Count.Cmp(rat(t, "2500")) != 0 || a.Amount.Cmp(rat(t, "2.5")) != 0 {
			t.Errorf("accumulation %s counted %s for %s, want 2500 for 2.5", key, a.Count.FloatString(6),
				a.Amount.FloatString(9))
		}
		if cards.kept[key] != 5*24*time.Hour+14*time.Hour+accrualKeepAfterCycle {
			t.Errorf("accumulation kept %v", cards.kept[key])
		}
	}
	var amountPlan bool
	for _, c := range eng.calls {
		if r, ok := c.args.(*utils.TPRateRALs); ok {
			slot := r.RateSlots[0]
			amountPlan = slot.Rate == 1 && slot.RateUnit == "1000000000" && slot.RateIncrement == "1"
		}
	}
	if !amountPlan {
		t.Fatal("the tiered row is not loaded as an amount plan")
	}
}

// A line that starts no new block takes nothing and asks nothing of the engine.
func TestAPackageLineWithinItsBlockTakesNothing(t *testing.T) {
	eng := &fakeEngine{cost: "0.08"}
	s := stMethod(contract.MethodUsage)
	s.Sheets.(*fakeSheets).prices["*/gpt-4o-mini"] = []contract.SheetRow{{Dimension: "text_in", Unit: "1000",
		UnitPrice: "0.08", ChargeModel: contract.ChargePackage, Accumulate: contract.AccumulateCall}}
	for i, count := range []string{"10", "990"} {
		charges, err := apply(t.Context(), eng, s, usageLine(t, "c1/llm/text_in/"+itoa(int64(i)), count))
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"0.080000000", "0.000000000"}[i]; charges[0].Cost != contract.Decimal(want) {
			t.Fatalf("line %d cost %s, want %s", i, charges[0].Cost, want)
		}
	}
	if n := len(eng.charges()); n != 1 {
		t.Fatalf("%d lines rated, want only the one starting a block", n)
	}
}

// Lines that only price (the tenant's key, or another billing method) count apart from the lines that take money.
func TestLinesThatTakeNoMoneyCountApart(t *testing.T) {
	eng := &fakeEngine{cost: "6"}
	s := tieredState(t, contract.AccumulateAccount)
	paid := usageLine(t, "c1/llm/text_in/1", "2000")
	own := usageLine(t, "c1/llm/text_in/2", "2000")
	own.KeyOwner = contract.KeyOwnerCustomer
	for _, m := range []*contract.Usage{paid, own} {
		if _, err := apply(t.Context(), eng, s, m); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(s.Cards.(*fakeCards).accrued); n != 2 {
		t.Fatalf("%d accumulations, want the paid lines' and the others'", n)
	}
}

func itoa(n int64) string { return big.NewInt(n).String() }
