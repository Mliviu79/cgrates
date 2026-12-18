// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"errors"
	"math/big"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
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
		charges, err := apply(t.Context(), eng, s, usageLine(t, l.line, l.count))
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, charges[0])
	}
	for i, want := range []string{"4.500000", "1.000000", "4.500000"} {
		if got[i].Cost != contract.Decimal(want) {
			t.Errorf("line %d took %s, want %s", i, got[i].Cost, want)
		}
	}
	// one exact debit per line, the replay asking the first one again
	if d := eng.debits(); len(d) != 3 || d[0].Amount != 4.5 || d[1].Amount != 1 || !reflect.DeepEqual(d[0], d[2]) {
		t.Errorf("debits %+v, want 4.5, 1, then 4.5 again", d)
	}
	if got[1].Count != "1000" || got[1].Adjustment != "3.000000" || got[0].Adjustment != "" ||
		got[2].Adjustment != "" {
		t.Fatalf("charges %+v, want the second to keep its count and owe 3 back", got)
	}
	cards := s.Cards.(*fakeCards)
	for key, a := range cards.accrued {
		if strings.Contains(key, "/cost/") { // the provider cost's running total over the call
			continue
		}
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
	// each line's charge and provider cost read their record and their accumulation in one round trip
	if cards.readTogether != 6 {
		t.Errorf("record and accumulation read together %d times, want 6", cards.readTogether)
	}
}

// A line sent again under its id with other content is refused: neither charged again nor answered as the first,
// and its accumulation is left as the first line made it.
func TestALineSentAgainChangedIsRefused(t *testing.T) {
	eng := &fakeEngine{}
	s := tieredState(t, contract.AccumulateCycle)
	if _, err := apply(t.Context(), eng, s, usageLine(t, "c1/llm/text_in/1", "1500")); err != nil {
		t.Fatal(err)
	}
	rated := len(eng.charges())
	for _, changed := range []func(*contract.Usage){
		func(m *contract.Usage) { m.Count = "1600" },
		func(m *contract.Usage) { m.Model = "gpt-4o" },
		func(m *contract.Usage) { m.KeyOwner = contract.KeyOwnerCustomer },
	} {
		m := usageLine(t, "c1/llm/text_in/1", "1500")
		changed(m)
		_, err := apply(t.Context(), eng, s, m)
		if !errors.Is(err, errRefused) || !strings.Contains(err.Error(), utils.ErrIDReused.Error()) {
			t.Fatalf("changed line: %v, want refused as %v", err, utils.ErrIDReused)
		}
	}
	if n := len(eng.charges()); n != rated {
		t.Errorf("%d charges asked after the changed lines, want %d", n, rated)
	}
	for key, a := range s.Cards.(*fakeCards).accrued {
		if !strings.Contains(key, "/cost/") && a.Count.Cmp(rat(t, "1500")) != 0 {
			t.Errorf("accumulation %s counted %s, want the first line's 1500", key, a.Count.FloatString(6))
		}
	}
	if _, err := apply(t.Context(), eng, s, usageLine(t, "c1/llm/text_in/1", "1500")); err != nil {
		t.Fatalf("the same line again: %v", err)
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
		if want := []string{"0.080000", "0.000000"}[i]; charges[0].Cost != contract.Decimal(want) {
			t.Fatalf("line %d cost %s, want %s", i, charges[0].Cost, want)
		}
	}
	if n := len(eng.charges()); n != 1 {
		t.Fatalf("%d lines debited, want only the one starting a block", n)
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
	n := 0
	for key := range s.Cards.(*fakeCards).accrued {
		if !strings.Contains(key, "/cost/") {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("%d accumulations, want the paid lines' and the others'", n)
	}
}

func itoa(n int64) string { return big.NewInt(n).String() }

// A call's measured quantity costs the same however it is split into lines: each line is charged the change it
// makes to the call's rounded total of the row, and so is its provider cost. 60 one-second lines at 0.13 a minute
// take 0.13, not 60 x 0.002166667; a replay takes nothing more.
func TestSplitLinesAddUpToOneLinesPrice(t *testing.T) {
	split := func(unit string, counts []string, replay bool) (*big.Rat, *big.Rat) {
		eng := &fakeEngine{}
		s := stMethod(contract.MethodUsage)
		sheets := s.Sheets.(*fakeSheets)
		sheets.prices["*/gpt-4o-mini"] = []contract.SheetRow{row("text_in", unit, "0.13")}
		sheets.costs["openai/gpt-4o-mini"][0] = contract.SheetRow{Dimension: "text_in", Unit: "60",
			UnitPrice: "0.07", From: sheets.costs["openai/gpt-4o-mini"][0].From}
		amount, cost := new(big.Rat), new(big.Rat)
		for i, c := range counts {
			lines := []*contract.Usage{usageLine(t, "c1/llm/text_in/"+itoa(int64(i)), c)}
			if replay {
				lines = append(lines, lines[0])
			}
			for _, l := range lines {
				charges, err := apply(t.Context(), eng, s, l)
				if err != nil {
					t.Fatal(err)
				}
				cost.Add(cost, rat(t, string(charges[0].ProviderCost)))
			}
		}
		amount.Add(amount, ratedAmount(eng.charges()))
		if replay { // the fake engine is asked again; the accrual answers what the first time took
			amount.Quo(amount, big.NewRat(2, 1))
			cost.Quo(cost, big.NewRat(2, 1))
		}
		return amount, cost
	}
	ones := make([]string, 60)
	for i := range ones {
		ones[i] = "1"
	}
	whole, wholeCost := split("60", []string{"60"}, false)
	parts, partsCost := split("60", ones, false)
	replayed, replayedCost := split("60", ones, true)
	if whole.Cmp(rat(t, "0.13")) != 0 || parts.Cmp(whole) != 0 || replayed.Cmp(whole) != 0 {
		t.Fatalf("one line %s, 60 lines %s, replayed %s: want 0.13 each", whole.FloatString(9),
			parts.FloatString(9), replayed.FloatString(9))
	}
	if wholeCost.Cmp(rat(t, "0.07")) != 0 || partsCost.Cmp(wholeCost) != 0 || replayedCost.Cmp(wholeCost) != 0 {
		t.Fatalf("provider cost of one line %s, of 60 lines %s, replayed %s: want 0.07 each",
			wholeCost.FloatString(9), partsCost.FloatString(9), replayedCost.FloatString(9))
	}
	// at the sixth decimal: three lines of 2.1667 millionths each take 2, 2 and 3 millionths, the rounded total of
	// their count (6.5 -> 7), where rounding each line would take 6
	tiny, _ := split("60000", []string{"1", "1", "1"}, false)
	if tiny.Cmp(new(big.Rat).SetFrac64(7, 1_000_000)) != 0 {
		t.Fatalf("three lines of one unit took %s, want the rounded total 0.000007", tiny.FloatString(9))
	}
	// a counted unit the call started is paid once, however its parts arrive: 0.4 + 0.4 + 0.4 seconds start two
	tiny, _ = split("60", []string{"0.4", "0.4", "0.4"}, false)
	if want := rat(t, "0.004333"); tiny.Cmp(want) != 0 {
		t.Fatalf("1.2 seconds in three lines took %s, want two started seconds %s", tiny.FloatString(9),
			want.FloatString(9))
	}
}

// TestChargeHashTellsEveryFieldApart changes each field of a line and its payer in turn: each change is another
// charge, and the same line hashes the same.
func TestChargeHashTellsEveryFieldApart(t *testing.T) {
	base := func() (*contract.Usage, payer, bool) {
		return &contract.Usage{V: 1, LineID: "l", CallID: "c", Tenant: "t", Account: "a",
			Resources:  []contract.Resource{{Kind: "campaign", ID: "1"}},
			OccurredAt: time.Date(2026, 12, 18, 10, 0, 0, 5, time.UTC), Role: "base", Provider: "p", Model: "m",
			Dimension: "tokens", Count: "12.5", KeyOwner: contract.KeyOwnerSeller, CardVersion: "cv",
			WholesaleCardVersion: "wv", Reservation: "r"}, payer{tenant: "t", account: "a", card: "card"}, true
	}
	m, p, b := base()
	want := chargeHash(m, p, b)
	if again := chargeHash(m, p, b); again != want {
		t.Fatalf("the same line hashed %s then %s", want, again)
	}
	changes := map[string]func(*contract.Usage, *payer, *bool){
		"v":         func(m *contract.Usage, _ *payer, _ *bool) { m.V = 2 },
		"line":      func(m *contract.Usage, _ *payer, _ *bool) { m.LineID = "l2" },
		"call":      func(m *contract.Usage, _ *payer, _ *bool) { m.CallID = "" },
		"tenant":    func(m *contract.Usage, _ *payer, _ *bool) { m.Tenant = "t2" },
		"account":   func(m *contract.Usage, _ *payer, _ *bool) { m.Account = "a2" },
		"resources": func(m *contract.Usage, _ *payer, _ *bool) { m.Resources = nil },
		"resource":  func(m *contract.Usage, _ *payer, _ *bool) { m.Resources[0].ID = "2" },
		"kind":      func(m *contract.Usage, _ *payer, _ *bool) { m.Resources[0].Kind = "campaign1" },
		"occurred":  func(m *contract.Usage, _ *payer, _ *bool) { m.OccurredAt = m.OccurredAt.Add(time.Nanosecond) },
		"role":      func(m *contract.Usage, _ *payer, _ *bool) { m.Role = "r2" },
		"provider":  func(m *contract.Usage, _ *payer, _ *bool) { m.Provider = "p2" },
		"model":     func(m *contract.Usage, _ *payer, _ *bool) { m.Model = "m2" },
		"dimension": func(m *contract.Usage, _ *payer, _ *bool) { m.Dimension = "chars" },
		"count":     func(m *contract.Usage, _ *payer, _ *bool) { m.Count = "12.6" },
		"owner":     func(m *contract.Usage, _ *payer, _ *bool) { m.KeyOwner = "customer" },
		"card":      func(m *contract.Usage, _ *payer, _ *bool) { m.CardVersion = "cv2" },
		"wholesale": func(m *contract.Usage, _ *payer, _ *bool) { m.WholesaleCardVersion = "wv2" },
		"reserve":   func(m *contract.Usage, _ *payer, _ *bool) { m.Reservation = "" },
		"p.tenant":  func(_ *contract.Usage, p *payer, _ *bool) { p.tenant = "t2" },
		"p.account": func(_ *contract.Usage, p *payer, _ *bool) { p.account = "a2" },
		"p.card":    func(_ *contract.Usage, p *payer, _ *bool) { p.card = "card2" },
		"billed":    func(_ *contract.Usage, _ *payer, b *bool) { *b = false },
		// the same bytes moved across a field boundary
		"boundary": func(m *contract.Usage, _ *payer, _ *bool) { m.Role, m.Provider = "basep", "" },
	}
	for name, change := range changes {
		m, p, b := base()
		change(m, &p, &b)
		if got := chargeHash(m, p, b); got == want {
			t.Errorf("%s: a changed line hashed as the original", name)
		}
	}
}

func BenchmarkChargeHash(b *testing.B) {
	m := &contract.Usage{V: 1, LineID: "line-000123", CallID: "call-0001", Tenant: "platform", Account: "acc-1",
		OccurredAt: time.Now(), Role: "base", Provider: "openai", Model: "gpt", Dimension: "tokens", Count: "120",
		KeyOwner: contract.KeyOwnerSeller}
	p := payer{tenant: "platform", account: "acc-1", card: "card"}
	b.ReportAllocs()
	for b.Loop() {
		chargeHash(m, p, true)
	}
}
