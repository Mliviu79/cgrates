//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// pricedDM is allowanceDM with an accumulator "tier" (no limit) and two calculations: "graduated" (1/1000 credit a
// unit up to 100, 1/2000 past it) and "volume" (2/1000 a unit up to 100, 1/1000 every unit once past it).
func pricedDM(t *testing.T) (*RedisStorage, *ResourceService) {
	t.Helper()
	rs, rS := allowanceDM(t)
	if err := dm.SetResourceProfile(&ResourceProfile{Tenant: "cgrates.org", ID: "tier", Limit: -1,
		ThresholdIDs: []string{utils.MetaNone}, UsageTTL: time.Hour, Stored: true}, true); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*Calculation{
		{Tenant: "cgrates.org", ID: "graduated", Version: 1, Den: 2000,
			Bands: []CalculationBand{{UpTo: 100, Num: 2}, {Num: 1}}},
		{Tenant: "cgrates.org", ID: "volume", Version: 1, Volume: true, Den: 1000,
			Bands: []CalculationBand{{UpTo: 100, Num: 2}, {Num: 1}}},
	} {
		if err := SetCalculation(c); err != nil {
			t.Fatal(err)
		}
	}
	return rs, rS
}

// pricedDebit is debit key of amount that posts units on the accumulator and prices them with calculation.
func pricedDebit(key string, amount float64, calculation, usage string, units float64) AmountDebit {
	d := fenced(debit(key, amount), "7")
	d.Allowances = []*AllowanceStep{{Op: AllowanceCapture, UsageID: usage, ProfileIDs: []string{"tier"},
		UnitsOf: map[string]float64{"tier": units}}}
	d.Priced = []*PricedQuantity{{Calculation: calculation, Version: 1, Step: 0, ProfileID: "tier"}}
	return d
}

func spent(t *testing.T) float64 {
	t.Helper()
	b := amountBalances(t, dm)
	return utils.Round(13-(b["main"]+b["credit_c"]+b["credit_p"]), globalRoundingDecimals, utils.MetaRoundingMiddle)
}

// Each debit takes its own amount and F(posted after) - F(posted before), the accumulator posting its units in the
// same write; a repeat is answered from its record and posts nothing again.
func TestAPricedDebitTakesTheDifferenceOfTotals(t *testing.T) {
	rs, rS := pricedDM(t)
	got, err := DebitAmount(pricedDebit("k1", 0.5, "graduated", "c1", 60), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Cost != 0.56 || len(got.Priced) != 1 || *got.Priced[0] != (PricedDone{Before: 0, After: 60,
		Charged: 0.06}) {
		t.Fatalf("first debit cost %v, priced %+v; want 0.56 with 0.06 for units 0-60", got.Cost, got.Priced)
	}
	if got, err = DebitAmount(pricedDebit("k2", 0, "graduated", "c2", 60), nil); err != nil {
		t.Fatal(err)
	}
	if got.Cost != 0.05 || *got.Priced[0] != (PricedDone{Before: 60, After: 120, Charged: 0.05}) {
		t.Fatalf("second debit cost %v, priced %+v; want 0.05 for units 60-120", got.Cost, got.Priced)
	}
	again, err := DebitAmount(pricedDebit("k2", 0, "graduated", "c2", 60), nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fresh || again.Cost != 0.05 || len(again.Priced) != 1 || *again.Priced[0] != *got.Priced[0] {
		t.Fatalf("repeat answered %+v, priced %+v; want the first answer", again, again.Priced)
	}
	if _, err := DebitAmount(pricedDebit("k2", 0, "volume", "c2", 60), nil); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("the key again with another calculation answered %v, want %v", err, utils.ErrIDReused)
	}
	if m, r := inMemory(t, rS, "tier"), inRedis(t, rs, "tier"); m != [2]float64{0, 120} || r != m {
		t.Fatalf("tier memory %v, Redis %v, want 120 posted", m, r)
	}
	if s := spent(t); s != 0.61 {
		t.Fatalf("account spent %v, want 0.61", s)
	}
}

// A calculation the engine does not know refuses the debit before anything changes.
func TestADebitNamingAnUnknownCalculationIsRefused(t *testing.T) {
	rs, rS := pricedDM(t)
	d := pricedDebit("k1", 1, "graduated", "c1", 60)
	d.Priced[0].Version = 9
	if _, err := DebitAmount(d, nil); !errors.Is(err, ErrCalculationNotFound) {
		t.Fatalf("answered %v, want %v", err, ErrCalculationNotFound)
	}
	if m, r := inMemory(t, rS, "tier"), inRedis(t, rs, "tier"); m != [2]float64{} || r != m {
		t.Fatalf("tier memory %v, Redis %v, want nothing posted", m, r)
	}
	if s := spent(t); s != 0 {
		t.Fatalf("account spent %v, want nothing", s)
	}
}

// A volume total that falls is never a negative debit: the debit takes its own amount and tells what F fell by.
func TestAFallingVolumeTotalIsOwedNotDebited(t *testing.T) {
	_, _ = pricedDM(t)
	if _, err := DebitAmount(pricedDebit("k1", 0, "volume", "c1", 100), nil); err != nil {
		t.Fatal(err)
	}
	got, err := DebitAmount(pricedDebit("k2", 0.3, "volume", "c2", 50), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Cost != 0.3 || *got.Priced[0] != (PricedDone{Before: 100, After: 150, Owed: 0.05}) {
		t.Fatalf("cost %v, priced %+v; want 0.3 and 0.05 owed (0.2 for 100 units, 0.15 for 150)", got.Cost,
			got.Priced)
	}
	if s := spent(t); s != 0.5 {
		t.Fatalf("account spent %v, want 0.5", s)
	}
}

// A capture that expects a posted total the accumulator no longer has is refused, telling the total it has, and
// changes nothing; expecting the right one, it commits.
func TestACaptureExpectingAnotherTotalIsRefused(t *testing.T) {
	rs, rS := pricedDM(t)
	if _, err := DebitAmount(pricedDebit("k1", 0, "graduated", "c1", 60), nil); err != nil {
		t.Fatal(err)
	}
	d := fenced(debit("k2", 0.03), "7")
	d.Allowances = []*AllowanceStep{{Op: AllowanceCapture, UsageID: "c2", ProfileIDs: []string{"tier"},
		UnitsOf: map[string]float64{"tier": 60}, Expect: map[string]float64{"tier": 0}}}
	_, err := DebitAmount(d, nil)
	if !errors.Is(err, ErrPostedChanged) || !strings.HasSuffix(err.Error(), "tier=60") {
		t.Fatalf("answered %v, want %v telling tier=60", err, ErrPostedChanged)
	}
	if m, r := inMemory(t, rS, "tier"), inRedis(t, rs, "tier"); m != [2]float64{0, 60} || r != m {
		t.Fatalf("tier memory %v, Redis %v, want 60 posted", m, r)
	}
	if s := spent(t); s != 0.06 {
		t.Fatalf("account spent %v, want 0.06", s)
	}
	d.Allowances[0].Expect["tier"] = 60
	d.Amount = 0.05
	if _, err := DebitAmount(d, nil); err != nil {
		t.Fatal(err)
	}
	if m := inMemory(t, rS, "tier"); m != [2]float64{0, 120} {
		t.Fatalf("tier memory %v, want 120 posted", m)
	}
}

// Debits at once on one accumulator take, together, exactly what all their units cost.
func TestPricedDebitsAtOnceTakeExactlyTheTotal(t *testing.T) {
	_, rS := pricedDM(t)
	const n, units = 40, 7
	var wg sync.WaitGroup
	var mu sync.Mutex
	var charged float64
	for i := range n {
		wg.Go(func() {
			key := string(rune('A' + i))
			got, err := DebitAmount(pricedDebit("k"+key, 0, "graduated", "c"+key, units), nil)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			charged += got.Priced[0].Charged
			mu.Unlock()
		})
	}
	wg.Wait()
	// F(280) = 100 x 2/2000 + 180 x 1/2000 = 0.19
	if math.Abs(charged-0.19) > 1e-9 {
		t.Fatalf("debits charged %v together, want 0.19", charged)
	}
	if s := spent(t); s != 0.19 {
		t.Fatalf("account spent %v, want 0.19", s)
	}
	if m := inMemory(t, rS, "tier"); m != [2]float64{0, n * units} {
		t.Fatalf("tier memory %v, want %d posted", m, n*units)
	}
}

// forgetCalculations is an engine started again: it knows only what its store keeps.
func forgetCalculations() {
	calculations.Lock()
	clear(calculations.m)
	calculations.Unlock()
}

// A registered version outlives the engine: started again, it prices with it and still refuses another price under it.
func TestARegisteredCalculationOutlivesARestart(t *testing.T) {
	rs, _ := pricedDM(t)
	forgetCalculations()
	t.Cleanup(forgetCalculations)
	if _, err := DebitAmount(pricedDebit("k1", 0, "graduated", "c1", 60), nil); err != nil {
		t.Fatalf("a stored calculation unknown after a restart: %v", err)
	}
	forgetCalculations()
	changed := &Calculation{Tenant: "cgrates.org", ID: "graduated", Version: 1, Den: 2000,
		Bands: []CalculationBand{{UpTo: 100, Num: 3}, {Num: 1}}}
	if err := SetCalculation(changed); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("another price under a stored version answered %v", err)
	}
	if _, err := rs.calculation("cgrates.org", "graduated", 1); err != nil {
		t.Fatal(err)
	}
}

// The credits a priced quantity charges also post on the captures it names, which the caller could not size: a budget
// counts them with the caller's own units. The caller's steps stay as they came.
func TestAPricedAmountPostsOnTheCapturesItNames(t *testing.T) {
	_, rS := pricedDM(t)
	if err := dm.SetResourceProfile(&ResourceProfile{Tenant: "cgrates.org", ID: "budget", Limit: 1e9,
		ThresholdIDs: []string{utils.MetaNone}, UsageTTL: time.Hour, Stored: true}, true); err != nil {
		t.Fatal(err)
	}
	step := math.Pow10(globalRoundingDecimals)
	d := pricedDebit("k1", 0.5, "graduated", "c1", 60)
	d.Allowances = append(d.Allowances, &AllowanceStep{Op: AllowanceCapture, UsageID: "b1",
		ProfileIDs: []string{"budget"}, UnitsOf: map[string]float64{"budget": 0.5 * step}})
	d.Priced[0].Posts = []PricedPost{{Step: 1, ProfileIDs: []string{"budget"}}}
	got, err := DebitAmount(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if want := math.Round(0.56 * step); got.Cost != 0.56 || got.Allowances[1].Posted["budget"] != want {
		t.Fatalf("cost %v, budget posted %v; want 0.56 and %v", got.Cost, got.Allowances[1].Posted["budget"], want)
	}
	if m := inMemory(t, rS, "budget"); m[1] != math.Round(0.56*step) {
		t.Fatalf("budget memory %v, want the whole cost posted", m)
	}
	if d.Allowances[1].UnitsOf["budget"] != 0.5*step {
		t.Fatalf("the caller's step now posts %v", d.Allowances[1].UnitsOf["budget"])
	}
	bad := pricedDebit("k2", 0, "graduated", "c2", 1)
	bad.Priced[0].Posts = []PricedPost{{Step: 0, ProfileIDs: []string{"tier"}}}
	if _, err := DebitAmount(bad, nil); !errors.Is(err, utils.ErrInvalidAmount) {
		t.Fatalf("credits posted on the accumulator that prices them answered %v", err)
	}
}

// A quote counts its units and tells their price, and takes nothing.
func TestAQuoteCountsAndTakesNothing(t *testing.T) {
	_, rS := pricedDM(t)
	d := pricedDebit("k1", 0, "graduated", "c1", 60)
	d.Priced[0].Quote = true
	got, err := DebitAmount(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Cost != 0 || got.Priced[0].Charged != 0.06 {
		t.Fatalf("cost %v, priced %+v; want nothing taken and 0.06 told", got.Cost, got.Priced[0])
	}
	if s, m := spent(t), inMemory(t, rS, "tier"); s != 0 || m[1] != 60 {
		t.Fatalf("spent %v, tier %v; want 0 and 60", s, m)
	}
}

// Two quantities of one accumulator in one debit are priced one after the other, as in two debits.
func TestQuantitiesOfOneAccumulatorArePricedInOrder(t *testing.T) {
	_, _ = pricedDM(t)
	d := pricedDebit("k1", 0, "graduated", "c1", 60)
	d.Allowances = append(d.Allowances, &AllowanceStep{Op: AllowanceCapture, UsageID: "c2",
		ProfileIDs: []string{"tier"}, UnitsOf: map[string]float64{"tier": 60}})
	d.Priced = append(d.Priced, &PricedQuantity{Calculation: "graduated", Version: 1, Step: 1, ProfileID: "tier"})
	got, err := DebitAmount(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Cost != 0.11 || *got.Priced[1] != (PricedDone{Before: 60, After: 120, Charged: 0.05}) {
		t.Fatalf("cost %v, second %+v; want 0.11 and 0.05 for units 60-120", got.Cost, got.Priced[1])
	}
}
