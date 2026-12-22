// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"math"
	"math/big"
	"testing"

	"github.com/cgrates/cgrates/utils"
)

// refTotal is F(x) in rounding steps computed with exact rationals, half away from zero: what total must equal.
func refTotal(c *Calculation, x uint64) uint64 {
	sum := new(big.Rat)
	price := func(num, units uint64) {
		sum.Add(sum, new(big.Rat).SetFrac(new(big.Int).Mul(new(big.Int).SetUint64(num),
			new(big.Int).SetUint64(units)), new(big.Int).SetUint64(c.Den)))
	}
	if c.Volume {
		for _, b := range c.Bands {
			if b.UpTo == 0 || x <= b.UpTo {
				price(b.Num, x)
				break
			}
		}
	} else {
		var from uint64
		for _, b := range c.Bands {
			if x <= from {
				break
			}
			to := x
			if b.UpTo != 0 && b.UpTo < x {
				to = b.UpTo
			}
			price(b.Num, to-from)
			from = to
		}
	}
	steps := new(big.Rat).Mul(sum, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10),
		big.NewInt(int64(globalRoundingDecimals)), nil)))
	q, r := new(big.Int).QuoRem(steps.Num(), steps.Denom(), new(big.Int))
	if new(big.Int).Mul(r, big.NewInt(2)).Cmp(steps.Denom()) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	return q.Uint64()
}

// tiers is 1/3 credit per unit up to 100, 1/4 up to 1,000, 1/7 past it (thirds and sevenths round on every total).
func tiers(volume bool) *Calculation {
	return &Calculation{Tenant: "cgrates.org", ID: "tokens", Version: 1, Volume: volume, Den: 84,
		Bands: []CalculationBand{{UpTo: 100, Num: 28}, {UpTo: 1000, Num: 21}, {Num: 12}}}
}

// F is the exact rational price of the first x units, rounded once on the total, for every x and both kinds.
func TestACalculationPricesEveryTotalExactly(t *testing.T) {
	for _, volume := range []bool{false, true} {
		c := tiers(volume)
		for x := uint64(0); x <= 3000; x++ {
			got, err := c.total(x)
			if err != nil {
				t.Fatal(err)
			}
			if want := refTotal(c, x); got != want {
				t.Fatalf("volume %v: F(%d) = %d steps, want %d", volume, x, got, want)
			}
		}
	}
}

// Units split into any parts pay, part by part as differences of totals, exactly what they cost together.
func TestPartsOfAQuantityAddUpToItsTotal(t *testing.T) {
	c := tiers(false)
	var paid, at uint64
	for _, q := range []uint64{7, 1, 93, 250, 1, 649, 3, 1997} {
		before, err := c.total(at)
		if err != nil {
			t.Fatal(err)
		}
		after, err := c.total(at + q)
		if err != nil {
			t.Fatal(err)
		}
		paid += after - before
		at += q
	}
	if want := refTotal(c, at); paid != want {
		t.Fatalf("parts paid %d steps, the whole costs %d", paid, want)
	}
}

// A total past what a float64 keeps whole is refused, never rounded.
func TestATotalTooLargeIsRefused(t *testing.T) {
	c := &Calculation{Tenant: "cgrates.org", ID: "big", Den: 1, Bands: []CalculationBand{{Num: 1 << 40}}}
	if _, err := c.total(1 << 40); !errors.Is(err, utils.ErrInvalidAmount) {
		t.Fatalf("F of 2^80 credits answered %v, want refused", err)
	}
	// past 2^53 steps but within 64 bits: still not a whole float64
	c = &Calculation{Tenant: "cgrates.org", ID: "big", Den: 1, Bands: []CalculationBand{{Num: 1e11}}}
	if _, err := c.total(1); !errors.Is(err, utils.ErrInvalidAmount) {
		t.Fatalf("F of 10^11 credits answered %v, want refused", err)
	}
}

// Half a rounding step rounds away from zero.
func TestHalfAStepRoundsUp(t *testing.T) {
	c := &Calculation{Tenant: "cgrates.org", ID: "half", Den: 2, Bands: []CalculationBand{{Num: 1}}}
	for range globalRoundingDecimals {
		c.Den *= 10
	}
	if got, err := c.total(1); err != nil || got != 1 {
		t.Fatalf("half a step is %d, %v; want 1", got, err)
	}
	if got, err := c.total(3); err != nil || got != 2 {
		t.Fatalf("one and a half steps is %d, %v; want 2", got, err)
	}
}

// A calculation that does not price every quantity once is refused.
func TestACalculationWithoutOrderedBandsIsRefused(t *testing.T) {
	for name, bands := range map[string][]CalculationBand{
		"no bands":        nil,
		"last has an end": {{UpTo: 10, Num: 1}},
		"open in between": {{Num: 1}, {Num: 2}},
		"out of order":    {{UpTo: 10, Num: 1}, {UpTo: 5, Num: 1}, {Num: 1}},
	} {
		c := &Calculation{Tenant: "cgrates.org", ID: name, Den: 1, Bands: bands}
		if err := c.check(); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := (&Calculation{Tenant: "cgrates.org", ID: "x", Bands: []CalculationBand{{Num: 1}}}).check(); err == nil {
		t.Error("no denominator: accepted")
	}
}

// A registered version never changes: the same again is accepted, another price under it refused.
func TestARegisteredVersionIsImmutable(t *testing.T) {
	c := tiers(false)
	c.ID = "immutable"
	if err := SetCalculation(c); err != nil {
		t.Fatal(err)
	}
	if err := SetCalculation(tiersWithID("immutable", false)); err != nil {
		t.Fatalf("the same again refused: %v", err)
	}
	changed := tiersWithID("immutable", false)
	changed.Bands[0].Num++
	if err := SetCalculation(changed); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("another price under version 1 answered %v", err)
	}
	c.Bands[0].Num = 1 // the caller's copy is not the registered one
	got, err := calculationOf("cgrates.org", "immutable", 1)
	if err != nil || got.Bands[0].Num != 28 {
		t.Fatalf("registered %+v, %v", got, err)
	}
	if _, err := calculationOf("cgrates.org", "immutable", 2); !errors.Is(err, ErrCalculationNotFound) {
		t.Fatalf("an unregistered version answered %v", err)
	}
}

func tiersWithID(id string, volume bool) *Calculation {
	c := tiers(volume)
	c.ID = id
	return c
}

// A priced quantity must name a capture of one of its step's profiles, each once.
func TestAPricedQuantityNamesACapture(t *testing.T) {
	d := AmountDebit{Allowances: []*AllowanceStep{
		{Op: AllowanceClaim, ProfileIDs: []string{"tier"}},
		{Op: AllowanceCapture, ProfileIDs: []string{"tier"}},
	}}
	for name, p := range map[string]*PricedQuantity{
		"a claim":         {Calculation: "c", Step: 0, ProfileID: "tier"},
		"another profile": {Calculation: "c", Step: 1, ProfileID: "other"},
		"no step":         {Calculation: "c", Step: 2, ProfileID: "tier"},
		"no leg":          {Calculation: "c", Step: 1, ProfileID: "tier", Leg: 1},
		"no calculation":  {Step: 1, ProfileID: "tier"},
	} {
		d.Priced = []*PricedQuantity{p}
		if err := checkPriced(d); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	p := &PricedQuantity{Calculation: "c", Step: 1, ProfileID: "tier"}
	d.Priced = []*PricedQuantity{p, p}
	if err := checkPriced(d); err == nil {
		t.Error("one accumulator priced twice: accepted")
	}
	d.Priced = d.Priced[:1]
	if err := checkPriced(d); err != nil {
		t.Errorf("a capture refused: %v", err)
	}
}

func BenchmarkCalculationTotal(b *testing.B) {
	c := tiers(false)
	b.ReportAllocs()
	for i := 0; b.Loop(); i++ {
		if _, err := c.total(uint64(i % 5000)); err != nil {
			b.Fatal(err)
		}
	}
}

// A calculation of blocks prices each started block once.
func TestACalculationOfBlocksPricesStartedBlocks(t *testing.T) {
	c := &Calculation{Tenant: "t", ID: "package", Version: 1, Den: 10, Block: 1000, Bands: []CalculationBand{{Num: 4}}}
	step := math.Pow10(globalRoundingDecimals)
	for x, want := range map[uint64]float64{0: 0, 1: 0.4, 1000: 0.4, 1001: 0.8, 2500: 1.2} {
		if got, err := c.total(x); err != nil || float64(got) != math.Round(want*step) {
			t.Errorf("%d units cost %v steps (%v), want %v credits", x, got, err, want)
		}
	}
	if (&Calculation{Den: 10, Bands: c.Bands}).same(c) {
		t.Error("units and blocks of 1000 price alike")
	}
}
