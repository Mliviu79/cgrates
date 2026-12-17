// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"math/big"
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/cgrates/cgrates/billing/contract"
)

func TestFastUnitMatchesRational(t *testing.T) {
	rng := rand.New(rand.NewPCG(71, 23))
	for i := range 20000 {
		unit := []string{"1", "2", "3", "60", "1000", "1000000", "9223372036854775807"}[i%7]
		price := []string{"0", "0.000000001", "0.000000003", "1.20", "0.010000009", "0.3", "0.000001", "0.0043"}[i%8]
		if i%3 == 0 {
			price = "0." + strconv.Itoa(1+rng.IntN(999999999))
		}
		q0 := big.NewRat(rng.Int64N(1000000000), 1000000)
		q1 := new(big.Rat).Add(q0, big.NewRat(rng.Int64N(1000000000), 1000000))
		r := row("seconds", unit, price)
		delta, ok := unitDelta(r, q0, q1)
		expected, _, err := rationalCharge(r, Accrued{Count: q0}, q1)
		if err != nil || (!ok && unit != "9223372036854775807") || (ok && delta.Cmp(expected) != 0) {
			t.Fatalf("%v %s %s got %v want %v (%v)", r, q0, q1, delta, expected, err)
		}
	}
}
func TestFastUnitFallback(t *testing.T) {
	for _, r := range []contract.SheetRow{row("x", "0.5", "1"), row("x", "1", "0.0000000001"), row("x", "1", "9223372036.854775807"), row("x", "1", "1e-2"), {Unit: "1", UnitPrice: "1", ChargeModel: contract.ChargePackage}} {
		before := Accrued{Count: big.NewRat(1, 2)}
		if _, ok := unitDelta(r, before.Count, big.NewRat(2, 1)); ok {
			t.Fatal(r)
		}
		got, _, err := tieredCharge(r, before, big.NewRat(3, 2))
		want, _, e := rationalCharge(r, before, big.NewRat(2, 1))
		if err != nil || e != nil || got.Cmp(want) != 0 {
			t.Fatal(r, got, want, err, e)
		}
	}
}
func TestFixedPositiveLimits(t *testing.T) {
	for _, s := range []string{"", "+1", "-1", "0.", "1.2.3", "1e2", "9223372036.854775808", "9223372036854775808", "1.1234567891"} {
		if _, ok := fixedPositive(s, amountScale); ok {
			t.Fatal(s)
		}
	}
	if v, ok := fixedPositive("9223372036.854775807", amountScale); !ok || v != 9223372036854775807 {
		t.Fatal(v, ok)
	}
}
