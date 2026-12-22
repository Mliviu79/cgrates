package engine

import (
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
)

// ofUnits is n of a balance's smallest units (10^-decimals), as an amount in decimal text reads.
func ofUnits(t *testing.T, n int64, decimals int) float64 {
	t.Helper()
	sign := ""
	if n < 0 {
		sign, n = "-", -n
	}
	digits := strconv.FormatInt(n, 10)
	for len(digits) <= decimals {
		digits = "0" + digits
	}
	v, err := strconv.ParseFloat(sign+digits[:len(digits)-decimals]+"."+digits[len(digits)-decimals:], 64)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// A balance's value, though a float64, is exactly the integer count of its smallest units whatever is added and
// taken, up to exactUnits: every step lands on the very float64 its decimal text reads as, so nothing drifts over
// any number of debits.
func TestABalanceIsExactInItsSmallestUnit(t *testing.T) {
	defer func(d int) { globalRoundingDecimals = d }(globalRoundingDecimals)
	rnd := rand.New(rand.NewPCG(7, 11))
	for _, decimals := range []int{2, 5, 6, 9} {
		globalRoundingDecimals = decimals
		for top := int64(10); top <= exactUnits; top *= 10 {
			var b Balance
			var units int64
			for i := range 20_000 {
				n := rnd.Int64N(top) + 1
				if next := units + n; next > exactUnits || (i%2 == 0 && units-n > -exactUnits) {
					units -= n
					b.SubtractValue(ofUnits(t, n, decimals))
				} else {
					units = next
					b.AddValue(ofUnits(t, n, decimals))
				}
				if want := ofUnits(t, units, decimals); b.GetValue() != want {
					t.Fatalf("%d decimals, amounts to %d units, step %d: %v, want %v", decimals, top, i, b.GetValue(), want)
				}
			}
		}
	}
	// at the top of the range, one unit at a time
	globalRoundingDecimals = 6
	b := Balance{Value: ofUnits(t, exactUnits, 6)}
	for i := int64(1); i <= 100_000; i++ {
		b.SubtractValue(0.000001)
		if want := ofUnits(t, exactUnits-i, 6); b.GetValue() != want {
			t.Fatalf("%d units taken at the top: %v, want %v", i, b.GetValue(), want)
		}
	}
	// a million smallest debits empty a balance of one
	b = Balance{Value: 1}
	for range 1_000_000 {
		b.SubtractValue(0.000001)
	}
	if b.GetValue() != 0 {
		t.Fatalf("1 less a million times 0.000001 is %v, want 0", b.GetValue())
	}
	// without the rounding of each step it would drift: the rounding is what is tested
	raw := 1.0
	for range 1_000_000 {
		raw -= 0.000001
	}
	if raw == 0 || math.Abs(raw) > 1e-6 {
		t.Fatalf("unrounded, %v is left: the case no longer shows drift", raw)
	}
}
