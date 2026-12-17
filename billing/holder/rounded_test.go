package holder

import (
	"math/big"
	"math/rand"
	"testing"
)

// TestRoundedMatchesTheDecimalStringItWasBuiltOn checks rounded against big.Rat's own nine-decimal string, which rounds
// half away from zero: random fractions, exact halves and whole numbers of both signs.
func TestRoundedMatchesTheDecimalStringItWasBuiltOn(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	cases := []*big.Rat{
		big.NewRat(0, 1), big.NewRat(7, 1), big.NewRat(-7, 1),
		big.NewRat(1, 2_000_000_000), big.NewRat(-1, 2_000_000_000), // exactly half a billionth
		big.NewRat(3, 2_000_000_000), big.NewRat(1, 3), big.NewRat(-2, 3),
		big.NewRat(1, 1_999_999_999), big.NewRat(-1, 2_000_000_001),
	}
	for range 20000 {
		num := rng.Int63n(1<<50) - 1<<49
		den := rng.Int63n(1<<40) + 1
		cases = append(cases, big.NewRat(num, den))
	}
	for _, r := range cases {
		want, _ := new(big.Rat).SetString(r.FloatString(MinRoundingDecimals))
		if got := rounded(r); got.Cmp(want) != 0 {
			t.Fatalf("rounded(%s) = %s, want %s", r, got.FloatString(12), want.FloatString(12))
		}
	}
}

func BenchmarkRounded(b *testing.B) {
	r := big.NewRat(123456789, 7_000_000)
	b.ReportAllocs()
	for b.Loop() {
		rounded(r)
	}
}
