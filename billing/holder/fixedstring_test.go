// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"math"
	"math/big"
	"testing"
)

func TestFixedStringWritesWhatFloatStringWrites(t *testing.T) {
	nums := []int64{math.MinInt64, math.MinInt64 + 1, math.MaxInt64, -123456789, -1, 0, 1, 7, 375, 2500000, 999999999999}
	dens := []int64{1, 2, 3, 4, 5, 7, 8, 10, 16, 25, 100, 125, 1000, 1024, 1000000, 1000000000, 1000000000000, math.MaxInt64}
	for places := 0; places <= 19; places++ {
		for _, n := range nums {
			for _, d := range dens {
				r := big.NewRat(n, d)
				if got, want := fixedString(r, places), r.FloatString(places); got != want {
					t.Fatalf("%s at %d places: %s, FloatString %s", r, places, got, want)
				}
			}
			for d := int64(1); d <= 2000; d++ {
				r := big.NewRat(n, d)
				if got, want := fixedString(r, places), r.FloatString(places); got != want {
					t.Fatalf("%s at %d places: %s, FloatString %s", r, places, got, want)
				}
			}
		}
	}
	huge, _ := new(big.Rat).SetString("123456789012345678901234567890.123")
	if got, want := fixedString(huge, 6), huge.FloatString(6); got != want {
		t.Fatalf("%s: %s, FloatString %s", huge, got, want)
	}
}

func TestFixedStringLeavesItsValueAlone(t *testing.T) {
	r := big.NewRat(-375, 1000000)
	fixedString(r, 6)
	if r.Cmp(big.NewRat(-375, 1000000)) != 0 {
		t.Fatal(r)
	}
}

var fixedSink string

func BenchmarkFixedString(b *testing.B) {
	r := big.NewRat(375, 1000000)
	b.Run("FloatString", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			fixedSink = r.FloatString(6)
		}
	})
	b.Run("fixedString", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			fixedSink = fixedString(r, 6)
		}
	})
}

func TestAddTotalIsANewSum(t *testing.T) {
	vals := []*big.Rat{big.NewRat(math.MinInt64, 1), big.NewRat(math.MaxInt64, 1), big.NewRat(math.MaxInt64-3, 1000000),
		big.NewRat(0, 1), big.NewRat(-5, 1), big.NewRat(5, 1000000), big.NewRat(1, 3), big.NewRat(-7, 100),
		big.NewRat(math.MinInt64, 1000000), big.NewRat(123456, 1000000)}
	for _, a := range vals {
		for _, b := range vals {
			a0, b0 := new(big.Rat).Set(a), new(big.Rat).Set(b)
			got := addTotal(a, b)
			if got.Cmp(new(big.Rat).Add(a0, b0)) != 0 {
				t.Fatalf("%s + %s = %s", a0, b0, got)
			}
			if got == a || got == b {
				t.Fatalf("%s + %s returned an input", a0, b0)
			}
			got.Add(got, big.NewRat(1, 1))
			if a.Cmp(a0) != 0 || b.Cmp(b0) != 0 {
				t.Fatalf("%s + %s changed an input", a0, b0)
			}
		}
	}
}

func TestAmountBillionthsTakesWhatFitsTheEngine(t *testing.T) {
	for _, n := range []int64{0, 1, 1234567, -1, 9223372036, 9223372037, math.MaxInt64, math.MinInt64} {
		for _, d := range []int64{1, 2, 3, 1000, 1000000, 1000000000, 1000000001} {
			r := big.NewRat(n, d)
			want := new(big.Rat).Mul(r, big.NewRat(amountScale, 1))
			valid := want.Sign() >= 0 && want.IsInt() && want.Num().IsInt64()
			got, err := amountBillionths(r)
			if (err == nil) != valid || valid && got != want.Num().Int64() {
				t.Fatal(r, got, err)
			}
		}
	}
}
