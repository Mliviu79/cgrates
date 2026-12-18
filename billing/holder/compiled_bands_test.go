// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"fmt"
	"github.com/cgrates/cgrates/billing/contract"
	"math/big"
	"testing"
)

func samplePlan(model string, n int) contract.SheetRow {
	r := contract.SheetRow{Unit: "3.7", ChargeModel: model}
	for i := 0; i < n; i++ {
		t := contract.Tier{UnitPrice: contract.Decimal(fmt.Sprintf("0.%06d", 1+(i*373)%987))}
		if i+1 < n {
			t.UpTo = contract.Decimal(fmt.Sprint(100 * (i + 1)))
		}
		r.Tiers = append(r.Tiers, t)
	}
	return r
}
func TestPreparedEquivalence(t *testing.T) {
	for _, model := range []string{"graduated", "volume"} {
		r := samplePlan(model, 16)
		p := prepareBands(r)
		for i := 0; i < 1600; i += 25 {
			for _, d := range []int64{0, 1, 25000000, 99999999, 100000000, 100000001, 1123456789, 2000000000} {
				old := Accrued{big.NewRat(int64(i), 1), big.NewRat(int64(i%7), 100)}
				q := new(big.Rat).Add(old.Count, big.NewRat(d, 1000000))
				x, y, e := chargeAtTotal(r, old, q)
				for _, hint := range []int{-1, 0, i / 100, 15, 100} {
					a, b := p.delta(model, old, q, hint)
					if e != nil || x.Cmp(a) != 0 || y.Cmp(b) != 0 {
						t.Fatal(model, i, d, hint, x, y, a, b, e)
					}
				}
			}
		}
	}
}
func BenchmarkPreparedTier(b *testing.B) {
	for _, model := range []string{"graduated", "volume"} {
		for _, n := range []int{2, 16, 64} {
			r := samplePlan(model, n)
			p := prepareBands(r)
			for _, mode := range []string{"current", "prepared", "jump", "jumpPrepared"} {
				old := Accrued{big.NewRat(int64(100*n-45), 1), big.NewRat(1, 10)}
				if mode == "jump" || mode == "jumpPrepared" {
					old.Count = big.NewRat(1, 2)
				}
				q := big.NewRat(int64(100*n-43), 1)
				h := p.find(old.Count, 0)
				b.Run(fmt.Sprintf("%s/%d/%s", model, n, mode), func(b *testing.B) {
					b.ReportAllocs()
					for i := 0; i < b.N; i++ {
						if mode == "current" || mode == "jump" {
							chargeAtTotal(r, old, q)
						} else {
							p.delta(model, old, q, h)
						}
					}
				})
			}
		}
	}
}

// fuzzRow is a graduated or volume row of 1 to 6 tiers from the fuzzer's numbers: each tier's price is a byte of
// prices (every fifth one free), each bound a byte of bounds above the one before, the last tier open.
func fuzzRow(volume bool, n, unit uint8, prices, bounds uint64) contract.SheetRow {
	r := contract.SheetRow{Unit: contract.Decimal([]string{"1", "1000", "3.7", "0.5", "60"}[unit%5]),
		ChargeModel: contract.ChargeGraduated}
	if volume {
		r.ChargeModel = contract.ChargeVolume
	}
	up := 0
	for i := range int(n%6) + 1 {
		p := byte(prices >> (8 * i))
		t := contract.Tier{UnitPrice: contract.Decimal(fmt.Sprintf("%d.%03d", p/50, int(p)*7%1000))}
		if p%5 == 0 {
			t.UnitPrice = "0"
		}
		if i < int(n%6) {
			up += 1 + int(byte(bounds>>(8*i)))
			t.UpTo = contract.Decimal(fmt.Sprint(up))
		}
		r.Tiers = append(r.Tiers, t)
	}
	return r
}

// The prepared plan prices every line as chargeAtTotal does, from any hint: any row it takes, any count already
// accrued and any amount it was charged (a volume price above what the count now costs is owed back).
func FuzzPreparedEquivalence(f *testing.F) {
	// prices are bytes (every multiple of 5 free), bounds bytes added above the bound before (plus one)
	f.Add(false, uint8(0), uint8(0), uint64(7), uint64(0), uint32(0), uint32(0), uint32(1500), int8(0)) // one tier, unit 1
	f.Add(true, uint8(0), uint8(1), uint64(5), uint64(0), uint32(10), uint32(0), uint32(20), int8(0))   // one free tier
	f.Add(true, uint8(2), uint8(1), uint64(0x3d1f0b), uint64(0x0a0a0a), uint32(4000), uint32(900000000),
		uint32(1), int8(1)) // a volume refund at priced tiers: charged more than the count now costs
	f.Add(false, uint8(3), uint8(2), uint64(0x0b29170d), uint64(0x63ff10), uint32(16000), uint32(5),
		uint32(1000), int8(-1)) // graduated, from inside the first band to the first bound (17) exactly
	f.Add(false, uint8(5), uint8(4), uint64(0xfeecd9c7b3a1), uint64(0x010203040506), uint32(0), uint32(0),
		uint32(4000000), int8(100)) // graduated across every priced band
	f.Fuzz(func(t *testing.T, volume bool, n, unit uint8, prices, bounds uint64, oldCount, oldAmount, add uint32,
		hint int8) {
		r := fuzzRow(volume, n, unit, prices, bounds)
		p := prepareBands(r)
		if p == nil {
			t.Fatalf("row %+v not prepared", r)
		}
		old := Accrued{big.NewRat(int64(oldCount%10_000_000), 1000), big.NewRat(int64(oldAmount), 1_000_000)}
		q := new(big.Rat).Add(old.Count, big.NewRat(int64(add%10_000_000), 1000))
		want, wantAdj, err := chargeAtTotal(r, old, q)
		if err != nil {
			t.Fatal(err)
		}
		got, gotAdj := p.delta(r.ChargeModel, old, q, int(hint))
		if got.Cmp(want) != 0 || gotAdj.Cmp(wantAdj) != 0 {
			t.Fatalf("row %+v from %s (charged %s) to %s, hint %d: prepared %s adj %s, chargeAtTotal %s adj %s",
				r, old.Count.FloatString(3), old.Amount.FloatString(6), q.FloatString(3), hint,
				got.FloatString(9), gotAdj.FloatString(9), want.FloatString(9), wantAdj.FloatString(9))
		}
	})
}
