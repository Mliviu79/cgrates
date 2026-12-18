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
