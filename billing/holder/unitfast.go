// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"github.com/cgrates/cgrates/billing/contract"
	"math"
	"math/big"
)

// fixedPositive recognizes unsigned ordinary decimals exactly representable at
// scale. Unusual syntax, excess precision and overflow use the original parser.
func fixedPositive(s string, scale int64) (int64, bool) {
	if len(s) == 0 {
		return 0, false
	}
	var n int64
	dot := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '.' && !dot && i > 0 && i+1 < len(s) {
			dot = true
			continue
		}
		if c < '0' || c > '9' {
			return 0, false
		}
		if dot {
			if scale == 1 {
				return 0, false
			}
			scale /= 10
		}
		d := int64(c - '0')
		if n > (math.MaxInt64-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	if n > math.MaxInt64/scale {
		return 0, false
	}
	return n * scale, true
}

// unitDelta is the difference of two rounded running totals. Never round the
// per-unit rate. Multiplication overflow, fractional units, large counts and
// other price models stay on the arbitrary-precision path.
func unitDelta(row contract.SheetRow, before, after *big.Rat) (*big.Rat, bool) {
	if row.ChargeModel != "" && row.ChargeModel != contract.ChargeUnit {
		return nil, false
	}
	u, ok := fixedPositive(string(row.Unit), 1)
	if !ok || u == 0 {
		return nil, false
	}
	price, ok := fixedPositive(string(row.UnitPrice), amountScale)
	if !ok {
		return nil, false
	}
	scale := roundingScale.Int64()
	if scale <= 0 || amountScale%scale != 0 || u > math.MaxInt64/(amountScale/scale) {
		return nil, false
	}
	u *= amountScale / scale
	total := func(q *big.Rat) (int64, bool) {
		if q.Sign() < 0 || !q.Num().IsInt64() || !q.Denom().IsInt64() {
			return 0, false
		}
		n, d := q.Num().Int64(), q.Denom().Int64()
		units := n / d
		if n%d != 0 {
			units++
		}
		if units > 0 && price > math.MaxInt64/units {
			return 0, false
		}
		product := units * price
		value, rem := product/u, product%u
		if rem >= u-rem {
			value++
		}
		return value, true
	}
	x, ok := total(before)
	if !ok {
		return nil, false
	}
	y, ok := total(after)
	if !ok {
		return nil, false
	}
	return big.NewRat(y-x, scale), true
}
