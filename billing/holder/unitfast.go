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

// tenPowers holds 10^0 .. 10^18, the scales fixedString can work in an int64.
var tenPowers = func() (p [19]int64) {
	p[0] = 1
	for i := 1; i < len(p); i++ {
		p[i] = p[i-1] * 10
	}
	return p
}()

// fixedString is r.FloatString(places) without big arithmetic when r is an exact count of 10^-places that fits an
// int64; any other value (one that needs rounding, or too large) goes through FloatString.
func fixedString(r *big.Rat, places int) string {
	if places < 0 || places >= len(tenPowers) || !r.Num().IsInt64() || !r.Denom().IsInt64() {
		return r.FloatString(places)
	}
	scale, d := tenPowers[places], r.Denom().Int64()
	if scale%d != 0 {
		return r.FloatString(places)
	}
	n, k := r.Num().Int64(), scale/d
	if n > math.MaxInt64/k || n < -math.MaxInt64/k {
		return r.FloatString(places)
	}
	return scaledString(n*k, places)
}

// scaledString writes v counts of 10^-places as a decimal with exactly that many places, the way FloatString does.
func scaledString(v int64, places int) string {
	var buf [24]byte
	i := len(buf)
	neg := v < 0
	u := uint64(v)
	if neg {
		u = uint64(-v)
	}
	for k := 0; k < places; k++ {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
	}
	if places > 0 {
		i--
		buf[i] = '.'
	}
	for {
		i--
		buf[i] = byte('0' + u%10)
		u /= 10
		if u == 0 {
			break
		}
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// addTotal is a new a + b, added as int64 billionths when both are exact in them (every count and amount the holder
// keeps is); anything else goes through big.Rat. It never changes a or b and never returns either of them.
func addTotal(a, b *big.Rat) *big.Rat {
	if x, ok := billionths(a); ok {
		if y, ok := billionths(b); ok {
			if s := x + y; (s > x) == (y > 0) {
				return big.NewRat(s, amountScale)
			}
		}
	}
	return new(big.Rat).Add(a, b)
}

// billionths is r in whole billionths, if it is a whole number of them that fits an int64.
func billionths(r *big.Rat) (int64, bool) {
	if !r.Num().IsInt64() || !r.Denom().IsInt64() {
		return 0, false
	}
	d := r.Denom().Int64()
	if amountScale%d != 0 {
		return 0, false
	}
	n, k := r.Num().Int64(), amountScale/d
	if n > math.MaxInt64/k || n < -math.MaxInt64/k {
		return 0, false
	}
	return n * k, true
}
