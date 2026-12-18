// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"github.com/cgrates/cgrates/billing/contract"
	"math/big"
)

// Compile immutable graduated and volume rows once per pinned sheet. Exact unrounded prefixes.
// The index is an optional local hint, never a persisted source of truth.
type readyBand struct{ lo, hi, rate, prefix *big.Rat }
type readyPlan []readyBand

func prepareBands(r contract.SheetRow) (p readyPlan) {
	parse := func(d contract.Decimal) *big.Rat {
		v, ok := new(big.Rat).SetString(string(d))
		if !ok {
			return nil
		}
		return v
	}
	unit := parse(r.Unit)
	if unit == nil || unit.Sign() <= 0 {
		return nil
	}
	lo, prefix := new(big.Rat), new(big.Rat)
	for _, t := range r.Tiers {
		price := parse(t.UnitPrice)
		if price == nil || price.Sign() < 0 {
			return nil
		}
		rate := new(big.Rat).Quo(price, unit)
		var hi *big.Rat
		if t.UpTo != "" {
			hi = parse(t.UpTo)
			if hi == nil || hi.Cmp(lo) <= 0 {
				return nil
			}
		}
		p = append(p, readyBand{lo, hi, rate, prefix})
		if hi == nil {
			break
		}
		cost := new(big.Rat).Sub(hi, lo)
		prefix = new(big.Rat).Add(prefix, cost.Mul(cost, rate))
		lo = hi
	}
	if len(p) == 0 || p[len(p)-1].hi != nil {
		return nil
	}
	return
}
func (p readyPlan) find(q *big.Rat, i int) int {
	if i < 0 || i >= len(p) || p[i].lo.Cmp(q) > 0 {
		i = 0
	}
	if p[i].hi == nil || p[i].hi.Cmp(q) > 0 {
		return i
	}
	l, h := i+1, len(p)-1
	for l < h {
		m := (l + h) / 2
		if p[m].hi.Cmp(q) <= 0 {
			l = m + 1
		} else {
			h = m
		}
	}
	return l
}
func (b readyBand) total(q *big.Rat) *big.Rat {
	v := new(big.Rat).Sub(q, b.lo)
	return rounded(v.Add(b.prefix, v.Mul(v, b.rate)))
}
func (p readyPlan) delta(model string, old Accrued, q *big.Rat, hint int) (*big.Rat, *big.Rat) {
	j := p.find(q, hint)
	if model == contract.ChargeGraduated {
		a := p[p.find(old.Count, hint)].total(old.Count)
		return new(big.Rat).Sub(p[j].total(q), a), new(big.Rat)
	}
	at := func(q *big.Rat) *big.Rat { return rounded(new(big.Rat).Mul(q, p[j].rate)) }
	a := at(old.Count)
	pay := new(big.Rat).Sub(at(q), a)
	refund := new(big.Rat).Sub(old.Amount, a)
	if refund.Sign() < 0 {
		return pay.Sub(pay, refund), new(big.Rat)
	}
	return pay, refund
}

type indexedRow struct {
	row  contract.SheetRow
	plan readyPlan
}

func getRow(c Cards, p priced, dim string) (indexedRow, bool) {
	r, ok := c.(*RedisCards)
	if !ok || p.id == "" {
		row, ok := p.rowOf(dim)
		return indexedRow{row, nil}, ok
	}
	rows, ok := r.index.get(p.id)
	if !ok {
		rows = make(map[string]indexedRow, len(p.sheet.Prices))
		for _, row := range p.sheet.Prices {
			if _, exists := rows[row.Dimension]; exists {
				continue
			}
			v := indexedRow{row: row}
			if row.ChargeModel == contract.ChargeGraduated || row.ChargeModel == contract.ChargeVolume {
				v.plan = prepareBands(row)
			}
			rows[row.Dimension] = v
		}
		r.index.put(p.id, rows)
	}
	v, ok := rows[dim]
	return v, ok
}
