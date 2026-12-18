// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"context"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// firstRead belongs to the first retail charge only. It holds the same
// accumulation lock as chargedBefore until that charge is counted or refused.
type firstRead struct {
	cold     *contract.Usage
	payer    payer
	paid     *contract.Charge
	ready    *pricedCommit
	key, acc string
	sheetKey string // a cold call-sheet lookup pipelined with Applied
	absent   bool
	done     *Accrual
	total    Accrued
	unlock   func()
}

func (f *firstRead) release() {
	if f != nil && f.unlock != nil {
		f.unlock()
		f.unlock = nil
	}
}

// recordApplication pipelines the first charge's replay check and total with
// the application timestamp when its pinned sheet is already known. Cycle
// keys depend on the original stored time and must use the separate read.
func (pr *pricing) recordApplication(ctx context.Context, m *contract.Usage, payers []payer, at time.Time) error {
	if cards, ok := pr.st.Cards.(*RedisCards); ok && len(payers) > 0 {
		p := payers[0]
		key := p.tenant + "/" + p.card + "/" + m.Provider + "/" + m.Model
		if _, ok := cards.callSheets.get(pr.callID + "|" + key); !ok && m.CallID != "" {
			pr.read = &firstRead{sheetKey: key, cold: m, payer: p}
			var err error
			pr.applied, pr.first, err = cards.appliedWithCharge(ctx, pr.callID, m.LineID, at, pr.read)
			return err
		}
		if acc := pr.cachedAccumulation(ctx, cards, m, p, at); acc != "" {
			f := &firstRead{key: m.LineID + payers[0].keySuffix, acc: acc, unlock: pr.st.Accumulations.lock(acc)}
			pr.read = f
			var err error
			pr.applied, pr.first, err = cards.appliedWithCharge(ctx, pr.callID, m.LineID, at, f)
			return err
		}
	}
	var err error
	pr.applied, pr.first, err = pr.st.Cards.Applied(ctx, pr.callID, m.LineID, at)
	return err
}

// A miss always falls back to normal pricing. Never fetch a new sheet here.
func (pr *pricing) cachedAccumulation(ctx context.Context, cards *RedisCards, m *contract.Usage, p payer, at time.Time) string {
	if m.CallID == "" || m.Dimension == contract.DimensionCallSeconds {
		return ""
	}
	id, ok := cards.callSheets.get(pr.callID + "|" + p.tenant + "/" + p.card + "/" + m.Provider + "/" + m.Model)
	if !ok {
		return ""
	}
	s, ok := cards.sheets.get(id)
	if !ok {
		return ""
	}
	row, ok := (priced{id, s}).rowOf(m.Dimension)
	if !ok {
		return ""
	}
	row = callTotal(row)
	if row.Accumulate != contract.AccumulateCall && row.Accumulate != contract.AccumulateAccount {
		return ""
	}
	billed := (m.Role == contract.RoleBase || p.method == contract.MethodUsage) && m.KeyOwner == contract.KeyOwnerSeller
	acc, _, err := accrualKey(ctx, *pr, p, m, row, billed, at)
	if err != nil {
		return ""
	}
	return acc
}
