// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"encoding/json"
	"os"

	"github.com/cgrates/cgrates/engine"
)

var sendCallTiers = os.Getenv("CGR_LAB_CALL_TIERS") == "1"

// optionalTier is a billed charge's count in its call's accumulation, sent with its debit as the debit's money
// condition (engine.MoneyCondition), so the engine stores the money and the count in one atomic write; stored says
// the engine did. Without it the holder counts the charge itself after the debit (Accrue).
type optionalTier struct {
	cond   *engine.MoneyCondition
	stored bool
}

// appliedLine is the direct path's check that the line is new to its call and still priced at the call's sheet: no
// time is kept for it among the call's applied lines, and the call's sheet for sheetKey is sheetID. The write keeps
// stamp as when it was applied.
type appliedLine struct {
	line, stamp, sheetKey, sheetID string
}

// propose makes the condition that counts the charge chargeKey in the per-call accumulation acc of call: the
// accumulation still holds before (its count and amount as Redis keeps them, missing when nothing was counted),
// the charge has no accrual yet, and the writes are the ones Accrue makes for a per-call accumulation (kept for good,
// listed among the call's keys). line, if set, adds the direct path's check and write. Nothing is proposed for an
// accumulation of no call, or of another call.
func (t *optionalTier) propose(r *RedisCards, acc, chargeKey, call string, before, after Accrued, a Accrual,
	line *appliedLine) {
	if RoundingDecimals == 0 {
		return
	}
	if id, ok := callOfAccrued(acc); !ok || id != call {
		return
	}
	receipt, err := json.Marshal(a)
	if err != nil {
		return
	}
	accrued, accrual, callKeys := r.accruedKey(acc), r.accrualKey(chargeKey), callKeysKey(r.Prefix, call)
	b, n := hintOf(before), hintOf(after)
	total := engine.CheckFieldEquals
	if before.Count.Sign() == 0 && before.Amount.Sign() == 0 {
		total = engine.CheckFieldEqualsOrAbsent
	}
	c := &engine.MoneyCondition{
		Checks: []engine.KeyCheck{
			{Kind: engine.CheckAbsent, Key: accrual},
			{Kind: total, Key: accrued, Field: "count", Value: b.count},
			{Kind: total, Key: accrued, Field: "amount", Value: b.amount},
		},
	}
	if line != nil {
		c.Checks = append(c.Checks,
			engine.KeyCheck{Kind: engine.CheckFieldAbsent, Key: r.appliedKey(call), Field: line.line},
			engine.KeyCheck{Kind: engine.CheckFieldEquals, Key: r.callSheetsKey(call), Field: line.sheetKey,
				Value: line.sheetID})
		c.Writes = append(c.Writes, engine.KeyWrite{Kind: engine.WriteHashSet, Key: r.appliedKey(call),
			Field: line.line, Value: line.stamp})
	}
	c.Writes = append(c.Writes,
		engine.KeyWrite{Kind: engine.WriteHashSet, Key: accrued, Field: "count", Value: n.count},
		engine.KeyWrite{Kind: engine.WriteHashSet, Key: accrued, Field: "amount", Value: n.amount},
		engine.KeyWrite{Kind: engine.WritePersist, Key: accrued},
		engine.KeyWrite{Kind: engine.WriteSet, Key: accrual, Value: string(receipt)},
		engine.KeyWrite{Kind: engine.WriteSetAdd, Key: callKeys, Value: accrual},
		engine.KeyWrite{Kind: engine.WriteSetAdd, Key: callKeys, Value: accrued})
	t.cond = c
}
