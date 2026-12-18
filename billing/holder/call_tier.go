// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"github.com/cgrates/cgrates/engine"
	"os"
)

var sendCallTiers = os.Getenv("CGR_LAB_CALL_TIERS") == "1"

type optionalTier struct {
	plan   *engine.CallTierCommit
	stored bool
}

func (t *optionalTier) propose(acc, call string, before, after Accrued, a Accrual) {
	if RoundingDecimals == 0 {
		return
	}
	if id, ok := callOfAccrued(acc); !ok || id != call {
		return
	}
	b, n := hintOf(before), hintOf(after)
	t.plan = &engine.CallTierCommit{Acc: acc, CallID: call, BeforeCount: b.count, BeforeAmount: b.amount, Count: n.count, Amount: n.amount, Price: a.Amount, Adjustment: a.Adjustment, Hash: a.Hash}
}
