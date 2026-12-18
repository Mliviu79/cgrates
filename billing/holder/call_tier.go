// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// CheckMoneyConditions tells whether the engine takes a money condition on the holder's keys (prefix, in Redis
// database db): its DataDB is Redis, in the same database, and data_db.opts.redisMoneyConditionPrefixes lists a
// prefix of prefix. An engine that predates conditions does not list any. The answer goes in
// RedisCards.MoneyConditions.
func CheckMoneyConditions(ctx context.Context, eng Engine, prefix string, db int) (bool, error) {
	var section map[string]any
	if err := eng.Call(ctx, utils.ConfigSv1GetConfig,
		&config.SectionWithAPIOpts{Section: config.DATADB_JSN}, &section); err != nil {
		return false, fmt.Errorf("read engine data_db config: %w", err)
	}
	dataDB, _ := section[config.DATADB_JSN].(map[string]any)
	if utils.IfaceAsString(dataDB[utils.DataDbTypeCfg]) != utils.MetaRedis ||
		utils.IfaceAsString(dataDB[utils.DataDbNameCfg]) != fmt.Sprint(db) {
		return false, nil
	}
	opts, _ := dataDB[utils.OptsCfg].(map[string]any)
	var allowed []string // []string over GOB, []any over JSON
	switch v := opts[utils.RedisMoneyCondPrefixesCfg].(type) {
	case []string:
		allowed = v
	case []any:
		for _, p := range v {
			if s, ok := p.(string); ok {
				allowed = append(allowed, s)
			}
		}
	}
	return slices.ContainsFunc(allowed, func(p string) bool { return p != "" && strings.HasPrefix(prefix, p) }), nil
}

// conditional tells whether a billed charge's count goes to the engine with its debit (MoneyConditions).
func (r *RedisCards) conditional() bool { return r.MoneyConditions && !r.conditionsOff.Load() }

// conditionsRefused turns the conditions off when the engine refused one (it cannot take them, or predates them):
// the holder counts each charge after its debit from then on. A condition that only failed (a stale hint) leaves them
// on.
func (r *RedisCards) conditionsRefused(err error) {
	if conditionNotTaken(err) && !strings.Contains(err.Error(), utils.ErrMoneyCondition.Error()) &&
		r.conditionsOff.CompareAndSwap(false, true) {
		slog.Warn("the engine refused a money condition: charges are counted after their debit from now on",
			"error", err)
	}
}

// optionalTier is a billed charge's count in its call's accumulation, sent with its debit as the debit's money
// condition (engine.MoneyCondition), so the engine stores the money and the count in one atomic write; stored says
// the engine did. Without it the holder counts the charge itself after the debit (Accrue).
type optionalTier struct {
	cards  *RedisCards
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
