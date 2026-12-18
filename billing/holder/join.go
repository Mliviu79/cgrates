// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/cgrates/cgrates/apier/v1"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
	"math/big"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// The rats are immutable after pricing. Keep the exact wire values for CAS.
// The cache can lose entries or be stale without changing any charge.
type totalHint struct {
	total         Accrued
	count, amount string
}

func hintOf(t Accrued) totalHint {
	return totalHint{t, fixedString(t.Count, 6), fixedString(t.Amount, RoundingDecimals)}
}

type pricedCommit struct {
	sheet      priced
	value      int64
	adjustment *big.Rat
	hash       string
}

// Match both total fields exactly. If the cached price was stale, return
// the normal read inputs in this same trip. Only new lines can commit.
var joinPrice = rueidis.NewLuaScript(`
local function commit()
` + writeAccrual + `
end
if redis.call('HGET',KEYS[5],ARGV[10]) ~= ARGV[11] then return {0} end
local prior=redis.call('GET',KEYS[2])
local prev=redis.call('HMGET',KEYS[1],'count','amount')
local first=redis.call('HSETNX',KEYS[4],ARGV[8],ARGV[9])
local matches = (not prev[1] and not prev[2] and ARGV[6]=='' and ARGV[7]=='') or
 (prev[1] == ARGV[6] and prev[2] == ARGV[7] and ARGV[6]~='' and ARGV[7]~='')
if first==1 and not prior and matches then
 return {commit()}
end
local stamp=ARGV[9]
if first==0 then stamp=redis.call('HGET',KEYS[4],ARGV[8]) end
return {2,first,stamp,prior,prev}`)

// Try only the first non-duration charge with a pinned per-call row.
// For money, require the conditional engine method. Remaining charges,
// limits and derived items keep their original ordering.
func (pr *pricing) tryJoin(ctx context.Context, m *contract.Usage, p payer, at time.Time) (bool, error) {
	billed := (m.Role == contract.RoleBase || p.method == contract.MethodUsage) && m.KeyOwner == contract.KeyOwnerSeller
	if m.CallID == "" || m.Dimension == contract.DimensionCallSeconds || (!billed && m.Role == contract.RoleBase) {
		return false, nil
	}
	r, ok := pr.st.Cards.(*RedisCards)
	if !ok || (billed && !r.conditional()) {
		return false, nil
	}
	sk := p.tenant + "/" + p.card + "/" + m.Provider + "/" + m.Model
	id, ok := r.callSheets.get(pr.callID + "|" + sk)
	if !ok {
		return false, nil
	}
	s, ok := r.sheets.get(id)
	if !ok {
		return false, nil
	}
	ir, ok := getRow(r, priced{id, s}, m.Dimension)
	row := ir.row
	if !ok {
		return false, nil
	}
	row = callTotal(row)
	if row.Accumulate != contract.AccumulateCall {
		return false, nil
	}
	acc, _, err := accrualKey(ctx, *pr, p, m, row, billed, at)
	if err != nil {
		return false, nil
	}
	hint, ok := r.hints.get(acc)
	if !ok {
		if billed {
			// no total kept for the accumulation (the holder restarted, or let the hints go): a debit priced from
			// zero would fail its condition on any call already counted, after a whole engine round trip
			return false, nil
		}
		hint.total = Accrued{Count: new(big.Rat), Amount: new(big.Rat)}
	}
	key := m.LineID + p.keySuffix
	hash, err := chargeHash(m, p, billed)
	if err != nil {
		return false, nil
	}
	value, adjustment, next, a, err := priceDelta(m, row, key, hash, hint.total, ir.plan)
	if err != nil {
		return false, nil
	}
	billionths, err := amountBillionths(value)
	if err != nil {
		return false, nil
	}
	if billed {
		if billionths <= 0 {
			return false, nil
		}
		var t optionalTier
		t.propose(r, acc, key, pr.callID, hint.total, next, a,
			&appliedLine{line: m.LineID, stamp: at.UTC().Format(time.RFC3339Nano), sheetKey: sk, sheetID: id})
		if t.cond == nil {
			return false, nil
		}
		unlock := pr.st.Accumulations.lock(acc)
		defer unlock()
		var out engine.AmountDebited
		req := &v1.AttrDebitAmount{Tenant: p.tenant, Account: p.account, Key: key, Category: m.Dimension, At: at,
			Amount: float64(billionths) / amountScale, Condition: t.cond}
		if e := pr.eng.Call(ctx, utils.APIerSv1DebitAmountIf, req, &out); e != nil {
			// a stale hint, a condition the engine did not take, or a refusal: nothing was written, and the normal
			// path reads the line's state and handles its receipt or refusal
			r.conditionsRefused(e)
			if conditionNotTaken(e) || idReused(e) || invalidAmount(e) || noAccount(e) || unspendable(e) {
				return false, nil
			}
			return false, e
		}
		if !out.Fresh {
			// answered from an earlier debit's record (a reply lost before): the normal path finds its receipt
			return false, nil
		}
		if !out.ConditionWritten {
			// money taken and the count not written: an engine that took the debit and dropped its condition, which
			// DebitAmountIf never does. Asked again, the normal path would price it from the accumulation as it is
			// and could be refused a debit already made: stop here for an operator.
			err := fmt.Errorf("the engine took %s without writing its condition", key)
			r.conditionsRefused(fmt.Errorf("%w: %v", utils.ErrNotImplemented, err))
			return false, err
		}
		r.hints.put(acc, hintOf(next))
		pr.applied, pr.first = at, true
		pr.st.debited(contract.AccountRef{Tenant: p.tenant, Account: p.account}, moneyOfSummary(out.AccountSummary, p.tenant, p.account))
		c := chargeOf(m, tenantAccount{p.tenant, p.account}, key, at, true, out.Cost, debitsOfSummary(out.AccountSummary))
		c.EvidenceMissing = !debitsAddUpTo(c.Debits, c.Cost)
		keepRecord(pr.eng, m, c, id, out.AccountSummary)
		stampPriced(&c, p)
		withAdjustment(&c, adjustment)
		pr.read = &firstRead{key: key, paid: &c}
		return true, nil
	}
	b, err := json.Marshal(a)
	if err != nil {
		return false, nil
	}
	h := hintOf(next)
	unlock := pr.st.Accumulations.lock(acc)
	res, err := joinPrice.Exec(ctx, r.Client, []string{r.accruedKey(acc), r.accrualKey(key), callKeysKey(r.Prefix, pr.callID), r.appliedKey(pr.callID), r.callSheetsKey(pr.callID)},
		[]string{string(b), h.count, h.amount, "0", "1", hint.count, hint.amount, m.LineID, at.UTC().Format(time.RFC3339Nano), sk, id}).ToArray()
	if err != nil {
		unlock()
		return false, err
	}
	if len(res) == 0 {
		unlock()
		return false, fmt.Errorf("missing conditional accrual result")
	}
	code, err := res[0].AsInt64()
	if err != nil || code == 0 {
		unlock()
		return false, err
	}
	f := &firstRead{key: key, acc: acc, unlock: unlock}
	pr.read = f
	switch code {
	case 1:
		r.hints.put(acc, h)
		pr.applied, pr.first = at, true
		f.ready = &pricedCommit{priced{id, s}, billionths, adjustment, hash}
	case 2:
		if len(res) != 5 {
			return false, fmt.Errorf("missing accrual inputs")
		}
		first, e := res[1].AsInt64()
		if e != nil {
			return false, e
		}
		stamp, e := res[2].ToString()
		if e != nil {
			return false, e
		}
		pr.first = first == 1
		pr.applied, err = time.Parse(time.RFC3339Nano, stamp)
		if err != nil {
			return false, err
		}
		f.done, err = accrualOf(&res[3])
		if err != nil {
			return false, err
		}
		f.total, err = joinTotal(acc, &res[4])
		if err != nil {
			return false, err
		}
		r.hints.put(acc, hintOf(f.total))
	default:
		return false, fmt.Errorf("unexpected conditional accrual result %d", code)
	}
	return true, nil
}
