// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	v1 "github.com/cgrates/cgrates/apier/v1"
	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// Money held ahead of use, the engine's SessionS way (debit ahead with MaxDebit, consume, refund the rest with
// RefundIncrements): a call's billed lines are paid from money its payer's account gave up ahead, a hold, instead of
// one engine debit each. A call holds apart for each payer and category (the line's dimension), so that a hold takes
// from the balances a debit of that category would take from, category-limited credits included. A hold is taken in
// parts of at least the hold amount (APIerSv1.DebitAmount with UpTo: what the credits hold, never a debt), each under
// the key hold/<call>/<category>/<n>, so a part taken again is answered from its money record. A line takes from the hold in the order its money was held, once per charge key. What a hold lacks
// beyond what the account gave is debited from the account as before (it may go below zero: the usage happened).
// When the call ends its holds are closed and what they kept is refunded to the balances it came from
// (Responder.RefundIncrements, once per call and account); a line coming after that is debited directly.

// heldPart is money held from one balance: its engine UUID (refunds go back to it), its ID (credit or top-ups) and
// the amount in billionths.
type heldPart struct {
	UUID       string
	ID         string
	Billionths int64
}

// MarshalJSON keeps a part as [uuid, id, billionths] with the amount a string, as the Redis scripts keep it.
func (p heldPart) MarshalJSON() ([]byte, error) {
	return json.Marshal([]string{p.UUID, p.ID, strconv.FormatInt(p.Billionths, 10)})
}

// UnmarshalJSON reads a part kept as [uuid, id, billionths].
func (p *heldPart) UnmarshalJSON(b []byte) error {
	var s []string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	if len(s) != 3 {
		return fmt.Errorf("held part %s: want [uuid, id, billionths]", b)
	}
	n, err := strconv.ParseInt(s[2], 10, 64)
	if err != nil {
		return fmt.Errorf("held part %s: %w", b, err)
	}
	*p = heldPart{UUID: s[0], ID: s[1], Billionths: n}
	return nil
}

// heldParts reads parts kept by a script; Lua's cjson writes an empty list as {}.
func heldParts(s string) ([]heldPart, error) {
	if s == "" || s == "{}" || s == "[]" {
		return nil, nil
	}
	var parts []heldPart
	return parts, json.Unmarshal([]byte(s), &parts)
}

// Taken is what a line took from its call's hold: the parts, in the order held, what the hold lacked, and what the
// hold has left.
type Taken struct {
	Parts []heldPart
	Short int64
	Left  int64
}

// heldOf names one hold: a call's money held at an account for one category.
type heldOf struct {
	Call     string
	Account  contract.AccountRef
	Category string
}

// Holds keeps the money calls hold ahead of use.
type Holds interface {
	// Take takes billionths for chargeKey from the hold of callID at account for category, once per chargeKey: a repeat answers
	// what it took the first time. Without all, a hold that lacks money takes nothing and tells the part number to
	// hold next (next > 0); with all it takes what the hold has and tells the rest as Taken.Short. closed is true once
	// the call's holds were let go: nothing is taken.
	Take(ctx context.Context, account contract.AccountRef, callID, category, chargeKey string, billionths int64,
		all bool) (
		taken *Taken, next int, closed bool, err error)
	// Add puts part n of the hold of callID at account for category, once per n; false once the call's holds were let
	// go.
	Add(ctx context.Context, account contract.AccountRef, callID, category string, n int, parts []heldPart) (bool,
		error)
	// Close lets go of the call's holds and tells what each account's kept, once: a repeat tells the same.
	Close(ctx context.Context, callID string) (map[contract.AccountRef][]heldPart, error)
	// Left tells what each of the call's holds has left, in billionths; none once they were let go.
	Left(ctx context.Context, callID string) (map[heldOf]int64, error)
}

// RedisHolds keeps holds in Redis: the hash Prefix+"hold:<tenant>:<account>:<category>:<call>" (n, parts, by:<charge
// key>), the call's holds in the set Prefix+"holds:<call>", and once let go Prefix+"holdend:<call>" with what each kept.
// Keep is how long a call's holds are kept once let go, for a line applied again (the replay window; 0: for good).
type RedisHolds struct {
	Client rueidis.Client
	Prefix string
	Keep   time.Duration
}

func (r *RedisHolds) holdKey(a contract.AccountRef, category, callID string) string {
	return r.Prefix + "hold:" + a.Tenant + ":" + a.Account + ":" + category + ":" + callID
}

var takeHeldScript = rueidis.NewLuaScript(`
local parts = cjson.decode(redis.call('HGET', KEYS[1], 'parts') or '[]')
local left = 0
for _, p in ipairs(parts) do left = left + tonumber(p[3]) end
local by = redis.call('HGET', KEYS[1], 'by:' .. ARGV[1])
if by then return {'taken', by, string.format('%d', left)} end
if redis.call('EXISTS', KEYS[2]) == 1 then return {'closed'} end
local need = tonumber(ARGV[2])
if left < need and ARGV[3] ~= '1' then
  return {'short', tostring((tonumber(redis.call('HGET', KEYS[1], 'n') or '0')) + 1)}
end
local taken, rest, kept = {}, {}, 0
for _, p in ipairs(parts) do
  local v = tonumber(p[3])
  if need > 0 then
    local t = math.min(v, need)
    table.insert(taken, {p[1], p[2], string.format('%d', t)})
    need = need - t
    v = v - t
  end
  if v > 0 then
    table.insert(rest, {p[1], p[2], string.format('%d', v)})
    kept = kept + v
  end
end
local rec = cjson.encode({p = taken, s = string.format('%d', need)})
redis.call('HSET', KEYS[1], 'by:' .. ARGV[1], rec, 'parts', cjson.encode(rest))
return {'taken', rec, string.format('%d', kept)}`)

// Take implements Holds.
func (r *RedisHolds) Take(ctx context.Context, a contract.AccountRef, callID, category, chargeKey string,
	billionths int64, all bool) (*Taken, int, bool, error) {
	flag := "0"
	if all {
		flag = "1"
	}
	res, err := takeHeldScript.Exec(ctx, r.Client,
		[]string{r.holdKey(a, category, callID), r.Prefix + "holdend:" + callID},
		[]string{chargeKey, strconv.FormatInt(billionths, 10), flag}).ToArray()
	if err != nil {
		return nil, 0, false, err
	}
	what, err := res[0].ToString()
	if err != nil {
		return nil, 0, false, err
	}
	switch what {
	case "closed":
		return nil, 0, true, nil
	case "short":
		s, err := res[1].ToString()
		if err != nil {
			return nil, 0, false, err
		}
		next, err := strconv.Atoi(s)
		return nil, next, false, err
	}
	s, err := res[1].ToString()
	if err != nil {
		return nil, 0, false, err
	}
	var rec struct {
		P json.RawMessage `json:"p"`
		S string          `json:"s"`
	}
	if err := json.Unmarshal([]byte(s), &rec); err != nil {
		return nil, 0, false, fmt.Errorf("hold of %s for %s: %w", callID, chargeKey, err)
	}
	t := &Taken{}
	if t.Parts, err = heldParts(string(rec.P)); err != nil {
		return nil, 0, false, err
	}
	if t.Short, err = strconv.ParseInt(rec.S, 10, 64); err != nil {
		return nil, 0, false, err
	}
	left, err := res[2].ToString()
	if err != nil {
		return nil, 0, false, err
	}
	if t.Left, err = strconv.ParseInt(left, 10, 64); err != nil {
		return nil, 0, false, err
	}
	return t, 0, false, nil
}

var addHeldScript = rueidis.NewLuaScript(`
if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
if tonumber(ARGV[1]) <= tonumber(redis.call('HGET', KEYS[1], 'n') or '0') then return 1 end
local parts = cjson.decode(redis.call('HGET', KEYS[1], 'parts') or '[]')
for _, p in ipairs(cjson.decode(ARGV[2])) do table.insert(parts, p) end
redis.call('HSET', KEYS[1], 'n', ARGV[1], 'parts', cjson.encode(parts))
redis.call('SADD', KEYS[3], ARGV[3])
return 1`)

// Add implements Holds.
func (r *RedisHolds) Add(ctx context.Context, a contract.AccountRef, callID, category string, n int,
	parts []heldPart) (bool, error) {
	ps, err := json.Marshal(append([]heldPart{}, parts...)) // [] when empty, which the script reads as a list
	if err != nil {
		return false, err
	}
	who, err := json.Marshal([]string{a.Tenant, a.Account, category})
	if err != nil {
		return false, err
	}
	added, err := addHeldScript.Exec(ctx, r.Client,
		[]string{r.holdKey(a, category, callID), r.Prefix + "holdend:" + callID, r.Prefix + "holds:" + callID},
		[]string{strconv.Itoa(n), string(ps), string(who)}).AsInt64()
	return added == 1, err
}

var closeHeldScript = rueidis.NewLuaScript(`
local done = redis.call('GET', KEYS[1])
if done then return done end
local out = {}
for _, who in ipairs(redis.call('SMEMBERS', KEYS[2])) do
  local w = cjson.decode(who)
  local hk = ARGV[1] .. 'hold:' .. w[1] .. ':' .. w[2] .. ':' .. w[3] .. ':' .. ARGV[2]
  table.insert(out, {w[1], w[2], redis.call('HGET', hk, 'parts') or '[]'})
  redis.call('HSET', hk, 'parts', '[]')
  if tonumber(ARGV[3]) > 0 then redis.call('EXPIRE', hk, ARGV[3]) end
end
local enc = cjson.encode(out)
if tonumber(ARGV[3]) > 0 then
  redis.call('SET', KEYS[1], enc, 'EX', ARGV[3])
  redis.call('EXPIRE', KEYS[2], ARGV[3])
else
  redis.call('SET', KEYS[1], enc)
end
return enc`)

// Close implements Holds.
func (r *RedisHolds) Close(ctx context.Context, callID string) (map[contract.AccountRef][]heldPart, error) {
	s, err := closeHeldScript.Exec(ctx, r.Client,
		[]string{r.Prefix + "holdend:" + callID, r.Prefix + "holds:" + callID},
		[]string{r.Prefix, callID, strconv.Itoa(int(r.Keep.Seconds()))}).ToString()
	if err != nil {
		return nil, err
	}
	out := map[contract.AccountRef][]heldPart{}
	if s == "{}" {
		return out, nil
	}
	var kept [][3]string
	if err := json.Unmarshal([]byte(s), &kept); err != nil {
		return nil, fmt.Errorf("holds of %s: %w", callID, err)
	}
	for _, k := range kept {
		parts, err := heldParts(k[2])
		if err != nil {
			return nil, err
		}
		if len(parts) > 0 {
			ref := contract.AccountRef{Tenant: k[0], Account: k[1]}
			out[ref] = append(out[ref], parts...)
		}
	}
	return out, nil
}

var leftHeldScript = rueidis.NewLuaScript(`
local out = {}
if redis.call('EXISTS', KEYS[1]) == 1 then return cjson.encode(out) end
for _, who in ipairs(redis.call('SMEMBERS', KEYS[2])) do
  local w = cjson.decode(who)
  local left = 0
  local hk = ARGV[1] .. 'hold:' .. w[1] .. ':' .. w[2] .. ':' .. w[3] .. ':' .. ARGV[2]
  for _, p in ipairs(cjson.decode(redis.call('HGET', hk, 'parts') or '[]')) do left = left + tonumber(p[3]) end
  table.insert(out, {w[1], w[2], w[3], string.format('%d', left)})
end
return cjson.encode(out)`)

// Left implements Holds.
func (r *RedisHolds) Left(ctx context.Context, callID string) (map[heldOf]int64, error) {
	s, err := leftHeldScript.Exec(ctx, r.Client,
		[]string{r.Prefix + "holdend:" + callID, r.Prefix + "holds:" + callID},
		[]string{r.Prefix, callID}).ToString()
	if err != nil {
		return nil, err
	}
	out := map[heldOf]int64{}
	if s == "{}" {
		return out, nil
	}
	var left [][4]string
	if err := json.Unmarshal([]byte(s), &left); err != nil {
		return nil, fmt.Errorf("holds of %s: %w", callID, err)
	}
	for _, l := range left {
		n, err := strconv.ParseInt(l[3], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("holds of %s: %w", callID, err)
		}
		out[heldOf{Call: callID, Account: contract.AccountRef{Tenant: l[0], Account: l[1]}, Category: l[2]}] = n
	}
	return out, nil
}

// errHoldClosed tells a line that its call's holds were let go: it is debited directly.
var errHoldClosed = errors.New("holds let go")

// takeHeld pays billionths of a billed line of a call from its payer's hold, holding more first when the hold lacks
// it: a part of at least st.HoldAmount, under key hold/<call>/<category>/<n>, from the balances the line's category may
// spend. What the account could not give is debited from it directly under the charge key, below zero. It returns the
// charge's debits, in the order the money was held.
func takeHeld(ctx context.Context, eng Engine, st state, m *contract.Usage, billionths int64, tenant, account,
	key string, applied time.Time, debited func(Money)) ([]contract.Debit, int64, error) {
	ref := contract.AccountRef{Tenant: tenant, Account: account}
	for {
		taken, next, closed, err := st.Holds.Take(ctx, ref, m.CallID, m.Dimension, key, billionths, false)
		if err != nil {
			return nil, 0, fmt.Errorf("take %s from the hold of call %s: %w", key, m.CallID, err)
		}
		if closed {
			return nil, 0, errHoldClosed
		}
		if taken != nil {
			st.held(heldOf{Call: m.CallID, Account: ref, Category: m.Dimension}, taken.Left)
			return heldDebits(taken.Parts), taken.Short, nil
		}
		// the hold lacks it: hold a part of at least the hold amount, as much as the line needs
		var out engine.AmountDebited
		if err := eng.Call(ctx, utils.APIerSv1DebitAmount, &v1.AttrDebitAmount{Tenant: tenant, Account: account,
			Key: "hold/" + m.CallID + "/" + m.Dimension + "/" + strconv.Itoa(next), Category: m.Dimension,
			Amount: float64(max(st.HoldAmount, billionths)) / amountScale, UpTo: true, At: applied},
			&out); err != nil {
			if noAccount(err) || unspendable(err) || invalidAmount(err) {
				return nil, 0, fmt.Errorf("%w: hold part %d of call %s: account %s/%s: %v", errRefused, next,
					m.CallID, tenant, account, err)
			}
			return nil, 0, fmt.Errorf("hold part %d of call %s: %w", next, m.CallID, err)
		}
		if out.Fresh {
			debited(moneyOfSummary(out.AccountSummary, tenant, account))
		} else {
			debited(nil)
		}
		parts := partsOfSummary(out.AccountSummary)
		if _, err := st.Holds.Add(ctx, ref, m.CallID, m.Dimension, next, parts); err != nil {
			return nil, 0, fmt.Errorf("keep hold part %d of call %s: %w", next, m.CallID, err)
		}
		if heldSum(parts) < billionths {
			// the account gave less than the line needs: the line takes what is held, the rest is a debt
			taken, _, closed, err := st.Holds.Take(ctx, ref, m.CallID, m.Dimension, key, billionths, true)
			if err != nil {
				return nil, 0, fmt.Errorf("take %s from the hold of call %s: %w", key, m.CallID, err)
			}
			if closed {
				return nil, 0, errHoldClosed
			}
			st.held(heldOf{Call: m.CallID, Account: ref, Category: m.Dimension}, taken.Left)
			return heldDebits(taken.Parts), taken.Short, nil
		}
	}
}

// rateHeld charges a billed line of a call from its payer's hold (takeHeld); what the hold lacked is debited from the
// account directly under the charge key, as rate does. Once the call's holds were let go it is rate's own debit.
func rateHeld(ctx context.Context, eng Engine, st state, m *contract.Usage, billionths int64, tenant, account, sheetID,
	key string, applied time.Time, debited func(Money)) (contract.Charge, error) {
	debits, short, err := takeHeld(ctx, eng, st, m, billionths, tenant, account, key, applied, debited)
	if errors.Is(err, errHoldClosed) {
		return rate(ctx, eng, m, billionths, tenant, account, sheetID, key, applied, true, debited)
	}
	if err != nil {
		return contract.Charge{}, err
	}
	to := tenantAccount{tenant, account}
	if short > 0 {
		_, rest, _, err := debitAmount(ctx, eng, tenant, account, key, m.Dimension, float64(short)/amountScale,
			applied, debited)
		if err != nil {
			return contract.Charge{}, err
		}
		debits = append(debits, rest...)
	}
	c := chargeOf(m, to, key, applied, true, float64(billionths)/amountScale, debits)
	c.EvidenceMissing = !debitsAddUpTo(debits, c.Cost)
	keepRecord(eng, m, c, sheetID, nil)
	return c, nil
}

// partsOfSummary is what a hold part took from each balance, in spending order.
func partsOfSummary(as *engine.AccountSummary) []heldPart {
	var parts []heldPart
	for _, b := range sortedSummaries(as) {
		if b.Type != utils.MetaMonetary || b.Initial-b.Value <= 0 {
			continue
		}
		n := int64(math.Round((b.Initial - b.Value) * amountScale))
		if n <= 0 {
			continue
		}
		parts = append(parts, heldPart{UUID: b.UUID, ID: b.ID, Billionths: n})
	}
	return parts
}

func heldSum(parts []heldPart) (n int64) {
	for _, p := range parts {
		n += p.Billionths
	}
	return n
}

// heldDebits is a charge's debits from the hold parts it took: one per credit or for the top-ups, in held order.
func heldDebits(parts []heldPart) []contract.Debit {
	type debit struct {
		credit     string
		billionths int64
	}
	var ds []debit
	for _, p := range parts {
		credit := ""
		if strings.HasPrefix(p.ID, creditPrefix) {
			credit = strings.TrimPrefix(p.ID, creditPrefix)
		}
		if n := len(ds); n > 0 && ds[n-1].credit == credit {
			ds[n-1].billionths += p.Billionths
			continue
		}
		ds = append(ds, debit{credit, p.Billionths})
	}
	out := make([]contract.Debit, 0, len(ds))
	for _, d := range ds {
		out = append(out, contract.Debit{Credit: d.credit, TopUps: d.credit == "",
			Amount: contract.Decimal(strconv.FormatFloat(float64(d.billionths)/amountScale, 'f', RoundingDecimals,
				64))})
	}
	return out
}

// releaseHolds lets go of a call's holds and refunds what each kept to the balances it came from, once per call and
// account (its money record answers a repeat).
func releaseHolds(ctx context.Context, eng Engine, st state, callID string) error {
	if st.Holds == nil {
		return nil
	}
	kept, err := st.Holds.Close(ctx, callID)
	if err != nil {
		return fmt.Errorf("let go of the holds of call %s: %w", callID, err)
	}
	for ref, parts := range kept {
		accID := utils.ConcatenatedKey(ref.Tenant, ref.Account)
		cd := &engine.CallDescriptor{CgrID: utils.Sha1("hold", ref.Tenant, ref.Account, callID),
			RunID: utils.MetaDefault, Category: "hold", Tenant: ref.Tenant, Subject: ref.Account, Account: ref.Account,
			Destination: utils.MetaAny, ToR: utils.MetaMonetary}
		for _, p := range parts {
			cd.Increments = append(cd.Increments, &engine.Increment{Cost: float64(p.Billionths) / amountScale,
				BalanceInfo:    &engine.DebitInfo{AccountID: accID, Monetary: &engine.MonetaryInfo{UUID: p.UUID}},
				CompressFactor: 1})
		}
		var acc engine.Account
		if err := eng.Call(ctx, utils.ResponderRefundIncrements,
			&engine.CallDescriptorWithAPIOpts{CallDescriptor: cd}, &acc); err != nil {
			return fmt.Errorf("refund the hold of call %s to %s: %w", callID, accID, err)
		}
		st.debited(ref, nil)
	}
	return nil
}
