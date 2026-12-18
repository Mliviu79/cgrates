// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// RedisCredit keeps running calls in the hash Prefix+"calls" and account settings under
// Prefix+"settings:"+tenant+":"+account, in the engine's Redis beside the position.
//
// Settings read are kept in the process (kept): the holder is the only writer of them.
//
// With a Fence, every write of the calls names the holder's generation and is made only while the fence holds that
// generation (MONEY_FENCED otherwise), as the engine's money and the stream position are: a holder that lost its
// lease writes no call over its successor's. A fence that went back (Redis lost the write) is never raised by a
// write: only a holder that checked it still holds the lease raises it again (Holder.raiseOwnFence), then writes.
type RedisCredit struct {
	Client rueidis.Client
	Prefix string
	Fence  *Fence

	settings   kept[contract.AccountRef, *Settings]
	settingsMu sync.RWMutex // prevent a slow cache fill outliving invalidation
}

// Forget implements forgetter.
func (r *RedisCredit) Forget() { r.settingsMu.Lock(); defer r.settingsMu.Unlock(); r.settings.clear() }

// moveAside moves calls (ARGV[2..] id, record pairs) from the hash KEYS[2] to KEYS[3], each only while its record is
// still the one read, under the fence KEYS[1] when ARGV[1] names a generation.
var moveAside = rueidis.NewLuaScript(`
if ARGV[1] ~= '' then
 local cur = redis.call('GET', KEYS[1]) or '0'
 if cur ~= ARGV[1] then return redis.error_reply('MONEY_FENCED ' .. cur) end
end
for i = 2, #ARGV, 2 do
 if redis.call('HGET', KEYS[2], ARGV[i]) == ARGV[i+1] then
  redis.call('HSET', KEYS[3], ARGV[i], ARGV[i+1])
  redis.call('HDEL', KEYS[2], ARGV[i])
 end
end
return 'OK'`)

// Calls implements CreditStore. A call it cannot read is moved as it is to the hash Prefix+"calls:unreadable", for
// whoever looks into it, and named in an *UnreadableCalls error with the calls read: it is named once, not again at
// every load.
func (r *RedisCredit) Calls(ctx context.Context) ([]Call, error) {
	all, err := r.Client.Do(ctx, r.Client.B().Hgetall().Key(r.Prefix+"calls").Build()).AsStrMap()
	if err != nil {
		return nil, err
	}
	calls := make([]Call, 0, len(all))
	var unreadable UnreadableCalls
	for id, s := range all {
		c, err := unmarshalCall(s)
		if err != nil {
			unreadable.IDs = append(unreadable.IDs, id)
			unreadable.Errs = append(unreadable.Errs, err)
			continue
		}
		calls = append(calls, c)
	}
	if len(unreadable.IDs) == 0 {
		return calls, nil
	}
	args := []string{r.Fence.value()}
	for _, id := range unreadable.IDs {
		args = append(args, id, all[id])
	}
	fenceKey := r.Prefix + "calls"
	if args[0] != "" {
		fenceKey = r.Fence.Key
	}
	if err := fencedErr(moveAside.Exec(ctx, r.Client, []string{fenceKey, r.Prefix + "calls",
		r.Prefix + "calls:unreadable"}, args).Error()); err != nil {
		return nil, fmt.Errorf("move %d unreadable calls aside: %w", len(unreadable.IDs), err)
	}
	return calls, &unreadable
}

// fencedPuts commits a write's entries under one fence (KEYS[1] holds ARGV[1], or no fence when ARGV[1] is ”), each
// entry whole or not at all, and returns the 0-based indexes of the entries left out: those whose grant decisions
// conflict with the ones kept (a decision once answered is never answered otherwise). One entry's conflict leaves the
// others written: an account's calls never fail for another's. Every check runs before any write, since Redis does not
// roll back a script that failed midway.
//
// ARGV[2] is the number of entries; each is: call id (” for none), call, number of authorizations, number of
// decisions, then each authorization (value, ms kept, 0 for good) and each decision (sequence, value). KEYS[2] is the
// calls hash; after it, each entry's authorization keys, then its decisions' hash when it has decisions.
var fencedPuts = rueidis.NewLuaScript(`
if ARGV[1] ~= '' then
 local cur = redis.call('GET', KEYS[1]) or '0'
 if cur ~= ARGV[1] then return redis.error_reply('MONEY_FENCED ' .. cur) end
end
local a, k = 3, 3
local good, left = {}, {}
for e = 1, tonumber(ARGV[2]) do
 local g = {id = ARGV[a], call = ARGV[a+1], auths = {}, decided = {}}
 local nauth, ndec = tonumber(ARGV[a+2]), tonumber(ARGV[a+3])
 a = a + 4
 for i = 1, nauth do
  g.auths[i] = {KEYS[k], ARGV[a], tonumber(ARGV[a+1])}
  k, a = k + 1, a + 2
 end
 local ok = true
 if ndec > 0 then
  g.key = KEYS[k]
  k = k + 1
  for i = 1, ndec do
   g.decided[i] = {ARGV[a], ARGV[a+1]}
   local prior = redis.call('HGET', g.key, ARGV[a])
   if prior and prior ~= ARGV[a+1] then ok = false end
   a = a + 2
  end
 end
 if ok then good[#good+1] = g else left[#left+1] = e - 1 end
end
for _, g in ipairs(good) do
 if g.id ~= '' then redis.call('HSET', KEYS[2], g.id, g.call) end
 for _, z in ipairs(g.auths) do
  if z[3] > 0 then redis.call('SET', z[1], z[2], 'PX', z[3]) else redis.call('SET', z[1], z[2]) end
 end
 for _, d in ipairs(g.decided) do redis.call('HSETNX', g.key, d[1], d[2]) end
 if g.key then redis.call('PERSIST', g.key) end
end
return left`)

// errDecisionConflict is an entry of a write left out: a grant decision it carries differs from the one kept.
var errDecisionConflict = errors.New("grant decision conflict")

// PutCall implements CreditStore.
func (r *RedisCredit) PutCall(ctx context.Context, c Call) error {
	failed, err := r.PutCalls(ctx, []callPut{{call: &c}})
	if err != nil {
		return err
	}
	return failed[0]
}

// PutCalls implements callPutter: every entry in one round trip, each written whole or left out on its own.
func (r *RedisCredit) PutCalls(ctx context.Context, puts []callPut) ([]error, error) {
	failed := make([]error, len(puts))
	entries := make([]putEntry, 0, len(puts))
	decisions := false
	for i, p := range puts {
		e, err := r.entryOf(p)
		if err != nil {
			failed[i] = err
			continue
		}
		e.at = i
		decisions = decisions || len(e.decisions) > 0
		entries = append(entries, e)
	}
	if len(entries) == 0 {
		return failed, nil
	}
	if gen := r.Fence.value(); gen != "" || decisions {
		fenceKey := r.Prefix + "calls"
		if gen != "" {
			fenceKey = r.Fence.Key
		}
		keys := []string{fenceKey, r.Prefix + "calls"}
		args := []string{gen, strconv.Itoa(len(entries))}
		for _, e := range entries {
			args = append(args, e.id, e.call, strconv.Itoa(len(e.keys)), strconv.Itoa(len(e.decisions)/2))
			args = append(append(args, e.auths...), e.decisions...)
			keys = append(keys, e.keys...)
			if len(e.decisions) > 0 {
				keys = append(keys, e.decided)
			}
		}
		left, err := fencedPuts.Exec(ctx, r.Client, keys, args).AsIntSlice()
		if err != nil {
			return nil, fencedErr(err)
		}
		for _, i := range left {
			if i < 0 || int(i) >= len(entries) {
				return nil, fmt.Errorf("write of the calls left out entry %d of %d", i, len(entries))
			}
			failed[entries[i].at] = fmt.Errorf("call %s: %w", entries[i].id, errDecisionConflict)
		}
		return failed, nil
	}
	// no fence and no decisions: nothing to check, one transaction
	cmds := rueidis.Commands{r.Client.B().Multi().Build()}
	for _, e := range entries {
		if e.id != "" {
			cmds = append(cmds, r.Client.B().Hset().Key(r.Prefix+"calls").FieldValue().FieldValue(e.id, e.call).Build())
		}
		for i, key := range e.keys {
			set := r.Client.B().Set().Key(key).Value(e.auths[2*i])
			if keep, _ := strconv.ParseInt(e.auths[2*i+1], 10, 64); keep > 0 {
				cmds = append(cmds, set.Px(time.Duration(keep)*time.Millisecond).Build())
			} else {
				cmds = append(cmds, set.Build())
			}
		}
	}
	cmds = append(cmds, r.Client.B().Exec().Build())
	for _, res := range r.Client.DoMulti(ctx, cmds...) {
		if err := res.Error(); err != nil {
			return nil, err
		}
	}
	return failed, nil
}

// putEntry is one entry of PutCalls, encoded.
type putEntry struct {
	at          int // in the entries asked
	id, call    string
	keys, auths []string // authorizations' keys, and their value, ms kept pairs
	decided     string   // the call's decisions' hash
	decisions   []string // sequence, decision pairs
}

// entryOf encodes one entry of PutCalls: its call, its authorizations and the decisions of its call's grants answered
// by index.
func (r *RedisCredit) entryOf(p callPut) (putEntry, error) {
	var e putEntry
	for _, a := range p.auths {
		b, err := json.Marshal(a.z)
		if err != nil {
			return e, fmt.Errorf("authorization %s/%d: %w", a.session, a.seq, err)
		}
		e.keys = append(e.keys, r.authorizationKey(a.ref, a.session, a.seq))
		e.auths = append(e.auths, string(b), strconv.FormatInt(max(a.keep.Milliseconds(), 0), 10))
	}
	c := p.call
	if c == nil {
		return e, nil
	}
	s, err := marshalCall(*c)
	if err != nil {
		return e, fmt.Errorf("call %s: %w", c.CallID, err)
	}
	e.id, e.call = c.CallID, s
	if c.Indexed == 0 {
		return e, nil
	}
	e.decided = r.decidedKey(c.Account, c.CallID)
	for seq, reply := range c.Grants {
		if seq < 0 || seq >= c.Indexed {
			continue
		}
		b, err := json.Marshal(Decision{Hash: c.GrantHashes[seq], Reply: reply})
		if err != nil {
			return e, fmt.Errorf("call %s grant %d: %w", c.CallID, seq, err)
		}
		e.decisions = append(e.decisions, strconv.Itoa(seq), string(b))
	}
	return e, nil
}

// fencedErr names a write the fence refused as utils.ErrMoneyFenced.
func fencedErr(err error) error {
	if err != nil && strings.HasPrefix(err.Error(), utils.ErrMoneyFenced.Error()) {
		return fmt.Errorf("%w: %v", utils.ErrMoneyFenced, err)
	}
	return err
}

func (r *RedisCredit) decidedKey(a contract.AccountRef, callID string) string {
	return r.Prefix + "decided:" + a.Tenant + ":" + a.Account + ":" + callID
}

// fencedDelete is DeleteCall's write, only while the fence KEYS[1] holds ARGV[1] (as fencedHset): the call ARGV[2] leaves the hash
// KEYS[2], and its decisions (ARGV[4..] field, value pairs) go to KEYS[3], kept ARGV[3] ms (0: for good).
var fencedDelete = rueidis.NewLuaScript(`
local cur = redis.call('GET', KEYS[1]) or '0'
if cur ~= ARGV[1] then return redis.error_reply('MONEY_FENCED ' .. cur) end
if #ARGV > 3 then
  redis.call('HSET', KEYS[3], unpack(ARGV, 4))
  if tonumber(ARGV[3]) > 0 then redis.call('PEXPIRE', KEYS[3], ARGV[3]) end
end
return redis.call('HDEL', KEYS[2], ARGV[2])`)

// DeleteCall implements CreditStore: the call's decisions go to the hash Prefix+"decided:"+tenant+":"+account+":"+
// callID, by sequence, in the same transaction as the call leaves Prefix+"calls".
func (r *RedisCredit) DeleteCall(ctx context.Context, c Call, keep time.Duration) error {
	key := r.decidedKey(c.Account, c.CallID)
	var pairs []string
	if len(c.Grants) > 0 {
		for seq, reply := range c.Grants {
			d := Decision{Hash: c.GrantHashes[seq], Reply: reply}
			b, err := json.Marshal(d)
			if err != nil {
				return err
			}
			pairs = append(pairs, strconv.Itoa(seq), string(b))
		}
	}
	if gen := r.Fence.value(); gen != "" {
		args := append([]string{gen, c.CallID, strconv.FormatInt(max(keep.Milliseconds(), 0), 10)}, pairs...)
		return fencedErr(fencedDelete.Exec(ctx, r.Client, []string{r.Fence.Key, r.Prefix + "calls", key}, args).Error())
	}
	cmds := rueidis.Commands{r.Client.B().Multi().Build()}
	if len(pairs) > 0 {
		hset := r.Client.B().Hset().Key(key).FieldValue()
		for i := 0; i < len(pairs); i += 2 {
			hset = hset.FieldValue(pairs[i], pairs[i+1])
		}
		cmds = append(cmds, hset.Build())
		if keep > 0 {
			cmds = append(cmds, r.Client.B().Pexpire().Key(key).Milliseconds(keep.Milliseconds()).Build())
		}
	}
	cmds = append(cmds, r.Client.B().Hdel().Key(r.Prefix+"calls").Field(c.CallID).Build(),
		r.Client.B().Exec().Build())
	for _, res := range r.Client.DoMulti(ctx, cmds...) {
		if err := res.Error(); err != nil {
			return err
		}
	}
	return nil
}

func (r *RedisCredit) authorizationKey(a contract.AccountRef, session string, seq int) string {
	return r.Prefix + "authz:" + a.Tenant + ":" + a.Account + ":" + session + ":" + strconv.Itoa(seq)
}

// fencedBegin is BeginAuthorization's write, only while the fence KEYS[1] holds ARGV[1]: the authorization KEYS[2]
// is set to ARGV[2] (kept ARGV[3] ms, 0: for good) unless it is there; the one there ("" for none) and the decision
// field ARGV[4] of KEYS[3] ("" for none) are returned.
var fencedBegin = rueidis.NewLuaScript(`
local cur = redis.call('GET', KEYS[1]) or '0'
if cur ~= ARGV[1] then return redis.error_reply('MONEY_FENCED ' .. cur) end
local old = redis.call('GET', KEYS[2])
if not old then
  if tonumber(ARGV[3]) > 0 then redis.call('SET', KEYS[2], ARGV[2], 'PX', ARGV[3]) else redis.call('SET', KEYS[2], ARGV[2]) end
end
return {old or '', redis.call('HGET', KEYS[3], ARGV[4]) or ''}`)

// BeginAuthorization implements CreditStore: SET NX GET and HGET in one round trip (one script under a Fence).
func (r *RedisCredit) BeginAuthorization(ctx context.Context, a contract.AccountRef, session string, seq int,
	z Authorization, keep time.Duration) (*Authorization, *Decision, error) {
	b, err := json.Marshal(z)
	if err != nil {
		return nil, nil, err
	}
	key, field := r.authorizationKey(a, session, seq), strconv.Itoa(seq)
	var kept, decided string
	if gen := r.Fence.value(); gen != "" {
		got, err := fencedBegin.Exec(ctx, r.Client, []string{r.Fence.Key, key, r.decidedKey(a, session)},
			[]string{gen, string(b), strconv.FormatInt(keep.Milliseconds(), 10), field}).AsStrSlice()
		if err != nil {
			return nil, nil, fencedErr(err)
		}
		if len(got) != 2 {
			return nil, nil, fmt.Errorf("authorization %s/%d: %d values back", session, seq, len(got))
		}
		kept, decided = got[0], got[1]
	} else {
		set := r.Client.B().Set().Key(key).Value(string(b)).Nx().Get()
		var begin rueidis.Completed
		if keep > 0 {
			begin = set.Px(keep).Build()
		} else {
			begin = set.Build()
		}
		res := r.Client.DoMulti(ctx, begin, r.Client.B().Hget().Key(r.decidedKey(a, session)).Field(field).Build())
		for i, out := range []*string{&kept, &decided} {
			v, err := res[i].ToString()
			if err != nil && !rueidis.IsRedisNil(err) {
				return nil, nil, err
			}
			*out = v
		}
	}
	var z0 *Authorization
	if kept != "" {
		z0 = new(Authorization)
		if err := json.Unmarshal([]byte(kept), z0); err != nil {
			return nil, nil, fmt.Errorf("authorization %s/%d: %w", session, seq, err)
		}
	}
	var d *Decision
	if decided != "" {
		d = new(Decision)
		if err := json.Unmarshal([]byte(decided), d); err != nil {
			return nil, nil, fmt.Errorf("decision of grant %s/%d: %w", session, seq, err)
		}
	}
	return z0, d, nil
}

// PutAuthorization implements CreditStore.
func (r *RedisCredit) PutAuthorization(ctx context.Context, a contract.AccountRef, session string, seq int,
	z Authorization, keep time.Duration) error {
	if r.Fence.value() != "" { // under the fence, as the calls are
		failed, err := r.PutCalls(ctx, []callPut{{auths: []authorizationWrite{{ref: a, session: session, seq: seq, z: z,
			keep: keep}}}})
		if err != nil {
			return err
		}
		return failed[0]
	}
	b, err := json.Marshal(z)
	if err != nil {
		return err
	}
	set := r.Client.B().Set().Key(r.authorizationKey(a, session, seq)).Value(string(b))
	if keep > 0 {
		return r.Client.Do(ctx, set.Px(keep).Build()).Error()
	}
	return r.Client.Do(ctx, set.Build()).Error()
}

// Decided implements CreditStore.
func (r *RedisCredit) Decided(ctx context.Context, a contract.AccountRef, callID string, seq int) (*Decision, error) {
	s, err := r.Client.Do(ctx, r.Client.B().Hget().Key(r.decidedKey(a, callID)).Field(strconv.Itoa(seq)).Build()).
		ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var d Decision
	if err := json.Unmarshal([]byte(s), &d); err != nil {
		return nil, fmt.Errorf("decision of grant %s/%d: %w", callID, seq, err)
	}
	return &d, nil
}

func (r *RedisCredit) settingsKey(a contract.AccountRef) string {
	return r.Prefix + "settings:" + a.Tenant + ":" + a.Account
}

// Settings implements CreditStore.
func (r *RedisCredit) Settings(ctx context.Context, a contract.AccountRef) (*Settings, error) {
	v, err := r.entry(ctx, a)
	if err != nil || v == nil {
		return nil, err
	}
	// Public callers own their snapshots. Price readers only borrow the
	// internal settings and never mutate or publish their nested fields.
	out := *v
	out.Options = slices.Clone(v.Options)
	out.Budgets = slices.Clone(v.Budgets)
	for i := range out.Budgets {
		out.Budgets[i].WarnAt = slices.Clone(v.Budgets[i].WarnAt)
	}
	out.Limits = slices.Clone(v.Limits)
	for i := range out.Limits {
		out.Limits[i].WarnAt = slices.Clone(v.Limits[i].WarnAt)
	}
	if v.Anchor != nil {
		a := *v.Anchor
		out.Anchor = &a
	}
	if v.Cycle != nil {
		c := *v.Cycle
		out.Cycle = &c
	}
	if v.Concurrency != nil {
		n := *v.Concurrency
		out.Concurrency = &n
	}
	return &out, nil
}

func (r *RedisCredit) entry(ctx context.Context, a contract.AccountRef) (*Settings, error) {
	r.settingsMu.RLock()
	defer r.settingsMu.RUnlock()
	if e, ok := r.settings.get(a); ok {
		return e, nil
	}
	raw, err := r.Client.Do(ctx, r.Client.B().Get().Key(r.settingsKey(a)).Build()).ToString()
	if err != nil && !rueidis.IsRedisNil(err) {
		return nil, err
	}
	var e *Settings
	if raw != "" {
		var s Settings
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			return nil, err
		}
		e = &s
	}
	r.settings.put(a, e)
	return e, nil
}
func pricingSettings(ctx context.Context, reader SettingsReader, a contract.AccountRef) (*Settings, error) {
	if c, ok := reader.(*Credit); ok {
		if r, ok := c.Store.(*RedisCredit); ok {
			v, err := r.entry(ctx, a)
			if err != nil || v == nil {
				return nil, err
			}
			return v, nil
		}
	}
	return reader.Settings(ctx, a)
}

// PutSettings implements CreditStore.
func (r *RedisCredit) PutSettings(ctx context.Context, a contract.AccountRef, s Settings) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	defer func() { r.settingsMu.Lock(); defer r.settingsMu.Unlock(); r.settings.drop(a) }() // after the write, whatever its outcome
	return r.Client.Do(ctx, r.Client.B().Set().Key(r.settingsKey(a)).Value(string(b)).Build()).Error()
}

func (r *RedisCredit) spentKey(key string) string { return r.Prefix + "spent:" + key }

// Spent implements CreditStore.
func (r *RedisCredit) Spent(ctx context.Context, key string) (float64, error) {
	s, err := r.Client.Do(ctx, r.Client.B().Get().Key(r.spentKey(key)).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseFloat(s, 64)
}

// addSpentScript adds ARGV[1] to the spend KEYS[1] once per charge (KEYS[2] marks it counted for ARGV[3] seconds)
// and keeps the spend ARGV[2] seconds (0: for good). It returns whether it added and the total.
var addSpentScript = rueidis.NewLuaScript(`
local seen
if tonumber(ARGV[3]) > 0 then seen = redis.call('SET', KEYS[2], '1', 'NX', 'EX', ARGV[3])
else seen = redis.call('SET', KEYS[2], '1', 'NX') end
if seen then
  local total = redis.call('INCRBYFLOAT', KEYS[1], ARGV[1])
  if tonumber(ARGV[2]) > 0 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
  return {1, total}
end
return {0, redis.call('GET', KEYS[1]) or '0'}`)

// AddSpent implements CreditStore.
func (r *RedisCredit) AddSpent(ctx context.Context, key, chargeKey string, amount float64, keep,
	seen time.Duration) (float64, bool, error) {
	res, err := addSpentScript.Exec(ctx, r.Client, []string{r.spentKey(key), r.spentKey(key) + ":by:" + chargeKey},
		[]string{strconv.FormatFloat(amount, 'f', -1, 64), strconv.Itoa(int(keep.Seconds())),
			strconv.Itoa(int(seen.Seconds()))}).ToArray()
	if err != nil {
		return 0, false, err
	}
	added, err := res[0].AsInt64()
	if err != nil {
		return 0, false, err
	}
	s, err := res[1].ToString()
	if err != nil {
		return 0, false, err
	}
	total, err := strconv.ParseFloat(s, 64)
	return total, added == 1, err
}

// countScript counts each pair of keys KEYS[2i-1] (the counter) and KEYS[2i] (the line's or charge's marker), with
// ARGV[4i-3] the amount, ARGV[4i-2] the counter's keep seconds (0: for good), ARGV[4i-1] the marker's (0: for good)
// and ARGV[4i] the limit (” for a budget). A budget's count adds once per marker; a limit's keeps in its marker how
// much of the line was past the limit. It returns, per pair, whether it added, the total and the part past.
var countScript = rueidis.NewLuaScript(`
local out = {}
for i = 1, #KEYS / 2 do
  local key, by, b = KEYS[2*i-1], KEYS[2*i], 4*(i-1)
  local amount, keep, seen, limit = ARGV[b+1], tonumber(ARGV[b+2]), tonumber(ARGV[b+3]), ARGV[b+4]
  if limit == '' then
    local fresh
    if seen > 0 then fresh = redis.call('SET', by, '1', 'NX', 'EX', seen)
    else fresh = redis.call('SET', by, '1', 'NX') end
    if fresh then
      local total = redis.call('INCRBYFLOAT', key, amount)
      if keep > 0 then redis.call('EXPIRE', key, keep) end
      out[#out+1] = 1; out[#out+1] = total; out[#out+1] = '0'
    else
      out[#out+1] = 0; out[#out+1] = redis.call('GET', key) or '0'; out[#out+1] = '0'
    end
  else
    local over = redis.call('GET', by)
    if over then
      out[#out+1] = 0; out[#out+1] = redis.call('GET', key) or '0'; out[#out+1] = over
    else
      local total = redis.call('INCRBYFLOAT', key, amount)
      if keep > 0 then redis.call('EXPIRE', key, keep) end
      local after, cap = tonumber(total), tonumber(limit)
      over = string.format('%.17g', math.max(after - cap, 0) - math.max(after - tonumber(amount) - cap, 0))
      if seen > 0 then redis.call('SET', by, over, 'EX', seen) else redis.call('SET', by, over) end
      out[#out+1] = 1; out[#out+1] = total; out[#out+1] = over
    end
  end
end
return out`)

// Count implements CreditStore.
func (r *RedisCredit) Count(ctx context.Context, counts []Counter, seen time.Duration) ([]Counted, error) {
	if len(counts) == 0 {
		return nil, nil
	}
	keys, args := make([]string, 0, 2*len(counts)), make([]string, 0, 4*len(counts))
	seenS := strconv.Itoa(int(seen.Seconds()))
	for _, c := range counts {
		limit := ""
		if c.Limit != nil {
			limit = strconv.FormatFloat(*c.Limit, 'f', -1, 64)
		}
		keys = append(keys, r.spentKey(c.Key), r.spentKey(c.Key)+":by:"+c.By)
		args = append(args, strconv.FormatFloat(c.Amount, 'f', -1, 64), strconv.Itoa(int(c.Keep.Seconds())), seenS,
			limit)
	}
	res, err := countScript.Exec(ctx, r.Client, keys, args).ToArray()
	if err != nil {
		return nil, err
	}
	if len(res) != 3*len(counts) {
		return nil, fmt.Errorf("count: %d answers for %d counts", len(res), len(counts))
	}
	out := make([]Counted, len(counts))
	for i := range out {
		added, err := res[3*i].AsInt64()
		if err != nil {
			return nil, err
		}
		var vals [2]float64
		for j := range vals {
			s, err := res[3*i+1+j].ToString()
			if err != nil {
				return nil, err
			}
			if vals[j], err = strconv.ParseFloat(s, 64); err != nil {
				return nil, err
			}
		}
		out[i] = Counted{Total: vals[0], Over: vals[1], Added: added == 1}
	}
	return out, nil
}

func (r *RedisCredit) reservationsKey(a contract.AccountRef) string {
	return r.Prefix + "reserved:" + a.Tenant + ":" + a.Account
}

// Reservations implements CreditStore.
func (r *RedisCredit) Reservations(ctx context.Context, a contract.AccountRef) (map[string]Reservation, error) {
	all, err := r.Client.Do(ctx, r.Client.B().Hgetall().Key(r.reservationsKey(a)).Build()).AsStrMap()
	if err != nil {
		return nil, err
	}
	out := make(map[string]Reservation, len(all))
	for id, s := range all {
		var v Reservation
		if err := json.Unmarshal([]byte(s), &v); err != nil {
			return nil, err
		}
		out[id] = v
	}
	return out, nil
}

// PutReservation implements CreditStore: the account's hash lives ReservationLapse past its last reservation, and
// a lapsed one in it is dropped with it.
func (r *RedisCredit) PutReservation(ctx context.Context, a contract.AccountRef, id string, v Reservation) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	key := r.reservationsKey(a)
	for _, res := range r.Client.DoMulti(ctx,
		r.Client.B().Hset().Key(key).FieldValue().FieldValue(id, string(b)).Build(),
		r.Client.B().Pexpire().Key(key).Milliseconds(contract.ReservationLapse.Milliseconds()).Build()) {
		if err := res.Error(); err != nil {
			return err
		}
	}
	return nil
}

// DropReservation implements CreditStore.
func (r *RedisCredit) DropReservation(ctx context.Context, a contract.AccountRef, id string) error {
	return r.Client.Do(ctx, r.Client.B().Hdel().Key(r.reservationsKey(a)).Field(id).Build()).Error()
}

func (r *RedisCredit) callTimeKey(a contract.AccountRef) string {
	return r.Prefix + "calltime:" + a.Tenant + ":" + a.Account
}

// CallTime implements CreditStore.
func (r *RedisCredit) CallTime(ctx context.Context, a contract.AccountRef) (CallStats, error) {
	m, err := r.Client.Do(ctx, r.Client.B().Hgetall().Key(r.callTimeKey(a)).Build()).AsStrMap()
	if err != nil || len(m) == 0 {
		return CallStats{}, err
	}
	var st CallStats
	if st.Calls, err = strconv.ParseInt(m["calls"], 10, 64); err == nil {
		if st.Seconds, err = strconv.ParseFloat(m["seconds"], 64); err == nil && m["credits"] != "" {
			st.Credits, err = strconv.ParseFloat(m["credits"], 64)
		}
	}
	if err != nil {
		return CallStats{}, fmt.Errorf("call time of %s/%s: %w", a.Tenant, a.Account, err)
	}
	return st, nil
}

// AddCallTime implements CreditStore.
func (r *RedisCredit) AddCallTime(ctx context.Context, a contract.AccountRef, callID string, seconds,
	credits float64, keep time.Duration) (bool, error) {
	added, err := addCallTimeScript.Exec(ctx, r.Client,
		[]string{r.callTimeKey(a), r.Prefix + "calltime:counted:" + callID},
		[]string{strconv.FormatFloat(seconds, 'f', -1, 64), strconv.FormatFloat(credits, 'f', -1, 64),
			strconv.Itoa(int(keep.Seconds()))}).AsInt64()
	return added == 1, err
}

// addCallTimeScript counts a call in the call time KEYS[1] (calls, seconds ARGV[1], credits ARGV[2]) once: KEYS[2]
// marks it counted for ARGV[3] seconds (0: for good). It returns 1 when it counted.
var addCallTimeScript = rueidis.NewLuaScript(`
local seen
if tonumber(ARGV[3]) > 0 then seen = redis.call('SET', KEYS[2], '1', 'NX', 'EX', ARGV[3])
else seen = redis.call('SET', KEYS[2], '1', 'NX') end
if not seen then return 0 end
redis.call('HINCRBY', KEYS[1], 'calls', 1)
redis.call('HINCRBYFLOAT', KEYS[1], 'seconds', ARGV[1])
redis.call('HINCRBYFLOAT', KEYS[1], 'credits', ARGV[2])
return 1`)
