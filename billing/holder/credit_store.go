// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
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
// With a Fence, every write of the calls names the holder's generation and is made only while the fence holds no
// newer one (MONEY_FENCED otherwise): a holder that lost its lease writes no call over its successor's. A fence that
// went back to an older generation (Redis lost the write) is raised again by the write, as Fence.Raise would.
type RedisCredit struct {
	Client rueidis.Client
	Prefix string
	Fence  *Fence

	settings kept[contract.AccountRef, string] // the stored JSON, "" for none
}

// Forget implements forgetter.
func (r *RedisCredit) Forget() { r.settings.clear() }

// Calls implements CreditStore.
func (r *RedisCredit) Calls(ctx context.Context) ([]Call, error) {
	all, err := r.Client.Do(ctx, r.Client.B().Hgetall().Key(r.Prefix+"calls").Build()).AsStrMap()
	if err != nil {
		return nil, err
	}
	calls := make([]Call, 0, len(all))
	for _, s := range all {
		c, err := unmarshalCall(s)
		if err != nil {
			return nil, err
		}
		calls = append(calls, c)
	}
	return calls, nil
}

// fencedHset sets fields of KEYS[2] (ARGV[2..] field, value pairs) unless the fence KEYS[1] holds a generation newer
// than ARGV[1]; an older one is raised to ARGV[1].
var fencedHset = rueidis.NewLuaScript(`
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local gen = tonumber(ARGV[1])
if cur > gen then return redis.error_reply('MONEY_FENCED ' .. cur) end
if cur < gen then redis.call('SET', KEYS[1], ARGV[1]) end
return redis.call('HSET', KEYS[2], unpack(ARGV, 2))`)

// PutCall implements CreditStore.
func (r *RedisCredit) PutCall(ctx context.Context, c Call) error { return r.PutCalls(ctx, []Call{c}) }

// PutCalls writes many calls in one round trip.
func (r *RedisCredit) PutCalls(ctx context.Context, calls []Call) error {
	pairs := make([]string, 0, 2*len(calls))
	for _, c := range calls {
		s, err := marshalCall(c)
		if err != nil {
			return err
		}
		pairs = append(pairs, c.CallID, s)
	}
	if gen := r.Fence.value(); gen != "" {
		return fencedErr(fencedHset.Exec(ctx, r.Client, []string{r.Fence.Key, r.Prefix + "calls"},
			append([]string{gen}, pairs...)).Error())
	}
	hset := r.Client.B().Hset().Key(r.Prefix + "calls").FieldValue()
	for i := 0; i < len(pairs); i += 2 {
		hset = hset.FieldValue(pairs[i], pairs[i+1])
	}
	return r.Client.Do(ctx, hset.Build()).Error()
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

// fencedDelete is DeleteCall's write under the fence KEYS[1] (as fencedHset): the call ARGV[2] leaves the hash
// KEYS[2], and its decisions (ARGV[4..] field, value pairs) go to KEYS[3], kept ARGV[3] ms (0: for good).
var fencedDelete = rueidis.NewLuaScript(`
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
local gen = tonumber(ARGV[1])
if cur > gen then return redis.error_reply('MONEY_FENCED ' .. cur) end
if cur < gen then redis.call('SET', KEYS[1], ARGV[1]) end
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
		for seq, d := range c.decisions() {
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

// Authorization implements CreditStore: kept under Prefix+"authz:"+tenant+":"+account+":"+session+":"+seq.
func (r *RedisCredit) Authorization(ctx context.Context, a contract.AccountRef, session string, seq int) (
	*Authorization, error) {
	s, err := r.Client.Do(ctx, r.Client.B().Get().Key(r.authorizationKey(a, session, seq)).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var z Authorization
	if err := json.Unmarshal([]byte(s), &z); err != nil {
		return nil, fmt.Errorf("authorization %s/%d: %w", session, seq, err)
	}
	return &z, nil
}

// PutAuthorization implements CreditStore.
func (r *RedisCredit) PutAuthorization(ctx context.Context, a contract.AccountRef, session string, seq int,
	z Authorization, keep time.Duration) error {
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
	s, ok := r.settings.get(a)
	if !ok {
		var err error
		s, err = r.Client.Do(ctx, r.Client.B().Get().Key(r.settingsKey(a)).Build()).ToString()
		if rueidis.IsRedisNil(err) {
			s, err = "", nil
		}
		if err != nil {
			return nil, err
		}
		r.settings.put(a, s)
	}
	if s == "" {
		return nil, nil
	}
	var out Settings
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// PutSettings implements CreditStore.
func (r *RedisCredit) PutSettings(ctx context.Context, a contract.AccountRef, s Settings) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	defer r.settings.drop(a) // after the write, whatever its outcome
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

// countLimitScript adds ARGV[1] to the limit usage KEYS[1] once per line: KEYS[2] keeps, for ARGV[3] seconds (0: for
// good), how much of the line was past the limit ARGV[4] when it was counted. The usage is kept ARGV[2] seconds (0:
// for good). It returns whether it added, the usage and the line's part past the limit.
var countLimitScript = rueidis.NewLuaScript(`
local over = redis.call('GET', KEYS[2])
if over then return {0, redis.call('GET', KEYS[1]) or '0', over} end
local total = redis.call('INCRBYFLOAT', KEYS[1], ARGV[1])
if tonumber(ARGV[2]) > 0 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
local after, limit = tonumber(total), tonumber(ARGV[4])
over = string.format('%.17g', math.max(after - limit, 0) - math.max(after - tonumber(ARGV[1]) - limit, 0))
if tonumber(ARGV[3]) > 0 then redis.call('SET', KEYS[2], over, 'EX', ARGV[3])
else redis.call('SET', KEYS[2], over) end
return {1, total, over}`)

// CountLimit implements CreditStore.
func (r *RedisCredit) CountLimit(ctx context.Context, key, lineID string, count, limit float64, keep,
	seen time.Duration) (float64, float64, bool, error) {
	res, err := countLimitScript.Exec(ctx, r.Client, []string{r.spentKey(key), r.spentKey(key) + ":by:" + lineID},
		[]string{strconv.FormatFloat(count, 'f', -1, 64), strconv.Itoa(int(keep.Seconds())),
			strconv.Itoa(int(seen.Seconds())), strconv.FormatFloat(limit, 'f', -1, 64)}).ToArray()
	if err != nil {
		return 0, 0, false, err
	}
	added, err := res[0].AsInt64()
	if err != nil {
		return 0, 0, false, err
	}
	var vals [2]float64
	for i := range vals {
		s, err := res[i+1].ToString()
		if err != nil {
			return 0, 0, false, err
		}
		if vals[i], err = strconv.ParseFloat(s, 64); err != nil {
			return 0, 0, false, err
		}
	}
	return vals[0], vals[1], added == 1, nil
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
