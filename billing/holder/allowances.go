// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// Allowances keeps the included seconds accounts get with their plans and what their lines used of them. They live
// beside the positions in the engine's Redis, so a recovered use never runs ahead of a recovered position, and a
// line applied again uses what it used the first time.
type Allowances interface {
	// Add records an allowance once per id.
	Add(ctx context.Context, a contract.Allowance) error
	// Cover takes up to units (scaled, unitScale per second) for the line key from the account's allowances that
	// cover role at at, soonest to expire first, and returns how many it took; for a key it already covered it
	// returns the first answer.
	Cover(ctx context.Context, ref contract.AccountRef, role string, at time.Time, key string, units int64) (int64, error)
	// Left returns the units (scaled) the account's allowances running at now still hold, whatever their roles.
	Left(ctx context.Context, ref contract.AccountRef, now time.Time) (int64, error)
}

// coveredTTL keeps each line's covered amount for as long as the stream can hand the line again.
const coveredTTL = 90 * 24 * time.Hour

// RedisAllowances keeps each allowance in the hash Prefix+"allowance:"+id, the account's allowances by expiry in the
// sorted set Prefix+"allowances:"+tenant+":"+account, and each covered line under Prefix+"covered:"+key.
type RedisAllowances struct {
	Client rueidis.Client
	Prefix string
}

var addAllowanceScript = rueidis.NewLuaScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
redis.call('HSET', KEYS[1], 'left', ARGV[1], 'roles', ARGV[2], 'starts', ARGV[3], 'expires', ARGV[4])
redis.call('PEXPIREAT', KEYS[1], ARGV[5])
redis.call('ZADD', KEYS[2], ARGV[4], ARGV[6])
return 1`)

// Add implements Allowances.
func (r *RedisAllowances) Add(ctx context.Context, a contract.Allowance) error {
	units, err := scaled(a.Seconds)
	if err != nil {
		return fmt.Errorf("seconds: %w", err)
	}
	roles, err := json.Marshal(a.Roles)
	if err != nil {
		return err
	}
	keep := a.ExpiresAt.Add(coveredTTL).UnixMilli() // kept past expiry only to answer replays of its lines
	return addAllowanceScript.Exec(ctx, r.Client, []string{r.Prefix + "allowance:" + a.AllowanceID,
		r.byAccount(contract.AccountRef{Tenant: a.Tenant, Account: a.Account})},
		[]string{strconv.FormatInt(int64(units), 10), string(roles), strconv.FormatInt(a.StartsAt.UnixMilli(), 10),
			strconv.FormatInt(a.ExpiresAt.UnixMilli(), 10), strconv.FormatInt(keep, 10), a.AllowanceID}).Error()
}

func (r *RedisAllowances) byAccount(ref contract.AccountRef) string {
	return r.Prefix + "allowances:" + ref.Tenant + ":" + ref.Account
}

var coverScript = rueidis.NewLuaScript(`
local done = redis.call('GET', KEYS[1])
if done then return tonumber(done) end
local need = tonumber(ARGV[1])
local got = 0
for i = 2, #KEYS do
  if need <= 0 then break end
  local left = tonumber(redis.call('HGET', KEYS[i], 'left') or '0')
  local take = math.min(left, need)
  if take > 0 then
    redis.call('HINCRBY', KEYS[i], 'left', -take)
    need = need - take
    got = got + take
  end
end
redis.call('SET', KEYS[1], got, 'PX', ARGV[2])
return got`)

// Cover implements Allowances.
func (r *RedisAllowances) Cover(ctx context.Context, ref contract.AccountRef, role string, at time.Time, key string,
	units int64) (int64, error) {
	// allowances still running at the line's time, soonest to expire first; which ones apply is settled the first
	// time, since a replay reads the covered amount back
	ids, err := r.Client.Do(ctx, r.Client.B().Zrangebyscore().Key(r.byAccount(ref)).
		Min("("+strconv.FormatInt(at.UnixMilli(), 10)).Max("+inf").Build()).AsStrSlice()
	if err != nil {
		return 0, err
	}
	keys := []string{r.Prefix + "covered:" + key}
	for _, id := range ids {
		fields, err := r.Client.Do(ctx, r.Client.B().Hmget().Key(r.Prefix+"allowance:"+id).Field("roles", "starts").
			Build()).ToArray()
		if err != nil {
			return 0, err
		}
		rolesJSON, _ := fields[0].ToString()
		startsStr, _ := fields[1].ToString()
		var roles []string
		starts, convErr := strconv.ParseInt(startsStr, 10, 64)
		if json.Unmarshal([]byte(rolesJSON), &roles) != nil || convErr != nil {
			continue // gone since it was listed
		}
		if starts <= at.UnixMilli() && slices.Contains(roles, role) {
			keys = append(keys, r.Prefix+"allowance:"+id)
		}
	}
	return coverScript.Exec(ctx, r.Client, keys,
		[]string{strconv.FormatInt(units, 10), strconv.FormatInt(coveredTTL.Milliseconds(), 10)}).AsInt64()
}

// Left implements Allowances.
func (r *RedisAllowances) Left(ctx context.Context, ref contract.AccountRef, now time.Time) (int64, error) {
	ids, err := r.Client.Do(ctx, r.Client.B().Zrangebyscore().Key(r.byAccount(ref)).
		Min("("+strconv.FormatInt(now.UnixMilli(), 10)).Max("+inf").Build()).AsStrSlice()
	if err != nil {
		return 0, err
	}
	var left int64
	for _, id := range ids {
		fields, err := r.Client.Do(ctx, r.Client.B().Hmget().Key(r.Prefix+"allowance:"+id).Field("left", "starts").
			Build()).ToArray()
		if err != nil {
			return 0, err
		}
		leftStr, _ := fields[0].ToString()
		startsStr, _ := fields[1].ToString()
		units, errL := strconv.ParseInt(leftStr, 10, 64)
		starts, errS := strconv.ParseInt(startsStr, 10, 64)
		if errL != nil || errS != nil {
			continue // gone since it was listed
		}
		if starts <= now.UnixMilli() {
			left += units
		}
	}
	return left, nil
}
