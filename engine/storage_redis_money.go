// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

const (
	// redisAccountVersionPrefix keys an account's version beside the account (see Account.Version).
	redisAccountVersionPrefix = "accver_"
	// redisMoneyRecordPrefix keys the money records (see MoneyRecord).
	redisMoneyRecordPrefix = "mnyrec_"
)

// redisMoneyWrite stores the accounts and the record in one script, which Redis runs atomically, with the request's
// money condition, if any (MoneyCondition).
// KEYS: record, fence, then account and version key per account, then the condition's keys, then the key of each
// resource an AllowanceStep changed.
// ARGV: record (empty for none), then the version read and the new account per account (empty for one only checked), then four per condition
// step (kind, the index of its key among the condition's keys, field, value), then per resource (redisResourceArgs)
// whether it is rewritten whole (1 or 0), when it expires (Unix ms, 0 for never), the number of fields set and the
// fields and values, the number of fields deleted and the fields; then the number of resource keys, the number of
// resource arguments, the number of the condition's keys, the fence value (empty for none) and the record's lifetime
// in milliseconds (0 for good). With a fence value nothing is written unless the fence key holds it. The condition's
// checks, and the type of each key a step or a resource writes, are checked before anything is written: Redis does
// not undo a script's writes when a later command fails.
// Durable only with appendfsync always.
var redisMoneyWrite = rueidis.NewLuaScript(`
local fence = ARGV[#ARGV - 1]
if fence ~= '' and redis.call('GET', KEYS[2]) ~= fence then return 'MONEY_FENCED' end
if ARGV[1] ~= '' and redis.call('EXISTS', KEYS[1]) == 1 then return 'EXISTS' end
local r = tonumber(ARGV[#ARGV - 4])
local ra = tonumber(ARGV[#ARGV - 3])
local m = tonumber(ARGV[#ARGV - 2])
local n = (#KEYS - 2 - m - r) / 2
local first = 2 * n + 1
local steps = (#ARGV - 5 - ra - first) / 4
local typ = {field_absent = 'hash', field_equals = 'hash', field_equals_or_absent = 'hash', hset = 'hash',
  sadd = 'set', set = 'string'}
for i = 0, steps - 1 do
  local kind, key, field, value = ARGV[first + 4*i + 1], KEYS[2*n + 2 + tonumber(ARGV[first + 4*i + 2])],
    ARGV[first + 4*i + 3], ARGV[first + 4*i + 4]
  local want = typ[kind]
  if want then
    local have = redis.call('TYPE', key).ok
    if have ~= 'none' and have ~= want then return 'MONEY_CONDITION_FAILED' end
  end
  if kind == 'absent' then
    if redis.call('EXISTS', key) == 1 then return 'MONEY_CONDITION_FAILED' end
  elseif kind == 'field_absent' then
    if redis.call('HEXISTS', key, field) == 1 then return 'MONEY_CONDITION_FAILED' end
  elseif kind == 'field_equals' then
    if redis.call('HGET', key, field) ~= value then return 'MONEY_CONDITION_FAILED' end
  elseif kind == 'field_equals_or_absent' then
    local have = redis.call('HGET', key, field)
    if have and have ~= value then return 'MONEY_CONDITION_FAILED' end
  end
end
for i = 1, r do
  local t = redis.call('TYPE', KEYS[2*n + 2 + m + i]).ok
  if t ~= 'none' and t ~= 'hash' then return 'ALLOWANCE_KEY_TYPE' end
end
for i = 1, n do
  local v = redis.call('GET', KEYS[2 * i + 2]) or '0'
  if v ~= ARGV[2 * i] then return 'ACCOUNT_CHANGED' end
end
for i = 1, n do
  if ARGV[2 * i + 1] ~= '' then
    redis.call('SET', KEYS[2 * i + 1], ARGV[2 * i + 1])
    redis.call('SET', KEYS[2 * i + 2], tostring(tonumber(ARGV[2 * i]) + 1))
  end
end
if ARGV[1] ~= '' then
  local ttl = tonumber(ARGV[#ARGV])
  if ttl > 0 then redis.call('SET', KEYS[1], ARGV[1], 'PX', ttl) else redis.call('SET', KEYS[1], ARGV[1]) end
end
for i = 0, steps - 1 do
  local kind, key, field, value = ARGV[first + 4*i + 1], KEYS[2*n + 2 + tonumber(ARGV[first + 4*i + 2])],
    ARGV[first + 4*i + 3], ARGV[first + 4*i + 4]
  if kind == 'set' then redis.call('SET', key, value)
  elseif kind == 'hset' then redis.call('HSET', key, field, value)
  elseif kind == 'sadd' then redis.call('SADD', key, value)
  elseif kind == 'persist' then redis.call('PERSIST', key)
  end
end
local a = first + 4 * steps + 1
for i = 1, r do
  local key = KEYS[2*n + 2 + m + i]
  if ARGV[a] == '1' then redis.call('DEL', key) end
  local exp = tonumber(ARGV[a + 1])
  local ns = tonumber(ARGV[a + 2])
  a = a + 3
  for c = 0, ns - 1, 256 do
    local last = math.min(ns - 1, c + 255)
    redis.call('HSET', key, unpack(ARGV, a + 2*c, a + 2*last + 1))
  end
  a = a + 2 * ns
  local nd = tonumber(ARGV[a])
  a = a + 1
  for c = 0, nd - 1, 256 do
    redis.call('HDEL', key, unpack(ARGV, a + c, a + math.min(nd - 1, c + 255)))
  end
  a = a + nd
  if exp > 0 then redis.call('PEXPIREAT', key, exp) end
end
return 'OK'
`)

// SetAccountsWithRecordDrv implements MoneyWriter with one Lua script.
func (rs *RedisStorage) SetAccountsWithRecordDrv(accs []*Account, rec *MoneyRecord) error {
	if rs.deferred != nil {
		return rs.moneyWriteDeferred(accs, rec)
	}
	keys := []string{redisMoneyRecordPrefix, redisMoneyRecordPrefix}
	args := []string{utils.EmptyString}
	var fence moneyFence
	if rec != nil {
		fence = rec.fence
	}
	if fence.set() {
		keys[1] = fence.Key
	}
	if rec != nil && rec.Key != utils.EmptyString {
		b, err := rs.ms.Marshal(rec)
		if err != nil {
			return err
		}
		keys[0] += rec.Key
		args[0] = string(b)
	}
	now := time.Now()
	var unchanged map[string]bool
	if rec != nil {
		unchanged = rec.unchanged
	}
	for _, acc := range accs {
		keys = append(keys, utils.AccountPrefix+acc.ID, redisAccountVersionPrefix+acc.ID)
		if unchanged[acc.ID] { // version checked, not rewritten
			args = append(args, strconv.FormatInt(acc.Version, 10), utils.EmptyString)
			continue
		}
		next := *acc
		next.Version = acc.Version + 1
		next.UpdateTime = now
		b, err := rs.ms.Marshal(&next)
		if err != nil {
			return err
		}
		args = append(args, strconv.FormatInt(acc.Version, 10), string(b))
	}
	var condKeys int
	if rec != nil && rec.condition != nil {
		keys, args, condKeys = appendMoneyCondition(keys, args, rec.condition)
	}
	var resKeys, resArgs int
	if rec != nil {
		for _, r := range rec.resources {
			keys = append(keys, utils.ResourcesPrefix+r.TenantID())
			before := len(args)
			var err error
			if args, err = rs.redisResourceArgs(args, r); err != nil {
				return err
			}
			resKeys, resArgs = resKeys+1, resArgs+len(args)-before
		}
	}
	args = append(args, strconv.Itoa(resKeys), strconv.Itoa(resArgs), strconv.Itoa(condKeys), fence.Value,
		strconv.FormatInt(rs.moneyRecordTTL.Milliseconds(), 10))
	res, err := redisMoneyWrite.Exec(context.Background(), rs.client, keys, args).ToString()
	if err != nil {
		return err
	}
	switch res {
	case utils.ErrMoneyCondition.Error():
		return utils.ErrMoneyCondition
	case "OK":
	case utils.ErrExists.Error():
		return utils.ErrExists
	case utils.ErrAccountChanged.Error():
		return utils.ErrAccountChanged
	case utils.ErrMoneyFenced.Error():
		return utils.ErrMoneyFenced
	case "ALLOWANCE_KEY_TYPE":
		return fmt.Errorf("an allowance's key holds another type than a hash")
	default:
		return fmt.Errorf("unexpected money write reply %q", res)
	}
	for _, acc := range accs {
		if !unchanged[acc.ID] {
			acc.Version++
			acc.UpdateTime = now
		}
	}
	return nil
}

// appendMoneyCondition appends c's distinct keys to keys and its steps, checks first, to args (see redisMoneyWrite),
// and returns how many keys it appended.
func appendMoneyCondition(keys, args []string, c *MoneyCondition) ([]string, []string, int) {
	index := make(map[string]int, len(c.Checks)+len(c.Writes))
	at := func(key string) string {
		i, ok := index[key]
		if !ok {
			i = len(index) + 1
			index[key] = i
			keys = append(keys, key)
		}
		return strconv.Itoa(i)
	}
	for _, k := range c.Checks {
		args = append(args, k.Kind, at(k.Key), k.Field, k.Value)
	}
	for _, w := range c.Writes {
		args = append(args, w.Kind, at(w.Key), w.Field, w.Value)
	}
	return keys, args, len(index)
}

// GetMoneyRecordDrv implements MoneyWriter: the record of a request whose time is not known.
func (rs *RedisStorage) GetMoneyRecordDrv(key string) (*MoneyRecord, error) {
	return rs.GetMoneyRecordAtDrv(key, time.Time{})
}

// GetMoneyRecordAtDrv returns the record of a request at at. With deferred money writes memory is asked first, and
// Redis only when the record may have been stored before memory's window (deferredMoney.mayPredate): a repeat of a
// recent request costs no read, an older one is still answered from its stored record.
func (rs *RedisStorage) GetMoneyRecordAtDrv(key string, at time.Time) (*MoneyRecord, error) {
	var values []byte
	if d := rs.deferred; d != nil {
		rec, data, found := d.record(key)
		if !found && !d.mayPredate(at, time.Now()) {
			return nil, utils.ErrNotFound
		}
		if rec != nil { // not stored yet: the caller gets its own copy, as from a store
			var err error
			if data, err = rs.ms.Marshal(rec); err != nil {
				return nil, err
			}
		}
		values = data
	}
	if values == nil {
		if err := rs.Cmd(&values, redis_GET, redisMoneyRecordPrefix+key); err != nil {
			return nil, err
		}
	}
	if len(values) == 0 {
		return nil, utils.ErrNotFound
	}
	rec := new(MoneyRecord)
	if err := rs.ms.Unmarshal(values, rec); err != nil {
		return nil, err
	}
	return rec, nil
}

// getAccountAndVersion reads an account and the version stored beside it with one MGET, which Redis runs atomically.
// An account written before versions existed has version 0.
func (rs *RedisStorage) getAccountAndVersion(id string) (account []byte, version int64, err error) {
	vals, err := rs.client.Do(context.Background(),
		rs.client.B().Mget().Key(utils.AccountPrefix+id, redisAccountVersionPrefix+id).Build()).ToArray()
	if err != nil {
		return nil, 0, err
	}
	if account, err = vals[0].AsBytes(); err != nil {
		if rueidis.IsRedisNil(err) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	v, err := vals[1].ToString()
	if rueidis.IsRedisNil(err) {
		return account, 0, nil
	} else if err != nil {
		return nil, 0, err
	}
	if version, err = strconv.ParseInt(v, 10, 64); err != nil {
		return nil, 0, err
	}
	return account, version, nil
}
