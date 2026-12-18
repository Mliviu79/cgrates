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

// redisMoneyWrite stores the accounts and the record in one script, which Redis runs atomically.
// KEYS: record, fence, then account and version key per account. ARGV: record (empty for none), then the version
// read and the new account per account, then the fence value (empty for none), then the record's lifetime in
// milliseconds (0 for good). With a fence value nothing is written unless the fence key holds it.
// Durable only with appendfsync always.
var redisMoneyWrite = rueidis.NewLuaScript(`
local fence = ARGV[#ARGV - 1]
if fence ~= '' and redis.call('GET', KEYS[2]) ~= fence then return 'MONEY_FENCED' end
if ARGV[1] ~= '' and redis.call('EXISTS', KEYS[1]) == 1 then return 'EXISTS' end
local n = (#KEYS - 2) / 2
for i = 1, n do
  local v = redis.call('GET', KEYS[2 * i + 2]) or '0'
  if v ~= ARGV[2 * i] then return 'ACCOUNT_CHANGED' end
end
for i = 1, n do
  redis.call('SET', KEYS[2 * i + 1], ARGV[2 * i + 1])
  redis.call('SET', KEYS[2 * i + 2], tostring(tonumber(ARGV[2 * i]) + 1))
end
if ARGV[1] ~= '' then
  local ttl = tonumber(ARGV[#ARGV])
  if ttl > 0 then redis.call('SET', KEYS[1], ARGV[1], 'PX', ttl) else redis.call('SET', KEYS[1], ARGV[1]) end
end
return 'OK'
`)

// SetAccountsWithRecordDrv implements MoneyWriter with one Lua script.
func (rs *RedisStorage) SetAccountsWithRecordDrv(accs []*Account, rec *MoneyRecord) error {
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
	for _, acc := range accs {
		next := *acc
		next.Version = acc.Version + 1
		next.UpdateTime = now
		b, err := rs.ms.Marshal(&next)
		if err != nil {
			return err
		}
		keys = append(keys, utils.AccountPrefix+acc.ID, redisAccountVersionPrefix+acc.ID)
		args = append(args, strconv.FormatInt(acc.Version, 10), string(b))
	}
	args = append(args, fence.Value, strconv.FormatInt(rs.moneyRecordTTL.Milliseconds(), 10))
	res, err := redisMoneyWrite.Exec(context.Background(), rs.client, keys, args).ToString()
	if err != nil {
		return err
	}
	switch res {
	case "OK":
	case utils.ErrExists.Error():
		return utils.ErrExists
	case utils.ErrAccountChanged.Error():
		return utils.ErrAccountChanged
	case utils.ErrMoneyFenced.Error():
		return utils.ErrMoneyFenced
	default:
		return fmt.Errorf("unexpected money write reply %q", res)
	}
	for _, acc := range accs {
		acc.Version++
		acc.UpdateTime = now
	}
	return nil
}

// GetMoneyRecordDrv implements MoneyWriter.
func (rs *RedisStorage) GetMoneyRecordDrv(key string) (*MoneyRecord, error) {
	var values []byte
	if err := rs.Cmd(&values, redis_GET, redisMoneyRecordPrefix+key); err != nil {
		return nil, err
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

// redisRecordOrAccount reads, in one script, a request's money record or, when there is none, the account and its
// version: a repeat gets its record without the account, a new request the account it debits.
// KEYS: record, account, version.
var redisRecordOrAccount = rueidis.NewLuaScript(`
local rec = redis.call('GET', KEYS[1])
if rec then return {1, rec} end
local acc = redis.call('MGET', KEYS[2], KEYS[3])
return {0, acc[1], acc[2]}`)

// GetMoneyRecordOrAccountDrv implements MoneyInputsReader.
func (rs *RedisStorage) GetMoneyRecordOrAccountDrv(recKey, accID string) (*MoneyRecord, *Account, error) {
	vals, err := redisRecordOrAccount.Exec(context.Background(), rs.client,
		[]string{redisMoneyRecordPrefix + recKey, utils.AccountPrefix + accID, redisAccountVersionPrefix + accID},
		nil).ToArray()
	if err != nil {
		return nil, nil, err
	}
	if len(vals) < 2 {
		return nil, nil, fmt.Errorf("money record or account %s: %d values", accID, len(vals))
	}
	found, err := vals[0].AsInt64()
	if err != nil {
		return nil, nil, err
	}
	if found == 1 {
		b, err := vals[1].AsBytes()
		if err != nil {
			return nil, nil, err
		}
		rec := new(MoneyRecord)
		if err := rs.ms.Unmarshal(b, rec); err != nil {
			return nil, nil, err
		}
		return rec, nil, nil
	}
	b, err := vals[1].AsBytes()
	if rueidis.IsRedisNil(err) {
		return nil, nil, utils.ErrNotFound
	}
	if err != nil {
		return nil, nil, err
	}
	acc := &Account{ID: accID}
	if err := rs.ms.Unmarshal(b, acc); err != nil {
		return nil, nil, err
	}
	if len(vals) > 2 {
		v, err := vals[2].ToString()
		switch {
		case rueidis.IsRedisNil(err):
		case err != nil:
			return nil, nil, err
		default:
			if acc.Version, err = strconv.ParseInt(v, 10, 64); err != nil {
				return nil, nil, err
			}
		}
	}
	return nil, acc, nil
}
