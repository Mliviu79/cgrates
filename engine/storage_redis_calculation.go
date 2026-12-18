// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"strconv"

	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// redisCalculationPrefix keys the registered calculations (Calculation), one key a version.
const redisCalculationPrefix = "calc_"

// calculationStore keeps registered calculations, so an engine started again knows the versions registered before.
type calculationStore interface {
	// addCalculation stores c unless its version is stored already, and returns the version as stored.
	addCalculation(c *Calculation) (*Calculation, error)
	// calculation is the stored version, or utils.ErrNotFound.
	calculation(tnt, id string, version uint32) (*Calculation, error)
}

func calculationKeyOf(tnt, id string, version uint32) string {
	return redisCalculationPrefix + utils.ConcatenatedKey(tnt, id, strconv.FormatUint(uint64(version), 10))
}

func (rs *RedisStorage) addCalculation(c *Calculation) (*Calculation, error) {
	b, err := rs.ms.Marshal(c)
	if err != nil {
		return nil, err
	}
	key := calculationKeyOf(c.Tenant, c.ID, c.Version)
	// set only if absent: a version is written once, by whoever registers it first
	err = rs.client.Do(context.Background(), rs.client.B().Set().Key(key).Value(string(b)).Nx().Build()).Error()
	if err == nil {
		return c, nil
	}
	if !rueidis.IsRedisNil(err) {
		return nil, err
	}
	return rs.calculation(c.Tenant, c.ID, c.Version)
}

func (rs *RedisStorage) calculation(tnt, id string, version uint32) (*Calculation, error) {
	var b []byte
	if err := rs.Cmd(&b, redis_GET, calculationKeyOf(tnt, id, version)); err != nil {
		return nil, err
	}
	if len(b) == 0 {
		return nil, utils.ErrNotFound
	}
	c := new(Calculation)
	if err := rs.ms.Unmarshal(b, c); err != nil {
		return nil, err
	}
	return c, nil
}
