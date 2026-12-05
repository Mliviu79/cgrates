// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// RedisCredit keeps running calls in the hash Prefix+"calls" and account settings under
// Prefix+"settings:"+tenant+":"+account, in the engine's Redis beside the position.
type RedisCredit struct {
	Client rueidis.Client
	Prefix string
}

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

// PutCall implements CreditStore.
func (r *RedisCredit) PutCall(ctx context.Context, c Call) error {
	s, err := marshalCall(c)
	if err != nil {
		return err
	}
	return r.Client.Do(ctx, r.Client.B().Hset().Key(r.Prefix+"calls").FieldValue().FieldValue(c.CallID, s).
		Build()).Error()
}

// DeleteCall implements CreditStore.
func (r *RedisCredit) DeleteCall(ctx context.Context, callID string) error {
	return r.Client.Do(ctx, r.Client.B().Hdel().Key(r.Prefix+"calls").Field(callID).Build()).Error()
}

func (r *RedisCredit) settingsKey(a contract.AccountRef) string {
	return r.Prefix + "settings:" + a.Tenant + ":" + a.Account
}

// Settings implements CreditStore.
func (r *RedisCredit) Settings(ctx context.Context, a contract.AccountRef) (*Settings, error) {
	s, err := r.Client.Do(ctx, r.Client.B().Get().Key(r.settingsKey(a)).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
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
	return r.Client.Do(ctx, r.Client.B().Set().Key(r.settingsKey(a)).Value(string(b)).Build()).Error()
}
