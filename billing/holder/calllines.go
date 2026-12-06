// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// CallLines joins a call's lines, which arrive in any order: its duration line and the first usage line of each
// model it used. A model's per-minute charge needs both.
type CallLines interface {
	// Duration records the call's duration line once and returns the recorded one.
	Duration(ctx context.Context, line contract.Usage) (contract.Usage, error)
	// Model records the first usage line of a model of the call; it returns the call's duration line when known.
	Model(ctx context.Context, line contract.Usage) (*contract.Usage, error)
	// Models returns the first usage line of every model the call used so far.
	Models(ctx context.Context, callID string) ([]contract.Usage, error)
}

// callLinesTTL keeps a call's lines long enough for its last line to arrive, replays included.
const callLinesTTL = 90 * 24 * time.Hour

// RedisCallLines keeps each call's lines in the hash Prefix+"call:"+callID: field "duration" and one field
// "model:"+role+"/"+model per model.
type RedisCallLines struct {
	Client rueidis.Client
	Prefix string
}

const durationField = "duration"

func modelField(u contract.Usage) string { return "model:" + u.Role + "/" + u.Model }

func (r *RedisCallLines) key(callID string) string { return r.Prefix + "call:" + callID }

// putOnce stores the line under field unless the field holds one, and returns the stored line.
func (r *RedisCallLines) putOnce(ctx context.Context, callID, field string, line contract.Usage) (contract.Usage,
	error) {
	b, err := json.Marshal(line)
	if err != nil {
		return contract.Usage{}, err
	}
	key := r.key(callID)
	res := r.Client.DoMulti(ctx,
		r.Client.B().Hsetnx().Key(key).Field(field).Value(string(b)).Build(),
		r.Client.B().Expire().Key(key).Seconds(int64(callLinesTTL/time.Second)).Build(),
		r.Client.B().Hget().Key(key).Field(field).Build())
	for _, x := range res {
		if err := x.Error(); err != nil {
			return contract.Usage{}, err
		}
	}
	s, err := res[2].ToString()
	if err != nil {
		return contract.Usage{}, err
	}
	var out contract.Usage
	return out, json.Unmarshal([]byte(s), &out)
}

// Duration implements CallLines.
func (r *RedisCallLines) Duration(ctx context.Context, line contract.Usage) (contract.Usage, error) {
	return r.putOnce(ctx, line.CallID, durationField, line)
}

// Model implements CallLines.
func (r *RedisCallLines) Model(ctx context.Context, line contract.Usage) (*contract.Usage, error) {
	if _, err := r.putOnce(ctx, line.CallID, modelField(line), line); err != nil {
		return nil, err
	}
	s, err := r.Client.Do(ctx, r.Client.B().Hget().Key(r.key(line.CallID)).Field(durationField).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var d contract.Usage
	return &d, json.Unmarshal([]byte(s), &d)
}

// Models implements CallLines.
func (r *RedisCallLines) Models(ctx context.Context, callID string) ([]contract.Usage, error) {
	all, err := r.Client.Do(ctx, r.Client.B().Hgetall().Key(r.key(callID)).Build()).AsStrMap()
	if err != nil {
		return nil, err
	}
	var out []contract.Usage
	for field, s := range all {
		if field == durationField {
			continue
		}
		var u contract.Usage
		if err := json.Unmarshal([]byte(s), &u); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	slices.SortFunc(out, func(a, b contract.Usage) int { return cmp.Compare(modelField(a), modelField(b)) })
	return out, nil
}
