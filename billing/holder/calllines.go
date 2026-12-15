// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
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
	// Pend keeps a line of a call not yet answered until the call's answer or end prices it, and lists the call as
	// waiting since at unless it is.
	Pend(ctx context.Context, line contract.Usage, at time.Time) error
	// Pending returns the call's waiting lines, earliest occurred_at first.
	Pending(ctx context.Context, callID string) ([]contract.Usage, error)
	// Release drops the call's waiting lines once they are applied, and its place in the waiting list.
	Release(ctx context.Context, callID string, lines []contract.Usage) error
	// EndUnanswered records that the call ended without an answer; EndedUnanswered reads it.
	EndUnanswered(ctx context.Context, callID string) error
	EndedUnanswered(ctx context.Context, callID string) (bool, error)
	// Waiting lists the calls whose lines have waited since before, for a notice; Noticed takes a call off the list
	// (its lines keep waiting for its answer or end).
	Waiting(ctx context.Context, before time.Time) ([]string, error)
	Noticed(ctx context.Context, callID string) error
}

// callLinesTTL keeps a call's lines long enough for its last line to arrive, replays included.
const callLinesTTL = 90 * 24 * time.Hour

// RedisCallLines keeps each call's lines in the hash Prefix+"call:"+callID: field "duration", one field
// "model:"+role+"/"+model per model, one field "pending:"+line id per line waiting for the call's answer and field
// "ended_unanswered" once the call ended without one. The sorted set Prefix+"waiting" lists the calls with waiting
// lines by when their first line came.
type RedisCallLines struct {
	Client rueidis.Client
	Prefix string
}

const (
	durationField        = "duration"
	modelPrefix          = "model:"
	pendingPrefix        = "pending:"
	endedUnansweredField = "ended_unanswered"
)

func modelField(u contract.Usage) string { return modelPrefix + u.Role + "/" + u.Model }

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
		if !strings.HasPrefix(field, modelPrefix) {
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

func (r *RedisCallLines) waitingKey() string { return r.Prefix + "waiting" }

// Pend implements CallLines.
func (r *RedisCallLines) Pend(ctx context.Context, line contract.Usage, at time.Time) error {
	if _, err := r.putOnce(ctx, line.CallID, pendingPrefix+line.LineID, line); err != nil {
		return err
	}
	return r.Client.Do(ctx, r.Client.B().Zadd().Key(r.waitingKey()).Nx().ScoreMember().
		ScoreMember(float64(at.Unix()), line.CallID).Build()).Error()
}

// Pending implements CallLines.
func (r *RedisCallLines) Pending(ctx context.Context, callID string) ([]contract.Usage, error) {
	all, err := r.Client.Do(ctx, r.Client.B().Hgetall().Key(r.key(callID)).Build()).AsStrMap()
	if err != nil {
		return nil, err
	}
	var out []contract.Usage
	for field, s := range all {
		if !strings.HasPrefix(field, pendingPrefix) {
			continue
		}
		var u contract.Usage
		if err := json.Unmarshal([]byte(s), &u); err != nil {
			return nil, err
		}
		out = append(out, u)
	}
	sortPending(out)
	return out, nil
}

// sortPending orders waiting lines as they are applied: earliest occurred_at first, then by line id.
func sortPending(lines []contract.Usage) {
	slices.SortFunc(lines, func(a, b contract.Usage) int {
		if c := a.OccurredAt.Compare(b.OccurredAt); c != 0 {
			return c
		}
		return cmp.Compare(a.LineID, b.LineID)
	})
}

// Release implements CallLines.
func (r *RedisCallLines) Release(ctx context.Context, callID string, lines []contract.Usage) error {
	cmds := rueidis.Commands{r.Client.B().Zrem().Key(r.waitingKey()).Member(callID).Build()}
	if len(lines) > 0 {
		fields := make([]string, 0, len(lines))
		for _, l := range lines {
			fields = append(fields, pendingPrefix+l.LineID)
		}
		cmds = append(cmds, r.Client.B().Hdel().Key(r.key(callID)).Field(fields...).Build())
	}
	for _, res := range r.Client.DoMulti(ctx, cmds...) {
		if err := res.Error(); err != nil {
			return err
		}
	}
	return nil
}

// EndUnanswered implements CallLines.
func (r *RedisCallLines) EndUnanswered(ctx context.Context, callID string) error {
	key := r.key(callID)
	for _, res := range r.Client.DoMulti(ctx,
		r.Client.B().Hset().Key(key).FieldValue().FieldValue(endedUnansweredField, "1").Build(),
		r.Client.B().Expire().Key(key).Seconds(int64(callLinesTTL/time.Second)).Build()) {
		if err := res.Error(); err != nil {
			return err
		}
	}
	return nil
}

// EndedUnanswered implements CallLines.
func (r *RedisCallLines) EndedUnanswered(ctx context.Context, callID string) (bool, error) {
	return r.Client.Do(ctx, r.Client.B().Hexists().Key(r.key(callID)).Field(endedUnansweredField).Build()).AsBool()
}

// Waiting implements CallLines.
func (r *RedisCallLines) Waiting(ctx context.Context, before time.Time) ([]string, error) {
	return r.Client.Do(ctx, r.Client.B().Zrangebyscore().Key(r.waitingKey()).Min("-inf").
		Max(strconv.FormatInt(before.Unix(), 10)).Build()).AsStrSlice()
}

// Noticed implements CallLines.
func (r *RedisCallLines) Noticed(ctx context.Context, callID string) error {
	return r.Client.Do(ctx, r.Client.B().Zrem().Key(r.waitingKey()).Member(callID).Build()).Error()
}
