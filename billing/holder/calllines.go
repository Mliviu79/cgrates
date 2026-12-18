// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	// FirstWaiting is when the earliest call still listed began waiting; false with none.
	FirstWaiting(ctx context.Context) (time.Time, bool, error)
}

// RedisCallLines keeps each call's lines in the hash Prefix+"call:"+callID: field "duration", one field
// "model:"+role+"/"+model per model, one field "pending:"+line id per line waiting for the call's answer and field
// "ended_unanswered" once the call ended without one. The sorted set Prefix+"waiting" lists the calls with waiting
// lines by when their first line came.
type RedisCallLines struct {
	// Under a single lease, a model already stored before duration needs
	// neither another HSETNX nor another duration read. Duration invalidates
	// every model of that call, even if its write result is ambiguous.
	joins   sync.Mutex
	open    map[string]map[string]bool
	entries int
	epoch   uint64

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
		r.Client.B().Hget().Key(key).Field(field).Build())
	for _, x := range res {
		if err := x.Error(); err != nil {
			return contract.Usage{}, err
		}
	}
	s, err := res[1].ToString()
	if err != nil {
		return contract.Usage{}, err
	}
	var out contract.Usage
	return out, json.Unmarshal([]byte(s), &out)
}

// Forget runs on ownership changes and rollback, just like RedisCards.Forget.
func (r *RedisCallLines) Forget() {
	r.joins.Lock()
	defer r.joins.Unlock()
	r.open = nil
	r.entries = 0
	r.epoch++
}

func (r *RedisCallLines) invalidateDuration(id string) {
	r.joins.Lock()
	defer r.joins.Unlock()
	r.entries -= len(r.open[id])
	delete(r.open, id)
	r.epoch++
}

func (r *RedisCallLines) rememberModel(id, model string, epoch uint64) {
	r.joins.Lock()
	defer r.joins.Unlock()
	// A duration write or reset raced the read. A miss is always safe.
	if epoch != r.epoch || r.open[id][model] {
		return
	}
	if r.open == nil || r.entries >= keptSize {
		r.open = make(map[string]map[string]bool)
		r.entries = 0
	}
	if r.open[id] == nil {
		r.open[id] = make(map[string]bool)
	}
	r.open[id][model] = true
	r.entries++
}

// Duration implements CallLines.
func (r *RedisCallLines) Duration(ctx context.Context, line contract.Usage) (contract.Usage, error) {
	defer r.invalidateDuration(line.CallID)
	return r.putOnce(ctx, line.CallID, durationField, line)
}

// Model implements CallLines: the model is stored once and the call's duration line read in the same round trip.
func (r *RedisCallLines) Model(ctx context.Context, line contract.Usage) (*contract.Usage, error) {
	field := modelField(line)
	r.joins.Lock()
	present, epoch := r.open[line.CallID][field], r.epoch
	r.joins.Unlock()
	if present {
		return nil, nil
	}
	b, err := json.Marshal(line)
	if err != nil {
		return nil, err
	}
	key := r.key(line.CallID)
	res := r.Client.DoMulti(ctx,
		r.Client.B().Hsetnx().Key(key).Field(field).Value(string(b)).Build(),
		r.Client.B().Hget().Key(key).Field(durationField).Build())
	if err := res[0].Error(); err != nil {
		return nil, err
	}
	s, err := res[1].ToString()
	if rueidis.IsRedisNil(err) {
		r.rememberModel(line.CallID, field, epoch)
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
	return r.Client.Do(ctx, r.Client.B().Hset().Key(r.key(callID)).FieldValue().
		FieldValue(endedUnansweredField, "1").Build()).Error()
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

// FirstWaiting implements CallLines.
func (r *RedisCallLines) FirstWaiting(ctx context.Context) (time.Time, bool, error) {
	first, err := r.Client.Do(ctx, r.Client.B().Zrange().Key(r.waitingKey()).Min("0").Max("0").Withscores().
		Build()).AsZScores()
	if err != nil || len(first) == 0 {
		return time.Time{}, false, err
	}
	return time.Unix(int64(first[0].Score), 0), true, nil
}

// Noticed implements CallLines.
func (r *RedisCallLines) Noticed(ctx context.Context, callID string) error {
	return r.Client.Do(ctx, r.Client.B().Zrem().Key(r.waitingKey()).Member(callID).Build()).Error()
}

// HLEN plus one hit per distinct hinted model proves the set is complete.
// After eviction, a mixed hash or restart, discover names inside Valkey.
// Only the winning duration and model lines leave the server.
var durationModels = rueidis.NewLuaScript(`
local k = KEYS[1]
local first = redis.call('HSETNX', k, 'duration', ARGV[1])
local result = {false}
if first==0 then result[1]=redis.call('HGET',k,'duration') end
if redis.call('HLEN',k)==#ARGV then
  for i=2,#ARGV do
    local v=redis.call('HGET',k,ARGV[i])
    if not v then break end
    result[i]=v
  end
  if #result==#ARGV then return result end
end
result={result[1]}
for _,field in ipairs(redis.call('HKEYS',k)) do
  if string.sub(field,1,6)=='model:' then
    result[#result+1]=redis.call('HGET',k,field)
  end
end
return result`)

func (r *RedisCallLines) durationAndModels(ctx context.Context, line contract.Usage) (contract.Usage, []contract.Usage, error) {
	defer r.invalidateDuration(line.CallID)
	b, err := json.Marshal(line)
	if err != nil {
		return line, nil, err
	}
	r.joins.Lock()
	args := make([]string, 1, 1+len(r.open[line.CallID]))
	args[0] = string(b)
	for field := range r.open[line.CallID] {
		args = append(args, field)
	}
	r.joins.Unlock()
	reply, err := durationModels.Exec(ctx, r.Client, []string{r.key(line.CallID)}, args).ToArray()
	if err != nil {
		return line, nil, err
	}
	if !reply[0].IsNil() {
		raw, e := reply[0].ToString()
		if e != nil {
			return line, nil, e
		}
		var stored contract.Usage
		if e = json.Unmarshal([]byte(raw), &stored); e != nil {
			return line, nil, e
		}
		line = stored
	}
	models := make([]contract.Usage, len(reply)-1)
	for i := range models {
		raw, e := reply[i+1].ToString()
		if e != nil {
			return line, nil, e
		}
		if e = json.Unmarshal([]byte(raw), &models[i]); e != nil {
			return line, nil, e
		}
	}
	slices.SortFunc(models, func(a, b contract.Usage) int { return cmp.Compare(modelField(a), modelField(b)) })
	return line, models, nil
}
