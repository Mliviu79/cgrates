// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/rueidis"
)

// A call's evidence is what prices its lines: its hash of lines, its stamp, its sheets, when each line was first
// applied and its per-call tier counts. Redis keeps it while the call may still be busy; once the call has been quiet
// for the archive window it moves to durable storage (the engine's own database), and a line that comes later brings
// it back before it is applied. Billing accepts late lines with no window; the archive window only says how long a
// call's evidence stays in memory.

// Evidence is a call's keys as they were in Redis, by name without the holder's prefix.
type Evidence struct {
	Keys map[string]EvidenceKey `json:"keys"`
}

// EvidenceKey is one Redis key of a call's evidence: a string, a hash or a set.
type EvidenceKey struct {
	String *string           `json:"string,omitempty"`
	Hash   map[string]string `json:"hash,omitempty"`
	Set    []string          `json:"set,omitempty"`
}

// CallArchive keeps finished calls' evidence durably.
type CallArchive interface {
	// Save stores the calls' evidence in one write, replacing what was stored for them before.
	Save(ctx context.Context, calls []CallEvidence, at time.Time) error
	// Load returns the call's stored evidence, nil when none is stored.
	Load(ctx context.Context, call string) (*Evidence, error)
	// Calls lists every stored call with when it was archived.
	Calls(ctx context.Context, each func(call string, at time.Time) error) error
}

// PostgresArchive keeps calls' evidence in the table billing_calls of the engine's own database.
type PostgresArchive struct {
	Pool *pgxpool.Pool
}

// Prepare makes the table, unless it exists; holders starting together make it once.
func (p *PostgresArchive) Prepare(ctx context.Context) error {
	return prepareTables(ctx, p.Pool, `CREATE TABLE IF NOT EXISTS billing_calls (
		call        text PRIMARY KEY,
		evidence    jsonb NOT NULL,
		archived_at timestamptz NOT NULL)`)
}

// Save implements CallArchive.
func (p *PostgresArchive) Save(ctx context.Context, calls []CallEvidence, at time.Time) error {
	ids := make([]string, len(calls))
	evs := make([][]byte, len(calls))
	for i, c := range calls {
		b, err := json.Marshal(c.Evidence)
		if err != nil {
			return err
		}
		ids[i], evs[i] = c.Call, b
	}
	_, err := p.Pool.Exec(ctx, `INSERT INTO billing_calls (call, evidence, archived_at)
		SELECT c, e, $3 FROM unnest($1::text[], $2::jsonb[]) AS t(c, e)
		ON CONFLICT (call) DO UPDATE SET evidence = excluded.evidence, archived_at = excluded.archived_at`,
		ids, evs, at)
	return err
}

// CallEvidence is one call's evidence, to archive.
type CallEvidence struct {
	Call     string
	Evidence Evidence
}

// Load implements CallArchive.
func (p *PostgresArchive) Load(ctx context.Context, call string) (*Evidence, error) {
	var b []byte
	err := p.Pool.QueryRow(ctx, `SELECT evidence FROM billing_calls WHERE call = $1`, call).Scan(&b)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ev Evidence
	return &ev, json.Unmarshal(b, &ev)
}

// Calls implements CallArchive.
func (p *PostgresArchive) Calls(ctx context.Context, each func(call string, at time.Time) error) error {
	rows, err := p.Pool.Query(ctx, `SELECT call, archived_at FROM billing_calls`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var call string
		var at time.Time
		if err := rows.Scan(&call, &at); err != nil {
			return err
		}
		if err := each(call, at); err != nil {
			return err
		}
	}
	return rows.Err()
}

// Archiver moves quiet calls' evidence from the holder's Redis to the archive and back. Every call the holder
// touches is listed in the sorted set Prefix+"touched" by when it was last touched; a call's per-call tier counts and
// what each of its lines accrued are listed in the set Prefix+"callkeys:"+call. Every archived call is listed in the
// sorted set Prefix+"archived", by when it was archived, so a call in neither set is new and its first message reads
// nothing from the archive.
//
// The archived set is written in the same MULTI that removes the call's keys. Redis's append-only file keeps a prefix
// of its writes, so a Redis that comes back without its last writes has either both (the call archived and listed)
// or neither (the call still in Redis): a call can never be gone from Redis and missing from the set.
type Archiver struct {
	Client rueidis.Client
	Prefix string
	Store  CallArchive
	// Window is how long a call stays in Redis after it was last touched.
	Window time.Duration
	// Batch bounds the calls one sweep moves.
	Batch  int64
	recent touchCache
}

func (a *Archiver) touchedKey() string { return a.Prefix + "touched" }

func (a *Archiver) archivedKey() string { return a.Prefix + "archived" }

// callKeysKey lists a call's tier keys: the accrued keys of its per-call accumulations and the accrual key of each
// of its lines.
func callKeysKey(prefix, call string) string { return prefix + "callkeys:" + call }

// evidenceNames are the keys of a call's evidence other than its tier counts, without the prefix.
func evidenceNames(call string) []string {
	return []string{"call:" + call, "stamp:" + call, "sheets:" + call, "applied:" + call, "callkeys:" + call}
}

// Touch lists the call as busy now.
func (a *Archiver) Touch(ctx context.Context, call string, now time.Time) error {
	if a.recent.fresh(call, now, a.Window) {
		return nil
	}
	if err := a.Client.Do(ctx, a.Client.B().Zadd().Key(a.touchedKey()).ScoreMember().
		ScoreMember(float64(now.Unix()), call).Build()).Error(); err != nil {
		return err
	}
	a.recent.put(call, now)
	return nil
}

// Archived reports whether the call's evidence is in the archive, not in Redis.
func (a *Archiver) Archived(ctx context.Context, call string) (bool, error) {
	err := a.Client.Do(ctx, a.Client.B().Zscore().Key(a.archivedKey()).Member(call).Build()).Error()
	if rueidis.IsRedisNil(err) {
		return false, nil
	}
	return err == nil, err
}

// Restore brings an archived call's evidence back into Redis, unless the call is there. It returns whether it did.
func (a *Archiver) Restore(ctx context.Context, call string, now time.Time) (bool, error) {
	if a.recent.fresh(call, now, a.Window) {
		return false, nil
	}
	// a call in Redis is touched now, in one step with finding it there: a sweep that chose it before leaves it
	// (archiveCall checks the touch it chose it by), so its keys stay while this message writes them
	held, err := touchHeld.Exec(ctx, a.Client, []string{a.touchedKey()},
		[]string{strconv.FormatInt(now.Unix(), 10), call}).AsInt64()
	if err != nil {
		return false, err
	}
	if held == 1 {
		a.recent.put(call, now)
		return false, nil
	}
	err = a.Client.Do(ctx, a.Client.B().Zscore().Key(a.archivedKey()).Member(call).Build()).Error()
	if rueidis.IsRedisNil(err) {
		return false, a.Touch(ctx, call, now) // a new call: nothing to read from the archive
	}
	if err != nil {
		return false, err
	}
	ev, err := a.Store.Load(ctx, call)
	if err != nil {
		return false, fmt.Errorf("load the archived call %s: %w", call, err)
	}
	if ev == nil {
		return false, fmt.Errorf("the call %s is listed as archived and the archive has none of it", call)
	}
	cmds := rueidis.Commands{a.Client.B().Multi().Build()}
	for name, k := range ev.Keys {
		key := a.Prefix + name
		cmds = append(cmds, a.Client.B().Del().Key(key).Build())
		switch {
		case k.String != nil:
			cmds = append(cmds, a.Client.B().Set().Key(key).Value(*k.String).Build())
		case len(k.Hash) > 0:
			fv := a.Client.B().Hset().Key(key).FieldValue()
			for f, v := range k.Hash {
				fv = fv.FieldValue(f, v)
			}
			cmds = append(cmds, fv.Build())
		case len(k.Set) > 0:
			cmds = append(cmds, a.Client.B().Sadd().Key(key).Member(k.Set...).Build())
		}
	}
	cmds = append(cmds, a.Client.B().Zadd().Key(a.touchedKey()).ScoreMember().
		ScoreMember(float64(now.Unix()), call).Build(), a.Client.B().Zrem().Key(a.archivedKey()).Member(call).Build(),
		a.Client.B().Exec().Build())
	for _, r := range a.Client.DoMulti(ctx, cmds...) {
		if err := r.Error(); err != nil {
			return false, fmt.Errorf("restore the call %s: %w", call, err)
		}
	}
	return true, nil
}

// Sweep archives the calls untouched for the window, at most Batch of them, and returns how many it moved and when
// the next sweep has calls to move (nextSweep). A call with lines waiting for its answer stays, and the sweep looks
// past it. Each call is saved before its keys go, so a crash between the two leaves it in both places, which the
// next sweep sets right. It takes no lock: a message applied to a chosen call meanwhile touches it, and the call stays.
func (a *Archiver) Sweep(ctx context.Context, now time.Time) (int, time.Time, error) {
	cutoff := strconv.FormatInt(now.Add(-a.Window).Unix(), 10)
	moved, skipped := 0, int64(0)
	for int64(moved) < a.Batch {
		chosen, err := a.Client.Do(ctx, a.Client.B().Zrangebyscore().Key(a.touchedKey()).Min("-inf").Max(cutoff).
			Withscores().Limit(skipped, a.Batch-int64(moved)).Build()).AsZScores()
		if err != nil {
			return moved, now.Add(retryAfter), err
		}
		if len(chosen) == 0 {
			break
		}
		calls := make([]touched, len(chosen))
		for i, z := range chosen {
			calls[i] = touched{call: z.Member, at: int64(z.Score)}
		}
		n, err := a.move(ctx, calls, now)
		moved += n
		if err != nil {
			return moved, now.Add(retryAfter), err
		}
		skipped += int64(len(calls) - n) // left in Redis: waiting, or touched since
	}
	if int64(moved) >= a.Batch {
		return moved, now, nil
	}
	next, err := a.nextSweep(ctx, now)
	return moved, next, err
}

// nextSweep is when the earliest call touched after the window a sweep at now took (now less Window) reaches the
// window; a call touched later reaches it later still. Calls left for their waiting lines are touched again when
// their lines go.
func (a *Archiver) nextSweep(ctx context.Context, now time.Time) (time.Time, error) {
	first, err := a.Client.Do(ctx, a.Client.B().Zrangebyscore().Key(a.touchedKey()).
		Min("("+strconv.FormatInt(now.Add(-a.Window).Unix(), 10)).Max("+inf").Withscores().Limit(0, 1).
		Build()).AsZScores()
	if err != nil {
		return now.Add(retryAfter), err
	}
	if len(first) == 0 {
		return now.Add(a.Window), nil
	}
	return time.Unix(int64(first[0].Score), 0).Add(a.Window + time.Second), nil
}

// touched is a call chosen by when it was last touched.
type touched struct {
	call string
	at   int64
}

// move archives the calls, but those with lines waiting for their answer and those touched since they were chosen,
// and returns how many it moved. The batch takes four round trips whatever its size: one pipelined read of the calls'
// waiting marks and tier keys, one pipelined read of their evidence, one archive write, one pipelined drop.
func (a *Archiver) move(ctx context.Context, calls []touched, now time.Time) (int, error) {
	if len(calls) == 0 {
		return 0, nil
	}
	cmds := make(rueidis.Commands, 0, 2*len(calls))
	for _, t := range calls {
		cmds = append(cmds, a.Client.B().Zscore().Key(a.Prefix+"waiting").Member(t.call).Build(),
			a.Client.B().Smembers().Key(callKeysKey(a.Prefix, t.call)).Build())
	}
	marks := a.Client.DoMulti(ctx, cmds...)
	var take []touched
	var names [][]string
	for i, t := range calls {
		if err := marks[2*i].Error(); err == nil {
			continue // its lines wait for the answer
		} else if !rueidis.IsRedisNil(err) {
			return 0, err
		}
		tiers, err := marks[2*i+1].AsStrSlice()
		if err != nil {
			return 0, fmt.Errorf("read the tier keys of call %s: %w", t.call, err)
		}
		n := evidenceNames(t.call)
		for _, k := range tiers {
			n = append(n, strings.TrimPrefix(k, a.Prefix))
		}
		take, names = append(take, t), append(names, n)
	}
	if len(take) == 0 {
		return 0, nil
	}
	reads := make([]rueidis.LuaExec, len(take))
	keys := make([][]string, len(take))
	for i := range take {
		keys[i] = make([]string, len(names[i]))
		for j, n := range names[i] {
			keys[i][j] = a.Prefix + n
		}
		reads[i] = rueidis.LuaExec{Keys: keys[i]}
	}
	got := readEvidence.ExecMulti(ctx, a.Client, reads...)
	evs := make([]CallEvidence, len(take))
	for i, t := range take {
		ev, err := evidenceOf(got[i], names[i])
		if err != nil {
			return 0, fmt.Errorf("read the call %s: %w", t.call, err)
		}
		evs[i] = CallEvidence{Call: t.call, Evidence: ev}
	}
	if err := a.Store.Save(ctx, evs, now); err != nil {
		return 0, fmt.Errorf("archive %d calls: %w", len(evs), err)
	}
	drops := make([]rueidis.LuaExec, len(take))
	at := strconv.FormatInt(now.Unix(), 10)
	for i, t := range take {
		drops[i] = rueidis.LuaExec{Keys: append([]string{a.touchedKey(), a.archivedKey(), a.Prefix + "waiting"},
			keys[i]...), Args: []string{t.call, strconv.FormatInt(t.at, 10), at}}
	}
	moved := 0
	for i, r := range archiveCall.ExecMulti(ctx, a.Client, drops...) {
		left, err := r.AsInt64()
		if err != nil {
			return moved, fmt.Errorf("drop the archived call %s: %w", take[i].call, err)
		}
		if left == 1 {
			a.recent.drop(take[i].call)
			moved++
		}
	}
	return moved, nil
}

// readEvidence reads every key (KEYS) of a call: for each, its type and its value (a string, a hash's field-value
// list or a set's members), the type alone when it is none or another.
var readEvidence = rueidis.NewLuaScript(`
local out = {}
for i, k in ipairs(KEYS) do
  local t = redis.call('TYPE', k)['ok']
  if t == 'string' then out[i] = {t, redis.call('GET', k)}
  elseif t == 'hash' then out[i] = {t, redis.call('HGETALL', k)}
  elseif t == 'set' then out[i] = {t, redis.call('SMEMBERS', k)}
  else out[i] = {t} end
end
return out`)

// evidenceOf decodes readEvidence's answer for the keys named names.
func evidenceOf(r rueidis.RedisResult, names []string) (Evidence, error) {
	ev := Evidence{Keys: map[string]EvidenceKey{}}
	got, err := r.ToArray()
	if err != nil {
		return ev, err
	}
	if len(got) != len(names) {
		return ev, fmt.Errorf("%d keys read, %d asked", len(got), len(names))
	}
	for i, k := range got {
		pair, err := k.ToArray()
		if err != nil || len(pair) == 0 {
			return ev, fmt.Errorf("key %s: %v", names[i], err)
		}
		typ, err := pair[0].ToString()
		if err != nil {
			return ev, err
		}
		switch typ {
		case "none":
		case "string":
			v, err := pair[1].ToString()
			if err != nil {
				return ev, err
			}
			ev.Keys[names[i]] = EvidenceKey{String: &v}
		case "hash":
			m, err := pair[1].AsStrMap()
			if err != nil {
				return ev, err
			}
			ev.Keys[names[i]] = EvidenceKey{Hash: m}
		case "set":
			v, err := pair[1].AsStrSlice()
			if err != nil {
				return ev, err
			}
			ev.Keys[names[i]] = EvidenceKey{Set: v}
		default:
			return ev, fmt.Errorf("key %s is a %s", names[i], typ)
		}
	}
	return ev, nil
}

// touchHeld touches a call listed as touched (KEYS[1]) at ARGV[1], and answers whether it was listed.
var touchHeld = rueidis.NewLuaScript(`
if redis.call('ZSCORE', KEYS[1], ARGV[2]) then
  redis.call('ZADD', KEYS[1], ARGV[1], ARGV[2])
  return 1
end
return 0`)

// archiveCall drops an archived call's keys (KEYS[4..]) from Redis and lists it as archived (KEYS[2]) at ARGV[3], in
// one step, only while it is still touched (KEYS[1]) when it was chosen (ARGV[2]) and has no lines waiting for its
// answer (KEYS[3]): a message applied since touched it, and its keys stay. Answers 1 when it dropped them. Redis's
// append-only file keeps a script whole, so the call is either both gone and listed or neither.
var archiveCall = rueidis.NewLuaScript(`
local at = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not at or tonumber(at) ~= tonumber(ARGV[2]) or redis.call('ZSCORE', KEYS[3], ARGV[1]) then
  return 0
end
for i = 4, #KEYS do redis.call('DEL', KEYS[i]) end
redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
return 1`)

// Index lists, once each: the calls already in Redis (those kept before the archive came), each as touched now,
// with their per-call tier counts; and the calls archived before the archived set came, from the archive. Until both
// are listed no call is taken for new.
func (a *Archiver) Index(ctx context.Context, now time.Time) error {
	if err := a.indexArchived(ctx); err != nil {
		return fmt.Errorf("list the archived calls: %w", err)
	}
	done := a.Prefix + "archive_indexed"
	if n, err := a.Client.Do(ctx, a.Client.B().Exists().Key(done).Build()).AsInt64(); err != nil || n == 1 {
		return err
	}
	for _, kind := range []string{"call:", "stamp:", "sheets:", "applied:"} {
		if err := a.scan(ctx, a.Prefix+kind+"*", func(key string) error {
			return a.Client.Do(ctx, a.Client.B().Zadd().Key(a.touchedKey()).Nx().ScoreMember().
				ScoreMember(float64(now.Unix()), strings.TrimPrefix(key, a.Prefix+kind)).Build()).Error()
		}); err != nil {
			return err
		}
	}
	if err := a.scan(ctx, a.Prefix+"accrued:*/call/*", func(key string) error {
		call, ok := callOfAccrued(key)
		if !ok {
			return nil
		}
		return a.Client.Do(ctx, a.Client.B().Sadd().Key(callKeysKey(a.Prefix, call)).Member(key).Build()).Error()
	}); err != nil {
		return err
	}
	return a.Client.Do(ctx, a.Client.B().Set().Key(done).Value("1").Build()).Error()
}

// indexArchived lists the calls the archive holds in the archived set, once: the set came after calls were archived.
func (a *Archiver) indexArchived(ctx context.Context) error {
	done := a.Prefix + "archived_indexed"
	if n, err := a.Client.Do(ctx, a.Client.B().Exists().Key(done).Build()).AsInt64(); err != nil || n == 1 {
		return err
	}
	const batch = 1000
	var pending []string
	var scores []float64
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		add := a.Client.B().Zadd().Key(a.archivedKey()).Nx().ScoreMember()
		for i, call := range pending {
			add = add.ScoreMember(scores[i], call)
		}
		pending, scores = pending[:0], scores[:0]
		return a.Client.Do(ctx, add.Build()).Error()
	}
	if err := a.Store.Calls(ctx, func(call string, at time.Time) error {
		// a call both archived and in Redis (a sweep stopped before it removed the keys) is found in Redis first
		pending, scores = append(pending, call), append(scores, float64(at.Unix()))
		if len(pending) == batch {
			return flush()
		}
		return nil
	}); err != nil {
		return err
	}
	if err := flush(); err != nil {
		return err
	}
	return a.Client.Do(ctx, a.Client.B().Set().Key(done).Value("1").Build()).Error()
}

func (a *Archiver) scan(ctx context.Context, match string, each func(string) error) error {
	var cursor uint64
	for {
		e, err := a.Client.Do(ctx, a.Client.B().Scan().Cursor(cursor).Match(match).Count(1000).Build()).AsScanEntry()
		if err != nil {
			return err
		}
		for _, key := range e.Elements {
			if err := each(key); err != nil {
				return err
			}
		}
		if cursor = e.Cursor; cursor == 0 {
			return nil
		}
	}
}

// callOfAccrued returns the call of a per-call accumulation's accrued key (…/call/<call>).
func callOfAccrued(key string) (string, bool) {
	i := strings.LastIndex(key, "/call/")
	if i < 0 {
		return "", false
	}
	return key[i+len("/call/"):], true
}

// callOf returns the call a message belongs to, empty for a message of no call.
func callOf(msg any) string {
	switch m := msg.(type) {
	case *contract.Usage:
		return stampKey(m)
	case *contract.CallAnswered:
		return m.CallID
	case *contract.CallEnded:
		return m.CallID
	case *contract.Decision:
		return m.CallID
	}
	return ""
}
