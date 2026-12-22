// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

const (
	// redisMoneyCheckpointKey holds the position the last money checkpoint covers (MoneyCheckpoint).
	redisMoneyCheckpointKey = "mnyckpt"
	// redisMoneyRecentKey indexes the money records checkpoints stored, by when (Unix ms): a start loads those of
	// the last window, so a repeat of one is known without asking Redis for every request.
	redisMoneyRecentKey = "mnyrecent"
	// redisMoneyHeldKey indexes each stored money record by the number of the checkpoint that stored it, until the
	// caller releases it (MoneyCheckpoint's release): its input up to where any of that checkpoint's writes came from
	// is kept on its side, so no replay of it asks for the record again. Records live as long as the caller's
	// unkept input, not a fixed time.
	redisMoneyHeldKey = "mnyheld"
	// redisMoneyNumberKey holds the number of the last money checkpoint, stored with it: the next one names it as
	// its previous, so a copy kept from their changes knows it missed none (MoneyCheckpoint).
	redisMoneyNumberKey = "mnyckptn"
)

// deferredMoney keeps a Redis DataDB's money writes in memory until a checkpoint stores them, all in one transaction
// together with the position of the caller's input it covers (data_db.opts.redisMoneyDeferred). It is the pattern of
// CGRateS's own store_interval (decide in memory, store the changed items in batches) made consistent across the
// accounts, money records and resources one debit changes, as a stream processor's checkpoint is (Flink, Kafka
// Streams: the state and the input offset are stored together). A debit then changes memory only under its locks,
// so locks are never held across a Redis round trip, and an item changed many times between two checkpoints is
// written once. What the last checkpoint did not cover is lost in a crash: the caller replays its input from the
// position the checkpoint stored, and the requests it replays are charged again exactly as they were the first time.
//
// Memory holds only what is not stored yet (pending), what a cut took for the next checkpoint (flushing), the version
// of each account this process read or wrote, and the keys of the money records stored within the last window, so a
// new request is known new without asking Redis. The keys only: a stored record is history, and the rare repeat of
// one reads its content from Redis. Those stored before the start come from the index each checkpoint keeps
// (redisMoneyRecentKey).
type deferredMoney struct {
	window time.Duration
	// incarnation names this memory: a new one each start, so a caller can tell the memory it wrote to is gone.
	incarnation string
	// exec runs the transaction of the checkpoint numbered number after last, with the type each key in typed must
	// have (checkpointTx); the Redis client's own outside tests.
	exec func(cmds rueidis.Commands, typed map[string]string, last, number uint64) error

	ckMu sync.Mutex // one checkpoint at a time
	// last is the number of the last checkpoint stored, by this process or before its start (under ckMu); 0: none.
	last uint64
	// number is the last checkpoint's number (under ckMu): each checkpoint takes the next, past every number a
	// stored record holds, and counts from the start's clock in ms, so a restart numbers after.
	number uint64
	// held is a cut the caller took and no checkpoint tried to store (under ckMu): the next one stores it alone.
	held bool

	mu       sync.Mutex
	pending  *moneyBatch
	flushing *moneyBatch // what the last cut took, until a checkpoint stored it; nil when none waits
	versions map[string]int64
	recent   map[string]time.Time // a stored record's key: until when memory knows it
	// aging is recent's keys by the checkpoint that stored them, oldest first, each forgotten once its until passed;
	// ahead is those of requests stamped ahead of this clock, which memory keeps longer (recentFrom), by deadline.
	aging []recentKeys
	ahead recentDeadlines
}

// recentKeys is the keys one checkpoint stored (or a share of those loaded at a start), known until until.
type recentKeys struct {
	until time.Time
	keys  []string
}

// recentChunk is how many keys memory takes in or forgets under one hold of its lock: a checkpoint of many records
// never holds up the debits for longer than this many map writes.
const recentChunk = 1024

// moneyBatch is what a checkpoint stores: each account as last written (nil data: removed), each money record, and
// each resource's changes since the last checkpoint.
type moneyBatch struct {
	accounts  map[string]*pendingAccount
	records   map[string]pendingRecord
	resources map[string]*pendingResource // by Redis key
}

// pendingAccount is an account as last written: a copy no one changes, encoded only when a checkpoint stores it, so
// an account written many times between two checkpoints is encoded once and never under its lock.
type pendingAccount struct {
	acc     *Account // nil: the account was removed
	version int64
}

// pendingRecord is a money record no one changes, sealed and encoded only when a checkpoint stores it. It is kept
// until the caller releases its checkpoint (MoneyCheckpoint), never for a fixed time.
type pendingRecord struct {
	rec *MoneyRecord
}

type recentKey struct {
	key   string
	until time.Time
}

// recentDeadlines is a min-heap of recent records by deadline (container/heap), for the requests stamped ahead of this
// clock: their deadlines are not in storing order (recentFrom).
type recentDeadlines []recentKey

func (h recentDeadlines) Len() int           { return len(h) }
func (h recentDeadlines) Less(i, j int) bool { return h[i].until.Before(h[j].until) }
func (h recentDeadlines) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *recentDeadlines) Push(x any)        { *h = append(*h, x.(recentKey)) }
func (h *recentDeadlines) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

// recentFrom is the time a record stored at stored for a request at at counts from: memory keeps it until that plus
// the window. A request is known new by memory alone while now < at + window/2 (mayPredate), so a record stays in
// memory at least that long: stored + window covers it when the request's time is not ahead of this clock by more
// than half the window (stored >= at - window/2); a request stamped further ahead counts from at - window/2.
func recentFrom(stored, at time.Time, window time.Duration) time.Time {
	if from := at.Add(-window / 2); from.After(stored) {
		return from
	}
	return stored
}

// pendingResource is what is still to be written of one resource's hash, as copies no one changes, encoded only when
// a checkpoint stores them: a resource changed many times between two checkpoints is encoded once, never under its
// lock. With whole, the hash is replaced by head and set (no head: removed); otherwise head, when changed, and set's
// usages are written and gone's deleted. Usages are by ID; expireAt is the expiry to set, if any.
type pendingResource struct {
	whole    bool
	head     *Resource                 // Tenant, ID and Posted; nil: unchanged
	set      map[string]*ResourceUsage // copies no one changes
	gone     map[string]bool           // nil: none
	expireAt time.Time
}

// changesHash is whether p writes any field of the hash.
func (p *pendingResource) changesHash() bool { return p.head != nil || len(p.set) != 0 }

func newMoneyBatch() *moneyBatch {
	return &moneyBatch{accounts: map[string]*pendingAccount{}, records: map[string]pendingRecord{},
		resources: map[string]*pendingResource{}}
}

func (b *moneyBatch) empty() bool {
	return len(b.accounts) == 0 && len(b.records) == 0 && len(b.resources) == 0
}

// then puts later's changes on top of p's.
func (p *pendingResource) then(later *pendingResource) {
	if later.whole {
		p.whole, p.head, p.set, p.gone = true, later.head, maps.Clone(later.set), nil
	} else {
		if later.head != nil {
			p.head = later.head
		}
		if p.set == nil && len(later.set) != 0 {
			p.set = make(map[string]*ResourceUsage, len(later.set))
		}
		for f, v := range later.set {
			p.set[f] = v
			delete(p.gone, f)
		}
		for f := range later.gone {
			delete(p.set, f)
			if !p.whole { // a whole write deletes what it does not set
				if p.gone == nil {
					p.gone = make(map[string]bool, len(later.gone))
				}
				p.gone[f] = true
			}
		}
	}
	if !later.expireAt.IsZero() {
		p.expireAt = later.expireAt
	}
}

// then puts later's changes on top of b's: later is newer.
func (b *moneyBatch) then(later *moneyBatch) {
	maps.Copy(b.accounts, later.accounts)
	maps.Copy(b.records, later.records)
	for key, r := range later.resources {
		if have, ok := b.resources[key]; ok {
			have.then(r)
		} else {
			b.resources[key] = r
		}
	}
}

// deferMoney keeps rs's money writes in memory until MoneyCheckpoint, a checkpointed record answering repeats from
// memory for window; it loads the keys of the records stored within the last window.
func (rs *RedisStorage) deferMoney(window time.Duration) error {
	if rs.moneyRecordTTL > 0 { // a record the caller may still ask for would expire under it
		return fmt.Errorf("%w: data_db.opts.%s with %s: deferred money records are kept until the caller releases "+
			"them", utils.ErrNotImplemented, utils.RedisMoneyRecordTTLCfg, utils.RedisMoneyDeferredCfg)
	}
	d := &deferredMoney{window: window, incarnation: utils.GenUUID(), pending: newMoneyBatch(), versions: map[string]int64{},
		recent: map[string]time.Time{}, exec: func(cmds rueidis.Commands, typed map[string]string, last, number uint64) error {
			return checkpointTx(rs.client, cmds, typed, last, number)
		}}
	now := time.Now()
	stored, err := rs.client.Do(context.Background(), rs.client.B().Zrangebyscore().Key(redisMoneyRecentKey).
		Min(strconv.FormatInt(now.Add(-window).UnixMilli(), 10)).Max("+inf").Withscores().Build()).AsZScores()
	if err != nil {
		return err
	}
	for len(stored) != 0 { // by score: the time each counts from (recentFrom), oldest first
		share := stored[:min(len(stored), recentChunk)]
		stored = stored[len(share):]
		keys := make([]string, len(share))
		for i, z := range share {
			keys[i] = z.Member
			d.recent[z.Member] = time.UnixMilli(int64(z.Score)).Add(window)
		}
		d.aging = append(d.aging, recentKeys{until: d.recent[keys[len(keys)-1]], keys: keys}) // the share's latest
	}
	held, err := rs.client.Do(context.Background(), rs.client.B().Zrevrange().Key(redisMoneyHeldKey).Start(0).Stop(0).
		Withscores().Build()).AsZScores()
	if err != nil {
		return err
	}
	last, err := rs.client.Do(context.Background(), rs.client.B().Get().Key(redisMoneyNumberKey).Build()).AsUint64()
	if err != nil && !rueidis.IsRedisNil(err) {
		return err
	}
	d.last = last
	d.number = max(uint64(now.UnixMilli()), last)
	if len(held) != 0 {
		d.number = max(d.number, uint64(held[0].Score))
	}
	rs.deferred = d
	return nil
}

// errCheckpointKeysChanged is a checkpoint refused because a key it writes changed while its transaction was sent.
var errCheckpointKeysChanged = errors.New("money checkpoint keys changed by another writer")

// checkpointTx runs cmds, a MULTI ... EXEC, whole or not at all. Redis runs every command of a transaction even when
// one fails, so a command that could fail on the data is checked first: the keys of typed are watched and each must be
// of its type or absent, and the transaction runs only if none changed since (WATCH). The other commands (SET, DEL,
// PEXPIREAT, ZREMRANGEBYSCORE) fail on no data. It returns the first error of any of them.
//
// The store must still be as this engine's last checkpoint left it: its number last (0: none), or number when this
// very checkpoint was stored before and its answer lost. Otherwise another engine stored a checkpoint since (or the
// store was emptied) and what this memory holds no longer follows from it: MONEY_FENCED, and nothing is stored. The
// number is watched as the other keys are, so two engines never both store over the same checkpoint.
func checkpointTx(client rueidis.Client, cmds rueidis.Commands, typed map[string]string, last, number uint64) error {
	return client.Dedicated(func(c rueidis.DedicatedClient) error {
		ctx := context.Background()
		keys := make([]string, 0, len(typed))
		for k := range typed {
			keys = append(keys, k)
		}
		check := make(rueidis.Commands, 0, len(keys)+2)
		check = append(check, c.B().Watch().Key(append(keys, redisMoneyNumberKey)...).Build(),
			c.B().Get().Key(redisMoneyNumberKey).Build())
		for _, k := range keys {
			check = append(check, c.B().Type().Key(k).Build())
		}
		for i, resp := range c.DoMulti(ctx, check...) {
			if i == 0 {
				if err := resp.Error(); err != nil {
					return err
				}
				continue
			}
			if i == 1 {
				at, err := resp.AsUint64()
				if err != nil && !rueidis.IsRedisNil(err) {
					return err
				}
				if at != last && at != number {
					c.Do(ctx, c.B().Unwatch().Build())
					return fmt.Errorf("%w: the store is at money checkpoint %d, this engine's last was %d",
						utils.ErrMoneyFenced, at, last)
				}
				continue
			}
			got, err := resp.ToString()
			if err != nil {
				return err
			}
			if k := keys[i-2]; got != "none" && got != typed[k] {
				c.Do(ctx, c.B().Unwatch().Build())
				return fmt.Errorf("%w: money checkpoint key %s is a %s, not a %s", utils.ErrInvalidPath, k, got,
					typed[k])
			}
		}
		resps := c.DoMulti(ctx, cmds...)
		for _, resp := range resps[:len(resps)-1] {
			if err := resp.Error(); err != nil {
				return err
			}
		}
		done, err := resps[len(resps)-1].ToArray()
		if rueidis.IsRedisNil(err) { // a watched key changed: nothing ran
			return errCheckpointKeysChanged
		}
		if err != nil {
			return err
		}
		for _, resp := range done {
			if err := resp.Error(); err != nil {
				return err
			}
		}
		return nil
	})
}

// account returns the account as last written while it is not stored yet; found false when Redis has its current
// copy.
func (d *deferredMoney) account(id string) (a *pendingAccount, found bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if a, ok := d.pending.accounts[id]; ok {
		return a, true
	}
	if d.flushing != nil {
		if a, ok := d.flushing.accounts[id]; ok {
			return a, true
		}
	}
	return nil, false
}

// deferredAccount is the account as last written while Redis does not have it yet.
func (rs *RedisStorage) deferredAccount(id string) (*pendingAccount, bool) {
	if rs.deferred == nil {
		return nil, false
	}
	return rs.deferred.account(id)
}

// learn records the version of an account read from Redis, unless a newer write is known.
func (d *deferredMoney) learn(id string, version int64) {
	d.mu.Lock()
	if _, ok := d.versions[id]; !ok {
		d.versions[id] = version
	}
	d.mu.Unlock()
}

func (d *deferredMoney) knows(id string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	_, ok := d.versions[id]
	return ok
}

// record returns a money record from memory: rec when it is not stored yet, else data, its stored form, nil when it
// was stored before the start (its content is in Redis); found false when no record has key.
func (d *deferredMoney) record(key string) (rec *MoneyRecord, data []byte, found bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.recordLocked(key)
}

// mayPredate is whether a request at at may have its record stored and already out of memory by now: memory keeps a
// record stored at s until s + window, and a request's record is never stored before the request (s >= at), so a
// record memory does not know is surely absent only while now < at + window. The request's time is its sender's
// clock, not this one: half the window is left for the clocks to differ, so a record is asked of Redis once its
// request is older than half the window (a backlog that old pays one read per request; fresh traffic none). A request
// of no known time may be any age. Records stored before this start are known from the index the checkpoints keep
// (deferMoney).
func (d *deferredMoney) mayPredate(at, now time.Time) bool {
	return at.IsZero() || !now.Before(at.Add(d.window/2))
}

func (d *deferredMoney) recordLocked(key string) (*MoneyRecord, []byte, bool) {
	if r, ok := d.pending.records[key]; ok {
		return r.rec, nil, true
	}
	if d.flushing != nil {
		if r, ok := d.flushing.records[key]; ok {
			return r.rec, nil, true
		}
	}
	if until, ok := d.recent[key]; ok && time.Now().Before(until) {
		return nil, nil, true
	}
	return nil, nil, false
}

// resource returns the changes of the resource stored under key not stored yet, oldest first.
func (d *deferredMoney) resource(key string) []*pendingResource {
	d.mu.Lock()
	defer d.mu.Unlock()
	var out []*pendingResource
	if d.flushing != nil {
		if r, ok := d.flushing.resources[key]; ok {
			out = append(out, r)
		}
	}
	if r, ok := d.pending.resources[key]; ok {
		out = append(out, r)
	}
	return out
}

// putResource adds a resource's changes to those not stored yet.
func (d *deferredMoney) putResource(key string, r *pendingResource) {
	d.mu.Lock()
	d.putResourceLocked(key, r)
	d.mu.Unlock()
}

func (d *deferredMoney) putResourceLocked(key string, r *pendingResource) {
	if have, ok := d.pending.resources[key]; ok {
		have.then(r)
		return
	}
	d.pending.resources[key] = r
}

// putAccount sets an account as written (a copy no one changes), at version.
func (d *deferredMoney) putAccount(id string, acc *Account, version int64) {
	d.mu.Lock()
	d.pending.accounts[id] = &pendingAccount{acc: acc, version: version}
	d.versions[id] = version
	d.mu.Unlock()
}

// removeAccount removes an account.
func (d *deferredMoney) removeAccount(id string) {
	d.mu.Lock()
	d.pending.accounts[id] = &pendingAccount{}
	d.versions[id] = 0 // as Redis has no version for it
	d.mu.Unlock()
}

// reset forgets everything not stored: the store was emptied.
func (d *deferredMoney) reset() {
	d.ckMu.Lock()
	defer d.ckMu.Unlock()
	d.last = 0
	d.mu.Lock()
	d.pending, d.flushing = newMoneyBatch(), nil
	d.versions, d.recent, d.aging, d.ahead = map[string]int64{}, map[string]time.Time{}, nil, nil
	d.mu.Unlock()
}

// moneyWriteDeferred is SetAccountsWithRecordDrv kept in memory: the accounts and the record are checked and taken as
// the Redis script would, nothing is written. A money condition or a fence is not supported: they are checks of
// stored state another writer shares, and a deferred money write has no other writer.
func (rs *RedisStorage) moneyWriteDeferred(accs []*Account, rec *MoneyRecord) error {
	d := rs.deferred
	if rec != nil && (rec.fence.set() || rec.condition != nil) {
		return fmt.Errorf("%w: a money condition or fence with deferred money writes", utils.ErrNotImplemented)
	}
	var unchanged map[string]bool
	keyed := rec != nil && rec.Key != utils.EmptyString
	if rec != nil {
		unchanged = rec.unchanged
		if keyed {
			if _, _, found := d.record(rec.Key); found {
				return utils.ErrExists
			}
			if d.mayPredate(rec.at, time.Now()) { // stored before memory's window: only Redis knows
				n, err := rs.client.Do(context.Background(), rs.client.B().Exists().
					Key(redisMoneyRecordPrefix+rec.Key).Build()).AsInt64()
				if err != nil {
					return err
				}
				if n != 0 {
					return utils.ErrExists
				}
			}
		}
	}
	for _, acc := range accs { // an account no one read since the start: its version is Redis's
		if d.knows(acc.ID) {
			continue
		}
		_, version, err := rs.getAccountAndVersion(acc.ID)
		if err != nil {
			return err
		}
		d.learn(acc.ID, version)
	}
	now := time.Now()
	copies := make([]*Account, len(accs))
	for i, acc := range accs {
		if unchanged[acc.ID] {
			continue
		}
		copies[i] = accountCopy(acc, acc.Version+1, now)
	}
	var res map[string]*pendingResource
	if rec != nil && len(rec.resources) != 0 {
		res = make(map[string]*pendingResource, len(rec.resources))
		for _, r := range rec.resources {
			res[utils.ResourcesPrefix+r.TenantID()] = pendingResourceOf(r)
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if keyed {
		if _, _, found := d.recordLocked(rec.Key); found {
			return utils.ErrExists
		}
	}
	for _, acc := range accs {
		if v, ok := d.versions[acc.ID]; ok && v != acc.Version {
			return utils.ErrAccountChanged
		}
	}
	for i, acc := range accs {
		if copies[i] == nil {
			continue
		}
		d.pending.accounts[acc.ID] = &pendingAccount{acc: copies[i], version: acc.Version + 1}
		d.versions[acc.ID] = acc.Version + 1
	}
	if keyed {
		d.pending.records[rec.Key] = pendingRecord{rec: rec}
	}
	for key, p := range res {
		d.putResourceLocked(key, p)
	}
	for i, acc := range accs {
		if copies[i] != nil {
			acc.Version++
			acc.UpdateTime = now
		}
	}
	return nil
}

// accountCopy is acc as written at version and at: a copy the writer's later changes do not reach.
func accountCopy(acc *Account, version int64, at time.Time) *Account {
	c := acc.Clone()
	c.Version, c.UpdateTime = version, at
	return c
}

// pendingResourceOf is what storing r writes now (resourceChanges), copied, to be encoded and written by the next
// checkpoint.
func pendingResourceOf(r *Resource) *pendingResource {
	ids, known := r.Changed()
	if !known {
		ids = slices.Collect(maps.Keys(r.Usages))
	}
	p := &pendingResource{whole: !known}
	if !known || r.headChanged {
		p.head = &Resource{Tenant: r.Tenant, ID: r.ID, Posted: r.Posted}
	}
	for _, id := range ids {
		if ru, has := r.Usages[id]; has {
			if p.set == nil {
				p.set = make(map[string]*ResourceUsage, len(ids))
			}
			cp := *ru
			p.set[id] = &cp
		} else {
			if p.gone == nil {
				p.gone = map[string]bool{}
			}
			p.gone[id] = true
		}
	}
	if r.expiryUnstored() {
		p.expireAt = r.keepUntil
	}
	return p
}

// MoneyCut takes every money write kept in memory for the next checkpoint: MoneyCheckpoint stores those and none made
// since. It only swaps memory, so a caller can take it while it holds its own work still, together with its own
// state, and have both stored after it goes on (the aligned barrier of a stream processor's snapshot). What an
// earlier cut took and no checkpoint stored stays with it.
func (rs *RedisStorage) MoneyCut() error {
	d := rs.deferred
	if d == nil {
		return fmt.Errorf("%w: money writes are not deferred (data_db.opts.%s)", utils.ErrNotImplemented,
			utils.RedisMoneyDeferredCfg)
	}
	d.ckMu.Lock()
	defer d.ckMu.Unlock()
	d.cut()
	d.held = true
	return nil
}

// cut moves what is pending to flushing, over what an earlier cut left there. ckMu held: no checkpoint reads flushing.
func (d *deferredMoney) cut() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.flushing == nil {
		d.flushing = d.pending
	} else {
		d.flushing.then(d.pending)
	}
	d.pending = newMoneyBatch()
}

// MoneyCheckpoint stores every money write the last cut took (MoneyCut; one is taken now when none waits), and
// position, the place in the caller's input they cover, in one transaction, and returns the checkpoint's number. In
// the same transaction it deletes the records of the checkpoints numbered up to release (0: none), which the caller
// no longer asks for: its input up to where any of their writes came from is kept on its side. When it fails nothing
// the cut took is lost: the next checkpoint stores it, with what the next cut takes; nothing is released.
//
// With delta it tells every change it stored (MoneyCheckpointDone.State), except the money records: a caller that cuts
// at a moment its own state is taken at too replays onto a copy restored from both nothing the cut holds, so the copy
// is never asked for one. A restart on this store, whose caller may replay from an earlier place, finds them here.
func (rs *RedisStorage) MoneyCheckpoint(position string, release uint64, delta bool) (MoneyCheckpointDone, error) {
	d := rs.deferred
	if d == nil {
		return MoneyCheckpointDone{}, fmt.Errorf("%w: money writes are not deferred (data_db.opts.%s)", utils.ErrNotImplemented,
			utils.RedisMoneyDeferredCfg)
	}
	d.ckMu.Lock()
	defer d.ckMu.Unlock()
	var released []string
	if release != 0 { // only checkpoints write the index, and one runs at a time: it holds what the release finds
		var err error
		if released, err = rs.client.Do(context.Background(), rs.client.B().Zrangebyscore().Key(redisMoneyHeldKey).
			Min("-inf").Max(strconv.FormatUint(release, 10)).Build()).AsStrSlice(); err != nil {
			return MoneyCheckpointDone{}, err
		}
	}
	if !d.held { // no cut waits: position covers everything written until now
		d.cut()
	}
	d.held = false
	batch := d.flushing // written under ckMu only
	stored := time.Now()
	number := d.number + 1
	var state *[]*MoneyStateEntry
	if delta {
		state = new([]*MoneyStateEntry)
	}
	cmds, typed, err := rs.checkpointCommands(batch, position, stored, number, released, release, state)
	if err == nil {
		err = d.exec(cmds, typed, d.last, number)
	}
	if err != nil {
		return MoneyCheckpointDone{}, err
	}
	done := MoneyCheckpointDone{Number: number, Previous: d.last}
	d.number, d.last = number, number
	d.forget(time.Now())
	d.remember(batch, stored)
	d.released(released)
	if state != nil {
		done.State = *state
	}
	return done, nil
}

// released forgets the keys of records a checkpoint deleted, a share at a time: a request with one of them again is
// new (the caller asks for none of them again).
func (d *deferredMoney) released(keys []string) {
	for len(keys) != 0 {
		share := keys[:min(len(keys), recentChunk)]
		keys = keys[len(share):]
		d.mu.Lock()
		for _, key := range share {
			delete(d.recent, key)
		}
		d.mu.Unlock()
	}
}

// forget drops the keys whose until passed by now, a share at a time.
func (d *deferredMoney) forget(now time.Time) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for len(d.ahead) != 0 && !now.Before(d.ahead[0].until) {
		delete(d.recent, heap.Pop(&d.ahead).(recentKey).key)
	}
	for len(d.aging) != 0 && !now.Before(d.aging[0].until) {
		gone := &d.aging[0]
		n := min(len(gone.keys), recentChunk)
		for _, key := range gone.keys[:n] {
			delete(d.recent, key)
		}
		if gone.keys = gone.keys[n:]; len(gone.keys) == 0 {
			d.aging = d.aging[1:]
		}
		d.mu.Unlock() // the debits waiting go first
		d.mu.Lock()
	}
}

// remember takes the keys of batch, stored at stored, into memory's index, a share at a time, and then lets the
// batch go: until then a lookup finds its records in flushing, so no record is ever unknown in between.
func (d *deferredMoney) remember(batch *moneyBatch, stored time.Time) {
	until := stored.Add(d.window)
	keys := make([]string, 0, len(batch.records)) // batch is this checkpoint's alone: read outside the lock
	var ahead []recentKey
	for key, r := range batch.records {
		if from := recentFrom(stored, r.rec.at, d.window); from.After(stored) {
			ahead = append(ahead, recentKey{key: key, until: from.Add(d.window)})
			continue
		}
		keys = append(keys, key)
	}
	for rest := keys; len(rest) != 0; {
		share := rest[:min(len(rest), recentChunk)]
		rest = rest[len(share):]
		d.mu.Lock()
		for _, key := range share {
			d.recent[key] = until
		}
		d.mu.Unlock()
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, k := range ahead {
		d.recent[k.key] = k.until
		heap.Push(&d.ahead, k)
	}
	if len(keys) != 0 {
		d.aging = append(d.aging, recentKeys{until: until, keys: keys})
	}
	d.flushing = nil
}

// checkpointCommands is the transaction that stores batch and position, and the type each key it changes in place must
// have (checkpointTx). The accounts, resources and records are encoded here, once each, outside every
// lock: no one changes them once written. With state, it also tells each change it stores, in order, with the same
// bytes (MoneyStateEntry); the money records, their indexes and the position are the store's own and are not told.
func (rs *RedisStorage) checkpointCommands(batch *moneyBatch, position string, stored time.Time, number uint64,
	released []string, release uint64, state *[]*MoneyStateEntry) (rueidis.Commands, map[string]string, error) {
	tell := func(e *MoneyStateEntry) {
		if state != nil {
			*state = append(*state, e)
		}
	}
	b := rs.client.B()
	typed := make(map[string]string)
	cmds := rueidis.Commands{b.Multi().Build()}
	for id, a := range batch.accounts {
		if a.acc == nil {
			cmds = append(cmds, b.Del().Key(utils.AccountPrefix+id, redisAccountVersionPrefix+id).Build())
			tell(&MoneyStateEntry{Key: utils.AccountPrefix + id, Delete: true})
			tell(&MoneyStateEntry{Key: redisAccountVersionPrefix + id, Delete: true})
			continue
		}
		data, err := rs.ms.Marshal(a.acc)
		if err != nil {
			return nil, nil, err
		}
		version := strconv.FormatInt(a.version, 10)
		cmds = append(cmds, b.Set().Key(utils.AccountPrefix+id).Value(rueidis.BinaryString(data)).Build(),
			b.Set().Key(redisAccountVersionPrefix+id).Value(version).Build())
		tell(&MoneyStateEntry{Key: utils.AccountPrefix + id, Value: data})
		tell(&MoneyStateEntry{Key: redisAccountVersionPrefix + id, Value: []byte(version)})
	}
	for key, r := range batch.records {
		sealed := *r.rec // the copy is sealed: a repeat may be reading the record
		data, err := rs.ms.Marshal(sealed.sealed())
		if err != nil {
			return nil, nil, err
		}
		cmds = append(cmds, b.Set().Key(redisMoneyRecordPrefix+key).Value(rueidis.BinaryString(data)).Build())
	}
	for key, r := range batch.resources {
		if r.whole {
			cmds = append(cmds, b.Del().Key(key).Build())
			tell(&MoneyStateEntry{Key: key, Delete: true})
		} else if len(r.gone) != 0 || r.changesHash() {
			typed[key] = "hash" // changed in place
		}
		if !r.whole && len(r.gone) != 0 {
			gone := make([]string, 0, len(r.gone))
			for id := range r.gone {
				gone = append(gone, redisUsageField+id)
				tell(&MoneyStateEntry{Key: key, Field: redisUsageField + id, Delete: true})
			}
			cmds = append(cmds, b.Hdel().Key(key).Field(gone...).Build())
		}
		if r.changesHash() {
			set := b.Hset().Key(key).FieldValue()
			if r.head != nil {
				data, err := rs.ms.Marshal(headOf(r.head))
				if err != nil {
					return nil, nil, err
				}
				set = set.FieldValue(redisResourceField, rueidis.BinaryString(data))
				tell(&MoneyStateEntry{Key: key, Field: redisResourceField, Value: data})
			}
			for id, ru := range r.set {
				data, err := rs.ms.Marshal(usageOf(ru))
				if err != nil {
					return nil, nil, err
				}
				set = set.FieldValue(redisUsageField+id, rueidis.BinaryString(data))
				tell(&MoneyStateEntry{Key: key, Field: redisUsageField + id, Value: data})
			}
			cmds = append(cmds, set.Build())
		}
		if !r.expireAt.IsZero() && r.changesHash() {
			cmds = append(cmds, b.Pexpireat().Key(key).MillisecondsTimestamp(r.expireAt.UnixMilli()).Build())
			tell(&MoneyStateEntry{Key: key, ExpireAt: r.expireAt.UnixMilli()})
		}
	}
	if len(batch.records) != 0 {
		typed[redisMoneyRecentKey] = "zset"
		window := rs.deferred.window
		add := b.Zadd().Key(redisMoneyRecentKey).ScoreMember()
		for key, r := range batch.records {
			add = add.ScoreMember(float64(recentFrom(stored, r.rec.at, window).UnixMilli()), key)
		}
		cmds = append(cmds, add.Build(), b.Zremrangebyscore().Key(redisMoneyRecentKey).Min("-inf").
			Max("("+strconv.FormatInt(stored.Add(-window).UnixMilli(), 10)).Build())
		typed[redisMoneyHeldKey] = "zset"
		held := b.Zadd().Key(redisMoneyHeldKey).ScoreMember()
		for key := range batch.records {
			held = held.ScoreMember(float64(number), key)
		}
		cmds = append(cmds, held.Build())
	}
	if len(released) != 0 { // gone from the recent index too, so a start does not take them as known
		typed[redisMoneyHeldKey], typed[redisMoneyRecentKey] = "zset", "zset"
		for share := released; len(share) != 0; {
			n := min(len(share), recentChunk)
			gone := make([]string, n)
			for i, key := range share[:n] {
				gone[i] = redisMoneyRecordPrefix + key
			}
			cmds = append(cmds, b.Del().Key(gone...).Build(),
				b.Zrem().Key(redisMoneyRecentKey).Member(share[:n]...).Build())
			share = share[n:]
		}
		cmds = append(cmds, b.Zremrangebyscore().Key(redisMoneyHeldKey).Min("-inf").
			Max(strconv.FormatUint(release, 10)).Build())
	}
	cmds = append(cmds, b.Set().Key(redisMoneyCheckpointKey).Value(position).Build(),
		b.Set().Key(redisMoneyNumberKey).Value(strconv.FormatUint(number, 10)).Build(), b.Exec().Build())
	return cmds, typed, nil
}

// MoneyRestore stores state, a copy of what the money checkpoints stored (each key's or hash field's latest value,
// kept elsewhere from their MoneyStateEntry changes), with position, as one checkpoint: the engine's state is back as
// it was at position, and the caller replays its input from there. Refused unless the store holds no checkpoint and
// this process has kept nothing (a store lost, the engine started on it again): it never writes over a state.
func (rs *RedisStorage) MoneyRestore(position string, state []*MoneyStateEntry) (uint64, error) {
	d := rs.deferred
	if d == nil {
		return 0, fmt.Errorf("%w: money writes are not deferred (data_db.opts.%s)", utils.ErrNotImplemented,
			utils.RedisMoneyDeferredCfg)
	}
	d.ckMu.Lock()
	defer d.ckMu.Unlock()
	if at, err := rs.MoneyCheckpointPosition(); err != nil || at != utils.EmptyString {
		return 0, errors.Join(err, fmt.Errorf("%w: the store holds a checkpoint at %q", utils.ErrExists, at))
	}
	d.mu.Lock()
	kept := !d.pending.empty() || (d.flushing != nil && !d.flushing.empty()) || len(d.versions) != 0
	d.mu.Unlock()
	if kept {
		return 0, fmt.Errorf("%w: this engine wrote since it started: restore before any money write",
			utils.ErrExists)
	}
	b := rs.client.B()
	number := d.number + 1
	typed := make(map[string]string)
	cmds := rueidis.Commands{b.Multi().Build()}
	for _, e := range state {
		switch {
		case e.Delete || (e.Value == nil && e.ExpireAt == 0):
			return 0, fmt.Errorf("%w: a restored state holds values only (%s %s)", utils.ErrMandatoryIeMissing,
				e.Key, e.Field)
		case e.Value == nil:
			cmds = append(cmds, b.Pexpireat().Key(e.Key).MillisecondsTimestamp(e.ExpireAt).Build())
		case e.Field != utils.EmptyString:
			typed[e.Key] = "hash"
			cmds = append(cmds, b.Hset().Key(e.Key).FieldValue().FieldValue(e.Field,
				rueidis.BinaryString(e.Value)).Build())
		default:
			cmds = append(cmds, b.Set().Key(e.Key).Value(rueidis.BinaryString(e.Value)).Build())
		}
	}
	cmds = append(cmds, b.Set().Key(redisMoneyCheckpointKey).Value(position).Build(),
		b.Set().Key(redisMoneyNumberKey).Value(strconv.FormatUint(number, 10)).Build(), b.Exec().Build())
	if err := d.exec(cmds, typed, d.last, number); err != nil {
		return 0, err
	}
	d.number, d.last = number, number
	return number, nil
}

// moneyStatePrefixes are the keys of the money state a copy keeps: accounts, their versions and resources.
var moneyStatePrefixes = []string{utils.AccountPrefix, redisAccountVersionPrefix, utils.ResourcesPrefix}

// MoneyState is every value the money checkpoints stored, as MoneyStateEntry values (each key's value or hash field,
// and its expiry), with the position and number of the last checkpoint: a copy kept from the checkpoints' changes
// that missed some starts again from it. No checkpoint runs while it is read; the writes memory keeps are not in it.
func (rs *RedisStorage) MoneyState() (position string, number uint64, state []*MoneyStateEntry, err error) {
	d := rs.deferred
	if d == nil {
		return "", 0, nil, fmt.Errorf("%w: money writes are not deferred (data_db.opts.%s)", utils.ErrNotImplemented,
			utils.RedisMoneyDeferredCfg)
	}
	d.ckMu.Lock()
	defer d.ckMu.Unlock()
	if position, err = rs.MoneyCheckpointPosition(); err != nil {
		return "", 0, nil, err
	}
	ctx, b := context.Background(), rs.client.B()
	for _, prefix := range moneyStatePrefixes {
		for cursor := uint64(0); ; {
			page, err := rs.client.Do(ctx, b.Scan().Cursor(cursor).Match(prefix+"*").Count(1000).Build()).
				AsScanEntry()
			if err != nil {
				return "", 0, nil, err
			}
			for _, key := range page.Elements {
				if state, err = rs.appendMoneyState(ctx, state, key); err != nil {
					return "", 0, nil, err
				}
			}
			if cursor = page.Cursor; cursor == 0 {
				break
			}
		}
	}
	return position, d.last, state, nil
}

// appendMoneyState appends key's value, or each field of its hash, and its expiry, to state.
func (rs *RedisStorage) appendMoneyState(ctx context.Context, state []*MoneyStateEntry,
	key string) ([]*MoneyStateEntry, error) {
	b := rs.client.B()
	if strings.HasPrefix(key, utils.ResourcesPrefix) {
		fields, err := rs.client.Do(ctx, b.Hgetall().Key(key).Build()).AsStrMap()
		if err != nil {
			return nil, err
		}
		for f, v := range fields {
			state = append(state, &MoneyStateEntry{Key: key, Field: f, Value: []byte(v)})
		}
	} else {
		v, err := rs.client.Do(ctx, b.Get().Key(key).Build()).AsBytes()
		if rueidis.IsRedisNil(err) { // gone since the scan
			return state, nil
		}
		if err != nil {
			return nil, err
		}
		state = append(state, &MoneyStateEntry{Key: key, Value: v})
	}
	at, err := rs.client.Do(ctx, b.Pexpiretime().Key(key).Build()).AsInt64()
	if err != nil {
		return nil, err
	}
	if at > 0 {
		state = append(state, &MoneyStateEntry{Key: key, ExpireAt: at})
	}
	return state, nil
}

// MoneyIncarnation names the memory money writes are kept in until a checkpoint: a new name each start.
func (rs *RedisStorage) MoneyIncarnation() string {
	if rs.deferred == nil {
		return utils.EmptyString
	}
	return rs.deferred.incarnation
}

// MoneyCheckpointPosition is the position the last money checkpoint stored; empty when none did.
func (rs *RedisStorage) MoneyCheckpointPosition() (string, error) {
	var v []byte
	if err := rs.Cmd(&v, redis_GET, redisMoneyCheckpointKey); err != nil {
		return utils.EmptyString, err
	}
	return string(v), nil
}
