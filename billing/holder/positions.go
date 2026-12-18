// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// Positions keeps the last stream sequence the holder applied. It lives in the engine's own Redis: Redis recovers
// its append-only file as a prefix of its writes, so a recovered position never runs ahead of a recovered money
// write, and after a crash the holder applies again what Redis lost.
type Positions interface {
	// Applied returns the last applied sequence, 0 when none.
	Applied(ctx context.Context) (uint64, error)
	// Advance records seq as applied if the stored position is still prev; otherwise it returns ErrPositionMoved.
	Advance(ctx context.Context, prev, seq uint64) error
	// Refuse keeps a message that breaks the contract and records its sequence as applied, in one write, under the
	// same condition as Advance.
	Refuse(ctx context.Context, prev uint64, r Refused) error
	// Keep keeps a refused message once per sequence, without moving the position: messages applied side by side
	// keep their refusals before the position passes them.
	Keep(ctx context.Context, r Refused) error
	// Stream returns the identity of the stream the position counts in (its creation time), "" when none is kept.
	Stream(ctx context.Context) (string, error)
	// SetStream keeps the identity of the stream the position counts in.
	SetStream(ctx context.Context, id string) error
}

// ErrPositionMoved is a stored position that is not the one the holder last wrote: Redis lost writes in a crash and
// came back with an older one. The holder reads the stream again from the stored position.
var ErrPositionMoved = errors.New("applied position moved")

// Refused is a message the holder could not apply because it breaks the contract.
type Refused struct {
	Seq     uint64 `json:"seq"`
	Subject string `json:"subject"`
	Data    string `json:"data"`
	Reason  string `json:"reason"`
	// Outcome is OutcomeRefused (it moved no money) or OutcomePartiallyApplied (Charges were made before the
	// refusal and published). An entry kept before outcomes has none: refused.
	Outcome string    `json:"outcome,omitempty"`
	Charges []string  `json:"charges,omitempty"`
	At      time.Time `json:"at"`
}

// Outcomes of a refused message.
const (
	OutcomeRefused          = "refused"
	OutcomePartiallyApplied = "partially_applied"
)

// RedisPositions keeps positions under Prefix+"position" and refused messages in the list Prefix+"refused".
type RedisPositions struct {
	Client rueidis.Client
	Prefix string
	// Fence, when set, refuses a position write of a holder whose lease generation is no longer the fence's.
	Fence *Fence
}

func (p *RedisPositions) position() string { return p.Prefix + "position" }

func (p *RedisPositions) stream() string { return p.Prefix + "position:stream" }

// Stream implements Positions.
func (p *RedisPositions) Stream(ctx context.Context) (string, error) {
	s, err := p.Client.Do(ctx, p.Client.B().Get().Key(p.stream()).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return "", nil
	}
	return s, err
}

// setStreamScript sets KEYS[1] to ARGV[1] with the same fence as advanceScript (KEYS[2], ARGV[2]).
var setStreamScript = rueidis.NewLuaScript(`
if ARGV[2] ~= '' and redis.call('GET', KEYS[2]) ~= ARGV[2] then return redis.error_reply('MONEY_FENCED') end
redis.call('SET', KEYS[1], ARGV[1])
return 'OK'`)

// SetStream implements Positions.
func (p *RedisPositions) SetStream(ctx context.Context, id string) error {
	fenceKey := p.stream() // not read without a fence value
	if p.Fence != nil {
		fenceKey = p.Fence.Key
	}
	return setStreamScript.Exec(ctx, p.Client, []string{p.stream(), fenceKey}, []string{id, p.Fence.value()}).Error()
}

// Applied implements Positions.
func (p *RedisPositions) Applied(ctx context.Context) (uint64, error) {
	s, err := p.Client.Do(ctx, p.Client.B().Get().Key(p.position()).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(s, 10, 64)
}

// advanceScript sets the position to ARGV[2] only if it is ARGV[1] (a missing position is "0") and, with a fence
// value ARGV[3], the fence key KEYS[3] holds it; with a fourth argument it also appends that to the refused list, in
// one step.
var advanceScript = rueidis.NewLuaScript(`
if ARGV[3] ~= '' and redis.call('GET', KEYS[3]) ~= ARGV[3] then return redis.error_reply('MONEY_FENCED') end
local cur = redis.call('GET', KEYS[1]) or '0'
if cur ~= ARGV[1] then return redis.error_reply('POSITION_MOVED ' .. cur) end
if ARGV[4] then redis.call('RPUSH', KEYS[2], ARGV[4]) end
redis.call('SET', KEYS[1], ARGV[2])
return 'OK'`)

func (p *RedisPositions) advance(ctx context.Context, prev, seq uint64, refused string) error {
	args := []string{strconv.FormatUint(prev, 10), strconv.FormatUint(seq, 10), p.Fence.value()}
	if refused != "" {
		args = append(args, refused)
	}
	fenceKey := p.position() // not read without a fence value
	if p.Fence != nil {
		fenceKey = p.Fence.Key
	}
	err := advanceScript.Exec(ctx, p.Client, []string{p.position(), p.Prefix + "refused", fenceKey}, args).Error()
	if err != nil && strings.HasPrefix(err.Error(), "POSITION_MOVED") {
		return fmt.Errorf("%w: %v, want %d", ErrPositionMoved, err, prev)
	}
	return err
}

// Advance implements Positions.
func (p *RedisPositions) Advance(ctx context.Context, prev, seq uint64) error {
	return p.advance(ctx, prev, seq, "")
}

// keepScript appends ARGV[2] to the refused list KEYS[1] unless the set KEYS[2] already holds its sequence ARGV[1],
// with the same fence as advanceScript (KEYS[3], ARGV[3]).
var keepScript = rueidis.NewLuaScript(`
if ARGV[3] ~= '' and redis.call('GET', KEYS[3]) ~= ARGV[3] then return redis.error_reply('MONEY_FENCED') end
if redis.call('SADD', KEYS[2], ARGV[1]) == 1 then redis.call('RPUSH', KEYS[1], ARGV[2]) end
return 'OK'`)

// Keep implements Positions; the sequences kept are in the set Prefix+"refused:seqs".
func (p *RedisPositions) Keep(ctx context.Context, r Refused) error {
	entry, err := json.Marshal(r)
	if err != nil {
		return err
	}
	fenceKey := p.position() // not read without a fence value
	if p.Fence != nil {
		fenceKey = p.Fence.Key
	}
	return keepScript.Exec(ctx, p.Client, []string{p.Prefix + "refused", p.Prefix + "refused:seqs", fenceKey},
		[]string{strconv.FormatUint(r.Seq, 10), string(entry), p.Fence.value()}).Error()
}

// Refuse implements Positions.
func (p *RedisPositions) Refuse(ctx context.Context, prev uint64, r Refused) error {
	entry, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return p.advance(ctx, prev, r.Seq, string(entry))
}

// Parents keeps which account is charged a second time for another's usage. It lives beside the positions, in the
// engine's Redis, so a recovered parent never runs ahead of a recovered position either.
type Parents interface {
	// Parent returns the parent of tenant/account, nil when it has none.
	Parent(ctx context.Context, tenant, account string) (*contract.AccountRef, error)
	// SetParent records parent, or no parent when nil.
	SetParent(ctx context.Context, tenant, account string, parent *contract.AccountRef) error
	// HasChildren reports whether tenant/account is another account's parent.
	HasChildren(ctx context.Context, tenant, account string) (bool, error)
	// Children lists the accounts whose parent is tenant/account.
	Children(ctx context.Context, tenant, account string) ([]contract.AccountRef, error)
}

// RedisParents keeps each account's parent under Prefix+"parent:"+tenant+":"+account; ids hold no ':'.
//
// Parents and child sets read are kept in the process (kept): the holder is the only writer of these keys.
type RedisParents struct {
	Client rueidis.Client
	Prefix string

	parents kept[contract.AccountRef, *contract.AccountRef] // the stored parent, read once; nil for none
	kids    kept[contract.AccountRef, []contract.AccountRef]
}

// Forget implements forgetter.
func (p *RedisParents) Forget() {
	p.parents.clear()
	p.kids.clear()
}

func (p *RedisParents) key(tenant, account string) string {
	return p.Prefix + "parent:" + tenant + ":" + account
}

// Parent implements Parents.
func (p *RedisParents) Parent(ctx context.Context, tenant, account string) (*contract.AccountRef, error) {
	ref := contract.AccountRef{Tenant: tenant, Account: account}
	parent, ok := p.parents.get(ref)
	if !ok {
		s, err := p.Client.Do(ctx, p.Client.B().Get().Key(p.key(tenant, account)).Build()).ToString()
		if rueidis.IsRedisNil(err) {
			s, err = "", nil
		}
		if err != nil {
			return nil, err
		}
		if s != "" {
			parent = new(contract.AccountRef)
			if err := json.Unmarshal([]byte(s), parent); err != nil {
				return nil, fmt.Errorf("parent of %s/%s: %w", tenant, account, err)
			}
		}
		p.parents.put(ref, parent)
	}
	if parent == nil {
		return nil, nil
	}
	c := *parent // the caller's own copy
	return &c, nil
}

func (p *RedisParents) children(tenant, account string) string {
	return p.Prefix + "children:" + tenant + ":" + account
}

// SetParent implements Parents: the account's parent and the parents' child sets change in one MULTI.
func (p *RedisParents) SetParent(ctx context.Context, tenant, account string, parent *contract.AccountRef) error {
	old, err := p.Parent(ctx, tenant, account)
	if err != nil {
		return err
	}
	child := tenant + ":" + account
	b := p.Client.B()
	cmds := rueidis.Commands{b.Multi().Build()}
	if old != nil {
		cmds = append(cmds, b.Srem().Key(p.children(old.Tenant, old.Account)).Member(child).Build())
	}
	if parent == nil {
		cmds = append(cmds, b.Del().Key(p.key(tenant, account)).Build())
	} else {
		data, err := json.Marshal(parent)
		if err != nil {
			return err
		}
		cmds = append(cmds, b.Set().Key(p.key(tenant, account)).Value(string(data)).Build(),
			b.Sadd().Key(p.children(parent.Tenant, parent.Account)).Member(child).Build())
	}
	cmds = append(cmds, b.Exec().Build())
	// dropped after the write, whatever its outcome, so a reader that kept the old value meanwhile reads again
	defer p.drop(contract.AccountRef{Tenant: tenant, Account: account}, old, parent)
	return doAll(ctx, p.Client, cmds)
}

// drop forgets the account's parent and the child sets of its old and new parents.
func (p *RedisParents) drop(ref contract.AccountRef, parents ...*contract.AccountRef) {
	p.parents.drop(ref)
	for _, parent := range parents {
		if parent != nil {
			p.kids.drop(*parent)
		}
	}
}

// HasChildren implements Parents.
func (p *RedisParents) HasChildren(ctx context.Context, tenant, account string) (bool, error) {
	children, err := p.Children(ctx, tenant, account)
	return len(children) > 0, err
}

// Children implements Parents.
func (p *RedisParents) Children(ctx context.Context, tenant, account string) ([]contract.AccountRef, error) {
	ref := contract.AccountRef{Tenant: tenant, Account: account}
	if children, ok := p.kids.get(ref); ok {
		return slices.Clone(children), nil
	}
	members, err := p.Client.Do(ctx, p.Client.B().Smembers().Key(p.children(tenant, account)).Build()).AsStrSlice()
	if err != nil {
		return nil, err
	}
	refs := make([]contract.AccountRef, 0, len(members))
	for _, m := range members {
		t, a, ok := strings.Cut(m, ":")
		if !ok {
			return nil, fmt.Errorf("child %q of %s/%s is not tenant:account", m, tenant, account)
		}
		refs = append(refs, contract.AccountRef{Tenant: t, Account: a})
	}
	p.kids.put(ref, refs)
	return slices.Clone(refs), nil
}

func doAll(ctx context.Context, c rueidis.Client, cmds rueidis.Commands) error {
	results := c.DoMulti(ctx, cmds...)
	errs := make([]error, 0, len(results))
	for _, res := range results {
		errs = append(errs, res.Error())
	}
	return errors.Join(errs...)
}
