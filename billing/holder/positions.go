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
	"github.com/redis/rueidis"
)

// Positions keeps the last stream sequence the holder applied. It lives in the engine's own Redis: Redis recovers
// its append-only file as a prefix of its writes, so a recovered position never runs ahead of a recovered money
// write, and after a crash the holder applies again what Redis lost.
type Positions interface {
	// Applied returns the last applied sequence, 0 when none.
	Applied(ctx context.Context) (uint64, error)
	// Advance records seq as applied.
	Advance(ctx context.Context, seq uint64) error
	// Refuse keeps a message that breaks the contract and records seq as applied, in one write.
	Refuse(ctx context.Context, r Refused) error
}

// Refused is a message the holder could not apply because it breaks the contract.
type Refused struct {
	Seq     uint64    `json:"seq"`
	Subject string    `json:"subject"`
	Data    string    `json:"data"`
	Reason  string    `json:"reason"`
	At      time.Time `json:"at"`
}

// RedisPositions keeps positions under Prefix+"position" and refused messages in the list Prefix+"refused".
type RedisPositions struct {
	Client rueidis.Client
	Prefix string
}

func (p *RedisPositions) position() string { return p.Prefix + "position" }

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

// Advance implements Positions.
func (p *RedisPositions) Advance(ctx context.Context, seq uint64) error {
	return p.Client.Do(ctx, p.Client.B().Set().Key(p.position()).Value(strconv.FormatUint(seq, 10)).Build()).Error()
}

// Refuse implements Positions.
func (p *RedisPositions) Refuse(ctx context.Context, r Refused) error {
	entry, err := json.Marshal(r)
	if err != nil {
		return err
	}
	b := p.Client.B()
	return doAll(ctx, p.Client, rueidis.Commands{
		b.Multi().Build(),
		b.Rpush().Key(p.Prefix + "refused").Element(string(entry)).Build(),
		b.Set().Key(p.position()).Value(strconv.FormatUint(r.Seq, 10)).Build(),
		b.Exec().Build(),
	})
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
type RedisParents struct {
	Client rueidis.Client
	Prefix string
}

func (p *RedisParents) key(tenant, account string) string {
	return p.Prefix + "parent:" + tenant + ":" + account
}

// Parent implements Parents.
func (p *RedisParents) Parent(ctx context.Context, tenant, account string) (*contract.AccountRef, error) {
	s, err := p.Client.Do(ctx, p.Client.B().Get().Key(p.key(tenant, account)).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var parent contract.AccountRef
	if err := json.Unmarshal([]byte(s), &parent); err != nil {
		return nil, fmt.Errorf("parent of %s/%s: %w", tenant, account, err)
	}
	return &parent, nil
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
	return doAll(ctx, p.Client, cmds)
}

// HasChildren implements Parents.
func (p *RedisParents) HasChildren(ctx context.Context, tenant, account string) (bool, error) {
	n, err := p.Client.Do(ctx, p.Client.B().Scard().Key(p.children(tenant, account)).Build()).AsInt64()
	return n > 0, err
}

// Children implements Parents.
func (p *RedisParents) Children(ctx context.Context, tenant, account string) ([]contract.AccountRef, error) {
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
	return refs, nil
}

func doAll(ctx context.Context, c rueidis.Client, cmds rueidis.Commands) error {
	results := c.DoMulti(ctx, cmds...)
	errs := make([]error, 0, len(results))
	for _, res := range results {
		errs = append(errs, res.Error())
	}
	return errors.Join(errs...)
}
