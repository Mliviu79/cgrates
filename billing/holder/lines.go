// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// Lines counts the lines (calls at once) of accounts and of the parents they run within: a session holds one line
// of its account and one of each parent, or none of them.
type Lines interface {
	// Set gives an account its lines, and how many burst lines past them; nil is no limit of its own.
	Set(ctx context.Context, a contract.AccountRef, lines *int, burst int) error
	// Claim holds a line of each account of chain (the account first, then its parents) for session, until ttl
	// passes: errLinesFull when one of them has none left, its lines and burst lines, errLinesUnconfigured when one
	// was never given lines. It reports whether the session took a burst line: past the lines of one of them.
	// Claiming again what the session holds takes no other line and holds it until ttl from now; what it reports
	// then is counted with the session's line counted out, so the first answer is the one that stands.
	Claim(ctx context.Context, chain []contract.AccountRef, session string, ttl time.Duration) (bool, error)
	// Release lets go of what the session holds of chain; a line already let go, or lapsed, is let go.
	Release(ctx context.Context, chain []contract.AccountRef, session string) error
}

var (
	errLinesFull         = errors.New("no line left")
	errLinesUnconfigured = errors.New("lines not set")
)

// linesTenant is the engine tenant every account's lines are kept in: a parent may be of another tenant than its
// child, and the engine's resources match only within one tenant.
const linesTenant = "billing.lines"

// linesID is the engine resource (and its profile) that holds an account's lines: its lines and burst lines.
func linesID(a contract.AccountRef) string { return a.Tenant + ":" + a.Account }

// planID is the engine resource that counts the same calls against the account's lines alone: a label
// (utils.OptsResourcesLabels) that needs no room, past its limit for a call taken on a burst line.
func planID(a contract.AccountRef) string { return linesID(a) + "/plan" }

// linesField is the field that names an account in a claim's event, whatever its id holds.
func linesField(a contract.AccountRef) string { return "L" + hex.EncodeToString([]byte(linesID(a))) }

// linesUsage is a session's usage id: the consumer's session id within its tenant and account, so sessions of the
// same id of two accounts are two sessions.
func linesUsage(a contract.AccountRef, session string) string { return linesID(a) + ":" + session }

// EngineLines keeps lines in the engine's ResourceS (its *allMatched option: a claim is taken only when every
// matched resource has room). Each account's resource matches the claims that name it, as their account or as a
// parent; the holder is the only one writing them.
type EngineLines struct {
	Engine Engine

	mu  sync.Mutex
	set map[contract.AccountRef]bool // accounts whose lines are known to be in the engine
}

// Set implements Lines.
func (l *EngineLines) Set(ctx context.Context, a contract.AccountRef, lines *int, burst int) error {
	plan, all := -1.0, -1.0
	if lines != nil {
		plan, all = float64(*lines), float64(*lines+burst)
	}
	for _, p := range []struct {
		id    string
		limit float64
	}{{linesID(a), all}, {planID(a), plan}} {
		var reply string
		if err := l.Engine.Call(ctx, utils.APIerSv1SetResourceProfile, &engine.ResourceProfileWithAPIOpts{
			ResourceProfile: &engine.ResourceProfile{Tenant: linesTenant, ID: p.id,
				FilterIDs: []string{"*string:~*req." + linesField(a) + ":1"}, Limit: p.limit, Stored: true,
				ThresholdIDs: []string{utils.MetaNone}, UsageTTL: -1},
		}, &reply); err != nil {
			return fmt.Errorf("set lines of %s/%s: %w", a.Tenant, a.Account, err)
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.set == nil {
		l.set = map[contract.AccountRef]bool{}
	}
	l.set[a] = true
	return nil
}

// configured checks that every account of chain has its lines in the engine: a claim matching only some of them
// would be taken past the others'.
func (l *EngineLines) configured(ctx context.Context, chain []contract.AccountRef) error {
	for _, a := range chain {
		l.mu.Lock()
		known := l.set[a]
		l.mu.Unlock()
		if known {
			continue
		}
		for _, id := range []string{linesID(a), planID(a)} { // both, or a burst line would pass for a plan line
			var p engine.ResourceProfile
			err := l.Engine.Call(ctx, utils.APIerSv1GetResourceProfile,
				&utils.TenantID{Tenant: linesTenant, ID: id}, &p)
			if err != nil && strings.Contains(err.Error(), utils.ErrNotFound.Error()) {
				return fmt.Errorf("%w: %s/%s", errLinesUnconfigured, a.Tenant, a.Account)
			}
			if err != nil {
				return err
			}
		}
		l.mu.Lock()
		if l.set == nil {
			l.set = map[contract.AccountRef]bool{}
		}
		l.set[a] = true
		l.mu.Unlock()
	}
	return nil
}

// claimEvent names every account of chain, and its resources: the engine takes them by id rather than looking the
// session's usage id up in its filter indexes, which misses for every new session and is read under a lock every
// tenant's matches share, and keeps no match cached per session.
func claimEvent(chain []contract.AccountRef, session string, opts map[string]any) *utils.CGREvent {
	event := make(map[string]any, len(chain))
	ids := make([]string, 0, 2*len(chain))
	for _, a := range chain {
		event[linesField(a)] = "1"
		ids = append(ids, linesID(a), planID(a))
	}
	opts[utils.OptsResourcesUsageID] = linesUsage(chain[0], session)
	opts[utils.OptsResourcesProfileIDs] = ids
	return &utils.CGREvent{Tenant: linesTenant, ID: linesUsage(chain[0], session), Event: event, APIOpts: opts}
}

// Claim implements Lines: the engine takes the line when every account of chain has room within its lines and burst
// lines, and answers the accounts it took past their lines alone (their plan labels).
func (l *EngineLines) Claim(ctx context.Context, chain []contract.AccountRef, session string,
	ttl time.Duration) (bool, error) {
	if err := l.configured(ctx, chain); err != nil {
		return false, err
	}
	labels := make([]string, len(chain))
	for i, a := range chain {
		labels[i] = planID(a)
	}
	var reply string
	err := l.Engine.Call(ctx, utils.ResourceSv1AllocateResources, claimEvent(chain, session, map[string]any{
		utils.OptsResourcesUsageTTL: ttl, utils.OptsResourcesUnits: 1, utils.OptsResourcesAllMatched: true,
		utils.OptsResourcesLabels: labels,
	}), &reply)
	if err != nil && strings.Contains(err.Error(), utils.ErrResourceUnavailable.Error()) {
		return false, errLinesFull
	}
	if err != nil && strings.Contains(err.Error(), utils.ErrNotFound.Error()) {
		l.forget(chain) // a resource it names is gone from the engine: its lines are set again before any claim
		return false, fmt.Errorf("%w: %v", errLinesUnconfigured, err)
	}
	return reply != "", err
}

// Release implements Lines.
func (l *EngineLines) Release(ctx context.Context, chain []contract.AccountRef, session string) error {
	var reply string
	err := l.Engine.Call(ctx, utils.ResourceSv1ReleaseResources, claimEvent(chain, session, map[string]any{}), &reply)
	if err != nil && (strings.Contains(err.Error(), "cannot find usage record") ||
		strings.Contains(err.Error(), utils.ErrNotFound.Error())) {
		return nil // let go already, or lapsed
	}
	return err
}

// forget drops what the holder knows set of chain's accounts, so the next claim checks the engine again.
func (l *EngineLines) forget(chain []contract.AccountRef) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, a := range chain {
		delete(l.set, a)
	}
}
