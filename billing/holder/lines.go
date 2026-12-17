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
	// Set gives an account its lines; nil is no limit of its own.
	Set(ctx context.Context, a contract.AccountRef, lines *int) error
	// Claim holds a line of each account of chain (the account first, then its parents) for session, until ttl
	// passes: errLinesFull when one of them has none left, errLinesUnconfigured when one was never given lines.
	// Claiming again what the session holds takes no other line and holds it until ttl from now.
	Claim(ctx context.Context, chain []contract.AccountRef, session string, ttl time.Duration) error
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

// linesID is the engine resource (and its profile) that counts an account's lines.
func linesID(a contract.AccountRef) string { return a.Tenant + ":" + a.Account }

// linesField is the field that names an account in a claim's event, whatever its id holds.
func linesField(a contract.AccountRef) string { return "L" + hex.EncodeToString([]byte(linesID(a))) }

// linesUsage is a session's usage id: the consumer's session id within its tenant and account, so sessions of the
// same id of two accounts are two sessions (the engine also caches matches by usage id).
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
func (l *EngineLines) Set(ctx context.Context, a contract.AccountRef, lines *int) error {
	limit := -1.0
	if lines != nil {
		limit = float64(*lines)
	}
	var reply string
	if err := l.Engine.Call(ctx, utils.APIerSv1SetResourceProfile, &engine.ResourceProfileWithAPIOpts{
		ResourceProfile: &engine.ResourceProfile{Tenant: linesTenant, ID: linesID(a),
			FilterIDs: []string{"*string:~*req." + linesField(a) + ":1"}, Limit: limit, Stored: true,
			ThresholdIDs: []string{utils.MetaNone}, UsageTTL: -1},
	}, &reply); err != nil {
		return fmt.Errorf("set lines of %s/%s: %w", a.Tenant, a.Account, err)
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
		var p engine.ResourceProfile
		err := l.Engine.Call(ctx, utils.APIerSv1GetResourceProfile,
			&utils.TenantID{Tenant: linesTenant, ID: linesID(a)}, &p)
		if err != nil && strings.Contains(err.Error(), utils.ErrNotFound.Error()) {
			return fmt.Errorf("%w: %s/%s", errLinesUnconfigured, a.Tenant, a.Account)
		}
		if err != nil {
			return err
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

// claimEvent names every account of chain.
func claimEvent(chain []contract.AccountRef, session string, opts map[string]any) *utils.CGREvent {
	event := make(map[string]any, len(chain))
	for _, a := range chain {
		event[linesField(a)] = "1"
	}
	opts[utils.OptsResourcesUsageID] = linesUsage(chain[0], session)
	return &utils.CGREvent{Tenant: linesTenant, ID: linesUsage(chain[0], session), Event: event, APIOpts: opts}
}

// Claim implements Lines.
func (l *EngineLines) Claim(ctx context.Context, chain []contract.AccountRef, session string, ttl time.Duration) error {
	if err := l.configured(ctx, chain); err != nil {
		return err
	}
	var reply string
	err := l.Engine.Call(ctx, utils.ResourceSv1AllocateResources, claimEvent(chain, session, map[string]any{
		utils.OptsResourcesUsageTTL: ttl, utils.OptsResourcesUnits: 1, utils.OptsResourcesAllMatched: true,
	}), &reply)
	if err != nil && strings.Contains(err.Error(), utils.ErrResourceUnavailable.Error()) {
		return errLinesFull
	}
	return err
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
