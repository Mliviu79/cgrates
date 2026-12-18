// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// Authorization states.
const (
	authorizationPending    = "pending"    // kept before any line or credit is taken
	authorizationAuthorized = "authorized" // its line and its first grant are held
	authorizationDenied     = "denied"     // nothing is held
)

// Authorization is a session's authorization as kept: the content hash of the request, its state, and the answer
// once there is one. It is written pending before anything is taken, so an authorization a crash cut short is
// carried on by the request asked again, or found expired.
type Authorization struct {
	Hash  string                  `json:"hash"`
	State string                  `json:"state"`
	At    time.Time               `json:"at"` // when it was first asked
	Reply contract.AuthorizeReply `json:"reply,omitzero"`
}

// maxParents bounds a chain of parents: a loop of parents is refused rather than followed.
const maxParents = 8

// chain is the account and each parent it runs within, the account first.
func (c *Credit) chain(ctx context.Context, ref contract.AccountRef) ([]contract.AccountRef, error) {
	out := []contract.AccountRef{ref}
	for at := ref; ; {
		parent, err := c.Parents.Parent(ctx, at.Tenant, at.Account)
		if err != nil {
			return nil, err
		}
		if parent == nil {
			return out, nil
		}
		if len(out) > maxParents {
			return nil, fmt.Errorf("%w: account %s/%s: more than %d parents", contract.ErrInvalid, ref.Tenant,
				ref.Account, maxParents)
		}
		out = append(out, *parent)
		at = *parent
	}
}

// authorize answers a session's Authorize: a line of its account and of each parent (Lines.Claim, held for the setup
// window) and its first grant (grant), or neither. Each step is keyed by the session and can be taken again: the
// authorization is kept pending before the first, so a request asked again after a crash carries it on, the same
// request gets the first answer, and the same key with other content is refused.
func authorize(ctx context.Context, eng Engine, st state, c *Credit, req *contract.GrantRequest,
	now time.Time,
) (contract.AuthorizeReply, error) {
	ref := contract.AccountRef{Tenant: req.Tenant, Account: req.Account}
	deny := func(reason string) contract.AuthorizeReply {
		return contract.AuthorizeReply{GrantReply: contract.GrantReply{V: contract.Version, Refused: reason}}
	}
	hash, err := grantHash(req)
	if err != nil {
		return contract.AuthorizeReply{}, err
	}
	// kept pending before anything is taken, in the round trip that reads whether the call was let go decided
	z := &Authorization{Hash: hash, State: authorizationPending, At: now}
	letGo := c.lettingGo(ref)
	kept, decided, err := c.Store.BeginAuthorization(ctx, ref, req.CallID, req.Seq, *z, c.Remember)
	if err != nil {
		return contract.AuthorizeReply{}, err
	}
	if kept != nil {
		z = kept
	}
	switch {
	case kept == nil:
	case z.Hash != hash:
		return deny(contract.RefusedInvalid), fmt.Errorf("%w: authorization %s/%d", ErrGrantReused, req.CallID,
			req.Seq)
	case z.State != authorizationPending:
		return z.Reply, nil
	}
	chain, err := c.chain(ctx, ref)
	if err != nil {
		return contract.AuthorizeReply{}, err
	}
	decide := func(reply contract.AuthorizeReply, state string) (contract.AuthorizeReply, error) {
		z.State, z.Reply = state, reply
		if err := c.Store.PutAuthorization(ctx, ref, req.CallID, req.Seq, *z, c.Remember); err != nil {
			return contract.AuthorizeReply{}, err
		}
		if state == authorizationDenied { // answered once journaled, as a grant is
			if err := c.journalAuthorization(ctx, authorizationWrite{ref: ref, session: req.CallID, seq: req.Seq,
				z: *z, keep: c.Remember}); err != nil {
				return contract.AuthorizeReply{}, err
			}
		}
		return reply, nil
	}
	setupUntil := z.At.Add(c.Config.SetupWindow)
	if !now.Before(setupUntil) { // left pending a whole setup: what it may have taken lapsed with it
		if err := c.Lines.Release(ctx, chain, req.CallID); err != nil {
			return contract.AuthorizeReply{}, err
		}
		return decide(deny(contract.RefusedExpired), authorizationDenied)
	}
	burst, err := c.Lines.Claim(ctx, chain, req.CallID, setupUntil.Sub(now))
	switch {
	case errors.Is(err, errLinesFull):
		return decide(deny(contract.RefusedLines), authorizationDenied)
	case errors.Is(err, errLinesUnconfigured):
		reply, derr := decide(deny(contract.RefusedLinesUnconfigured), authorizationDenied)
		if derr != nil {
			return reply, derr
		}
		return reply, err // logged by the caller; the consumer is answered
	case err != nil:
		return contract.AuthorizeReply{}, err
	}
	var carried bool
	authorized := func(g contract.GrantReply) Authorization {
		return Authorization{Hash: z.Hash, State: authorizationAuthorized, At: z.At,
			Reply: contract.AuthorizeReply{GrantReply: g, SetupUntil: setupUntil}}
	}
	granted, err := grantWith(ctx, eng, st, c, req, now, grantOpts{lines: chain, linesUntil: setupUntil,
		burst: &burst, decidedRead: true, decided: decided, letGo: letGo, authorized: authorized, carried: &carried})
	if err != nil {
		return contract.AuthorizeReply{}, err // still pending: the request asked again carries it on
	}
	if granted.Refused != "" {
		if err := c.Lines.Release(ctx, chain, req.CallID); err != nil {
			return contract.AuthorizeReply{}, err
		}
		return decide(contract.AuthorizeReply{GrantReply: granted}, authorizationDenied)
	}
	if err := c.holdLines(ctx, ref, req.CallID, chain, setupUntil, burst); err != nil {
		return contract.AuthorizeReply{}, err
	}
	reply := contract.AuthorizeReply{GrantReply: granted, SetupUntil: setupUntil}
	if carried { // decided in the write that stored the grant
		return reply, nil
	}
	return decide(reply, authorizationAuthorized)
}

// holdLines records the lines a call holds and until when.
func (c *Credit) holdLines(ctx context.Context, ref contract.AccountRef, callID string, chain []contract.AccountRef,
	until time.Time, burst bool,
) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, ok := c.accounts[ref]
	if !ok {
		return nil
	}
	call, ok := a.calls[callID]
	if !ok || slices.Equal(call.Lines, chain) && call.LeaseUntil.Equal(until) { // recorded with its grant
		return nil
	}
	next := *call
	if len(next.Lines) == 0 { // the line claimed says whether it is a burst call; a claim asked again keeps the first
		next.Burst = burst
	}
	next.Lines, next.LeaseUntil = chain, until
	if err := c.writes().putJournaled(ctx, next); err != nil {
		return err
	}
	*call = next
	return nil
}

// linesOf is what a call holds of lines, and until when; none for a call holding none.
func (c *Credit) linesOf(callID string) (contract.AccountRef, []contract.AccountRef, time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ref, _, call, ok := c.callOf(callID)
	if !ok || len(call.Lines) == 0 {
		return contract.AccountRef{}, nil, time.Time{}, false
	}
	return ref, call.Lines, call.LeaseUntil, true
}

// Renew holds a started session's lines for another SessionLease from now, on a sign of it (its answer, a grant, a
// usage line) once less than half of its lease is left: a session nothing is heard of gives its lines back.
func (c *Credit) Renew(ctx context.Context, callID string, now time.Time) error {
	ref, chain, until, ok := c.linesOf(callID)
	if !ok || until.Sub(now) >= c.Config.SessionLease/2 {
		return nil
	}
	if _, err := c.Lines.Claim(ctx, chain, callID, c.Config.SessionLease); err != nil { // a burst line stays one
		return fmt.Errorf("renew the lines of call %s: %w", callID, err)
	}
	return c.holdLines(ctx, ref, callID, chain, now.Add(c.Config.SessionLease), false) // holds its lines: its burst stands
}

// Finish lets go of the lines a session holds once it ended.
func (c *Credit) Finish(ctx context.Context, callID string) error {
	_, chain, _, ok := c.linesOf(callID)
	if !ok {
		return nil
	}
	return c.Lines.Release(ctx, chain, callID)
}
