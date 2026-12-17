// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// Grant answers a request for call time. The time granted is held from the account until it is spent or released;
// the call's usage lines settle what it really cost. A repeated request gets the reply it got before. A call the
// credit holds already is granted at the rate it holds (stamped at its answer, else estimated at its first grant):
// req.Rate is read only for a call it does not hold yet.
func (c *Credit) Grant(ctx context.Context, req *contract.GrantRequest, now time.Time) (contract.GrantReply, error) {
	ref := contract.AccountRef{Tenant: req.Tenant, Account: req.Account}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return contract.GrantReply{}, err
	}
	var rate float64
	call, known := a.calls[req.CallID]
	if known {
		if reply, ok := call.Grants[req.Seq]; ok {
			return reply, nil
		}
		rate = call.Rate // the rate stamped on the call, or estimated at its first grant
	} else {
		if rate, err = strconv.ParseFloat(string(req.Rate), 64); err != nil {
			return contract.GrantReply{}, fmt.Errorf("rate: %w", err)
		}
		call = &Call{CallID: req.CallID, Account: ref, Resources: req.Resources, Rate: rate}
		if req.WholesaleRate != "" {
			if call.WholesaleRate, err = strconv.ParseFloat(string(req.WholesaleRate), 64); err != nil {
				return contract.GrantReply{}, fmt.Errorf("wholesale_rate: %w", err)
			}
		}
		if call.Parent, err = c.stampedParent(ctx, a, req.CallID); err != nil {
			return contract.GrantReply{}, err
		}
	}
	a.lastRate = max(a.lastRate, rate)
	reply := contract.GrantReply{V: contract.Version}
	// the call's parent is the one stamped on it, not the account's parent of today: it pays the call's wholesale
	// part, so its credit is what the grant is checked against
	parent := payerOf(a, call)
	parentOwn := StateHealthy
	if parent != nil {
		if parentOwn, err = c.ownOf(ctx, *parent, now); err != nil {
			return contract.GrantReply{}, err
		}
	}
	org, camps, credit, err := c.evaluate(ctx, ref, a, now)
	if err != nil {
		return contract.GrantReply{}, err
	}
	avail := org.avail
	for _, id := range keysOf(call.Resources) {
		if s, ok := camps[id]; ok {
			avail = min(avail, s.avail)
		}
	}
	seconds := int(math.Floor(avail / rate))
	creditSeconds := int(math.Floor(credit / rate))
	if parent != nil && call.WholesaleRate > 0 {
		pa, err := c.account(ctx, *parent)
		if err != nil {
			return contract.GrantReply{}, err
		}
		parentOrg, _, parentCredit, err := c.evaluate(ctx, *parent, pa, now)
		if err != nil {
			return contract.GrantReply{}, err
		}
		seconds = min(seconds, int(math.Floor(parentOrg.avail/call.WholesaleRate)))
		creditSeconds = min(creditSeconds, int(math.Floor(parentCredit/call.WholesaleRate)))
	}
	limitSeconds, err := c.limitSeconds(ctx, ref, a, call, now)
	if err != nil {
		return contract.GrantReply{}, err
	}
	next := *call
	switch {
	case a.settings.Status != contract.AccountActive:
		reply.Refused = contract.RefusedSuspended
	case parentOwn == StateExhausted || creditSeconds <= 0:
		reply.Refused = contract.RefusedInsufficientCredit
	case limitSeconds <= 0:
		reply.Refused = contract.RefusedLimit
	case seconds <= 0:
		reply.Refused = contract.RefusedBudget
	default:
		// one grant covers the account's typical call at most: the low threshold counts one such grant per call
		granted := min(seconds, req.WantSeconds, limitSeconds, int(math.Ceil(c.window(a))))
		from := now
		if call.GrantedUntil.After(now) {
			from = call.GrantedUntil
		}
		reply.GrantID = req.CallID + "/" + strconv.Itoa(req.Seq)
		reply.GrantedSeconds = granted
		reply.ValidUntil = from.Add(time.Duration(granted) * time.Second)
		// final only when the credit or a limit ran short, not when the grant covers one typical call
		reply.Final = granted < min(req.WantSeconds, int(math.Ceil(c.window(a))))
		next.GrantedUntil = reply.ValidUntil
		if next.GrantedFrom.IsZero() {
			next.GrantedFrom = from
			if next.AnsweredAt.IsZero() {
				next.SetupUntil = from.Add(c.Config.SetupWindow)
			}
		}
	}
	next.Grants = make(map[int]contract.GrantReply, len(call.Grants)+1)
	for k, v := range call.Grants {
		next.Grants[k] = v
	}
	next.Grants[req.Seq] = reply
	if err := c.Store.PutCall(ctx, next); err != nil {
		return contract.GrantReply{}, err
	}
	*call = next
	a.calls[req.CallID] = call
	c.calls.put(ref, call)
	if err := c.refresh(ctx, ref, now); err != nil {
		return reply, err // the grant stands; the state is pushed again on the next tick
	}
	return reply, nil
}

// Report releases what is left of a call's grants when the call says it is done with them.
func (c *Credit) Report(ctx context.Context, rep *contract.GrantReport, now time.Time) error {
	if !rep.Final {
		return nil // the call keeps its grant; its usage lines settle what it used
	}
	// a grant id is its call's id, which may itself hold '/', then "/<seq>"
	callID := rep.GrantID
	if i := strings.LastIndex(rep.GrantID, "/"); i >= 0 {
		callID = rep.GrantID[:i]
	}
	if callID != rep.CallID {
		return fmt.Errorf("%w: grant %s is not of call %s", contract.ErrInvalid, rep.GrantID, rep.CallID)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	ref, _, call, ok := c.callOf(rep.CallID)
	if !ok {
		return nil
	}
	if rep.Accounts != nil && !slices.Contains(rep.Accounts, ref.Account) {
		return fmt.Errorf("%w: grant %s is not of the reporter's accounts", contract.ErrInvalid, rep.GrantID)
	}
	next := *call
	next.GrantedUntil = now
	if next.EndedAt.IsZero() { // the call's last report: it ended
		next.EndedAt = now
	}
	if err := c.Store.PutCall(ctx, next); err != nil {
		return err
	}
	*call = next
	return c.refresh(ctx, ref, now)
}

// Holds reports whether the credit holds the call on the account: a grant for it needs no rate (see Grant).
func (c *Credit) Holds(ref contract.AccountRef, callID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, ok := c.accounts[ref]
	if !ok {
		return false
	}
	_, ok = a.calls[callID]
	return ok
}

// limitSeconds is the call time the account's call_seconds limits (per call, and of a day, week or cycle) still allow
// the call past what its grants, and the other calls' grants, hold already, their Burst included; math.MaxInt with no
// such limit.
func (c *Credit) limitSeconds(ctx context.Context, ref contract.AccountRef, a *account, call *Call,
	now time.Time) (int, error) {
	left := math.Inf(1)
	period, ok, err := c.callSecondsLeft(ctx, ref, a, now, true)
	if err != nil {
		return 0, err
	}
	if ok {
		left = period
	}
	perCall, ok, err := callLimitLeft(a, call, now, true)
	if err != nil {
		return 0, err
	}
	if ok {
		left = min(left, perCall)
	}
	if math.IsInf(left, 1) {
		return math.MaxInt, nil
	}
	return int(math.Floor(left)), nil
}
