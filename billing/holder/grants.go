// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
// req.Rate is read only for a call it does not hold yet: without one such a call is refused with errNotHeld. A request
// repeated with other content than its first is refused as invalid, with ErrGrantReused.
func (c *Credit) Grant(ctx context.Context, req *contract.GrantRequest, now time.Time) (contract.GrantReply, error) {
	return c.grant(ctx, req, now, grantOpts{})
}

// grantOpts is what the one asking a grant knows already, so the grant does not read it again.
type grantOpts struct {
	// unheld: the call was found neither held nor let go an instant before (its first grant asked without a rate);
	// it is not looked for among the calls let go again: one that is held meanwhile is found held
	unheld bool
	// stamp is the call's stamp as just read or made, for its parent
	stamp *Stamp
	// lines and linesUntil are recorded on the call with a grant that is not refused (Authorize)
	lines      []contract.AccountRef
	linesUntil time.Time
}

func (c *Credit) grant(ctx context.Context, req *contract.GrantRequest, now time.Time, o grantOpts,
) (contract.GrantReply, error) {
	ref := contract.AccountRef{Tenant: req.Tenant, Account: req.Account}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return contract.GrantReply{}, err
	}
	var rate float64
	hash, err := grantHash(req)
	if err != nil {
		return contract.GrantReply{}, err
	}
	call, known := a.calls[req.CallID]
	if known {
		if reply, ok := call.Grants[req.Seq]; ok {
			if was, ok := call.GrantHashes[req.Seq]; ok && was != hash {
				return contract.GrantReply{V: contract.Version, Refused: contract.RefusedInvalid},
					fmt.Errorf("%w: grant %s/%d", ErrGrantReused, req.CallID, req.Seq)
			}
			return reply, nil
		}
		rate = call.Rate // the rate stamped on the call, or estimated at its first grant
	} else {
		// a call let go keeps its grants' answers for the replay window: a late repeat gets its answer
		var kept *Decision
		if !o.unheld {
			if kept, err = c.Store.Decided(ctx, ref, req.CallID, req.Seq); err != nil {
				return contract.GrantReply{}, err
			}
		}
		if kept != nil {
			if kept.Hash != hash {
				return contract.GrantReply{V: contract.Version, Refused: contract.RefusedInvalid},
					fmt.Errorf("%w: grant %s/%d", ErrGrantReused, req.CallID, req.Seq)
			}
			return kept.Reply, nil
		}
		if req.Rate == "" {
			return contract.GrantReply{}, errNotHeld
		}
		if rate, err = strconv.ParseFloat(string(req.Rate), 64); err != nil {
			return contract.GrantReply{}, fmt.Errorf("rate: %w", err)
		}
		call = &Call{CallID: req.CallID, Account: ref, Resources: req.Resources, Rate: rate}
		if req.WholesaleRate != "" {
			if call.WholesaleRate, err = strconv.ParseFloat(string(req.WholesaleRate), 64); err != nil {
				return contract.GrantReply{}, fmt.Errorf("wholesale_rate: %w", err)
			}
		}
		if o.stamp != nil {
			call.Parent = o.stamp.Parent
		} else if call.Parent, err = c.stampedParent(ctx, a, req.CallID); err != nil {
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
	// what the call takes per second is its call time rate, or what the account's calls took per second when more
	rate = callRate(a, &Call{Rate: rate})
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
	next.GrantHashes = make(map[int]string, len(call.GrantHashes)+1)
	for k, v := range call.GrantHashes {
		next.GrantHashes[k] = v
	}
	next.GrantHashes[req.Seq] = hash
	if reply.Refused == "" && len(o.lines) != 0 {
		next.Lines, next.LeaseUntil = o.lines, o.linesUntil
	}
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

// errNotHeld is a grant asked without a rate for a call the credit does not hold: its cards price it first (grant).
var errNotHeld = errors.New("call not held")

// ErrGrantReused is a grant request asked again under the same call and sequence with other content.
var ErrGrantReused = errors.New("grant asked again with other content")

// grantHash is the content of a grant request as its caller asked it: the fields the holder fills in when it prices a
// call (card version, rates) are not part of it.
func grantHash(req *contract.GrantRequest) (string, error) {
	b, err := json.Marshal(struct {
		Tenant      string              `json:"tenant"`
		Account     string              `json:"account"`
		Resources   []contract.Resource `json:"resources,omitempty"`
		Models      []string            `json:"models,omitempty"`
		WantSeconds int                 `json:"want_seconds"`
	}{req.Tenant, req.Account, req.Resources, req.Models, req.WantSeconds})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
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
