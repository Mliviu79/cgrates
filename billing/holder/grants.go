// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// Grant answers a request for call time. The time granted is held from the account until it is spent or released;
// the call's usage lines settle what it really cost. A repeated request gets the reply it got before.
func (c *Credit) Grant(ctx context.Context, req *contract.GrantRequest, now time.Time) (contract.GrantReply, error) {
	rate, err := strconv.ParseFloat(string(req.Rate), 64)
	if err != nil {
		return contract.GrantReply{}, fmt.Errorf("rate: %w", err)
	}
	ref := contract.AccountRef{Tenant: req.Tenant, Account: req.Account}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return contract.GrantReply{}, err
	}
	call, known := a.calls[req.CallID]
	if known {
		if reply, ok := call.Grants[req.Seq]; ok {
			return reply, nil
		}
	} else {
		call = &Call{CallID: req.CallID, Account: ref, Rate: rate}
		if req.IncludedRate != "" {
			if call.IncludedRate, err = strconv.ParseFloat(string(req.IncludedRate), 64); err != nil {
				return contract.GrantReply{}, fmt.Errorf("included_rate: %w", err)
			}
		}
		if req.WholesaleRate != "" {
			if call.WholesaleRate, err = strconv.ParseFloat(string(req.WholesaleRate), 64); err != nil {
				return contract.GrantReply{}, fmt.Errorf("wholesale_rate: %w", err)
			}
		}
	}
	reply := contract.GrantReply{V: contract.Version}
	parentOwn := StateHealthy
	if a.parent != nil {
		if parentOwn, err = c.ownOf(ctx, *a.parent, now); err != nil {
			return contract.GrantReply{}, err
		}
	}
	avail, _, _, pool := c.available(ref, a, now)
	seconds := grantable(avail, rate, call.IncludedRate, pool)
	if a.parent != nil && call.WholesaleRate > 0 {
		parentAvail, _, _, _ := c.available(*a.parent, c.accounts[*a.parent], now)
		seconds = min(seconds, int(math.Floor(parentAvail/call.WholesaleRate)))
	}
	switch {
	case a.settings.Status != contract.AccountActive:
		reply.Refused = contract.RefusedSuspended
	case parentOwn == StateExhausted || seconds <= 0:
		reply.Refused = contract.RefusedInsufficientCredit
	default:
		granted := min(seconds, req.WantSeconds)
		from := now
		if call.GrantedUntil.After(now) {
			from = call.GrantedUntil
		}
		reply.GrantID = req.CallID + "/" + strconv.Itoa(req.Seq)
		reply.GrantedSeconds = granted
		reply.ValidUntil = from.Add(time.Duration(granted) * time.Second)
		reply.Final = granted < req.WantSeconds
		call.GrantedUntil = reply.ValidUntil
	}
	next := *call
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
	if err := c.refresh(ctx, ref, now); err != nil {
		return reply, err // the grant stands; the state is pushed again on the next tick
	}
	return reply, nil
}

// grantable is how many seconds of a call avail and pool cover: while the included seconds in pool last a second
// costs rate less included, then the whole rate.
func grantable(avail, rate, included, pool float64) int {
	if included <= 0 || pool <= 0 {
		return int(math.Floor(avail / rate))
	}
	net := rate - included
	if net > 0 && avail < net*pool {
		return int(math.Floor(avail / net))
	}
	rest := max(0, avail-net*pool)
	return int(math.Floor(pool + rest/rate))
}

// Report releases what is left of a call's grants when the call says it is done with them.
func (c *Credit) Report(ctx context.Context, rep *contract.GrantReport, now time.Time) error {
	if !rep.Final {
		return nil // the call keeps its grant; its usage lines settle what it used
	}
	callID, _, _ := strings.Cut(rep.GrantID, "/")
	if callID != rep.CallID {
		return fmt.Errorf("grant %s is not of call %s", rep.GrantID, rep.CallID)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for ref, a := range c.accounts {
		call, ok := a.calls[rep.CallID]
		if !ok {
			continue
		}
		next := *call
		next.GrantedUntil = now
		if err := c.Store.PutCall(ctx, next); err != nil {
			return err
		}
		*call = next
		return c.refresh(ctx, ref, now)
	}
	return nil
}
