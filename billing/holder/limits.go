// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// callLimitKept is how long a call's usage of a limited metric is kept after its last line: longer than any call.
const callLimitKept = 7 * 24 * time.Hour

// limitKey names the usage of a limited metric in one call or one period, beside the budgets' spend.
func limitKey(ref contract.AccountRef, l contract.Limit, within string) string {
	return "limit:" + ref.Tenant + ":" + ref.Account + ":" + l.Metric + ":" + l.Period + ":" + within
}

// OnUsage counts a usage line against the limits of its account's plan on its metric (the line's dimension): a
// request's limit against the line alone, a call's against the call's lines, a day's, week's or cycle's against the
// lines that occurred in that period. Each line counts once, also when it is applied again. Crossing a warning
// percentage, or reaching the limit, tells the account's owner; nothing is stopped. The reservation the line names,
// if any, is let go once the line is counted.
func (c *Credit) OnUsage(ctx context.Context, u contract.Usage) error {
	count, err := strconv.ParseFloat(string(u.Count), 64)
	if err != nil {
		return err
	}
	ref := contract.AccountRef{Tenant: u.Tenant, Account: u.Account}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return err
	}
	if err := c.countUsage(ctx, ref, a, u, count); err != nil {
		return err
	}
	if u.Reservation == "" {
		return nil
	}
	return c.Store.DropReservation(ctx, ref, u.Reservation)
}

func (c *Credit) countUsage(ctx context.Context, ref contract.AccountRef, a *account, u contract.Usage,
	count float64) error {
	if count <= 0 {
		return nil
	}
	now := time.Now()
	for _, l := range a.settings.Limits {
		if l.Metric != u.Dimension {
			continue
		}
		limit, err := strconv.ParseFloat(string(l.Max), 64)
		if err != nil {
			return fmt.Errorf("limit max %q: %w", l.Max, err)
		}
		notice := contract.Notice{V: contract.Version, Tenant: ref.Tenant, Account: ref.Account, Dimension: l.Metric,
			Period: l.Period, Limit: l.Max, At: now}
		var key string
		keep := callLimitKept
		switch l.Period {
		case contract.PeriodRequest:
			if count > limit {
				notice.Kind, notice.Percent, notice.Used, notice.Line = contract.NoticeLimitReached, 100,
					string(u.Count), u.LineID
				if err := c.Out.Notify(ctx, notice); err != nil {
					return err
				}
			}
			continue
		case contract.PeriodCall:
			if u.CallID == "" {
				continue // a line of no call is in no call's limit
			}
			key, notice.CallID = limitKey(ref, l, u.CallID), u.CallID
		default:
			start, end, err := budgetWindow(l.Period, a.settings.TimeZone, a.settings.Anchor, a.settings.Cycle,
				u.OccurredAt)
			if err != nil {
				return err
			}
			key, keep = limitKey(ref, l, strconv.FormatInt(start.Unix(), 10)), max(end.Sub(now), 0)+2*24*time.Hour
		}
		total, added, err := c.Store.AddSpent(ctx, key, u.LineID, count, keep, spentSeenFor)
		if err != nil {
			return fmt.Errorf("count %s against %s: %w", u.LineID, key, err)
		}
		if !added {
			continue
		}
		notice.Used = strconv.FormatFloat(total, 'f', -1, 64)
		crossed := func(mark float64) bool { return total-count < mark && total >= mark }
		for _, pct := range l.WarnAt {
			if crossed(limit * float64(pct) / 100) {
				notice.Kind, notice.Percent = contract.NoticeLimitWarning, pct
				if err := c.Out.Notify(ctx, notice); err != nil {
					return err
				}
			}
		}
		if crossed(limit) {
			notice.Kind, notice.Percent = contract.NoticeLimitReached, 100
			if err := c.Out.Notify(ctx, notice); err != nil {
				return err
			}
		}
	}
	return nil
}

// Reservation is a quantity of a metric held against the limits (Keys, the usage each counts in) it was reserved
// under, until it is used, released or lapses; Remaining and Period are what its reply said.
type Reservation struct {
	Metric    string    `json:"metric"`
	Keys      []string  `json:"keys"`
	Quantity  float64   `json:"quantity"`
	Until     time.Time `json:"until"`
	Remaining string    `json:"remaining,omitempty"`
	Period    string    `json:"period,omitempty"`
}

// Reserve holds a quantity of a metric on an account if every limit of the metric in its plan has room for it: a
// limit per usage line against the quantity alone, a call's (when the request names the call) and a period's
// against what was used and is held in it, now. Asking again with a reservation's id answers as before.
func (c *Credit) Reserve(ctx context.Context, req *contract.ReserveRequest, now time.Time) (contract.ReserveReply,
	error) {
	reply := contract.ReserveReply{V: contract.Version}
	qty, err := strconv.ParseFloat(string(req.Quantity), 64)
	if err != nil {
		return reply, err
	}
	ref := contract.AccountRef{Tenant: req.Tenant, Account: req.Account}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return reply, err
	}
	held, err := c.Store.Reservations(ctx, ref)
	if err != nil {
		return reply, err
	}
	holding := map[string]float64{}
	for id, r := range held {
		if !now.Before(r.Until) {
			continue // lapsed
		}
		if id == req.ID {
			return contract.ReserveReply{V: contract.Version, Allowed: true,
				Remaining: contract.Decimal(r.Remaining), Period: r.Period, ValidUntil: r.Until}, nil
		}
		for _, k := range r.Keys {
			holding[k] += r.Quantity
		}
	}
	format := func(v float64) contract.Decimal { return contract.Decimal(strconv.FormatFloat(max(v, 0), 'f', -1, 64)) }
	var keys []string
	tightest, period := math.Inf(1), ""
	for _, l := range a.settings.Limits {
		if l.Metric != req.Metric {
			continue
		}
		limit, err := strconv.ParseFloat(string(l.Max), 64)
		if err != nil {
			return reply, fmt.Errorf("limit max %q: %w", l.Max, err)
		}
		left := limit
		switch l.Period {
		case contract.PeriodRequest:
		case contract.PeriodCall:
			if req.CallID == "" {
				continue // no call: no call's limit to hold against
			}
			key := limitKey(ref, l, req.CallID)
			used, err := c.Store.Spent(ctx, key)
			if err != nil {
				return reply, err
			}
			left -= used + holding[key]
			keys = append(keys, key)
		default:
			start, _, err := budgetWindow(l.Period, a.settings.TimeZone, a.settings.Anchor, a.settings.Cycle, now)
			if err != nil {
				return reply, err
			}
			key := limitKey(ref, l, strconv.FormatInt(start.Unix(), 10))
			used, err := c.Store.Spent(ctx, key)
			if err != nil {
				return reply, err
			}
			left -= used + holding[key]
			keys = append(keys, key)
		}
		if qty > left {
			reply.Refused, reply.Remaining, reply.Period = contract.RefusedLimit, format(left), l.Period
			return reply, nil
		}
		if left-qty < tightest {
			tightest, period = left-qty, l.Period
		}
	}
	reply.Allowed = true
	if period == "" {
		return reply, nil // no limit counts the metric: nothing to hold
	}
	reply.Remaining, reply.Period, reply.ValidUntil = format(tightest), period, now.Add(contract.ReservationLapse)
	if len(keys) == 0 {
		return reply, nil // only a limit per line: nothing runs up
	}
	return reply, c.Store.PutReservation(ctx, ref, req.ID, Reservation{Metric: req.Metric, Keys: keys,
		Quantity: qty, Until: reply.ValidUntil, Remaining: string(reply.Remaining), Period: period})
}

// Release lets go of a reservation no line will use; an unknown one is already gone.
func (c *Credit) Release(ctx context.Context, req *contract.ReleaseRequest) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Store.DropReservation(ctx, contract.AccountRef{Tenant: req.Tenant, Account: req.Account}, req.ID)
}
