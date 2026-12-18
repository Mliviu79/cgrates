// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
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

// beyondKey keeps how much of a usage line was past its metric's limits, which the line is charged a second time
// for at the card's burst price (contract.BurstDimension).
func beyondKey(ref contract.AccountRef, lineID string) string {
	return "beyond:" + ref.Tenant + ":" + ref.Account + ":" + lineID
}

// limitCaps reads a limit's Max and its Max plus Burst.
func limitCaps(l contract.Limit) (float64, float64, error) {
	limit, err := strconv.ParseFloat(string(l.Max), 64)
	if err != nil {
		return 0, 0, fmt.Errorf("limit max %q: %w", l.Max, err)
	}
	if l.Burst == "" {
		return limit, limit, nil
	}
	burst, err := strconv.ParseFloat(string(l.Burst), 64)
	if err != nil {
		return 0, 0, fmt.Errorf("limit burst %q: %w", l.Burst, err)
	}
	return limit, limit + burst, nil
}

// OnUsage counts a usage line against the limits of its account's plan on its metric (the line's dimension): a
// request's limit against the line alone, a call's against the call's lines, a day's, week's or cycle's against the
// lines that occurred in that period. Each line counts once, also when it is applied again. Crossing a warning
// percentage, reaching the limit and reaching the limit plus its burst tell the account's owner. The part of the line
// past the limit is kept, for the line to be charged a second time at the card's burst price; a call's duration line,
// once counted, stops its call's running time counting towards its call_seconds limits. The reservation the line
// names, if any, is let go once the line is counted. The holder counts a line through Count as it applies it, once it
// is priced and before its part past the limit is (limitBurstOf).
func (c *Credit) OnUsage(ctx context.Context, u contract.Usage) error {
	_, err := c.onUsage(ctx, u)
	return err
}

// onUsage is OnUsage, returning how much of the line this count found past the limits it newly counted it against.
func (c *Credit) onUsage(ctx context.Context, u contract.Usage) (float64, error) {
	count, err := strconv.ParseFloat(string(u.Count), 64)
	if err != nil {
		return 0, err
	}
	ref := contract.AccountRef{Tenant: u.Tenant, Account: u.Account}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return 0, err
	}
	if limitsOn(a, u.Dimension) { // a line no limit counts leaves what evaluate found of the account as it was
		c.dirty(ref)
	}
	beyond, err := c.countUsage(ctx, ref, a, u, count)
	if err != nil {
		return 0, err
	}
	if call, ok := a.calls[u.CallID]; ok && u.Dimension == contract.DimensionCallSeconds && !call.Counted {
		counted := *call
		counted.Counted = true
		if err := c.writes().put(ctx, counted); err != nil {
			return 0, err
		}
		*call = counted
	}
	if u.Reservation == "" {
		return beyond, nil
	}
	return beyond, c.Store.DropReservation(ctx, ref, u.Reservation)
}

// Count counts a usage line against its account's limits (OnUsage) and returns how much of it was past them when it
// was first counted: the most past any one of them. Counting it again changes nothing and returns the same. Each limit
// keeps what the line took past it with its count (CountLimit), and the line's answer is kept beside it: a line applied
// before (not first) reads that answer, whatever the account's limits are now, or keeps it now when a crash came
// between the counts and the answer. A line applied for the first time keeps it only when it took something past.
func (c *Credit) Count(ctx context.Context, u contract.Usage, first bool) (float64, error) {
	beyond, err := c.onUsage(ctx, u)
	if err != nil || (first && beyond <= 0) {
		return beyond, err
	}
	kept, _, err := c.Store.AddSpent(ctx, beyondKey(contract.AccountRef{Tenant: u.Tenant, Account: u.Account},
		u.LineID), "line", beyond, callLimitKept, c.Remember)
	if err != nil {
		return 0, fmt.Errorf("keep what %s took past its limits: %w", u.LineID, err)
	}
	return kept, nil
}

func (c *Credit) countUsage(ctx context.Context, ref contract.AccountRef, a *account, u contract.Usage,
	count float64) (float64, error) {
	if count <= 0 {
		return 0, nil
	}
	now := time.Now()
	beyond := 0.0
	ends := make(map[string]time.Time, 1) // the period end of each day, week or cycle limit's key
	for _, l := range a.settings.Limits {
		if l.Metric != u.Dimension {
			continue
		}
		limit, exhausted, err := limitCaps(l)
		if err != nil {
			return 0, err
		}
		notice := contract.Notice{V: contract.Version, Tenant: ref.Tenant, Account: ref.Account, Dimension: l.Metric,
			Period: l.Period, Limit: l.Max, Burst: l.Burst, At: now}
		var key string
		keep := callLimitKept
		switch l.Period {
		case contract.PeriodRequest:
			beyond = max(beyond, count-limit)
			notice.Percent, notice.Used, notice.Line = 100, string(u.Count), u.LineID
			for _, k := range []struct {
				kind string
				over bool
			}{{contract.NoticeLimitReached, count > limit}, {contract.NoticeLimitExhausted, count > exhausted}} {
				if !k.over {
					continue
				}
				notice.Kind = k.kind
				if err := c.Out.Notify(ctx, notice); err != nil {
					return 0, err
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
				return 0, err
			}
			key, keep = limitKey(ref, l, strconv.FormatInt(start.Unix(), 10)), max(end.Sub(now), 0)+2*24*time.Hour
			ends[key] = end
		}
		total, over, added, err := c.Store.CountLimit(ctx, key, u.LineID, count, limit, keep, c.Remember)
		if err != nil {
			return 0, fmt.Errorf("count %s against %s: %w", u.LineID, key, err)
		}
		if periodEnd, ok := ends[key]; ok {
			c.keepSpent(key, total, periodEnd)
		}
		beyond = max(beyond, over)
		if !added {
			continue
		}
		before := total - count
		notice.Used = strconv.FormatFloat(total, 'f', -1, 64)
		crossed := func(mark float64) bool { return before < mark && total >= mark }
		for _, pct := range l.WarnAt {
			if crossed(limit * float64(pct) / 100) {
				notice.Kind, notice.Percent = contract.NoticeLimitWarning, pct
				if err := c.Out.Notify(ctx, notice); err != nil {
					return 0, err
				}
			}
		}
		for _, k := range []struct {
			kind string
			mark float64
		}{{contract.NoticeLimitReached, limit}, {contract.NoticeLimitExhausted, exhausted}} {
			if crossed(k.mark) {
				notice.Kind, notice.Percent = k.kind, 100
				if err := c.Out.Notify(ctx, notice); err != nil {
					return 0, err
				}
			}
		}
	}
	return max(beyond, 0), nil
}

// callSecondsLeft is what the account's call_seconds limits of a day, week or cycle have left of their Max plus Burst
// at now: less their counted usage and the time each call not counted yet (its duration line has not come) spent
// since its answer within the period, and with granted also the time each call's grants hold that it has not spent
// yet. ok is false with no such limit.
func (c *Credit) callSecondsLeft(ctx context.Context, ref contract.AccountRef, a *account, now time.Time,
	granted bool) (float64, bool, error) {
	left, ok := math.Inf(1), false
	for _, l := range a.settings.Limits {
		if l.Metric != contract.DimensionCallSeconds || l.Period == contract.PeriodRequest ||
			l.Period == contract.PeriodCall {
			continue
		}
		_, exhausted, err := limitCaps(l)
		if err != nil {
			return 0, false, err
		}
		start, end, err := budgetWindow(l.Period, a.settings.TimeZone, a.settings.Anchor, a.settings.Cycle, now)
		if err != nil {
			return 0, false, err
		}
		used, err := c.spentOf(ctx, limitKey(ref, l, strconv.FormatInt(start.Unix(), 10)), end)
		if err != nil {
			return 0, false, err
		}
		for _, call := range a.calls {
			used += call.uncountedSeconds(start, now, granted)
		}
		left, ok = min(left, exhausted-used), true
	}
	return left, ok, nil
}

// callLimitPrep is, for each of the account's call_seconds limits of a day, week or cycle, its period and what it has
// left at now past what every call's grants hold, and how many of the account's calls are answered and under way
// (each adds a second a second at most).
func (c *Credit) callLimitPrep(ctx context.Context, ref contract.AccountRef, a *account, now time.Time) ([]limitPrep,
	float64, error) {
	var limits []limitPrep
	for _, l := range a.settings.Limits {
		if l.Metric != contract.DimensionCallSeconds || l.Period == contract.PeriodRequest ||
			l.Period == contract.PeriodCall {
			continue
		}
		_, exhausted, err := limitCaps(l)
		if err != nil {
			return nil, 0, err
		}
		start, end, err := budgetWindow(l.Period, a.settings.TimeZone, a.settings.Anchor, a.settings.Cycle, now)
		if err != nil {
			return nil, 0, err
		}
		used, err := c.spentOf(ctx, limitKey(ref, l, strconv.FormatInt(start.Unix(), 10)), end)
		if err != nil {
			return nil, 0, err
		}
		for _, call := range a.calls {
			used += call.uncountedSeconds(start, now, true)
		}
		limits = append(limits, limitPrep{start: start, end: end, granted: exhausted - used})
	}
	growth := 0.0
	for _, call := range a.calls {
		if !call.Counted && !call.AnsweredAt.IsZero() && call.EndedAt.IsZero() {
			growth++
		}
	}
	return limits, growth, nil
}

// uncountedSeconds is the time the call spent since its answer and since from, until it ended or now, while its
// duration line has not counted; with granted, also the time its grants hold that it has not spent yet.
func (call *Call) uncountedSeconds(from, now time.Time, granted bool) float64 {
	if call.Counted {
		return 0
	}
	used := call.spentSeconds(from, now)
	if granted {
		used += call.aheadSeconds(from, now)
	}
	return used
}

// callLimitLeft is what the account's call_seconds limit per call has left of its Max plus Burst for a call at now,
// with granted past what the call's grants hold too; ok is false with no such limit.
func callLimitLeft(a *account, call *Call, now time.Time, granted bool) (float64, bool, error) {
	for _, l := range a.settings.Limits {
		if l.Metric != contract.DimensionCallSeconds || l.Period != contract.PeriodCall {
			continue
		}
		_, exhausted, err := limitCaps(l)
		if err != nil {
			return 0, false, err
		}
		return exhausted - call.uncountedSeconds(time.Time{}, now, granted), true, nil
	}
	return 0, false, nil
}

// stopLimited stops the account's running calls that spent their call_seconds limit per call, Max plus Burst, once.
func (c *Credit) stopLimited(ctx context.Context, a *account, now time.Time) error {
	for id := range a.limitStopped {
		if _, ok := a.calls[id]; !ok {
			delete(a.limitStopped, id)
		}
	}
	var errs []error
	for id, call := range a.calls {
		if !call.EndedAt.IsZero() || a.limitStopped[id] {
			continue
		}
		left, ok, err := callLimitLeft(a, call, now, false)
		if err != nil || !ok || left > 0 {
			errs = append(errs, err)
			continue
		}
		if err := c.Out.Command(ctx, call.Account, id, CmdStop, contract.RefusedLimit); err != nil {
			errs = append(errs, err)
			continue
		}
		a.limitStopped[id] = true
	}
	return errors.Join(errs...)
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

// Reserve holds a quantity of a metric on an account if every limit of the metric in its plan has room for it (its
// Max plus its Burst): a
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
	c.dirty(ref)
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
		_, left, err := limitCaps(l)
		if err != nil {
			return reply, err
		}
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
	ref := contract.AccountRef{Tenant: req.Tenant, Account: req.Account}
	c.mu.Lock()
	c.dirty(ref)
	defer c.mu.Unlock()
	return c.Store.DropReservation(ctx, ref, req.ID)
}

// limitsOn says whether any of the account's limits counts dimension.
func limitsOn(a *account, dimension string) bool {
	for _, l := range a.settings.Limits {
		if l.Metric == dimension {
			return true
		}
	}
	return false
}
