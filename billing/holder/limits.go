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
	_, err := c.onUsage(ctx, u, nil)
	return err
}

// onUsage is OnUsage, returning how much of the line this count found past the limits it newly counted it against.
// The budgets of charges, the line's charges so far, are counted in the same write.
func (c *Credit) onUsage(ctx context.Context, u contract.Usage, charges []contract.Charge) (float64, error) {
	count, err := strconv.ParseFloat(string(u.Count), 64)
	if err != nil {
		return 0, err
	}
	ref := contract.AccountRef{Tenant: u.Tenant, Account: u.Account}
	// the account's limits and the charges' budgets are read under the lock; the usage has happened (it is never
	// refused), so the counts are written outside it, in one write, the totals they return kept under it again and
	// the notices sent after
	c.mu.Lock()
	a, err := c.account(ctx, ref)
	if err != nil {
		c.mu.Unlock()
		return 0, err
	}
	settings, limited := a.settings, limitsOn(a, u.Dimension)
	if limited { // a line no limit counts leaves what evaluate found of the account as it was
		c.dirty(ref)
	}
	uses, err := c.chargeCounts(ctx, charges)
	c.mu.Unlock()
	if err != nil {
		return 0, err
	}
	now := time.Now()
	limits, err := c.limitCounts(ref, settings, u, count, now)
	if err != nil {
		return 0, err
	}
	counters := append(limits.counts, countersOf(uses, now)...)
	got, err := c.Store.Count(ctx, counters, c.Remember)
	if err != nil {
		return 0, fmt.Errorf("count %s against its limits and budgets: %w", u.LineID, err)
	}
	beyond, kept, notices := limitResults(u, count, limits, got[:len(limits.counts)])
	charged := got[len(limits.counts):]
	c.mu.Lock()
	for _, k := range kept {
		c.keepSpent(k.key, k.total, k.end)
	}
	c.keepCharged(uses, charged)
	if c.counted == nil {
		c.counted = make(map[string]struct{})
	}
	for _, ch := range charges {
		if ch.Billed {
			c.counted[ch.Key] = struct{}{}
		}
	}
	if limited {
		c.dirty(ref)
	}
	if u.Reservation != "" { // the line is counted: what it held is used, no longer held
		if a, ok := c.accounts[ref]; ok && a.reserved != nil {
			a.reserved.drop(u.Reservation)
		}
	}
	done, err := c.markCounted(ctx, ref, u)
	c.mu.Unlock()
	if err != nil {
		return 0, err
	}
	if err := wait(ctx, done); err != nil {
		return 0, err
	}
	// the line is counted: its reservation goes before the notices, so a notice that fails holds nothing back
	if u.Reservation != "" {
		if err := c.Store.DropReservation(ctx, ref, u.Reservation); err != nil {
			return 0, err
		}
	}
	if err := c.notifyAll(ctx, append(notices, chargeNotices(uses, charged, now)...)); err != nil {
		return 0, err
	}
	return beyond, nil
}

// markCounted marks the usage's call counted once its call_seconds line is counted, returning the call's write to wait
// for after the lock (nil for none). A call whose last write failed is written again. Callers hold c.mu.
func (c *Credit) markCounted(ctx context.Context, ref contract.AccountRef, u contract.Usage) (<-chan error, error) {
	if u.Dimension != contract.DimensionCallSeconds {
		return nil, nil
	}
	a, err := c.account(ctx, ref)
	if err != nil {
		return nil, err
	}
	call, ok := a.calls[u.CallID]
	if !ok || call.Counted && !c.writes().unstored(u.CallID) {
		return nil, nil
	}
	counted := *call
	counted.Counted = true
	*call = counted
	return c.writes().enqueue(callWrite{call: counted}), nil
}

// spentTotal is a day, week or cycle limit's count as CountLimit returned it, kept until its period ends.
type spentTotal struct {
	key   string
	total float64
	end   time.Time
}

// Count counts a usage line against its account's limits (OnUsage) and returns how much of it was past them when it
// was first counted: the most past any one of them. Counting it again changes nothing and returns the same. Each limit
// keeps what the line took past it with its count (CountLimit), and the line's answer is kept beside it: a line applied
// before (not first) reads that answer, whatever the account's limits are now, or keeps it now when a crash came
// between the counts and the answer. A line applied for the first time keeps it only when it took something past.
func (c *Credit) Count(ctx context.Context, u contract.Usage, first bool, charges []contract.Charge) (float64, error) {
	beyond, err := c.onUsage(ctx, u, charges)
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

// lineLimits are the counts of a line against its account's limits on its dimension: each limit, and the counter
// counts holds for it (at, -1 for a request's limit, which the line alone is measured against).
type lineLimits struct {
	each   []lineLimit
	counts []Counter
}

type lineLimit struct {
	l                contract.Limit
	limit, exhausted float64
	notice           contract.Notice
	end              time.Time
	at               int
}

// limitCounts finds the counters the line counts in, one per limit of its dimension; none for a count of nothing.
func (c *Credit) limitCounts(ref contract.AccountRef, settings Settings, u contract.Usage, count float64,
	now time.Time) (lineLimits, error) {
	var out lineLimits
	if count <= 0 {
		return out, nil
	}
	for _, l := range settings.Limits {
		if l.Metric != u.Dimension {
			continue
		}
		limit, exhausted, err := limitCaps(l)
		if err != nil {
			return out, err
		}
		k := lineLimit{l: l, limit: limit, exhausted: exhausted, at: -1, notice: contract.Notice{V: contract.Version,
			Tenant: ref.Tenant, Account: ref.Account, Dimension: l.Metric, Period: l.Period, Limit: l.Max,
			Burst: l.Burst, At: now}}
		var key string
		keep := callLimitKept
		switch l.Period {
		case contract.PeriodRequest:
			out.each = append(out.each, k)
			continue
		case contract.PeriodCall:
			if u.CallID == "" {
				continue // a line of no call is in no call's limit
			}
			key, k.notice.CallID = limitKey(ref, l, u.CallID), u.CallID
		default:
			start, periodEnd, err := budgetWindow(l.Period, settings.TimeZone, settings.Anchor, settings.Cycle,
				u.OccurredAt)
			if err != nil {
				return out, err
			}
			key, keep, k.end = limitKey(ref, l, strconv.FormatInt(start.Unix(), 10)),
				max(periodEnd.Sub(now), 0)+2*24*time.Hour, periodEnd
		}
		k.at = len(out.counts)
		out.counts = append(out.counts, Counter{Key: key, By: u.LineID, Amount: count, Limit: &k.limit, Keep: keep})
		out.each = append(out.each, k)
	}
	return out, nil
}

// limitResults is what the line's limit counts found: how much of it was past them, the totals to keep and the
// notices to send.
func limitResults(u contract.Usage, count float64, ls lineLimits,
	got []Counted) (float64, []spentTotal, []contract.Notice) {
	beyond := 0.0
	var kept []spentTotal
	var notices []contract.Notice
	for _, k := range ls.each {
		notice := k.notice
		if k.at < 0 { // a request's limit: the line alone
			beyond = max(beyond, count-k.limit)
			notice.Percent, notice.Used, notice.Line = 100, string(u.Count), u.LineID
			for _, r := range []struct {
				kind string
				over bool
			}{{contract.NoticeLimitReached, count > k.limit}, {contract.NoticeLimitExhausted, count > k.exhausted}} {
				if r.over {
					notice.Kind = r.kind
					notices = append(notices, notice)
				}
			}
			continue
		}
		total := got[k.at].Total
		if !k.end.IsZero() {
			kept = append(kept, spentTotal{ls.counts[k.at].Key, total, k.end})
		}
		beyond = max(beyond, got[k.at].Over)
		if !got[k.at].Added {
			continue
		}
		before := total - count
		notice.Used = strconv.FormatFloat(total, 'f', -1, 64)
		crossed := func(mark float64) bool { return before < mark && total >= mark }
		for _, pct := range k.l.WarnAt {
			if crossed(k.limit * float64(pct) / 100) {
				notice.Kind, notice.Percent = contract.NoticeLimitWarning, pct
				notices = append(notices, notice)
			}
		}
		for _, r := range []struct {
			kind string
			mark float64
		}{{contract.NoticeLimitReached, k.limit}, {contract.NoticeLimitExhausted, k.exhausted}} {
			if crossed(r.mark) {
				notice.Kind, notice.Percent = r.kind, 100
				notices = append(notices, notice)
			}
		}
	}
	return max(beyond, 0), kept, notices
}

// callSecondsLeft is what the account's call_seconds limits of a day, week or cycle have left of their Max plus Burst
// at now: less their counted usage and the time each call not counted yet (its duration line has not come) spent
// since its answer within the period, and with granted also the time each call's grants hold that it has not spent
// yet and the time the account's reservations hold. ok is false with no such limit.
func (c *Credit) callSecondsLeft(ctx context.Context, ref contract.AccountRef, a *account, now time.Time,
	granted bool) (float64, bool, error) {
	left, ok := math.Inf(1), false
	var held map[string]float64
	if granted && limitsOn(a, contract.DimensionCallSeconds) {
		var err error
		if held, err = c.reservedOn(ctx, a, now); err != nil {
			return 0, false, err
		}
	}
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
		key := limitKey(ref, l, strconv.FormatInt(start.Unix(), 10))
		used, err := c.spentOf(ctx, key, end)
		if err != nil {
			return 0, false, err
		}
		used += held[key]
		for _, call := range a.calls {
			used += call.uncountedSeconds(start, now, granted)
		}
		left, ok = min(left, exhausted-used), true
	}
	return left, ok, nil
}

// callLimitPrep is, for each of the account's call_seconds limits of a day, week or cycle, its period and what it has
// left at now past what every call's grants and the account's reservations hold, and how many of the account's calls
// are answered and under way (each adds a second a second at most). A reservation lapsing frees what it held: until
// then what this found stays a lower bound.
func (c *Credit) callLimitPrep(ctx context.Context, ref contract.AccountRef, a *account, now time.Time) ([]limitPrep,
	float64, error) {
	var limits []limitPrep
	held, err := c.reservedOn(ctx, a, now)
	if err != nil {
		return nil, 0, err
	}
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
		key := limitKey(ref, l, strconv.FormatInt(start.Unix(), 10))
		used, err := c.spentOf(ctx, key, end)
		if err != nil {
			return nil, 0, err
		}
		used += held[key]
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

// callLimitKey is the key the call's call_seconds limit per call counts in, "" with no such limit.
func callLimitKey(a *account, call *Call) string {
	for _, l := range a.settings.Limits {
		if l.Metric == contract.DimensionCallSeconds && l.Period == contract.PeriodCall {
			return limitKey(a.ref, l, call.CallID)
		}
	}
	return ""
}

// stopLimited stops a running call of the account that spent its call_seconds limit per call, Max plus Burst, once.
func (c *Credit) stopLimited(ctx context.Context, a *account, call *Call, now time.Time) error {
	if !call.EndedAt.IsZero() || a.limitStopped[call.CallID] {
		return nil
	}
	left, ok, err := callLimitLeft(a, call, now, false)
	if err != nil || !ok || left > 0 {
		return err
	}
	if err := c.Out.Command(ctx, call.Account, call.CallID, CmdStop, contract.RefusedLimit); err != nil {
		return err
	}
	a.limitStopped[call.CallID] = true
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
	if err := c.loadReserved(ctx, a); err != nil {
		return reply, err
	}
	if r, ok := a.reserved.byID[req.ID]; ok && now.Before(r.Until) {
		return contract.ReserveReply{V: contract.Version, Allowed: true,
			Remaining: contract.Decimal(r.Remaining), Period: r.Period, ValidUntil: r.Until}, nil
	}
	holding, err := c.reservedOn(ctx, a, now)
	if err != nil {
		return reply, err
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
			if call := a.calls[req.CallID]; call != nil && req.Metric == contract.DimensionCallSeconds {
				used += call.uncountedSeconds(time.Time{}, now, true) // as grants: what the call's grants hold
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
			if req.Metric == contract.DimensionCallSeconds { // as grants: running calls' time no line counted yet
				for _, call := range a.calls {
					used += call.uncountedSeconds(start, now, true)
				}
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
	r := Reservation{Metric: req.Metric, Keys: keys, Quantity: qty, Until: reply.ValidUntil,
		Remaining: string(reply.Remaining), Period: period}
	if err := c.Store.PutReservation(ctx, ref, req.ID, r); err != nil {
		a.reserved = nil // the write may have happened: read the store again before the next decision
		return reply, err
	}
	a.reserved.put(req.ID, r)
	return reply, nil
}

// Release lets go of a reservation no line will use; an unknown one is already gone.
func (c *Credit) Release(ctx context.Context, req *contract.ReleaseRequest) error {
	ref := contract.AccountRef{Tenant: req.Tenant, Account: req.Account}
	c.mu.Lock()
	c.dirty(ref)
	defer c.mu.Unlock()
	err := c.Store.DropReservation(ctx, ref, req.ID)
	if a, ok := c.accounts[ref]; ok && a.reserved != nil {
		if err != nil {
			a.reserved = nil // it may still be held: read the store again before the next decision
		} else {
			a.reserved.drop(req.ID)
		}
	}
	return err
}

// loadReserved reads the account's reservations from the store once. Under c.mu.
func (c *Credit) loadReserved(ctx context.Context, a *account) error {
	if a.reserved != nil {
		return nil
	}
	held, err := c.Store.Reservations(ctx, a.ref)
	if err != nil {
		return err
	}
	h := &holds{byID: make(map[string]Reservation, len(held)), sum: make(map[string]float64)}
	for id, r := range held {
		h.put(id, r)
	}
	a.reserved = h
	return nil
}

// reservedOn is what the account's reservations not lapsed at now hold, by the limit key each counts in. Under c.mu.
func (c *Credit) reservedOn(ctx context.Context, a *account, now time.Time) (map[string]float64, error) {
	if err := c.loadReserved(ctx, a); err != nil {
		return nil, err
	}
	a.reserved.lapse(now)
	return a.reserved.sum, nil
}

// holds is an account's reservations by id and what they hold by limit key, kept as each is put or dropped; only a
// reservation lapsing (its Until passed: the store lets it go on its own) walks them again, once.
type holds struct {
	byID map[string]Reservation
	sum  map[string]float64
	// next is the earliest Until of the reservations held; zero with none
	next time.Time
}

func (h *holds) put(id string, r Reservation) {
	h.drop(id)
	h.byID[id] = r
	for _, k := range r.Keys {
		h.sum[k] += r.Quantity
	}
	if h.next.IsZero() || r.Until.Before(h.next) {
		h.next = r.Until
	}
}

func (h *holds) drop(id string) {
	r, ok := h.byID[id]
	if !ok {
		return
	}
	delete(h.byID, id)
	for _, k := range r.Keys {
		if h.sum[k] -= r.Quantity; h.sum[k] <= 0 || len(h.byID) == 0 {
			delete(h.sum, k)
		}
	}
	if len(h.byID) == 0 {
		h.next = time.Time{}
	}
}

// lapse lets go of the reservations lapsed at now, if any can be.
func (h *holds) lapse(now time.Time) {
	if h.next.IsZero() || now.Before(h.next) {
		return
	}
	h.next = time.Time{}
	for id, r := range h.byID {
		if !now.Before(r.Until) {
			h.drop(id)
		} else if h.next.IsZero() || r.Until.Before(h.next) {
			h.next = r.Until
		}
	}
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
