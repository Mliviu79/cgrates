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

// budgetWindow is the period of a budget holding t: a day or a week starting at the anchor's time of day in the
// zone (weeks on the anchor's weekday), the billing cycle holding t (cycle, monthly from the anchor when nil), or
// overall (zero start and end). Without a subscription the zone is UTC and the anchor midnight, so cycles are
// calendar months.
func budgetWindow(period, zone string, anchor *time.Time, cycle *contract.Cycle, t time.Time) (time.Time, time.Time,
	error) {
	if period == contract.PeriodOverall {
		return time.Time{}, time.Time{}, nil
	}
	loc := time.UTC
	if zone != "" {
		var err error
		if loc, err = time.LoadLocation(zone); err != nil {
			return time.Time{}, time.Time{}, err
		}
	}
	anc := time.Date(2000, 1, 1, 0, 0, 0, 0, loc)
	if anchor != nil {
		anc = anchor.In(loc)
	}
	local := t.In(loc)
	at := func(y int, m time.Month, d int) time.Time {
		return time.Date(y, m, d, anc.Hour(), anc.Minute(), anc.Second(), anc.Nanosecond(), loc)
	}
	switch period {
	case contract.PeriodDay:
		y, m, d := local.Date()
		start := at(y, m, d)
		if start.After(t) {
			start = at(y, m, d-1)
		}
		sy, sm, sd := start.Date()
		return start, at(sy, sm, sd+1), nil
	case contract.PeriodWeek:
		ay, am, ad := anc.Date()
		y, m, d := local.Date()
		days := int(math.Round(time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Sub(
			time.Date(ay, am, ad, 0, 0, 0, 0, time.UTC)).Hours() / 24))
		k := days / 7
		if days < 0 && days%7 != 0 {
			k--
		}
		start := at(ay, am, ad+7*k)
		if start.After(t) {
			start = at(ay, am, ad+7*(k-1))
		}
		sy, sm, sd := start.Date()
		return start, at(sy, sm, sd+7), nil
	case contract.PeriodCycle:
		c := monthly
		if cycle != nil {
			c = *cycle
		}
		start, end := cycleWindow(anc, c, t)
		return start, end, nil
	}
	return time.Time{}, time.Time{}, fmt.Errorf("budget period %q", period)
}

// monthsAfter is the anchor's local wall-clock time n months later, its day clamped to the month's length.
func monthsAfter(anchor time.Time, n int) time.Time {
	y, m, d := anchor.Date()
	first := time.Date(y, m+time.Month(n), 1, 0, 0, 0, 0, anchor.Location())
	if last := first.AddDate(0, 1, -1).Day(); d > last {
		d = last
	}
	fy, fm, _ := first.Date()
	return time.Date(fy, fm, d, anchor.Hour(), anchor.Minute(), anchor.Second(), anchor.Nanosecond(),
		anchor.Location())
}

// budgetUse is a budget in its period holding a time, with what was spent against it.
type budgetUse struct {
	contract.Budget
	key        string
	start, end time.Time
	amount     float64
	spent      float64
}

// spentKey names a budget's spend in one period.
func spentKey(ref contract.AccountRef, b contract.Budget, start time.Time) string {
	k := ref.Tenant + ":" + ref.Account + ":" + b.Scope + ":" + budgetResource(b) + ":" + b.Period
	if !start.IsZero() {
		k += ":" + strconv.FormatInt(start.Unix(), 10)
	}
	return k
}

// spentEntry is a cached budget spend; end is its period's end, zero overall.
type spentEntry struct {
	total float64
	end   time.Time
}

// budgetResource is the Key of the resource a budget limits; "" for an account budget.
func budgetResource(b contract.Budget) string {
	if b.Scope != contract.ScopeResource {
		return ""
	}
	return contract.Resource{Kind: b.Kind, ID: b.ID}.Key()
}

// budgets returns the account's budgets of a scope (and resource, by its Key) in their periods holding t, with their
// spend.
func (c *Credit) budgets(ctx context.Context, ref contract.AccountRef, a *account, scope, resource string,
	t time.Time) ([]budgetUse, error) {
	var out []budgetUse
	for _, b := range a.settings.Budgets {
		if b.Scope != scope || budgetResource(b) != resource {
			continue
		}
		start, end, err := budgetWindow(b.Period, a.settings.TimeZone, a.settings.Anchor, a.settings.Cycle, t)
		if err != nil {
			return nil, err
		}
		amount, err := strconv.ParseFloat(string(b.Amount), 64)
		if err != nil {
			return nil, fmt.Errorf("budget amount %q: %w", b.Amount, err)
		}
		u := budgetUse{Budget: b, key: spentKey(ref, b, start), start: start, end: end, amount: amount}
		spent, err := c.spentOf(ctx, u.key, end)
		if err != nil {
			return nil, err
		}
		u.spent = spent
		out = append(out, u)
	}
	return out, nil
}

// resourcesOf lists the Keys of the resources the account holds budgets for.
func resourcesOf(a *account) []string {
	var out []string
	seen := map[string]bool{}
	for _, b := range a.settings.Budgets {
		if k := budgetResource(b); k != "" && !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	return out
}

// keysOf are the Keys of resources.
func keysOf(rs []contract.Resource) []string {
	out := make([]string, len(rs))
	for i, r := range rs {
		out[i] = r.Key()
	}
	return out
}

// OnCharge counts charges taken from accounts' credits against their budgets: an own charge against its account's
// budgets and each of its resources', a wholesale charge (the parent paying for a child) against the parent's account
// budgets. Every budget of every charge is counted in one write; a charge its line's write counted already (Count) is
// not counted again.
// A charge is counted once per budget period, also when it is applied again. Crossing a warning percentage tells the
// account's owner.
func (c *Credit) OnCharge(ctx context.Context, chs ...contract.Charge) error {
	// the accounts' budgets are read under the lock; the charges have happened (usage is never refused), so the
	// counts are written outside it, the totals they return kept under it again and the notices sent after
	c.mu.Lock()
	uses, err := c.chargeCounts(ctx, chs)
	c.mu.Unlock()
	if err != nil || len(uses) == 0 {
		return err
	}
	now := time.Now()
	got, err := c.Store.Count(ctx, countersOf(uses, now), c.Remember) // every budget of every charge in one write
	if err != nil {
		return fmt.Errorf("count charges against their budgets: %w", err)
	}
	c.mu.Lock()
	c.keepCharged(uses, got)
	c.mu.Unlock()
	return c.notifyAll(ctx, chargeNotices(uses, got, now))
}

// notifyAll tells notices in order, stopping at the first that fails.
func (c *Credit) notifyAll(ctx context.Context, ns []contract.Notice) error {
	for _, n := range ns {
		if err := c.Out.Notify(ctx, n); err != nil {
			return err
		}
	}
	return nil
}

// chargeUse is one charge's count against one budget.
type chargeUse struct {
	budgetUse
	ref  contract.AccountRef
	by   string // the charge's key
	cost float64
}

// chargeCounts finds the budgets each billed charge counts against, and keeps what it took in its call's took. A
// charge counted with its line already is taken off that list and left out. Callers hold c.mu.
func (c *Credit) chargeCounts(ctx context.Context, chs []contract.Charge) ([]chargeUse, error) {
	var uses []chargeUse
	for _, ch := range chs {
		if !ch.Billed {
			continue
		}
		if _, ok := c.counted[ch.Key]; ok {
			delete(c.counted, ch.Key)
			continue
		}
		cost, err := strconv.ParseFloat(string(ch.Cost), 64)
		if err != nil {
			return nil, err
		}
		if cost <= 0 {
			continue
		}
		ref := contract.AccountRef{Tenant: ch.Tenant, Account: ch.Account}
		a, err := c.account(ctx, ref)
		if err != nil {
			return nil, err
		}
		if call, ok := a.calls[ch.CallID]; ok && ch.CallID != "" && call.Account == ref {
			c.tookCharge(ch.CallID, ch.Key, cost)
		}
		c.dirty(ref)
		found, err := c.budgets(ctx, ref, a, contract.ScopeAccount, "", ch.AppliedAt)
		if err == nil && ch.Layer != contract.LayerWholesale {
			for _, r := range ch.Resources {
				res, rerr := c.budgets(ctx, ref, a, contract.ScopeResource, r.Key(), ch.AppliedAt)
				if rerr != nil {
					err = rerr
					break
				}
				found = append(found, res...)
			}
		}
		if err != nil {
			return nil, err
		}
		for _, u := range found {
			uses = append(uses, chargeUse{budgetUse: u, ref: ref, by: ch.Key, cost: cost})
		}
	}
	return uses, nil
}

// countersOf is the counters of charges' budget counts.
func countersOf(uses []chargeUse, now time.Time) []Counter {
	add := make([]Counter, len(uses))
	for i, u := range uses {
		ttl := time.Duration(0)
		if !u.end.IsZero() {
			ttl = max(u.end.Sub(now), 0) + 2*24*time.Hour
		}
		add[i] = Counter{Key: u.key, By: u.by, Amount: u.cost, Keep: ttl}
	}
	return add
}

// keepCharged keeps the totals the budget counts returned. Callers hold c.mu.
func (c *Credit) keepCharged(uses []chargeUse, got []Counted) {
	for i, u := range uses {
		c.keepSpent(u.key, got[i].Total, u.end)
		c.dirty(u.ref)
	}
}

// chargeNotices are the budget warnings the counts crossed.
func chargeNotices(uses []chargeUse, got []Counted, now time.Time) []contract.Notice {
	var out []contract.Notice
	for i, u := range uses {
		total := got[i].Total
		if !got[i].Added || u.amount <= 0 {
			continue
		}
		var about *contract.Resource
		if u.Scope == contract.ScopeResource {
			about = &contract.Resource{Kind: u.Kind, ID: u.ID}
		}
		for _, pct := range u.WarnAt {
			mark := u.amount * float64(pct) / 100
			if total-u.cost < mark && total >= mark {
				out = append(out, contract.Notice{V: contract.Version, Tenant: u.ref.Tenant, Account: u.ref.Account,
					Kind: contract.NoticeBudgetWarning, Scope: u.Scope, Resource: about, Period: u.Period,
					Percent: pct, Budget: u.Amount, Spent: money(total), At: now})
			}
		}
	}
	return out
}

// spentOf is what was spent against a budget's or a limit's period (key, ending at end), read from Redis once and then
// kept: every count of it goes through this holder (OnCharge, countUsage), which keeps the total the count returns.
func (c *Credit) spentOf(ctx context.Context, key string, end time.Time) (float64, error) {
	if e, ok := c.spent[key]; ok {
		return e.total, nil
	}
	total, err := c.Store.Spent(ctx, key)
	if err != nil {
		return 0, fmt.Errorf("read spend of %s: %w", key, err)
	}
	c.keepSpent(key, total, end)
	return total, nil
}

// keepSpent keeps a period's spend as a count or a read returned it. A period's spend only grows, so of two counts
// written side by side and kept in either order, the larger total stands.
func (c *Credit) keepSpent(key string, total float64, end time.Time) {
	if c.spent == nil {
		c.spent = make(map[string]spentEntry)
	}
	if e, ok := c.spent[key]; ok && e.total > total {
		return
	}
	c.spent[key] = spentEntry{total: total, end: end}
}

// nextPeriodOf is when the next period of the account's budgets and its day, week or cycle limits begins after now;
// far ahead when it has none.
func nextPeriodOf(a *account, now time.Time) (time.Time, error) {
	next := now.Add(24 * time.Hour) // judged at least daily
	at := func(period string) error {
		_, end, err := budgetWindow(period, a.settings.TimeZone, a.settings.Anchor, a.settings.Cycle, now)
		if err == nil && !end.IsZero() && end.Before(next) {
			next = end
		}
		return err
	}
	for _, b := range a.settings.Budgets {
		if err := at(b.Period); err != nil {
			return now.Add(time.Minute), err
		}
	}
	for _, l := range a.settings.Limits {
		if l.Period == contract.PeriodRequest || l.Period == contract.PeriodCall {
			continue
		}
		if err := at(l.Period); err != nil {
			return now.Add(time.Minute), err
		}
	}
	return next, nil
}

// pruneSpent forgets cached spend of periods that ended a day ago.
func (c *Credit) pruneSpent(now time.Time) {
	for k, e := range c.spent {
		if !e.end.IsZero() && now.Sub(e.end) > 24*time.Hour {
			delete(c.spent, k)
		}
	}
}

// within is what is left of a set of budgets once held is counted as spent; +Inf when there are none.
func within(uses []budgetUse, held float64) float64 {
	left := math.Inf(1)
	for _, u := range uses {
		left = min(left, u.amount-u.spent-held)
	}
	return left
}
