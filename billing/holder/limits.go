// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"fmt"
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
// percentage, or reaching the limit, tells the account's owner; nothing is stopped.
func (c *Credit) OnUsage(ctx context.Context, u contract.Usage) error {
	count, err := strconv.ParseFloat(string(u.Count), 64)
	if err != nil || count <= 0 {
		return err
	}
	ref := contract.AccountRef{Tenant: u.Tenant, Account: u.Account}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return err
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
