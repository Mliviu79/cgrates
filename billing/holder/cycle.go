// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// monthly is the cycle of an account whose message names none: a month from the anchor's anniversaries.
var monthly = contract.Cycle{Unit: contract.UnitMonth, Count: 1, BillingTime: contract.BillingAnniversary}

// cycleStep is t moved by k units at local wall-clock time: an hour is an elapsed hour; a day or week keeps the
// local time across a DST change; a month, quarter or year keeps t's day, clamped to the month's length.
func cycleStep(t time.Time, unit string, k int) time.Time {
	switch unit {
	case contract.UnitHour:
		return t.Add(time.Duration(k) * time.Hour)
	case contract.UnitDay:
		return t.AddDate(0, 0, k)
	case contract.UnitWeek:
		return t.AddDate(0, 0, 7*k)
	case contract.UnitQuarter:
		return monthsAfter(t, 3*k)
	case contract.UnitYear:
		return monthsAfter(t, 12*k)
	}
	return monthsAfter(t, k)
}

// cycleBoundary is the first boundary of unit at or after t, local time: the top of the hour, midnight, Monday's
// midnight, the 1st of the month, of the quarter or of the year.
func cycleBoundary(t time.Time, unit string) time.Time {
	y, m, d := t.Date()
	var b time.Time
	switch unit {
	case contract.UnitHour:
		b = t.Truncate(time.Hour)
	case contract.UnitDay:
		b = time.Date(y, m, d, 0, 0, 0, 0, t.Location())
	case contract.UnitWeek:
		b = time.Date(y, m, d-(int(t.Weekday())+6)%7, 0, 0, 0, 0, t.Location())
	case contract.UnitMonth:
		b = time.Date(y, m, 1, 0, 0, 0, 0, t.Location())
	case contract.UnitQuarter:
		b = time.Date(y, m-(m-1)%3, 1, 0, 0, 0, 0, t.Location())
	default:
		b = time.Date(y, 1, 1, 0, 0, 0, 0, t.Location())
	}
	if b.Before(t) {
		b = cycleStep(b, unit, 1)
	}
	return b
}

// cycleWindow is the billing cycle holding t of an account anchored at local time a: on the anniversary every Count
// units from a; on the calendar every Count units from the first boundary at or after a, the part before it being a
// cycle of its own. Usage before the anchor falls in the cycles counted back from it.
func cycleWindow(a time.Time, c contract.Cycle, t time.Time) (time.Time, time.Time) {
	base := a
	if c.BillingTime == contract.BillingCalendar {
		if b0 := cycleBoundary(a, c.Unit); !b0.Equal(a) {
			if !t.Before(a) && t.Before(b0) {
				return a, b0
			}
			base = b0
		}
	}
	at := func(k int) time.Time { return cycleStep(base, c.Unit, k*c.Count) }
	// a guess from the elapsed time, then walked to the cycle holding t
	k := int(t.Sub(base) / (time.Duration(c.Count) * shortestUnit[c.Unit]))
	for at(k).After(t) {
		k--
	}
	for !at(k + 1).After(t) {
		k++
	}
	return at(k), at(k + 1)
}

// shortestUnit is the least a unit can last, so a guess from elapsed time is never short of the holding cycle by
// more than a few steps.
var shortestUnit = map[string]time.Duration{contract.UnitHour: time.Hour, contract.UnitDay: 23 * time.Hour,
	contract.UnitWeek: 7*24*time.Hour - time.Hour, contract.UnitMonth: 28*24*time.Hour - time.Hour,
	contract.UnitQuarter: 89*24*time.Hour - time.Hour, contract.UnitYear: 365*24*time.Hour - time.Hour}
