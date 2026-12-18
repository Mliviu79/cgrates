// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"fmt"
	"regexp"
	"strconv"
	"time"
)

// Recurrence makes a resource count per window: each window is a resource of its own (a new window starts empty, it
// is not the old one reset), so usage reported late lands in the window it happened in while that window's record is
// kept (OpenMeter grant recurrence: an interval counted from an anchor).
type Recurrence struct {
	// Interval is an ISO 8601 period of years, months, weeks and days: P1D, P1W, P1M, P3M, P1Y.
	Interval string
	// Anchor is the start of one window; the others follow from it at every interval, before and after.
	Anchor time.Time
	// TimeZone is the IANA zone days and months are counted in (a day across a clock change is 23 or 25 hours);
	// empty is UTC.
	TimeZone string
}

// Clone returns a copy of rc.
func (rc *Recurrence) Clone() *Recurrence {
	if rc == nil {
		return nil
	}
	cln := *rc
	return &cln
}

var recurrencePeriod = regexp.MustCompile(`^P(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)W)?(?:(\d+)D)?$`)

// period is a parsed Recurrence: how far one window is from the next, and where they are counted from.
type period struct {
	years, months, days int
	anchor              time.Time // in the recurrence's zone
	approx              time.Duration
}

func (rc *Recurrence) period() (p period, err error) {
	m := recurrencePeriod.FindStringSubmatch(rc.Interval)
	if m == nil {
		return p, fmt.Errorf("recurrence interval %q is not an ISO 8601 period of years, months, weeks and days",
			rc.Interval)
	}
	n := make([]int, 4)
	for i, s := range m[1:] {
		if s == "" {
			continue
		}
		if n[i], err = strconv.Atoi(s); err != nil {
			return p, fmt.Errorf("recurrence interval %q: %w", rc.Interval, err)
		}
	}
	p.years, p.months, p.days = n[0], n[1], 7*n[2]+n[3]
	if p.years == 0 && p.months == 0 && p.days == 0 {
		return p, fmt.Errorf("recurrence interval %q is empty", rc.Interval)
	}
	loc := time.UTC
	if rc.TimeZone != "" {
		if loc, err = time.LoadLocation(rc.TimeZone); err != nil {
			return p, fmt.Errorf("recurrence time zone: %w", err)
		}
	}
	p.anchor = rc.Anchor.In(loc)
	const day = 24 * time.Hour
	p.approx = time.Duration(p.years)*time.Duration(365.2425*float64(day)) +
		time.Duration(p.months)*time.Duration(30.436875*float64(day)) + time.Duration(p.days)*day
	return p, nil
}

// start is the start of window k, window 0 starting at the anchor. Months are counted from the anchor's day, clamped
// to a shorter month's last day without carrying into the next (anchored on the 31st: Feb 28, then Mar 31), as
// billing anchors are (Stripe billing_cycle_anchor); days then follow on the calendar of the zone.
func (p period) start(k int) time.Time {
	y, mo, d := p.anchor.Date()
	h, mi, s := p.anchor.Clock()
	months := int(mo) - 1 + k*(12*p.years+p.months)
	y += months / 12
	if months %= 12; months < 0 {
		months += 12
		y--
	}
	month := time.Month(months + 1)
	if last := time.Date(y, month+1, 0, 0, 0, 0, 0, p.anchor.Location()).Day(); d > last {
		d = last
	}
	return time.Date(y, month, d+k*p.days, h, mi, s, p.anchor.Nanosecond(), p.anchor.Location())
}

// at is the window holding t: its start, inclusive, and end, exclusive.
func (p period) at(t time.Time) (start, end time.Time) {
	k := int(t.Sub(p.anchor) / p.approx)
	if t.Before(p.anchor) {
		k--
	}
	for p.start(k).After(t) {
		k--
	}
	for !p.start(k + 1).After(t) {
		k++
	}
	return p.start(k), p.start(k + 1)
}

// windowID is the ID of the resource that counts profile id's window starting at start.
func windowID(id string, start time.Time) string {
	return id + "@" + start.UTC().Format("20060102T150405Z")
}
