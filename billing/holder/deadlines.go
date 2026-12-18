// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"container/heap"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// deadline is when an account, or one of its calls, next needs the clock: an account when its prepared evaluation
// bends or its state crosses a threshold, its credit expires or a budget or limit period begins; a call when its
// setup ends, its settle grace ends, its stop is due again or its call_seconds limit per call runs out. Nothing else
// changes with time: everything else changes with an event, which refreshes what it changed.
type deadline struct {
	at   time.Time
	idx  int // its place in the queue; -1 while not queued
	acct *account
	call string // "" for the account's own deadline
}

// dueQueue is the credit's deadlines, earliest first: an indexed min-heap, so a deadline moves in place when it
// changes (container/heap Fix). One timer waits for its head (Credit.Next, Credit.Wake).
type dueQueue []*deadline

func (q dueQueue) Len() int           { return len(q) }
func (q dueQueue) Less(i, j int) bool { return q[i].at.Before(q[j].at) }
func (q dueQueue) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].idx, q[j].idx = i, j
}

func (q *dueQueue) Push(x any) {
	d := x.(*deadline)
	d.idx = len(*q)
	*q = append(*q, d)
}

func (q *dueQueue) Pop() any {
	old := *q
	d := old[len(old)-1]
	old[len(old)-1] = nil
	*q = old[:len(old)-1]
	d.idx = -1
	return d
}

// dueNow is a deadline already passed: the next Tick handles it. Every real deadline sorts after it.
var dueNow = time.Unix(0, 0)

// retryAfter is when a deadline whose work failed (a write, a publish) is tried again.
const retryAfter = time.Second

// setDeadline queues d at at, moves it when queued already, and takes it off the queue for a zero at. Under c.mu.
func (c *Credit) setDeadline(d *deadline, at time.Time) {
	switch {
	case at.IsZero():
		if d.idx >= 0 {
			heap.Remove(&c.queue, d.idx)
		}
	case d.idx >= 0:
		if d.at.Equal(at) {
			return
		}
		d.at = at
		heap.Fix(&c.queue, d.idx)
	default:
		d.at = at
		heap.Push(&c.queue, d)
	}
	c.headChanged()
}

// headChanged publishes when the queue's head is due and wakes the timer when it came earlier. Under c.mu.
func (c *Credit) headChanged() {
	var next int64
	if len(c.queue) > 0 {
		next = c.queue[0].at.UnixNano()
	}
	if prev := c.head.Swap(next); next != 0 && (prev == 0 || next < prev) {
		select {
		case c.wakeCh() <- struct{}{}:
		default:
		}
	}
}

func (c *Credit) wakeCh() chan struct{} {
	c.wakeOnce.Do(func() { c.wake = make(chan struct{}, 1) })
	return c.wake
}

// Next is when the earliest deadline is due; zero with none. It takes no lock: a timer reads it after each Wake.
func (c *Credit) Next() time.Time {
	n := c.head.Load()
	if n == 0 {
		return time.Time{}
	}
	return time.Unix(0, n)
}

// Wake signals that a deadline came earlier than the one Next last gave.
func (c *Credit) Wake() <-chan struct{} { return c.wakeCh() }

// soon puts the account's deadline at once: it changed without being judged again (a charge, a count, a reservation),
// and the next Tick judges it, once however often it changed meanwhile. Under c.mu.
func (c *Credit) soon(a *account) { c.setDeadline(a.deadline(), dueNow) }

func (a *account) deadline() *deadline {
	if a.due == nil {
		a.due = &deadline{idx: -1, acct: a}
	}
	return a.due
}

func (a *account) callDeadline(id string) *deadline {
	d, ok := a.callDues[id]
	if !ok {
		d = &deadline{idx: -1, acct: a, call: id}
		a.callDues[id] = d
	}
	return d
}

// reschedule sets the account's deadline from what it was just judged on, and the deadlines of its calls that
// changed since. Under c.mu, once the account was judged (refresh).
func (c *Credit) reschedule(a *account, now time.Time) {
	for id := range a.redue {
		c.rescheduleCall(a, id, now)
	}
	clear(a.redue)
	c.setDeadline(a.deadline(), c.accountDue(a, now))
}

// rescheduleCall sets one call's deadline; a call let go has none.
func (c *Credit) rescheduleCall(a *account, id string, now time.Time) {
	call, ok := a.calls[id]
	if !ok {
		if d, ok := a.callDues[id]; ok {
			c.setDeadline(d, time.Time{})
			delete(a.callDues, id)
		}
		delete(a.stopping, id)
		delete(a.limitStopped, id)
		return
	}
	at := c.callDue(a, call, now)
	if at.IsZero() {
		if d, ok := a.callDues[id]; ok {
			c.setDeadline(d, time.Time{})
			delete(a.callDues, id)
		}
		return
	}
	c.setDeadline(a.callDeadline(id), at)
}

// redueCall says the call changed: its deadline is set again when its account is next judged. Under c.mu.
func (a *account) redueCall(id string) {
	if a.redue == nil {
		a.redue = map[string]bool{}
	}
	a.redue[id] = true
}

// accountDue is when the account next needs the clock: its prepared evaluation bends or its state could cross a
// threshold (judge), a credit of it expires or enters the grant window, or a budget or limit period begins.
func (c *Credit) accountDue(a *account, now time.Time) time.Time {
	var due time.Time
	if p := a.prep; p != nil && p.gen == c.prepGen && a.settings.Status == contract.AccountActive {
		due = earliest(due, p.until)
		due = earliest(due, c.crossing(a, p, now))
	}
	for _, b := range a.money {
		if b.Expires == nil {
			continue
		}
		// sumOf counts a balance until now passes its expiry, and as soon once now passes its expiry less a window
		for _, at := range []time.Time{b.Expires.Add(-c.Config.GrantWindow), *b.Expires} {
			if at = at.Add(time.Nanosecond); at.After(now) {
				due = earliest(due, at)
			}
		}
	}
	if len(a.settings.Budgets) > 0 || len(a.settings.Limits) > 0 {
		if a.nextPeriod.IsZero() {
			return dueNow
		}
		due = earliest(due, a.nextPeriod)
	}
	return due
}

// callDue is when a call next needs the clock: its setup ends unanswered, it is let go once ended (at once when it
// never answered, after SettleGrace when it did), its stop is due (once its grant runs out, again every StopAgain), or
// its call_seconds limit per call runs out. Zero: never while nothing changes it.
func (c *Credit) callDue(a *account, call *Call, now time.Time) time.Time {
	if !call.EndedAt.IsZero() {
		if call.AnsweredAt.IsZero() {
			return dueNow
		}
		return call.EndedAt.Add(c.Config.SettleGrace + time.Nanosecond)
	}
	var due time.Time
	if call.AnsweredAt.IsZero() && !call.SetupUntil.IsZero() {
		due = call.SetupUntil
	}
	if order, ok := a.stopping[call.CallID]; ok {
		switch {
		case order.covered && call.GrantedUntil.After(now):
			due = earliest(due, call.GrantedUntil)
		case order.sent.IsZero():
			return dueNow
		default:
			due = earliest(due, order.sent.Add(StopAgain))
		}
	}
	if !a.limitStopped[call.CallID] {
		if left, ok, err := callLimitLeft(a, call, now, false); err == nil && ok {
			if left <= 0 {
				return dueNow
			}
			// a call's uncounted time grows at most one second a second
			due = earliest(due, now.Add(seconds(left)))
		}
	}
	return due
}

// crossing is the earliest time, while the prepared evaluation stands, that what the account or one of its budgeted
// resources has left could cross a threshold judge decides on: 0, the low threshold or the recovery threshold. What
// is left of a scope is the least of lines in time (credit, budgets), so it can cross only where one of them does.
// Zero when none does.
func (c *Credit) crossing(a *account, p *prepared, now time.Time) time.Time {
	acct, camps, _ := p.at(a, now)
	window, seen := c.window(a), seenRate(a)
	slope := -p.held.s
	var due time.Time
	cross := func(v, s float64, thresholds ...float64) {
		if s == 0 || math.IsInf(v, 0) {
			return
		}
		for _, x := range thresholds {
			if dt := (x - v) / s; dt > 0 && dt < maxCrossSeconds {
				due = earliest(due, now.Add(seconds(dt)))
			}
		}
	}
	thresholds := func(s scope) []float64 {
		t := c.threshold(s, seen, window)
		return []float64{0, t, c.Config.Recovery * t}
	}
	at := thresholds(acct)
	cross(acct.avail, slope, at...)
	cross(acct.lowAvail, slope, at...)
	for id, s := range camps {
		cp := p.camps[id]
		ct := thresholds(s)
		cross(s.avail, slope, ct...)
		cross(s.lowAvail, slope, ct...)
		l := within(cp.uses, cp.held.at(p.from, now))
		cross(l, -cp.held.s, ct...)
	}
	return due
}

// maxCrossSeconds bounds a crossing worked out as a duration: one farther than a year is judged again by the events
// before it, and a duration that large could overflow.
const maxCrossSeconds = 365 * 24 * 3600

func latest(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func seconds(s float64) time.Duration { return time.Duration(s * float64(time.Second)) }

// queueState is the credit's deadlines and the timer's view of them.
type queueState struct {
	queue    dueQueue
	head     atomic.Int64
	wake     chan struct{}
	wakeOnce sync.Once
}
