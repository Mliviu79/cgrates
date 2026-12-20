// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"testing"
	"time"
)

// queuedOn is how many debits wait in key's queue; -1 when key has no group.
func queuedOn(key string) int {
	v, ok := debitGroups.Load(key)
	if !ok {
		return -1
	}
	g := v.(*debitGroup)
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.queue)
}

// waitUntil fails t unless ok turns true within a second.
func waitUntil(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(time.Second); !ok(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("no %s within a second", what)
		}
	}
}

type groupedAnswer struct {
	out *AmountDebited
	err error
}

// grouped runs run in key's queue on its own goroutine; the channel gets what it answered.
func grouped(key string, run func() (*AmountDebited, error)) chan groupedAnswer {
	ch := make(chan groupedAnswer, 1)
	go func() {
		out, err := runGrouped(key, []string{"lock:" + key}, allowanceSet{}, func([]Resources) (*AmountDebited, error) { return run() })
		ch <- groupedAnswer{out, err}
	}()
	return ch
}

// blocking is a debit that tells it started and answers cost once released.
func blocking(cost float64) (run func() (*AmountDebited, error), started, release chan struct{}) {
	started, release = make(chan struct{}), make(chan struct{})
	return func() (*AmountDebited, error) {
		close(started)
		<-release
		return &AmountDebited{Cost: cost}, nil
	}, started, release
}

func answered(t *testing.T, what string, ch chan groupedAnswer) groupedAnswer {
	t.Helper()
	select {
	case a := <-ch:
		return a
	case <-time.After(time.Second):
		t.Fatalf("%s not answered within a second", what)
	}
	return groupedAnswer{}
}

// The debits queued while one runs run together, in the order queued, each answered with its own result: a refused
// one leaves the others.
func TestDebitsQueuedTogetherRunAsOneBatch(t *testing.T) {
	run1, started1, release1 := blocking(1)
	a1 := grouped("t:grp1", run1)
	<-started1
	var order []int
	refused := errors.New("refused")
	a2 := grouped("t:grp1", func() (*AmountDebited, error) { order = append(order, 2); return nil, refused })
	waitUntil(t, "second debit queued", func() bool { return queuedOn("t:grp1") == 1 })
	a3 := grouped("t:grp1", func() (*AmountDebited, error) { order = append(order, 3); return &AmountDebited{Cost: 3}, nil })
	waitUntil(t, "third debit queued", func() bool { return queuedOn("t:grp1") == 2 })
	close(release1)
	if a := answered(t, "first", a1); a.err != nil || a.out.Cost != 1 {
		t.Fatalf("first answered %+v", a)
	}
	if a := answered(t, "second", a2); a.err != refused || a.out != nil {
		t.Fatalf("second answered %+v", a)
	}
	if a := answered(t, "third", a3); a.err != nil || a.out.Cost != 3 {
		t.Fatalf("third answered %+v", a)
	}
	if len(order) != 2 || order[0] != 2 || order[1] != 3 {
		t.Fatalf("ran %v, want [2 3]", order)
	}
	waitUntil(t, "idle group dropped", func() bool { return queuedOn("t:grp1") == -1 })
}

// A leader runs the batch it took and leaves: its caller is answered while the next batch, led by a debit queued
// meanwhile, still runs.
func TestALeaderIsAnsweredWithoutServingTheNextBatch(t *testing.T) {
	run1, started1, release1 := blocking(1)
	a1 := grouped("t:grp2", run1)
	<-started1
	run2, started2, release2 := blocking(2)
	a2 := grouped("t:grp2", run2)
	waitUntil(t, "second debit queued", func() bool { return queuedOn("t:grp2") == 1 })
	close(release1)
	<-started2
	if a := answered(t, "first, while the second runs", a1); a.err != nil || a.out.Cost != 1 {
		t.Fatalf("first answered %+v", a)
	}
	close(release2)
	if a := answered(t, "second", a2); a.err != nil || a.out.Cost != 2 {
		t.Fatalf("second answered %+v", a)
	}
}
