// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// leaseKey is the one key of the lease bucket.
const leaseKey = "active"

// Lease lets one holder apply the stream at a time. Applying is idempotent, so two holders overlapping for a moment
// charge nothing twice; the lease keeps them from doing the work twice.
type Lease struct {
	KV     jetstream.KeyValue // a bucket whose TTL is the lease's lifetime
	Holder string             // this holder's name
	TTL    time.Duration

	mu  sync.Mutex // a renewal and an ownership check one at a time
	rev uint64     // the revision this holder last wrote, 0 when it holds no lease
}

// ErrLeaseLost is a holder finding that another holder took its lease, or that it lapsed.
var ErrLeaseLost = errors.New("lease lost")

// Owns tells whether the lease is still this holder's: the bucket's entry is the one it last wrote. Another holder's
// lease is a later create, at a later revision; a lapsed one has no entry.
func (l *Lease) Owns(ctx context.Context) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.rev == 0 {
		return false, nil
	}
	e, err := l.KV.Get(ctx, leaseKey)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read lease: %w", err)
	}
	return e.Revision() == l.rev && string(e.Value()) == l.Holder, nil
}

func (l *Lease) wrote(rev uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rev = rev
}

// Acquire waits until this holder holds the lease and returns the revision to renew.
func (l *Lease) Acquire(ctx context.Context) (uint64, error) {
	for {
		rev, err := l.KV.Create(ctx, leaseKey, []byte(l.Holder))
		if err == nil {
			l.wrote(rev)
			return rev, nil
		}
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return 0, fmt.Errorf("take lease: %w", err)
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(l.TTL / 3):
		}
	}
}

// Keep renews the lease from rev every third of its TTL until ctx ends or the lease is lost: another holder took
// it, or no renewal got through for two thirds of the TTL.
func (l *Lease) Keep(ctx context.Context, rev uint64) error {
	tick := time.NewTicker(l.TTL / 3)
	defer tick.Stop()
	renewed := time.Now()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
		renewCtx, cancel := context.WithTimeout(ctx, l.TTL/3)
		l.mu.Lock()
		next, err := l.KV.Update(renewCtx, leaseKey, []byte(l.Holder), rev)
		if err == nil {
			l.rev = next
		}
		l.mu.Unlock()
		cancel()
		switch {
		case err == nil:
			rev, renewed = next, time.Now()
		case errors.Is(err, jetstream.ErrKeyExists), errors.Is(err, jetstream.ErrKeyNotFound):
			l.wrote(0)
			return fmt.Errorf("%w: %w", ErrLeaseLost, err)
		case time.Since(renewed) >= 2*l.TTL/3:
			l.wrote(0)
			return fmt.Errorf("%w: no renewal for %s: %w", ErrLeaseLost, time.Since(renewed), err)
		}
	}
}

// Release gives the lease up so a standby takes it at once: at the revision this holder last wrote, its take or its
// latest renewal; nothing when it holds none.
func (l *Lease) Release(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.rev == 0 {
		return nil
	}
	if err := l.KV.Delete(ctx, leaseKey, jetstream.LastRevision(l.rev)); err != nil {
		return err
	}
	l.rev = 0
	return nil
}
