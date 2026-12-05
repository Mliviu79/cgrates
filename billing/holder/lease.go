// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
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
}

// Acquire waits until this holder holds the lease and returns the revision to renew.
func (l *Lease) Acquire(ctx context.Context) (uint64, error) {
	for {
		rev, err := l.KV.Create(ctx, leaseKey, []byte(l.Holder))
		if err == nil {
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
		next, err := l.KV.Update(renewCtx, leaseKey, []byte(l.Holder), rev)
		cancel()
		switch {
		case err == nil:
			rev, renewed = next, time.Now()
		case errors.Is(err, jetstream.ErrKeyExists), errors.Is(err, jetstream.ErrKeyNotFound):
			return fmt.Errorf("lease lost: %w", err)
		case time.Since(renewed) >= 2*l.TTL/3:
			return fmt.Errorf("lease lost: no renewal for %s: %w", time.Since(renewed), err)
		}
	}
}

// Release gives the lease up so a standby takes it at once.
func (l *Lease) Release(ctx context.Context, rev uint64) error {
	return l.KV.Delete(ctx, leaseKey, jetstream.LastRevision(rev))
}
