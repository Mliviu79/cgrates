// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nats.go"
)

// ErrRecordUnanswered is a system of record that did not answer what decimals it keeps credits to.
var ErrRecordUnanswered = errors.New("the system of record did not answer")

// CheckRecordDecimals asks the system of record the decimals it keeps credits to (contract.SubjectDecimals) and
// refuses when they are not the engine's (RoundingDecimals, after CheckEngine): the ledger and the balances would
// keep amounts apart. One that does not answer is ErrRecordUnanswered: the holder does not wait for it, as each
// credit and withdrawal says its decimals and is refused on a mismatch.
func CheckRecordDecimals(ctx context.Context, nc *nats.Conn) error {
	reply, err := nc.RequestWithContext(ctx, contract.SubjectDecimals, nil)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrRecordUnanswered, err)
	}
	d, err := contract.DecodeDecimals(reply.Data)
	if err != nil {
		return fmt.Errorf("the system of record's decimals: %w", err)
	}
	if d.CreditDecimals != RoundingDecimals {
		return fmt.Errorf("the system of record keeps credits to %d decimals, the engine (general.rounding_decimals) "+
			"to %d: set them the same", d.CreditDecimals, RoundingDecimals)
	}
	return nil
}

// WaitRecordDecimals asks the system of record its decimals every every until it answers (each ask bounded by
// timeout): nil when they are the engine's, the mismatch otherwise, ctx's error when ctx ends first. A holder that
// started before billing-api answered runs it beside applying and stops on a mismatch, rather than refusing every
// credit from then on.
func WaitRecordDecimals(ctx context.Context, nc *nats.Conn, every, timeout time.Duration) error {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
		askCtx, done := context.WithTimeout(ctx, timeout)
		err := CheckRecordDecimals(askCtx, nc)
		done()
		if !errors.Is(err, ErrRecordUnanswered) || ctx.Err() != nil {
			return err
		}
	}
}
