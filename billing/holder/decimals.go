// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"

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
