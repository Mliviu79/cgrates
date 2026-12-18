// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// erringEngine answers every call with err.
type erringEngine struct {
	fakeEngine
	err error
}

func (e *erringEngine) Call(context.Context, string, any, any) error { return e.err }

// A debit the engine refuses because the account cannot be spent from (disabled, or a blocker balance in the way) is
// refused for good and kept, not asked again forever: asking again would hold up the payer's whole tree.
func TestADebitOfAnUnspendableAccountIsRefused(t *testing.T) {
	for _, cause := range []error{utils.ErrAccountDisabled, utils.ErrInsufficientCreditBalanceBlocker,
		utils.ErrAccountNotFound} {
		_, _, _, err := debitAmount(t.Context(), &erringEngine{err: cause}, "r-acme", "a", "k", "call", 1,
			time.Now(), func(Money) {}, nil)
		if !errors.Is(err, errRefused) {
			t.Errorf("%v: %v, want refused", cause, err)
		}
	}
	if _, _, _, err := debitAmount(t.Context(), &erringEngine{err: errors.New("connection reset")}, "r-acme",
		"a", "k", "call", 1, time.Now(), func(Money) {}, nil); errors.Is(err, errRefused) {
		t.Errorf("a lost connection is refused: %v, want asked again", err)
	}
}
