// SPDX-License-Identifier: AGPL-3.0-or-later

package v1

import (
	"errors"
	"testing"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// DebitAmountIf refuses a debit with nothing it needs, and takes one whose only need is a leg past that check.
func TestDebitAmountIfTakesALegAsWhatItNeeds(t *testing.T) {
	api := &APIerSv1{Config: config.NewDefaultCGRConfig()}
	var reply engine.AmountDebited
	err := api.DebitAmountIf(nil, &AttrDebitAmount{Account: "1001", Key: "k"}, &reply)
	if !errors.Is(err, utils.ErrMoneyConditionInvalid) {
		t.Fatalf("nothing it needs: %v, want ErrMoneyConditionInvalid", err)
	}
	err = api.DebitAmountIf(nil, &AttrDebitAmount{Account: "1001", Key: "k",
		Legs: []*engine.AmountLeg{{Account: "2001", Amount: 1}}}, &reply)
	if errors.Is(err, utils.ErrMoneyConditionInvalid) {
		t.Fatalf("a leg alone refused as needing nothing: %v", err)
	}
}
