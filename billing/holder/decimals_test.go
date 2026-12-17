// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// decimalsEngine answers the engine's general config with its rounding decimals.
type decimalsEngine struct {
	fakeEngine
	decimals int
}

func (e *decimalsEngine) Call(_ context.Context, method string, _, reply any) error {
	if method == utils.ConfigSv1GetConfig {
		*reply.(*map[string]any) = map[string]any{config.GENERAL_JSN: map[string]any{
			utils.RoundingDecimalsCfg: e.decimals}}
	}
	return nil
}

// Amounts keep the decimals the engine keeps, whatever they are: a line is charged at them, on the integer path of a
// unit row and on the exact path of a graduated one alike; more than amounts can count (billionths) is refused.
func TestAmountsKeepTheEnginesDecimals(t *testing.T) {
	t.Cleanup(func() {
		if err := useDecimals(6); err != nil {
			t.Fatal(err)
		}
	})
	zero := Accrued{Count: new(big.Rat), Amount: new(big.Rat)}
	one := big.NewRat(1, 1)
	for decimals, want := range map[int]string{2: "0.12", 3: "0.123", 4: "0.1235", 5: "0.12346", 6: "0.123457"} {
		if err := CheckEngine(t.Context(), &decimalsEngine{decimals: decimals}); err != nil {
			t.Fatalf("%d decimals: %v", decimals, err)
		}
		if RoundingDecimals != decimals || AmountUnit()*pow10(decimals) != amountScale {
			t.Fatalf("%d decimals: amounts keep %d, unit %d", decimals, RoundingDecimals, AmountUnit())
		}
		for _, row := range []contract.SheetRow{
			{Unit: "1", UnitPrice: "0.1234565"},
			{Unit: "1", ChargeModel: contract.ChargeGraduated, Tiers: []contract.Tier{{UnitPrice: "0.1234565"}}},
		} {
			got, _, err := tieredCharge(row, zero, one)
			if err != nil {
				t.Fatal(err)
			}
			if s := got.FloatString(decimals); s != want || got.Cmp(mustRat(t, want)) != 0 {
				t.Fatalf("%d decimals, %q row: charged %s, want %s", decimals, row.ChargeModel, got.RatString(), want)
			}
		}
	}
	if err := CheckEngine(t.Context(), &decimalsEngine{decimals: 10}); err == nil {
		t.Fatal("an engine keeping 10 decimals was taken")
	}
}

func pow10(n int) int64 {
	p := int64(1)
	for range n {
		p *= 10
	}
	return p
}

func mustRat(t *testing.T, s string) *big.Rat {
	t.Helper()
	r, ok := new(big.Rat).SetString(s)
	if !ok {
		t.Fatalf("%q", s)
	}
	return r
}

// A credit or withdrawal from a system of record that keeps credits to other decimals than the engine is refused, as
// the ledger and the balances would keep amounts apart; one that keeps the engine's is applied.
func TestACreditWithOtherDecimalsThanTheEngineIsRefused(t *testing.T) {
	for _, d := range []int{4, 6} {
		eng := &fakeEngine{}
		credit := &contract.Credit{V: 1, CreditID: "c1", Tenant: "t", Account: "a", Amount: "1", Source: "topup",
			Decimals: &d}
		withdrawal := &contract.Withdrawal{V: 1, WithdrawalID: "w1", Tenant: "t", Account: "a", Amount: "1",
			Decimals: &d}
		_, cerr := applyCredit(t.Context(), eng, credit, time.Now())
		werr := applyWithdrawal(t.Context(), eng, withdrawal)
		refused := d != RoundingDecimals
		if errors.Is(cerr, errRefused) != refused || errors.Is(werr, errRefused) != refused ||
			(!refused && (cerr != nil || werr != nil)) || (refused && len(eng.calls) != 0) {
			t.Fatalf("decimals %d (engine %d): credit %v, withdrawal %v, engine asked %d times", d, RoundingDecimals,
				cerr, werr, len(eng.calls))
		}
	}
}
