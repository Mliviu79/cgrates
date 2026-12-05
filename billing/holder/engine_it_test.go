//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"math"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// TestEngineAppliesTheFixtures needs a cgr-engine at BILLING_ENGINE (default 127.0.0.1:2012, JSON; the GOB
// listener at BILLING_ENGINE_GOB, default 127.0.0.1:2013) on an empty DataDB that stores money records.
func TestEngineAppliesTheFixtures(t *testing.T) {
	for _, codec := range []string{CodecJSON, CodecGOB} {
		t.Run(codec, func(t *testing.T) {
			addr := envOr("BILLING_ENGINE", "127.0.0.1:2012")
			if codec == CodecGOB {
				addr = envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013")
			}
			eng, err := NewRPCEngine(addr, codec)
			if err != nil {
				t.Fatal(err)
			}
			defer eng.Close()
			run := codec + strconv.FormatInt(time.Now().UnixNano(), 36) // keys of earlier runs stay in the engine
			account := "acc-" + run
			msg := func(subject, name string) any {
				m := decodeFixture(t, subject, name)
				switch v := m.(type) {
				case *contract.Usage:
					v.Account, v.LineID = account, run+"/"+v.LineID
				case *contract.TopUp:
					v.Account, v.TopUpID = account, run+"/"+v.TopUpID
				case *contract.Account:
					v.Account = account
				}
				return m
			}
			steps := []struct {
				subject, fixture string
				balance          float64 // main balance after the step
			}{
				{contract.SubjectPrices, "prices.json", 0},
				{contract.SubjectAccount, "account.json", 0},
				{contract.SubjectTopUp, "topup.json", 50},
				{contract.SubjectTopUp, "topup.json", 50},                                  // repeated: applied once
				{contract.SubjectUsage, "usage.json", 50 - 1250*0.30/1e6},                  // 1250 tokens at 0.30 per 1M
				{contract.SubjectUsage, "usage.json", 50 - 1250*0.30/1e6},                  // repeated: charged once
				{contract.SubjectUsage, "usage_tenant_key.json", 50 - 1250*0.30/1e6},       // tenant's key: rated only
				{contract.SubjectUsage, "usage_seconds.json", 50 - 1250*0.30/1e6 - 0.0272}, // 67.42 s billed as 68 s at 0.024 per 60 s
			}
			for i, s := range steps {
				if err := apply(t.Context(), eng, msg(s.subject, s.fixture)); err != nil {
					t.Fatalf("step %d %s: %v", i, s.fixture, err)
				}
				if s.balance == 0 {
					continue
				}
				if got := balanceOf(t, eng, account); math.Abs(got-s.balance) > 1e-9 {
					t.Fatalf("step %d %s: balance %v, want %v", i, s.fixture, got, s.balance)
				}
			}
		})
	}
}

func balanceOf(t *testing.T, eng Engine, account string) float64 {
	t.Helper()
	var acc engine.Account
	if err := eng.Call(t.Context(), utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: "own:acme", Account: account}, &acc); err != nil {
		t.Fatal(err)
	}
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if b.ID == mainBalance {
			return b.Value
		}
	}
	return 0
}

func envOr(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func TestEngineKeepsEnoughDecimals(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE", "127.0.0.1:2012"), CodecJSON)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	if err := CheckEngine(t.Context(), eng); err != nil {
		t.Fatal(err)
	}
}
