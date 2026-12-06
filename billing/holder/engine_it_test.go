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
	"github.com/redis/rueidis"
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
					v.Account, v.LineID, v.CallID = account, run+"/"+v.LineID, run+"/"+v.CallID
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
				{contract.SubjectTopUp, "topup.json", 50}, // repeated: applied once
				// the account bills per minute: usage lines are priced, not taken
				{contract.SubjectUsage, "usage.json", 50},
				{contract.SubjectUsage, "usage_tenant_key.json", 50},
				{contract.SubjectUsage, "usage_seconds.json", 50}, // a carrier's seconds: no per-minute price on the card
				{contract.SubjectPrices, "prices_cost.json", 0},
				{contract.SubjectUsage, "usage_rated.json", 50},
				// the call's duration, 68 s, at the platform's 0.05 and the LLM's 0.08 per 60 s
				{contract.SubjectUsage, "usage_call_seconds.json", 50 - 68*0.05/60 - 68*0.08/60},
				{contract.SubjectUsage, "usage_call_seconds.json", 50 - 68*0.05/60 - 68*0.08/60}, // repeated
				// per usage from now on: a later line of the call is taken at its usage price
				{contract.SubjectAccount, "account_billing_method.json", 0},
				{contract.SubjectUsage, "usage_tts.json", 50 - 68*0.05/60 - 68*0.08/60 - 312*0.15/1000},
			}
			state := st(newFakeParents())
			for i, s := range steps {
				charges, err := applyAsHolder(t, eng, state, msg(s.subject, s.fixture))
				if err != nil {
					t.Fatalf("step %d %s: %v", i, s.fixture, err)
				}
				if s.fixture == "usage_rated.json" {
					// 310 tokens at 1.20 per 1M on the card, at 0.60 per 1M at our cost
					if c := charges[0]; c.Billed || c.Cost != "0.000372000" || c.ProviderCost != "0.000186000" || c.CostCardVersion != "cost-2" {
						t.Fatalf("rated charge %+v", c)
					}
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
	return balanceIn(t, eng, "r-acme", account)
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

// TestEngineChargesAResellerCustomerAndTheReseller also needs the engine's Redis (BILLING_REDIS, database 11).
func TestEngineChargesAResellerCustomerAndTheReseller(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	parents := &RedisParents{Client: rc, Prefix: "billing_it_" + run + ":"}
	reseller, customer := "acc-acme-"+run, "cust-"+run
	card := func(tenant, version, price string) *contract.Prices {
		return &contract.Prices{V: 1, CardVersion: version, Tenant: tenant, EffectiveAt: time.Now(),
			Rows: []contract.PriceRow{{Dimension: "text_in", Model: "gpt-4o-mini", Unit: "1000000", UnitPrice: contract.Decimal(price)}}}
	}
	account := func(tenant, acc string, parent *contract.AccountRef) *contract.Account {
		return &contract.Account{V: 1, Tenant: tenant, Account: acc, Currency: "EUR", Status: contract.AccountActive,
			CreditLimit: "0", Parent: parent, BillingMethod: contract.MethodUsage}
	}
	state := st(parents)
	usage := decodeFixture(t, contract.SubjectUsage, "usage_reseller_customer.json").(*contract.Usage)
	usage.Account, usage.LineID = customer, run+"/"+usage.LineID
	topUp := func(tenant, acc string) *contract.TopUp {
		return &contract.TopUp{V: 1, TopUpID: run + tenant, Tenant: tenant, Account: acc, Amount: "10",
			Currency: "EUR", Reason: "manual"}
	}
	for i, msg := range []any{
		card("r-acme", "acme-card-3", "0.50"), card("platform", "wholesale-acme-2", "0.20"),
		account("platform", reseller, nil), account("r-acme", customer, &contract.AccountRef{Tenant: "platform", Account: reseller}),
		topUp("platform", reseller), topUp("r-acme", customer),
		usage, usage, // repeated: each layer charged once
	} {
		if _, err := applyAsHolder(t, eng, state, msg); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	for _, c := range []struct {
		tenant, account string
		want            float64
	}{
		{"r-acme", customer, 10 - 2000*0.50/1e6},   // the reseller's price
		{"platform", reseller, 10 - 2000*0.20/1e6}, // our wholesale price
	} {
		if got := balanceIn(t, eng, c.tenant, c.account); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("%s/%s balance %v, want %v", c.tenant, c.account, got, c.want)
		}
	}
}

func balanceIn(t *testing.T, eng Engine, tenant, account string) float64 {
	t.Helper()
	var acc engine.Account
	if err := eng.Call(t.Context(), utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: tenant, Account: account}, &acc); err != nil {
		t.Fatal(err)
	}
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if b.ID == mainBalance {
			return b.Value
		}
	}
	return 0
}

// TestEngineSpendsFreeCreditBeforeMoney: a line is paid from the free credit running at its time first and then
// from the main balance; credit expired by then is not spent.
func TestEngineSpendsFreeCreditBeforeMoney(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE", "127.0.0.1:2012"), CodecJSON)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := "credit" + strconv.FormatInt(time.Now().UnixNano(), 36)
	account := "acc-" + run
	topUp := func(id, amount string, expires *time.Time) *contract.TopUp {
		m := &contract.TopUp{V: 1, TopUpID: run + id, Tenant: "r-acme", Account: account, Amount: contract.Decimal(amount),
			Currency: "EUR", Reason: "plan", ExpiresAt: expires}
		if expires != nil {
			m.Kind = contract.TopUpCredit
		}
		return m
	}
	soon, past := time.Now().Add(time.Hour), time.Now().Add(-time.Minute)
	usage := decodeFixture(t, contract.SubjectUsage, "usage_seconds.json").(*contract.Usage)  // 68 s at 0.024 per 60 s
	usage.Account, usage.LineID, usage.OccurredAt = account, run+"/"+usage.LineID, time.Now() // credit is judged at the line's time
	state := st(newFakeParents())
	for i, m := range []any{
		decodeFixture(t, contract.SubjectPrices, "prices.json"),
		&contract.Account{V: 1, Tenant: "r-acme", Account: account, Currency: "EUR", Status: contract.AccountActive,
			CreditLimit: "0", BillingMethod: contract.MethodUsage},
		topUp("money", "10", nil),
		topUp("old", "1", &past),
		topUp("plan", "0.02", &soon),
		usage,
	} {
		if _, err := applyAsHolder(t, eng, state, m); err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
	}
	var acc engine.Account
	if err := eng.Call(t.Context(), utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: "r-acme", Account: account}, &acc); err != nil {
		t.Fatal(err)
	}
	// the engine drops the expired credit when it writes the account
	want := map[string]float64{mainBalance: 10 - (0.0272 - 0.02), creditPrefix + run + "plan": 0}
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if w, ok := want[b.ID]; !ok || math.Abs(b.Value-w) > 1e-7 {
			t.Errorf("balance %s = %v, want %v", b.ID, b.Value, w)
		}
		delete(want, b.ID)
	}
	if len(want) != 0 {
		t.Errorf("balances missing: %v", want)
	}
}

// applyAsHolder applies a message as the holder does: an account's settings reach the credit states too.
func applyAsHolder(t *testing.T, eng Engine, s state, msg any) ([]contract.Charge, error) {
	t.Helper()
	if a, ok := msg.(*contract.Account); ok {
		s.Settings.(*fakeCreditStore).settings[contract.AccountRef{Tenant: a.Tenant, Account: a.Account}] =
			Settings{Status: a.Status, BillingMethod: a.BillingMethod}
	}
	return apply(t.Context(), eng, s, msg)
}

// TestEngineChargesAnAccountWithoutMoneyExactly: a postpaid account with nothing on it goes negative by exactly
// what its charges say.
func TestEngineChargesAnAccountWithoutMoneyExactly(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	account := "postpaid-" + run
	usage := decodeFixture(t, contract.SubjectUsage, "usage_call_seconds.json").(*contract.Usage)
	usage.Account, usage.LineID, usage.CallID, usage.Count = account, run+"/"+usage.LineID, run, "60"
	var charged float64
	for i, msg := range []any{
		decodeFixture(t, contract.SubjectPrices, "prices.json"),
		&contract.Account{V: 1, Tenant: "r-acme", Account: account, Currency: "EUR", Status: contract.AccountActive,
			CreditLimit: "100"},
		usage,
	} {
		charges, err := applyAsHolder(t, eng, st(newFakeParents()), msg)
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		for _, c := range charges {
			if c.Billed {
				v, _ := strconv.ParseFloat(string(c.Cost), 64)
				charged += v
			}
		}
	}
	var acc engine.Account
	if err := eng.Call(t.Context(), utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: "r-acme", Account: account}, &acc); err != nil {
		t.Fatal(err)
	}
	var balance float64
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		balance += b.Value
	}
	if charged != 0.05 || math.Abs(balance+charged) > 1e-12 {
		t.Fatalf("charged %v, balance %v", charged, balance)
	}
}
