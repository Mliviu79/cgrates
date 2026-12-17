//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"math"
	"math/big"
	"os"
	"reflect"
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
			state := st(newFakeParents())
			stamps := state.Cards.(*fakeCards).stamps
			msg := func(subject, name string) any {
				m := decodeFixture(t, subject, name)
				switch v := m.(type) {
				case *contract.Usage:
					if stamp, ok := stamps[v.CallID]; ok { // the call was answered
						stamps[run+"/"+v.CallID] = stamp
					}
					v.Account, v.LineID, v.CallID = account, run+"/"+v.LineID, run+"/"+v.CallID
				case *contract.Credit:
					v.Account, v.CreditID = account, run+"/"+v.CreditID
				case *contract.Account:
					v.Account = account
				}
				return m
			}
			steps := []struct {
				subject, fixture string
				balance          float64 // main balance after the step
			}{
				{contract.SubjectAccount, "account.json", 0},
				{contract.SubjectCredit, "credit_topup.json", 50},
				{contract.SubjectCredit, "credit_topup.json", 50}, // repeated: applied once
				// the account bills per minute: usage lines are priced, not taken
				{contract.SubjectUsage, "usage.json", 50},
				{contract.SubjectUsage, "usage_tenant_key.json", 50},
				{contract.SubjectUsage, "usage_seconds.json", 50}, // a carrier's seconds: no per-minute price on the card
				{contract.SubjectUsage, "usage_rated.json", 50},
				// the call's duration, 68 s, at the platform's 0.05 and the LLM's 0.08 per 60 s
				{contract.SubjectUsage, "usage_call_seconds.json", 50 - 68*0.05/60 - 68*0.08/60},
				{contract.SubjectUsage, "usage_call_seconds.json", 50 - 68*0.05/60 - 68*0.08/60}, // repeated
				// per usage from now on: a later line of the call is taken at its usage price
				{contract.SubjectAccount, "account_billing_method.json", 0},
				{contract.SubjectUsage, "usage_tts.json", 50 - 68*0.05/60 - 68*0.08/60 - 312*0.15/1000},
			}
			for i, s := range steps {
				m := msg(s.subject, s.fixture)
				if u, ok := m.(*contract.Usage); ok && s.fixture == "usage_tts.json" {
					// the fixture shares its line id with usage_tenant_key.json, whose content differs: under the
					// same id it would be refused, so the seller's characters are a line of their own here
					u.LineID += "/seller"
				}
				charges, err := applyAsHolder(t, eng, state, m)
				if err != nil {
					t.Fatalf("step %d %s: %v", i, s.fixture, err)
				}
				if s.fixture == "usage_rated.json" {
					// 310 tokens at 1.20 per 1M on the card, at 0.60 per 1M at our cost
					if c := charges[0]; c.Billed || c.Cost != "0.000372000" || c.ProviderCost != "0.000186000" || c.CostFrom == nil {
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
	account := func(tenant, acc string, parent *contract.AccountRef) *contract.Account {
		return &contract.Account{V: 1, Tenant: tenant, Account: acc, Status: contract.AccountActive,
			Parent: parent, BillingMethod: contract.MethodUsage}
	}
	state := st(parents)
	sheets := state.Sheets.(*fakeSheets)
	sheets.prices["acme-card-3/gpt-4o-mini"] = []contract.SheetRow{row("text_in", "1000000", "0.50")}
	sheets.prices["wholesale-acme-2/gpt-4o-mini"] = []contract.SheetRow{row("text_in", "1000000", "0.20")}
	usage := decodeFixture(t, contract.SubjectUsage, "usage_reseller_customer.json").(*contract.Usage)
	usage.Account, usage.LineID = customer, run+"/"+usage.LineID
	topUp := func(tenant, acc string) *contract.Credit {
		return &contract.Credit{V: 1, CreditID: run + tenant, Tenant: tenant, Account: acc, Amount: "10",
			Source: contract.SourceTopUp}
	}
	for i, msg := range []any{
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
	topUp := func(id, amount string, expires *time.Time) *contract.Credit {
		m := &contract.Credit{V: 1, CreditID: run + id, Tenant: "r-acme", Account: account, Amount: contract.Decimal(amount),
			Source: contract.SourceTopUp, ExpiresAt: expires}
		if expires != nil {
			m.Source = contract.SourcePlan
		}
		return m
	}
	soon, past := time.Now().Add(time.Hour), time.Now().Add(-time.Minute)
	usage := decodeFixture(t, contract.SubjectUsage, "usage_seconds.json").(*contract.Usage)  // 68 s at 0.024 per 60 s
	usage.Account, usage.LineID, usage.OccurredAt = account, run+"/"+usage.LineID, time.Now() // credit is judged at the line's time
	state := st(newFakeParents())
	for i, m := range []any{
		&contract.Account{V: 1, Tenant: "r-acme", Account: account, Status: contract.AccountActive,
			BillingMethod: contract.MethodUsage},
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

// TestEngineLateLineSpendsWhatIsSpendableNow: a line that happened two hours ago, applied now, spends the credit
// spendable now: a plan credit that was running when the usage happened but has expired since is not spent, so a
// period whose bill is out never gets a debit; the line's charge says when it was applied.
func TestEngineLateLineSpendsWhatIsSpendableNow(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE", "127.0.0.1:2012"), CodecJSON)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := "late" + strconv.FormatInt(time.Now().UnixNano(), 36)
	account := "acc-" + run
	ended := time.Now().Add(-time.Minute)
	usage := decodeFixture(t, contract.SubjectUsage, "usage_seconds.json").(*contract.Usage) // 68 s at 0.024 per 60 s
	usage.Account, usage.LineID, usage.OccurredAt = account, run+"/"+usage.LineID, time.Now().Add(-2*time.Hour)
	state := st(newFakeParents())
	var charges []contract.Charge
	before := time.Now().Truncate(time.Second)
	for i, m := range []any{
		&contract.Account{V: 1, Tenant: "r-acme", Account: account, Status: contract.AccountActive,
			BillingMethod: contract.MethodUsage},
		&contract.Credit{V: 1, CreditID: run + "money", Tenant: "r-acme", Account: account, Amount: "10",
			Source: contract.SourceTopUp},
		&contract.Credit{V: 1, CreditID: run + "plan", Tenant: "r-acme", Account: account, Amount: "1",
			Source: contract.SourcePlan, ExpiresAt: &ended},
		usage,
	} {
		out, err := applyAsHolder(t, eng, state, m)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		charges = append(charges, out...)
	}
	if len(charges) != 1 {
		t.Fatalf("charges = %+v, want one", charges)
	}
	c := charges[0]
	if want := []contract.Debit{{TopUps: true, Amount: "0.027200000"}}; !reflect.DeepEqual(c.Debits, want) {
		t.Errorf("debits = %+v, want %+v", c.Debits, want)
	}
	if c.AppliedAt.Before(before) || !c.OccurredAt.Equal(usage.OccurredAt) {
		t.Errorf("applied_at %v occurred_at %v: want applied now, occurred two hours ago", c.AppliedAt, c.OccurredAt)
	}
}

// TestEngineDebitsCreditsInSpendOrder needs the engine of TestEngineAppliesTheFixtures: a line costing 0.0272 is
// debited from the plan credit, then the soonest expiring credit, then credit without expiry, and the rest from the
// top-ups, whatever order the credits arrived in. Amounts are whole increments (0.0004 a second): the engine never
// splits one increment across two credits, so a remainder below one increment stays on its credit.
func TestEngineDebitsCreditsInSpendOrder(t *testing.T) {
	for name, at := range map[string]struct{ addr, codec string }{
		"json": {envOr("BILLING_ENGINE", "127.0.0.1:2012"), CodecJSON},
		"gob":  {envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB},
	} {
		t.Run(name, func(t *testing.T) { debitsInSpendOrder(t, at.addr, at.codec) })
	}
}

func debitsInSpendOrder(t *testing.T, addr, codec string) {
	eng, err := NewRPCEngine(addr, codec)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := "order" + codec + strconv.FormatInt(time.Now().UnixNano(), 36)
	account := "acc-" + run
	in := func(h time.Duration) *time.Time { x := time.Now().Add(h).Truncate(time.Second); return &x }
	credit := func(id, source, amount string, expires *time.Time) *contract.Credit {
		return &contract.Credit{V: 1, CreditID: run + id, Tenant: "r-acme", Account: account,
			Amount: contract.Decimal(amount), Source: source, ExpiresAt: expires}
	}
	usage := decodeFixture(t, contract.SubjectUsage, "usage_seconds.json").(*contract.Usage) // 68 s at 0.024 per 60 s
	usage.Account, usage.LineID, usage.OccurredAt = account, run+"/"+usage.LineID, time.Now()
	state := st(newFakeParents())
	for i, m := range []any{
		&contract.Account{V: 1, Tenant: "r-acme", Account: account, Status: contract.AccountActive,
			BillingMethod: contract.MethodUsage},
		credit("topup", contract.SourceTopUp, "10", nil),
		credit("goodwill", contract.SourceGoodwill, "0.01", nil),
		credit("later", contract.SourceStaff, "1", in(5*time.Hour)),
		credit("promo", contract.SourcePromotional, "0.012", in(2*time.Hour)),
		credit("plan", contract.SourcePlan, "0.004", in(3*time.Hour)),
		usage,
	} {
		charges, err := applyAsHolder(t, eng, state, m)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if m != any(usage) {
			continue
		}
		// the charge says what it took from which credit, in the order spent
		want := []contract.Debit{{Credit: run + "plan", Amount: "0.004000000"},
			{Credit: run + "promo", Amount: "0.012000000"}, {Credit: run + "later", Amount: "0.011200000"}}
		if len(charges) != 1 || !reflect.DeepEqual(charges[0].Debits, want) {
			t.Errorf("charges %+v, want debits %+v", charges, want)
		}
	}
	var acc engine.Account
	if err := eng.Call(t.Context(), utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: "r-acme", Account: account}, &acc); err != nil {
		t.Fatal(err)
	}
	// plan 0.004, promo 0.012, then "later" (expiring) pays the remaining 0.0112; goodwill and top-ups are untouched
	want := map[string]float64{creditPrefix + run + "plan": 0, creditPrefix + run + "promo": 0,
		creditPrefix + run + "later": 1 - 0.0112, creditPrefix + run + "goodwill": 0.01, mainBalance: 10}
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
	if c, ok := msg.(*contract.Credit); ok {
		_, err := applyCredit(t.Context(), eng, c, time.Now())
		return nil, err
	}
	return apply(t.Context(), eng, s, msg)
}

// TestEngineDebitsATieredLinesAmount: a graduated row's lines take what each adds, to nine decimals.
func TestEngineDebitsATieredLinesAmount(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	state := st(newFakeParents())
	state.Cards.(*fakeCards).stamps[run] = Stamp{At: time.Date(2026, 12, 5, 10, 0, 5, 0, time.UTC), Card: "card-7"}
	acc := "acc-tiers-" + run
	state.Settings.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "r-acme", Account: acc}] =
		Settings{Status: contract.AccountActive, BillingMethod: contract.MethodUsage}
	state.Sheets.(*fakeSheets).prices["*/gpt-4o-mini"] = []contract.SheetRow{{Dimension: "text_in",
		Unit: "1000000", UnitPrice: "0.3", ChargeModel: contract.ChargeGraduated,
		Accumulate: contract.AccumulateAccount,
		Tiers:      []contract.Tier{{UpTo: "1000", UnitPrice: "0.3"}, {UnitPrice: "0.123456"}}}}
	line := func(id, count string) *contract.Usage {
		u := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
		u.Account, u.CallID, u.LineID, u.Count = acc, run, run+"/"+id, contract.Decimal(count)
		return u
	}
	for i, msg := range []any{
		&contract.Account{V: 1, Tenant: "r-acme", Account: acc, Status: contract.AccountActive,
			BillingMethod: contract.MethodUsage},
		&contract.Credit{V: 1, CreditID: run, Tenant: "r-acme", Account: acc, Amount: "10",
			Source: contract.SourceTopUp},
		line("1", "700"), // 700 at 0.3 per million: 0.00021
		line("2", "700"), // 300 at 0.3, 400 at 0.123456: 0.00009 + 0.0000493824 = 0.000139382 (to nine decimals)
		line("2", "700"), // repeated: charged once
		line("3", "0.5"), // the total moves from 0.000349382 to 0.000349444
	} {
		if _, err := applyAsHolder(t, eng, state, msg); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	want := 10 - 0.000349444
	if got := balanceIn(t, eng, "r-acme", acc); math.Abs(got-want) > 1e-12 {
		t.Fatalf("balance %.12f, want %.12f", got, want)
	}
}

// TestEngineTakesTheSameForAQuantityHoweverItIsSplit: 60 one-second lines of a call at 0.13 a minute take what one
// 60-second line takes, 0.13, in the engine's balance, and a large line takes its amount without a record per
// billionth.
func TestEngineTakesTheSameForAQuantityHoweverItIsSplit(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	taken := func(name string, counts []string) float64 {
		state := st(newFakeParents())
		acc := "acc-split-" + name + run
		state.Settings.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "r-acme", Account: acc}] =
			Settings{Status: contract.AccountActive, BillingMethod: contract.MethodUsage}
		state.Sheets.(*fakeSheets).prices["*/gpt-4o-mini"] = []contract.SheetRow{row("text_in", "60", "0.13")}
		state.Cards.(*fakeCards).stamps[run+name] = Stamp{At: time.Now(), Card: "card-7"}
		msgs := []any{&contract.Account{V: 1, Tenant: "r-acme", Account: acc, Status: contract.AccountActive,
			BillingMethod: contract.MethodUsage},
			&contract.Credit{V: 1, CreditID: run + name, Tenant: "r-acme", Account: acc, Amount: "1000",
				Source: contract.SourceTopUp}}
		for i, c := range counts {
			u := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
			u.Account, u.CallID, u.LineID, u.Count = acc, run+name, run+name+"/"+strconv.Itoa(i), contract.Decimal(c)
			msgs = append(msgs, u)
		}
		for i, msg := range msgs {
			if _, err := applyAsHolder(t, eng, state, msg); err != nil {
				t.Fatalf("%s message %d: %v", name, i, err)
			}
		}
		return 1000 - balanceIn(t, eng, "r-acme", acc)
	}
	ones := make([]string, 60)
	for i := range ones {
		ones[i] = "1"
	}
	if one, split := taken("one", []string{"60"}), taken("split", ones); math.Abs(one-0.13) > 1e-12 ||
		math.Abs(split-0.13) > 1e-12 {
		t.Fatalf("one line took %.12f, 60 lines %.12f: want 0.13 each", one, split)
	}
	// 4 hours and a second: 31.202166667 credits to the billionth, in a few thousand engine steps
	start := time.Now()
	if big := taken("big", []string{"14401"}); math.Abs(big-31.202166667) > 1e-12 {
		t.Fatalf("a large line took %.12f, want 31.202166667", big)
	}
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("a large line took %v to rate", d)
	}
}

// TestEngineChargesALineOnceWhateverSecondItComesAgainIn: a line applied again in a later second, its first applied
// time lost, is the same request to the engine: answered from its money record, never debited twice.
func TestEngineChargesALineOnceWhateverSecondItComesAgainIn(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	state := st(newFakeParents())
	acc := "acc-again-" + run
	state.Settings.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "r-acme", Account: acc}] =
		Settings{Status: contract.AccountActive, BillingMethod: contract.MethodUsage}
	state.Sheets.(*fakeSheets).prices["*/gpt-4o-mini"] = []contract.SheetRow{row("text_in", "1000000", "0.3")}
	state.Cards.(*fakeCards).stamps[run] = Stamp{At: time.Now(), Card: "card-7"}
	now := time.Now()
	state.Now = func() time.Time { return now }
	line := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
	line.Account, line.CallID, line.LineID = acc, run, run+"/1"
	for i, msg := range []any{
		&contract.Account{V: 1, Tenant: "r-acme", Account: acc, Status: contract.AccountActive,
			BillingMethod: contract.MethodUsage},
		&contract.Credit{V: 1, CreditID: run, Tenant: "r-acme", Account: acc, Amount: "10",
			Source: contract.SourceTopUp},
		line,
	} {
		if _, err := applyAsHolder(t, eng, state, msg); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	once := balanceIn(t, eng, "r-acme", acc)
	clear(state.Cards.(*fakeCards).applied)
	now = now.Add(2 * time.Second)
	if _, err := applyAsHolder(t, eng, state, line); err != nil {
		t.Fatalf("the line again: %v", err)
	}
	if got := balanceIn(t, eng, "r-acme", acc); got != once || once >= 10 {
		t.Fatalf("balance %v after the line came again, want %v (charged once)", got, once)
	}
}

// A debit made now tells the balance it left, the engine's own; a line sent again is answered from its money record,
// which tells the balance of then, so it tells none: taken as the balance now, it would give back credit.
func TestEngineTellsTheBalanceOnlyOfADebitMadeNow(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	state := st(newFakeParents())
	acc := "acc-told-" + run
	ref := contract.AccountRef{Tenant: "r-acme", Account: acc}
	state.Settings.(*fakeCreditStore).settings[ref] = Settings{Status: contract.AccountActive,
		BillingMethod: contract.MethodUsage}
	state.Sheets.(*fakeSheets).prices["*/gpt-4o-mini"] = []contract.SheetRow{row("text_in", "1000000", "0.3")}
	state.Cards.(*fakeCards).stamps[run] = Stamp{At: time.Now(), Card: "card-7"}
	for i, msg := range []any{
		&contract.Account{V: 1, Tenant: "r-acme", Account: acc, Status: contract.AccountActive,
			BillingMethod: contract.MethodUsage},
		&contract.Credit{V: 1, CreditID: run, Tenant: "r-acme", Account: acc, Amount: "10",
			Source: contract.SourceTopUp},
	} {
		if _, err := applyAsHolder(t, eng, state, msg); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	line := func(n string) *contract.Usage {
		l := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
		l.Account, l.CallID, l.LineID = acc, run, run+"/"+n
		return l
	}
	told := func(l *contract.Usage) (Money, bool) {
		t.Helper()
		state.Money = map[contract.AccountRef]Money{}
		if _, err := applyAsHolder(t, eng, state, l); err != nil {
			t.Fatal(err)
		}
		m, ok := state.Money[ref]
		return m, ok
	}
	c := &Credit{Config: testCreditConfig}
	for _, n := range []string{"a", "b"} {
		m, ok := told(line(n))
		sum, _ := c.sumOf(m, time.Now())
		if want := balanceIn(t, eng, "r-acme", acc); !ok || m == nil || sum != want {
			t.Fatalf("line %s told %v (%v), sum %v, want the engine's %v", n, m, ok, sum, want)
		}
	}
	if m, ok := told(line("a")); !ok || m != nil {
		t.Fatalf("line a again told %v (%v), want no balance told", m, ok)
	}
}

// TestEngineNeverChargesAgainAChargeStartedByPlaces: a charge debited place by place before amount debits, whole or
// only its first place (the holder stopped in between), is finished place by place when the line comes again: the
// engine refuses its amount debit, so the account is charged the line's amount exactly once.
func TestEngineNeverChargesAgainAChargeStartedByPlaces(t *testing.T) {
	eng, err := NewRPCEngine(envOr("BILLING_ENGINE_GOB", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	state := st(newFakeParents())
	acc := "acc-places-" + run
	ref := contract.AccountRef{Tenant: "r-acme", Account: acc}
	state.Settings.(*fakeCreditStore).settings[ref] = Settings{Status: contract.AccountActive,
		BillingMethod: contract.MethodUsage}
	state.Sheets.(*fakeSheets).prices["*/gpt-4o-mini"] = []contract.SheetRow{row("text_in", "1000000", "0.3")}
	state.Cards.(*fakeCards).stamps[run] = Stamp{At: time.Now(), Card: "card-7"}
	for i, msg := range []any{
		&contract.Account{V: 1, Tenant: "r-acme", Account: acc, Status: contract.AccountActive,
			BillingMethod: contract.MethodUsage},
		&contract.Credit{V: 1, CreditID: run, Tenant: "r-acme", Account: acc, Amount: "100",
			Source: contract.SourceTopUp},
	} {
		if _, err := applyAsHolder(t, eng, state, msg); err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
	}
	line := func(n string) *contract.Usage {
		l := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
		l.Account, l.CallID, l.LineID, l.Count = acc, run, run+"/"+n, "41250000" // 12.375: places 0 and 3
		return l
	}
	sheet, err := sheetFor(t.Context(), eng, state, run, time.Now(), "r-acme", "card-7", "openai", "gpt-4o-mini")
	if err != nil {
		t.Fatal(err)
	}
	if err := loadSheet(t.Context(), eng, "r-acme", sheet.id, sheet.sheet); err != nil {
		t.Fatal(err)
	}
	parts, err := amountParts(big.NewRat(12375, 1000))
	if err != nil || len(parts) != 2 {
		t.Fatalf("parts %+v (%v), want two places", parts, err)
	}
	applied, nothing := time.Now(), func(Money) {}
	// line a: debited whole by places; line b: only its first place
	a, b := line("a"), line("b")
	if _, err := rateByPlaces(t.Context(), eng, a, parts, "r-acme", acc, sheet.id, a.LineID, applied, true,
		nothing); err != nil {
		t.Fatal(err)
	}
	if _, _, err := ratePart(t.Context(), eng, b, parts[0], "r-acme", acc, sheet.id, b.LineID, applied, true,
		nothing); err != nil {
		t.Fatal(err)
	}
	if got := balanceIn(t, eng, "r-acme", acc); math.Abs(got-(100-12.375-12)) > 1e-9 {
		t.Fatalf("balance %v before the lines come again, want %v", got, 100-12.375-12)
	}
	for round := range 2 {
		for _, l := range []*contract.Usage{line("a"), line("b")} {
			charges, err := applyAsHolder(t, eng, state, l)
			if err != nil || len(charges) != 1 || charges[0].Cost != "12.375000000" {
				t.Fatalf("round %d line %s: charges %+v (%v), want 12.375", round, l.LineID, charges, err)
			}
		}
		if got := balanceIn(t, eng, "r-acme", acc); math.Abs(got-(100-2*12.375)) > 1e-9 {
			t.Fatalf("round %d: balance %v, want %v: each line charged once", round, got, 100-2*12.375)
		}
	}
	// a line never charged by places is one amount debit, charged once however often it comes
	for range 2 {
		if _, err := applyAsHolder(t, eng, state, line("c")); err != nil {
			t.Fatal(err)
		}
	}
	if got := balanceIn(t, eng, "r-acme", acc); math.Abs(got-(100-3*12.375)) > 1e-9 {
		t.Fatalf("balance %v, want %v", got, 100-3*12.375)
	}
}
