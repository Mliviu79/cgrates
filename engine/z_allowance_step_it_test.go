//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// credits is x credits in a Ledger resource's steps (the engine's rounding decimals).
func credits(x float64) float64 { return x * math.Pow10(globalRoundingDecimals) }

// allowanceDM is the Redis of the money tests with account 1001 (13 credits spendable at debitAt: amountAccount), a
// fence at generation 7, and a ResourceS over it with seconds (100) and credit (a Ledger resource), each change
// stored at once.
func allowanceDM(t *testing.T) (*RedisStorage, *ResourceService) {
	t.Helper()
	rs, dmMoney := conditionDM(t)
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	cfg.ResourceSCfg().StoreInterval = -1
	for _, p := range []*ResourceProfile{
		{Tenant: "cgrates.org", ID: "seconds", ThresholdIDs: []string{utils.MetaNone}, Limit: 100, Weight: 20,
			UsageTTL: time.Hour, Stored: true},
		{Tenant: "cgrates.org", ID: "credit", ThresholdIDs: []string{utils.MetaNone}, Ledger: true, Weight: 10,
			UsageTTL: time.Hour, Stored: true},
	} {
		if err := dmMoney.SetResourceProfile(p, true); err != nil {
			t.Fatal(err)
		}
	}
	rS := NewResourceService(dmMoney, cfg, NewFilterS(cfg, nil, dmMoney), nil)
	SetAllowanceService(rS)
	t.Cleanup(func() { SetAllowanceService(nil) })
	return rs, rS
}

// stepDebit is debit key of amount with an allowance step on seconds and credit.
func stepDebit(key string, amount float64, op, usage string, units map[string]float64) AmountDebit {
	d := fenced(debit(key, amount), "7")
	d.Allowance = &AllowanceStep{Op: op, UsageID: usage, ProfileIDs: []string{"seconds", "credit"}, UnitsOf: units}
	return d
}

// inMemory is what ResourceS holds of id now: [pending, posted].
func inMemory(t *testing.T, rS *ResourceService, id string) [2]float64 {
	t.Helper()
	var r Resource
	if err := rS.V1GetResource(context.Background(), &utils.TenantIDWithAPIOpts{TenantID: &utils.TenantID{
		Tenant: "cgrates.org", ID: id}}, &r); err != nil {
		t.Fatal(err)
	}
	return held(&r)
}

// inRedis is what Redis holds of id: [pending, posted].
func inRedis(t *testing.T, rs *RedisStorage, id string) [2]float64 {
	t.Helper()
	r, err := rs.GetResourceDrv("cgrates.org", id)
	if err == utils.ErrNotFound {
		return [2]float64{}
	}
	if err != nil {
		t.Fatal(err)
	}
	return held(r)
}

// A claim with no debit, then a debit with its final capture: each commits with its money record in one write, and
// Redis holds what memory holds.
func TestADebitAndItsAllowanceStepCommitTogether(t *testing.T) {
	rs, rS := allowanceDM(t)
	got, err := DebitAmount(stepDebit("g1", 0, AllowanceClaim, "c1", map[string]float64{"seconds": 60,
		"credit": credits(5)}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Allowance == nil {
		t.Fatal("a claim answered without what it did")
	}
	for id, want := range map[string][2]float64{"seconds": {60, 0}, "credit": {credits(5), 0}} {
		if m, r := inMemory(t, rS, id), inRedis(t, rs, id); m != want || r != want {
			t.Fatalf("%s memory %v, Redis %v, want %v", id, m, r, want)
		}
	}
	if got, err = DebitAmount(stepDebit("u1", 3, AllowanceFinal, "c1", map[string]float64{"seconds": 70,
		"credit": credits(3)}), nil); err != nil {
		t.Fatal(err)
	}
	if got.Allowance == nil || got.Allowance.Excess["seconds"] != 10 {
		t.Fatalf("capture answered %+v, want 10 s past the claim", got.Allowance)
	}
	for id, want := range map[string][2]float64{"seconds": {0, 70}, "credit": {0, 0}} {
		if m, r := inMemory(t, rS, id), inRedis(t, rs, id); m != want || r != want {
			t.Fatalf("%s memory %v, Redis %v, want %v: credit posts nothing, the debit took it", id, m, r, want)
		}
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 10 {
		t.Fatalf("balances %v, want 10 spendable after 3", b)
	}
}

// A write the fence refuses stores nothing and leaves memory as it was: the step is undone with the money.
func TestARefusedMoneyWriteUndoesItsAllowanceStep(t *testing.T) {
	rs, rS := allowanceDM(t)
	if _, err := DebitAmount(stepDebit("g1", 0, AllowanceClaim, "c1", map[string]float64{"seconds": 60,
		"credit": credits(5)}), nil); err != nil {
		t.Fatal(err)
	}
	stale := stepDebit("u1", 3, AllowanceFinal, "c1", map[string]float64{"seconds": 40, "credit": credits(3)})
	stale = fenced(stale, "6")
	if _, err := DebitAmount(stale, nil); !errors.Is(err, utils.ErrMoneyFenced) && (err == nil ||
		err.Error() != utils.ErrMoneyFenced.Error()) {
		t.Fatalf("a stale writer's debit: %v, want %v", err, utils.ErrMoneyFenced)
	}
	for id, want := range map[string][2]float64{"seconds": {60, 0}, "credit": {credits(5), 0}} {
		if m, r := inMemory(t, rS, id), inRedis(t, rs, id); m != want || r != want {
			t.Fatalf("%s memory %v, Redis %v after a refused write, want %v", id, m, r, want)
		}
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 13 {
		t.Fatalf("balances %v after a refused write, want 13 spendable", b)
	}
}

// A repeat is answered from the money record with what the step did, without doing it again; the same key with
// another step is refused.
func TestARepeatedStepIsAnsweredNotApplied(t *testing.T) {
	_, rS := allowanceDM(t)
	if _, err := DebitAmount(stepDebit("g1", 0, AllowanceClaim, "c1", map[string]float64{"seconds": 60,
		"credit": credits(5)}), nil); err != nil {
		t.Fatal(err)
	}
	capture := stepDebit("u1", 1, AllowanceCapture, "c1", map[string]float64{"seconds": 70, "credit": credits(1)})
	first, err := DebitAmount(capture, nil)
	if err != nil {
		t.Fatal(err)
	}
	again, err := DebitAmount(capture, nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.Fresh || again.Allowance == nil || again.Allowance.Excess["seconds"] != first.Allowance.Excess["seconds"] {
		t.Fatalf("repeat answered %+v (fresh %v), want the first answer %+v", again.Allowance, again.Fresh,
			first.Allowance)
	}
	if got := inMemory(t, rS, "seconds"); got != [2]float64{0, 70} {
		t.Fatalf("seconds %v after a repeat, want [0 70]: posted once", got)
	}
	other := stepDebit("u1", 1, AllowanceCapture, "c1", map[string]float64{"seconds": 80, "credit": credits(1)})
	if _, err := DebitAmount(other, nil); err == nil || !errors.Is(err, utils.ErrIDReused) &&
		err.Error() != utils.ErrIDReused.Error() {
		t.Fatalf("the key with another step: %v, want %v", err, utils.ErrIDReused)
	}
}

// A credit claim is judged on the account as its own debit leaves it: refused, it takes neither the credit nor the
// debit; and a Ledger resource is never claimed apart from a debit.
func TestACreditClaimSeesItsOwnDebit(t *testing.T) {
	_, rS := allowanceDM(t)
	if _, err := DebitAmount(stepDebit("g1", 2, AllowanceClaim, "c1", map[string]float64{"seconds": 1,
		"credit": credits(12)}), nil); err == nil {
		t.Fatal("12 credits claimed on 13 less a debit of 2")
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 13 {
		t.Fatalf("balances %v after a refused claim, want 13: its debit not taken", b)
	}
	if _, err := DebitAmount(stepDebit("g1", 2, AllowanceClaim, "c1", map[string]float64{"seconds": 1,
		"credit": credits(11)}), nil); err != nil {
		t.Fatalf("11 credits on 13 less a debit of 2: %v", err)
	}
	var reply string
	if err := rS.V1AllocateResources(context.Background(), &utils.CGREvent{Tenant: "cgrates.org", ID: "alone",
		Event: map[string]any{"Account": "1001"}, APIOpts: map[string]any{utils.OptsResourcesUsageID: "c2",
			utils.OptsResourcesAllMatched: true, utils.OptsResourcesProfileIDs: []string{"credit"},
			utils.OptsResourcesUnitsOf: map[string]any{"credit": 1}}}, &reply); err == nil {
		t.Fatal("a credit claimed apart from a debit")
	}
}

// Debits each claiming the credit they cost, at once, on 13 credits: each sees the others' debits and claims, so
// exactly six get through (the seventh would leave 13 - 7 - 6 = 0 for its claim of 1) and the refused take nothing.
func TestCreditClaimsAtOnceNeverOverspend(t *testing.T) {
	rs, rS := allowanceDM(t)
	var wg sync.WaitGroup
	var mu sync.Mutex
	won := 0
	for i := range 10 {
		wg.Go(func() {
			key := string(rune('a' + i))
			if _, err := DebitAmount(stepDebit("g"+key, 1, AllowanceClaim, "c"+key,
				map[string]float64{"seconds": 1, "credit": credits(1)}), nil); err == nil {
				mu.Lock()
				won++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if won != 6 {
		t.Fatalf("%d debits with their claims got through, want 6", won)
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 7 {
		t.Fatalf("balances %v, want 7 spendable after 6 debits of 1", b)
	}
	if m, r := inMemory(t, rS, "credit"), inRedis(t, rs, "credit"); m != [2]float64{credits(6), 0} || m != r {
		t.Fatalf("credit memory %v, Redis %v, want 6 credits pending", m, r)
	}
}
