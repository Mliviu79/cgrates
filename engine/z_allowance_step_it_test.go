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
		{Tenant: "cgrates.org", ID: "daily", ThresholdIDs: []string{utils.MetaNone}, Limit: 100, Weight: 30,
			UsageTTL: time.Hour, Stored: true, Recurrence: &Recurrence{Interval: "P1D",
				Anchor: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}},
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
	d.Allowances = []*AllowanceStep{{Op: op, UsageID: usage, ProfileIDs: []string{"seconds", "credit"},
		UnitsOf: units}}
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
	if len(got.Allowances) != 1 {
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
	if len(got.Allowances) != 1 || got.Allowances[0].Excess["seconds"] != 10 {
		t.Fatalf("capture answered %+v, want 10 s past the claim", got.Allowances)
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
	if again.Fresh || len(again.Allowances) != 1 ||
		again.Allowances[0].Excess["seconds"] != first.Allowances[0].Excess["seconds"] {
		t.Fatalf("repeat answered %+v (fresh %v), want the first answer %+v", again.Allowances, again.Fresh,
			first.Allowances)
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

// renewal is what a running call sends: a capture of what it used on its claim, then its next claim, optional.
func renewal(key string, amount float64, usage string, used, next map[string]float64) AmountDebit {
	d := fenced(debit(key, amount), "7")
	d.Allowances = []*AllowanceStep{
		{Op: AllowanceCapture, UsageID: usage, ProfileIDs: []string{"seconds", "credit"}, UnitsOf: used},
		{Op: AllowanceClaim, UsageID: usage, ProfileIDs: []string{"seconds", "credit"}, UnitsOf: next, Optional: true},
	}
	return d
}

// A renewal whose next claim is refused still commits its capture and its debit (RFC 8506: used units are deducted
// whether or not new units are granted); granted, both commit and the claim holds the next units.
func TestARenewalKeepsItsCaptureWhenItsClaimIsRefused(t *testing.T) {
	rs, rS := allowanceDM(t)
	if _, err := DebitAmount(stepDebit("g1", 0, AllowanceClaim, "c1", map[string]float64{"seconds": 60,
		"credit": credits(5)}), nil); err != nil {
		t.Fatal(err)
	}
	got, err := DebitAmount(renewal("r1", 2, "c1", map[string]float64{"seconds": 60, "credit": credits(2)},
		map[string]float64{"seconds": 50, "credit": credits(5)}), nil)
	if err != nil {
		t.Fatalf("a renewal whose claim has no room: %v, want its capture committed", err)
	}
	if len(got.Allowances) != 2 || got.Allowances[0].Refused || !got.Allowances[1].Refused {
		t.Fatalf("renewal answered %+v, want the capture done and the claim refused", got.Allowances)
	}
	if m, r := inMemory(t, rS, "seconds"), inRedis(t, rs, "seconds"); m != [2]float64{0, 60} || m != r {
		t.Fatalf("seconds memory %v, Redis %v, want 60 posted and nothing held", m, r)
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 11 {
		t.Fatalf("balances %v, want 11 after the renewal's debit of 2", b)
	}
	if got, err = DebitAmount(renewal("r2", 0, "c1", map[string]float64{"seconds": 0, "credit": 0},
		map[string]float64{"seconds": 40, "credit": credits(5)}), nil); err != nil || got.Allowances[1].Refused {
		t.Fatalf("a renewal with room: %+v %v", got, err)
	}
	if m, r := inMemory(t, rS, "seconds"), inRedis(t, rs, "seconds"); m != [2]float64{40, 60} || m != r {
		t.Fatalf("seconds memory %v, Redis %v, want 40 held and 60 posted", m, r)
	}
}

// A request whose later step fails for good undoes the steps before it and takes no money.
func TestAFailedStepUndoesTheStepsBeforeIt(t *testing.T) {
	rs, rS := allowanceDM(t)
	if _, err := DebitAmount(stepDebit("g1", 0, AllowanceClaim, "c1", map[string]float64{"seconds": 60,
		"credit": credits(5)}), nil); err != nil {
		t.Fatal(err)
	}
	d := renewal("r1", 2, "c1", map[string]float64{"seconds": 60, "credit": credits(2)},
		map[string]float64{"seconds": 50, "credit": credits(5)})
	d.Allowances[1].Optional = false
	if _, err := DebitAmount(d, nil); err == nil {
		t.Fatal("a renewal whose required claim has no room was taken")
	}
	if m, r := inMemory(t, rS, "seconds"), inRedis(t, rs, "seconds"); m != [2]float64{60, 0} || m != r {
		t.Fatalf("seconds memory %v, Redis %v, want the claim of 60 as it was", m, r)
	}
	if b := amountBalances(t, dm); b["main"]+b["credit_c"]+b["credit_p"] != 13 {
		t.Fatalf("balances %v, want 13: no debit", b)
	}
	// both steps applied, then the write refused (a stale writer): the claim's change and the capture both undone
	stale := fenced(renewal("r2", 1, "c1", map[string]float64{"seconds": 20, "credit": credits(1)},
		map[string]float64{"seconds": 30, "credit": credits(2)}), "6")
	if _, err := DebitAmount(stale, nil); err == nil {
		t.Fatal("a stale writer's renewal was taken")
	}
	if m, r := inMemory(t, rS, "seconds"), inRedis(t, rs, "seconds"); m != [2]float64{60, 0} || m != r {
		t.Fatalf("seconds memory %v, Redis %v after a refused renewal, want the claim of 60 as it was", m, r)
	}
	var sec Resource
	if err := rS.V1GetResource(context.Background(), &utils.TenantIDWithAPIOpts{TenantID: &utils.TenantID{
		Tenant: "cgrates.org", ID: "seconds"}}, &sec); err != nil {
		t.Fatal(err)
	}
	sec.tUsage = nil // recounted from the claims held: the kept total matched them
	if got := held(&sec); got != [2]float64{60, 0} {
		t.Fatalf("seconds recounted %v, want [60 0]", got)
	}
}

// A capture of usage from a past window and the next claim in the current one, in one request: each lands in its
// own window's record.
func TestARenewalAcrossAWindowEnd(t *testing.T) {
	rs, _ := allowanceDM(t)
	now := time.Now().UTC()
	yesterday := now.Add(-24 * time.Hour)
	d := fenced(debit("r1", 1), "7")
	d.Allowances = []*AllowanceStep{
		{Op: AllowanceCapture, UsageID: "c1", ProfileIDs: []string{"daily"}, UnitsOf: map[string]float64{"daily": 30},
			Time: yesterday},
		{Op: AllowanceClaim, UsageID: "c1", ProfileIDs: []string{"daily"}, UnitsOf: map[string]float64{"daily": 20},
			Time: now, Optional: true},
	}
	if _, err := DebitAmount(d, nil); err != nil {
		t.Fatal(err)
	}
	day := func(at time.Time) string {
		return windowID("daily", time.Date(at.Year(), at.Month(), at.Day(), 0, 0, 0, 0, time.UTC))
	}
	if got := inRedis(t, rs, day(yesterday)); got != [2]float64{0, 30} {
		t.Fatalf("yesterday's window %v, want 30 posted", got)
	}
	if got := inRedis(t, rs, day(now)); got != [2]float64{20, 0} {
		t.Fatalf("today's window %v, want 20 held", got)
	}
}

// A debit's allowances are held under two lock references, one for its profiles and one for its resources, not one
// per item (each a UUID, a timer and a map entry), and both are released when it unlocks.
func TestADebitLocksItsAllowancesUnderTwoReferences(t *testing.T) {
	_, _ = allowanceDM(t)
	steps := []*AllowanceStep{{Op: AllowanceClaim, UsageID: "c1", ProfileIDs: []string{"seconds", "credit", "daily"},
		UnitsOf: map[string]float64{"seconds": 1, "credit": 1, "daily": 1}}}
	per, unlock, err := lockAllowances("cgrates.org", steps)
	if err != nil {
		t.Fatal(err)
	}
	refs := make(map[string]bool)
	for _, r := range per[0] {
		refs[r.lkID], refs[r.rPrf.lkID] = true, true
	}
	unlock()
	if len(refs) != 2 {
		t.Fatalf("%d lock references for 3 profiles and 3 resources, want 2", len(refs))
	}
	if _, unlock, err = lockAllowances("cgrates.org", steps); err != nil { // released: taken again at once
		t.Fatal(err)
	}
	unlock()
}
