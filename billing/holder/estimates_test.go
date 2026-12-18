// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// A second grant of a model at the same card is held at the price kept from the first: the system of record is
// asked once.
func TestGrantsOfAModelAskItsPriceOnce(t *testing.T) {
	s, answered, _ := orderState(t)
	s.Estimates = &rateCache{}
	sheets := s.Sheets.(*fakeSheets)
	sheets.asked = nil
	for _, id := range []string{"x1", "x2", "x3"} {
		grant := &contract.GrantRequest{V: contract.Version, CallID: id, Tenant: "platform", Account: "acc-acme",
			Models: answered.Models, WantSeconds: 30}
		if _, err := stampGrant(t.Context(), &fakeEngine{}, s, grant, nil); err != nil {
			t.Fatal(err)
		}
		if grant.Rate != "0.002166666667" {
			t.Fatalf("grant of %s at %s, want 0.13/60", id, grant.Rate)
		}
	}
	if len(sheets.asked) != len(answered.Models) {
		t.Fatalf("%d sheets asked for 3 grants, want one per model (%d)", len(sheets.asked), len(answered.Models))
	}
}

// manyFakeSheets answers several models in one request from a fakeSheets, counting the requests.
type manyFakeSheets struct {
	*fakeSheets
	many int
}

func (f *manyFakeSheets) SheetsOf(ctx context.Context, req contract.SheetsRequest) ([]contract.Sheet, error) {
	f.many++
	out := make([]contract.Sheet, 0, len(req.Models))
	for _, m := range req.Models {
		s, err := f.Sheet(ctx, contract.SheetRequest{V: req.V, Tenant: req.Tenant, CardVersion: req.CardVersion,
			Provider: m.Provider, Model: m.Model, At: req.At})
		if err != nil {
			return nil, err
		}
		out = append(out, *s)
	}
	return out, nil
}

// The first grant of a call on models no grant had before asks their prices in one request, and keeps no sheet:
// the call's answer fixes its price and pins the sheets its lines are priced at.
func TestAGrantOnNewModelsAsksTheirPricesTogether(t *testing.T) {
	s, answered, _ := orderState(t)
	s.Estimates = &rateCache{}
	many := &manyFakeSheets{fakeSheets: s.Sheets.(*fakeSheets)}
	s.Sheets, many.asked = many, nil
	cards := s.Cards.(*fakeCards)
	kept := len(cards.sheets)
	for _, id := range []string{"x1", "x2"} {
		grant := &contract.GrantRequest{V: contract.Version, CallID: id, Tenant: "platform", Account: "acc-acme",
			Models: answered.Models, WantSeconds: 30}
		if _, err := stampGrant(t.Context(), &fakeEngine{}, s, grant, nil); err != nil {
			t.Fatal(err)
		}
		if grant.Rate != "0.002166666667" {
			t.Fatalf("grant of %s at %s, want 0.13/60", id, grant.Rate)
		}
	}
	if many.many != 1 || len(many.asked) != len(answered.Models) {
		t.Fatalf("%d requests for %d sheets, want 1 for %d", many.many, len(many.asked), len(answered.Models))
	}
	if len(cards.sheets) != kept {
		t.Fatalf("%d sheets kept for grants of calls not answered, want none", len(cards.sheets)-kept)
	}
}

// A price older than EstimateFresh still answers while it is asked again in the background; a failed ask keeps it.
func TestAnOldEstimateAnswersWhileAskedAgain(t *testing.T) {
	var r rateCache
	var asked atomic.Int32
	next := make(chan *big.Rat, 1)
	price := func(context.Context) (*big.Rat, error) {
		asked.Add(1)
		rate, ok := <-next
		if !ok {
			return nil, errors.New("unreachable")
		}
		return rate, nil
	}
	now := time.Now()
	next <- big.NewRat(1, 100)
	if got, err := r.rate(t.Context(), "k", now, price); err != nil || got.Cmp(big.NewRat(1, 100)) != 0 {
		t.Fatalf("first: %v %v", got, err)
	}
	if got, _ := r.rate(t.Context(), "k", now.Add(time.Second), price); got.Cmp(big.NewRat(1, 100)) != 0 ||
		asked.Load() != 1 {
		t.Fatalf("fresh: %v after %d asks, want the kept one without asking", got, asked.Load())
	}
	later := now.Add(EstimateFresh)
	if got, _ := r.rate(t.Context(), "k", later, price); got.Cmp(big.NewRat(1, 100)) != 0 {
		t.Fatalf("old: %v, want the kept one while asked again", got)
	}
	if got, _ := r.rate(t.Context(), "k", later, price); got.Cmp(big.NewRat(1, 100)) != 0 {
		t.Fatalf("old, asked already: %v", got)
	}
	next <- big.NewRat(2, 100) // the background ask's answer
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.Lock()
		got, asking := r.m["k"].rate, r.m["k"].asking
		r.mu.Unlock()
		if !asking && got.Cmp(big.NewRat(2, 100)) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("kept %v, want the newer price", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if asked.Load() != 2 {
		t.Fatalf("%d asks, want 2 (one in the background)", asked.Load())
	}
	close(next) // the next background ask fails: the price kept stands
	if got, _ := r.rate(t.Context(), "k", time.Now().Add(2*EstimateFresh), price); got.Cmp(big.NewRat(2, 100)) != 0 {
		t.Fatalf("after a failed ask: %v", got)
	}
}

// A price the system of record stops giving is kept as its refusal while fresh: the grants after it are refused
// without asking on the request; an older refusal is asked again before it answers.
func TestAnEstimateNoLongerPricedIsKeptRefused(t *testing.T) {
	var r rateCache
	var refusing atomic.Bool
	var asked atomic.Int64
	price := func(context.Context) (*big.Rat, error) {
		asked.Add(1)
		if refusing.Load() {
			return nil, fmt.Errorf("%w: no price", errRefused)
		}
		return big.NewRat(1, 100), nil
	}
	settled := func(want func(*keptRate) bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			r.mu.Lock()
			k := *r.m["k"]
			r.mu.Unlock()
			if !k.asking && want(&k) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("kept %+v", k)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	now := time.Now()
	if _, err := r.rate(t.Context(), "k", now, price); err != nil {
		t.Fatal(err)
	}
	refusing.Store(true)
	if _, err := r.rate(t.Context(), "k", now.Add(EstimateFresh), price); err != nil { // asked again in the background
		t.Fatal(err)
	}
	settled(func(k *keptRate) bool { return k.refused != nil })
	before := asked.Load()
	for range 3 {
		if _, err := r.rate(t.Context(), "k", time.Now(), price); !errors.Is(err, errRefused) {
			t.Fatalf("next grant: %v, want refused", err)
		}
	}
	if n := asked.Load() - before; n != 0 {
		t.Fatalf("asked %d times on the request, want the refusal kept", n)
	}
	refusing.Store(false)
	// a refusal no longer fresh is not served: asked again on the request, the price given now answers
	if got, err := r.rate(t.Context(), "k", time.Now().Add(EstimateFresh), price); err != nil ||
		got.Cmp(big.NewRat(1, 100)) != 0 {
		t.Fatalf("stale refusal: %v (%v), want the price given now", got, err)
	}
	settled(func(k *keptRate) bool { return k.refused == nil && k.rate != nil })
}

// Whether a new call comes past its account's lines is counted from the calls the credit holds, not read from the
// store: its own call, ended calls and other accounts' calls are not counted.
func TestRunningCallsAreCountedFromTheCredit(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 100, nil)
	f.account("platform", "b", 100, nil)
	for _, id := range []string{"c1", "c2", "c3"} {
		f.answer(id, "platform", "a", "0.01")
	}
	f.answer("other", "platform", "b", "0.01")
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "c3", EndedAt: f.start, Answered: true,
		Tenant: "platform", Account: "a"}); err != nil {
		t.Fatal(err)
	}
	f.credit.Store.(*fakeCreditStore).calls = map[string]Call{} // the store is not read
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	// a call refused before any grant and not answered waits out its setup holding nothing: not under way
	f.credit.mu.Lock()
	f.credit.accounts[ref].calls["refused"] = &Call{CallID: "refused", Account: ref,
		SetupUntil: f.start.Add(time.Minute)}
	f.credit.mu.Unlock()
	// one other call under way: c2 (c1 asks, c3 ended)
	if past, err := f.credit.PastLines(t.Context(), ref, "c1", new(1)); err != nil || !past {
		t.Fatalf("1 line: past %v (%v), want past", past, err)
	}
	if past, err := f.credit.PastLines(t.Context(), ref, "c1", new(2)); err != nil || past {
		t.Fatalf("2 lines: past %v (%v), want within", past, err)
	}
}

// A call dropped at the tick is counted in its account's call time once, with what it took, even when its drop
// fails and the next tick drops it again.
func TestACallWhoseDropFailedIsCountedOnce(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 100, nil)
	f.answer("c1", "platform", "a", "0.01")
	if err := f.credit.OnCharge(t.Context(), contract.Charge{CallID: "c1", Tenant: "platform", Account: "a",
		Cost: "0.5", Billed: true, AppliedAt: f.start}); err != nil {
		t.Fatal(err)
	}
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "c1", EndedAt: f.start.Add(50 * time.Second),
		Answered: true, Tenant: "platform", Account: "a"}); err != nil {
		t.Fatal(err)
	}
	store := f.credit.Store.(*fakeCreditStore)
	store.failDeletes = 1
	past := f.start.Add(50*time.Second + testCreditConfig.SettleGrace + time.Second)
	if err := f.credit.Tick(t.Context(), past); err == nil {
		t.Fatal("tick with a failed drop: no error")
	}
	if err := f.credit.Tick(t.Context(), past.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	got := store.callTime[contract.AccountRef{Tenant: "platform", Account: "a"}]
	if got.Calls != 1 || got.Seconds != 50 || got.Credits != 0.5 {
		t.Fatalf("call time %+v, want the call once: 50 s, 0.5 credits", got)
	}
}

// A settled call is counted before it is let go from the store: a crash between the two counts it again from the
// call read back (once, by its marker), never not at all.
func TestASettledCallStaysStoredUntilCounted(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 100, nil)
	f.answer("c1", "platform", "a", "0.01")
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "c1", EndedAt: f.start.Add(50 * time.Second),
		Answered: true, Tenant: "platform", Account: "a"}); err != nil {
		t.Fatal(err)
	}
	store := f.credit.Store.(*fakeCreditStore)
	store.failCallTime = 1
	if err := f.credit.OnSettled(t.Context(), "c1", Debited{}); err == nil {
		t.Fatal("settled with call time not counted: no error")
	}
	if _, ok := store.calls["c1"]; !ok {
		t.Fatal("the call was let go from the store before its call time was counted")
	}
	if err := f.credit.OnSettled(t.Context(), "c1", Debited{}); err != nil {
		t.Fatal(err)
	}
	if got := store.callTime[contract.AccountRef{Tenant: "platform", Account: "a"}]; got.Calls != 1 || got.Seconds != 50 {
		t.Fatalf("call time %+v, want the call once, 50 s", got)
	}
	if _, ok := store.calls["c1"]; ok {
		t.Fatal("a counted, settled call is still stored")
	}
}

// A call refused its first grant, and never answered, is let go once its setup would have ended: it does not count
// as running for good.
func TestACallRefusedItsFirstGrantIsLetGo(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 0, nil)
	r, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start)
	if err != nil || r.Refused == "" {
		t.Fatalf("grant %+v (%v), want refused", r, err)
	}
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	if again, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start.Add(time.Second)); err != nil ||
		again != r {
		t.Fatalf("repeat %+v (%v), want %+v", again, err, r)
	}
	if err := f.credit.Tick(t.Context(), f.start.Add(testCreditConfig.SetupWindow+time.Second)); err != nil {
		t.Fatal(err)
	}
	if past, err := f.credit.PastLines(t.Context(), ref, "", new(1)); err != nil || past {
		t.Fatalf("past %v (%v) after the setup window, want no call under way", past, err)
	}
	if again, err := f.credit.Grant(t.Context(), grantRequest(0, 60), f.start.Add(testCreditConfig.SetupWindow+
		2*time.Second)); err != nil || again != r {
		t.Fatalf("repeat after let go %+v (%v), want %+v", again, err, r)
	}
}

// An answer applied again after its call ended (a replay) keeps the call ended, and keeps the line it took.
func TestAnAnswerAppliedAgainKeepsTheCallEnded(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 100, nil)
	f.answer("c1", "platform", "a", "0.01")
	if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: "c1", EndedAt: f.start.Add(time.Minute),
		Answered: true, Tenant: "platform", Account: "a"}); err != nil {
		t.Fatal(err)
	}
	f.answer("c1", "platform", "a", "0.01")
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	if past, err := f.credit.PastLines(t.Context(), ref, "c2", new(1)); err != nil || past {
		t.Fatalf("past %v (%v): the ended call counts as under way again", past, err)
	}
}

// A grant for a call naming no model, or a model its card prices nothing of, is refused as invalid rather than
// priced at nothing, with or without prices kept for grants.
func TestAGrantOnNoModelOrAnUnpricedOneIsInvalid(t *testing.T) {
	for _, keep := range []bool{false, true} {
		for _, models := range [][]string{nil, {"openai/unknown"}} {
			s, _, _ := orderState(t)
			if keep {
				s.Estimates = &rateCache{}
			}
			grant := &contract.GrantRequest{V: contract.Version, CallID: "x1", Tenant: "platform",
				Account: "acc-acme", Models: models, WantSeconds: 30}
			if _, err := stampGrant(t.Context(), &fakeEngine{}, s, grant, nil); !errors.Is(err, errRefused) {
				t.Fatalf("kept %v, models %v: %v, want refused", keep, models, err)
			}
		}
	}
}

// A call whose time is priced at nothing (models priced by tokens alone) is granted up to the window while the
// account has credit, and refused once it has none: its seconds are not worked out by dividing by zero.
func TestACallTimePricedAtNothingIsGrantedWhileThereIsCredit(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 5, nil)
	r, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "z1", Tenant: "platform",
		Account: "a", CardVersion: "c", Rate: "0", WantSeconds: 60}, f.start)
	if err != nil || r.Refused != "" || r.GrantedSeconds != 60 {
		t.Fatalf("grant at rate 0 with credit: %+v (%v), want 60 s", r, err)
	}
	f.account("platform", "b", 0, nil)
	r, err = f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "z2", Tenant: "platform",
		Account: "b", CardVersion: "c", Rate: "0", WantSeconds: 60}, f.start)
	if err != nil || r.Refused != contract.RefusedInsufficientCredit {
		t.Fatalf("grant at rate 0 without credit: %+v (%v), want refused for credit", r, err)
	}
}

// A stalled system of record holds at most maxEstimateAsks background asks: stale prices past them are answered from
// what is kept and asked again later, so goroutines never pile up behind it.
func TestStaleEstimatesAskAtMostABoundedNumberAtOnce(t *testing.T) {
	var r rateCache
	var asked atomic.Int32
	stall := make(chan struct{})
	price := func(context.Context) (*big.Rat, error) {
		asked.Add(1)
		<-stall
		return big.NewRat(1, 100), nil
	}
	now := time.Now()
	for i := range 3 * maxEstimateAsks {
		r.put(strconv.Itoa(i), big.NewRat(1, 100), nil, now)
	}
	later := now.Add(EstimateFresh)
	for i := range 3 * maxEstimateAsks {
		if got, err := r.rate(t.Context(), strconv.Itoa(i), later, price); err != nil || got == nil {
			t.Fatalf("%d: %v %v, want the kept price", i, got, err)
		}
	}
	r.mu.Lock()
	under := r.asking
	r.mu.Unlock()
	if under != maxEstimateAsks {
		t.Fatalf("%d asks under way, want %d", under, maxEstimateAsks)
	}
	close(stall)
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		r.mu.Lock()
		under = r.asking
		r.mu.Unlock()
		if under == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d asks still under way", under)
		}
	}
	if got := asked.Load(); got != maxEstimateAsks {
		t.Fatalf("%d asked, want %d", got, maxEstimateAsks)
	}
}
