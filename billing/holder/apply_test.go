// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/birpc"
	v1 "github.com/cgrates/cgrates/apier/v1"
	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

type call struct {
	method string
	args   any
}

// fakeEngine records calls, answers CDRsV2.ProcessEvent (a charge made place by place) with cost and
// APIerSv1.DebitAmount with its amount, once per key, refusing an amount whose places it charged.
type fakeEngine struct {
	calls    []call
	cost     any
	err      error
	balances map[string]float64 // by tenant/account
	// soon adds, by tenant/account, a credit expiring 30 seconds from the read
	soon map[string]float64
	// loaded are the subjects whose rating profiles were set; lost ones answer ProcessEvent as rating plans the engine
	// no longer has, until loaded again
	loaded, lost map[string]bool
	// planned has every sheet's rating plans loaded, as an engine that charged places before amount debits
	planned bool
	// filled is what each top-up answers it filled of a balance below zero
	filled float64
	// fresh answers each debit of these accounts (by tenant/account) as made now, with the account it left: its
	// balance less 1, so a test sees which was used
	fresh map[string]bool
	// amounts are the amount debits made, by charge key; placed are the places debited, by CGRID
	amounts map[string]engine.AmountDebited
	placed  map[string]bool
}

// charges are the ProcessEvent and DebitAmount calls: what the holder asked the engine to debit or rate.
func (f *fakeEngine) charges() []call {
	var out []call
	for _, c := range f.calls {
		if isCharge(c.method) {
			out = append(out, c)
		}
	}
	return out
}

// isCharge tells whether a call asks the engine to debit or rate: an amount debit or a place's event.
func isCharge(method string) bool {
	return method == utils.APIerSv1DebitAmount || method == utils.CDRsV2ProcessEvent
}

// chargeTo is the tenant and account a charge request is for; ok is false for any other call.
func chargeTo(method string, args any) (tenant, account string, ok bool) {
	switch a := args.(type) {
	case *v1.AttrDebitAmount:
		return a.Tenant, a.Account, method == utils.APIerSv1DebitAmount
	case *engine.ArgV1ProcessEvent:
		return a.Tenant, fmt.Sprint(a.Event[utils.AccountField]), method == utils.CDRsV2ProcessEvent
	}
	return "", "", false
}

// places are the ProcessEvent calls: the places of charges made place by place.
func (f *fakeEngine) places() []call {
	var out []call
	for _, c := range f.calls {
		if c.method == utils.CDRsV2ProcessEvent {
			out = append(out, c)
		}
	}
	return out
}

// debits are the DebitAmount calls' arguments.
func (f *fakeEngine) debits() []*v1.AttrDebitAmount {
	var out []*v1.AttrDebitAmount
	for _, c := range f.calls {
		if c.method == utils.APIerSv1DebitAmount {
			out = append(out, c.args.(*v1.AttrDebitAmount))
		}
	}
	return out
}

// debitAmount answers an amount debit: from its record when the key was debited, refused when one of its places
// was, otherwise taken from the account's main balance (fresh: its balance less 1).
func (f *fakeEngine) debitAmount(d *v1.AttrDebitAmount, r *engine.AmountDebited) error {
	if kept, ok := f.amounts[d.Key]; ok {
		*r = kept
		r.Fresh = false
		return nil
	}
	for _, p := range d.Places {
		if f.placed[p] {
			return utils.ErrChargedByPlaces
		}
	}
	acc := d.Tenant + "/" + d.Account
	after := f.balances[acc] - d.Amount
	if f.fresh[acc] {
		after = f.balances[acc] - 1
	}
	*r = engine.AmountDebited{Cost: d.Amount, Fresh: f.fresh[acc], AccountSummary: &engine.AccountSummary{
		Tenant: d.Tenant, AccountID: d.Account, BalanceSummaries: engine.BalanceSummaries{{ID: mainBalance,
			Type: utils.MetaMonetary, Initial: after + d.Amount, Value: after}}}}
	if f.amounts == nil {
		f.amounts = map[string]engine.AmountDebited{}
	}
	f.amounts[d.Key] = *r
	return nil
}

func (f *fakeEngine) Call(_ context.Context, method string, args, reply any) error {
	f.calls = append(f.calls, call{method, args})
	if f.err != nil {
		return f.err
	}
	switch r := reply.(type) {
	case *engine.AmountDebited:
		return f.debitAmount(args.(*v1.AttrDebitAmount), r)
	case *string:
		*r = utils.OK
	case *float64:
		if method == utils.APIerSv1TopUpOnce {
			*r = f.filled
		}
	case *engine.Account:
		a := args.(*utils.AttrGetAccount)
		v, ok := f.balances[a.Tenant+"/"+a.Account]
		if !ok {
			return utils.ErrNotFound
		}
		*r = engine.Account{BalanceMap: map[string]engine.Balances{utils.MetaMonetary: {{ID: mainBalance, Value: v}}}}
		if soon, ok := f.soon[a.Tenant+"/"+a.Account]; ok {
			r.BalanceMap[utils.MetaMonetary] = append(r.BalanceMap[utils.MetaMonetary], &engine.Balance{
				ID: "credit_soon", Value: soon, ExpirationDate: time.Now().Add(30 * time.Second)})
		}
	case *[]*utils.EventWithFlags:
		ev := args.(*engine.ArgV1ProcessEvent).Event
		if subject := fmt.Sprint(ev[utils.Subject]); !f.planned && !f.loaded[subject] || f.lost[subject] {
			return utils.ErrRatingPlanNotFound
		}
		cost := f.cost
		if cost == nil { // what the place's amount plan takes: one step of the place per usage unit
			place := placeStep(fmt.Sprint(ev[utils.Category]))
			cost = float64(ev[utils.Usage].(time.Duration)) * float64(place) / amountScale
		}
		*r = []*utils.EventWithFlags{{Event: map[string]any{utils.CGRID: ev[utils.CGRID], utils.RunID: ev[utils.RunID], utils.Cost: cost}}}
		tenant, account := fmt.Sprint(ev[utils.Tenant]), fmt.Sprint(ev[utils.AccountField])
		if ev[utils.RequestType] == utils.MetaPostpaid {
			if f.placed == nil {
				f.placed = map[string]bool{}
			}
			f.placed[fmt.Sprint(ev[utils.CGRID])] = true
		}
		if f.fresh[tenant+"/"+account] && ev[utils.RequestType] == utils.MetaPostpaid {
			(*r)[0].Event[engine.FreshBalance] = true
			(*r)[0].Event[utils.CostDetails] = &engine.EventCost{AccountSummary: &engine.AccountSummary{Tenant: tenant,
				AccountID: account, BalanceSummaries: engine.BalanceSummaries{{ID: mainBalance, Type: utils.MetaMonetary,
					Value: f.balances[tenant+"/"+account] - 1}}}}
		}
	}
	if p, ok := args.(*utils.AttrSetRatingProfile); ok {
		delete(f.lost, p.Subject)
		if f.loaded == nil {
			f.loaded = map[string]bool{}
		}
		f.loaded[p.Subject] = true
	}
	return nil
}

// ratedAmount is what the holder asked the engine to take: each amount, and each place's steps.
func ratedAmount(calls []call) *big.Rat {
	out := new(big.Rat)
	for _, c := range calls {
		if d, ok := c.args.(*v1.AttrDebitAmount); ok {
			out.Add(out, big.NewRat(int64(math.Round(d.Amount*amountScale)), amountScale))
			continue
		}
		ev := c.args.(*engine.ArgV1ProcessEvent).Event
		out.Add(out, new(big.Rat).SetFrac64(int64(ev[utils.Usage].(time.Duration))*placeStep(fmt.Sprint(ev[utils.Category])),
			amountScale))
	}
	return out
}

// placeStep is the billionths of a money unit one usage unit takes at a place's category (placeCategory).
func placeStep(category string) int64 {
	for _, p := range amountPlaces {
		if strings.HasSuffix(category, "#"+p.name) {
			return p.step
		}
	}
	return 0
}

func decodeFixture(t *testing.T, subject, name string) any {
	t.Helper()
	data, err := os.ReadFile("../contract/testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := contract.Decode(subject, data)
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

// A billed line is one exact debit of its amount, keyed by its charge, in the line's dimension; the engine prices
// nothing.
func TestABilledLineIsOneDebitOfItsAmount(t *testing.T) {
	eng := &fakeEngine{}
	applied := time.Date(2027, 1, 5, 10, 0, 0, 0, time.UTC)
	s := stMethod(contract.MethodUsage)
	s.Now = func() time.Time { return applied }
	charges, err := apply(t.Context(), eng, s, decodeFixture(t, contract.SubjectUsage, "usage.json"))
	if err != nil {
		t.Fatal(err)
	}
	if got := eng.charges(); len(got) != 1 || got[0].method != utils.APIerSv1DebitAmount {
		t.Fatalf("calls = %+v, want one %s", eng.calls, utils.APIerSv1DebitAmount)
	}
	d := eng.debits()[0]
	key := charges[0].Key
	var places []string
	for _, p := range []string{"6"} { // 1250 at 0.30 per million: 375 millionths, all at the sixth place
		places = append(places, lineCGRID(key+"#"+p))
	}
	want := &v1.AttrDebitAmount{Tenant: "r-acme", Account: "acc-1", Key: key, Category: "text_in", Amount: 0.000375,
		At: applied, Places: places}
	if !reflect.DeepEqual(d, want) {
		t.Fatalf("debit %+v, want %+v", d, want)
	}
	if len(charges) != 1 || !charges[0].Billed || charges[0].Cost != "0.000375000" {
		t.Fatalf("charges %+v, want the line billed at its amount", charges)
	}
	if slices.ContainsFunc(eng.calls, func(c call) bool { return strings.Contains(c.method, "RatingPlan") }) {
		t.Fatalf("calls %+v load rating plans, want none: the engine prices nothing", eng.calls)
	}
}

// A line that is only priced (the tenant's own key) asks nothing of the engine: the holder priced it.
func TestTenantKeyUsageIsOnlyRated(t *testing.T) {
	eng := &fakeEngine{}
	charges, err := apply(t.Context(), eng, st(newFakeParents()), decodeFixture(t, contract.SubjectUsage, "usage_tenant_key.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(eng.charges()) != 0 {
		t.Fatalf("calls %+v, want none for a line only priced", eng.charges())
	}
	if len(charges) != 1 || charges[0].Billed {
		t.Fatalf("charges %+v, want one not billed", charges)
	}
}

// A charge started place by place, before amount debits, is finished that way; a place the engine cannot rate fails
// the line.
func TestUnratedUsageFails(t *testing.T) {
	eng := &fakeEngine{cost: -1.0, placed: map[string]bool{utils.Sha1("01JF8Z5Q3T/llm/text_in#6"): true}}
	_, err := apply(t.Context(), eng, stMethod(contract.MethodUsage), decodeFixture(t, contract.SubjectUsage, "usage.json"))
	if !errors.Is(err, errRating) {
		t.Fatalf("apply error = %v, want errRating", err)
	}
}

func TestUsageTheCardDoesNotPriceMovesNoMoney(t *testing.T) {
	eng := &fakeEngine{cost: 0.000375}
	s := stMethod(contract.MethodUsage)
	s.Sheets.(*fakeSheets).unpriced["card-7/gpt-4o-mini|text_in"] = true
	var unpriced []contract.Notice
	s.Unpriced = &unpriced
	m := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
	charges, err := apply(t.Context(), eng, s, m)
	if err != nil {
		t.Fatalf("apply error = %v, want the line taken with no charge", err)
	}
	if len(charges) != 0 {
		t.Fatalf("charges = %+v, want none", charges)
	}
	// the tenant is told, not only the engine's log
	if len(unpriced) != 1 || unpriced[0].Kind != contract.NoticeUsageUnpriced || unpriced[0].Line != m.LineID ||
		unpriced[0].Model != "gpt-4o-mini" || unpriced[0].Dimension != "text_in" || unpriced[0].Account != m.Account {
		t.Fatalf("unpriced notices %+v, want one naming the line", unpriced)
	}
}

func TestCreditIsAppliedOncePerID(t *testing.T) {
	eng := &fakeEngine{}
	if _, err := applyCredit(t.Context(), eng, decodeFixture(t, contract.SubjectCredit, "credit_topup.json").(*contract.Credit),
		time.Now()); err != nil {
		t.Fatal(err)
	}
	got := eng.calls[0]
	want := &v1.AttrTopUpOnce{Tenant: "r-acme", Account: "acc-1", BalanceID: mainBalance, Value: 50,
		Key: "r-acme/acc-1/tu-42"}
	if got.method != utils.APIerSv1TopUpOnce || !reflect.DeepEqual(got.args, want) {
		t.Fatalf("call = %s %+v, want %s %+v", got.method, got.args, utils.APIerSv1TopUpOnce, want)
	}
}

func TestWithdrawalTakesFromTopUpsOrItsCredit(t *testing.T) {
	for fixture, want := range map[string]v1.AttrWithdrawOnce{
		"withdrawal_topups.json": {Tenant: "r-acme", Account: "acc-1", BalanceID: mainBalance, Value: 20,
			Key: "r-acme/acc-1/dp_1"},
		"withdrawal_credit.json": {Tenant: "r-acme", Account: "acc-1", BalanceID: creditPrefix + "plan-sub-1.3", Value: 5,
			Key: "r-acme/acc-1/cn-7"},
	} {
		eng := &fakeEngine{}
		if _, err := apply(t.Context(), eng, st(newFakeParents()), decodeFixture(t, contract.SubjectWithdrawal, fixture)); err != nil {
			t.Fatal(err)
		}
		got := eng.calls[0]
		if got.method != utils.APIerSv1WithdrawOnce || !reflect.DeepEqual(*got.args.(*v1.AttrWithdrawOnce), want) {
			t.Fatalf("%s: call = %s %+v, want %+v", fixture, got.method, got.args, want)
		}
	}
}

// mustSheet is the fake system of record's sheet of a model at a card.
func mustSheet(t *testing.T, card, provider, model string) *contract.Sheet {
	t.Helper()
	s, err := newFakeSheets().Sheet(t.Context(), contract.SheetRequest{Tenant: "r-acme", CardVersion: card,
		Provider: provider, Model: model})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A call asks for its model's prices once, when it first needs them, and loads one rating plan per price.
func TestACallsModelIsPricedOnceFromItsSheet(t *testing.T) {
	eng := &fakeEngine{cost: 0.000375}
	s := stMethod(contract.MethodUsage)
	delete(s.Cards.(*fakeCards).stamps, "01JF8Z5Q3T")
	answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered.json").(*contract.CallAnswered)
	answered.Rate, answered.Models = "", []string{ownModel}
	if _, err := apply(t.Context(), eng, s, answered); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"usage.json", "usage_rated.json"} {
		if _, err := apply(t.Context(), eng, s, decodeFixture(t, contract.SubjectUsage, f)); err != nil {
			t.Fatal(err)
		}
	}
	sheets := s.Sheets.(*fakeSheets)
	var asked []string
	for _, r := range sheets.asked {
		asked = append(asked, r.Provider+"/"+r.Model)
		if !r.At.Equal(answered.AnsweredAt) {
			t.Errorf("asked %+v at %v, want the answer's time %v", r, r.At, answered.AnsweredAt)
		}
	}
	if !reflect.DeepEqual(asked, []string{"/platform", "openai/gpt-4o-mini"}) {
		t.Fatalf("asked for %v, want the seller's own per-minute prices, then the model once", asked)
	}
	// the engine prices nothing: no rating plans are loaded for amount debits
	if slices.ContainsFunc(eng.calls, func(c call) bool {
		return strings.Contains(c.method, "RatingPlan") ||
			strings.Contains(c.method, "RatingProfile")
	}) {
		t.Fatalf("calls %+v load the sheet into the engine, want none", eng.calls)
	}
}

// A charge started place by place loads its sheet into the engine, one rating plan per price in each of its four
// places, and finishes there.
func TestAChargeStartedByPlacesLoadsItsSheet(t *testing.T) {
	eng := &fakeEngine{cost: 0.000375, placed: map[string]bool{utils.Sha1("01JF8Z5Q3T/llm/text_in#6"): true}}
	s := stMethod(contract.MethodUsage)
	charges, err := apply(t.Context(), eng, s, decodeFixture(t, contract.SubjectUsage, "usage.json"))
	if err != nil || len(charges) != 1 || !charges[0].Billed {
		t.Fatalf("charges %+v (%v), want the line billed by places", charges, err)
	}
	var profiles []*utils.AttrSetRatingProfile
	for _, c := range eng.calls {
		if p, ok := c.args.(*utils.AttrSetRatingProfile); ok {
			profiles = append(profiles, p)
		}
	}
	// the model's three prices, each in its four places
	if len(profiles) != 12 {
		t.Fatalf("%d rating profiles, want 12", len(profiles))
	}
	id := sheetID("r-acme", mustSheet(t, "card-7", "openai", "gpt-4o-mini"))
	if p := profiles[0]; p.Subject != sheetSubject(id) || p.Category != "text_in#0" || p.Tenant != "r-acme" {
		t.Fatalf("rating profile %+v", p)
	}
	var rates []float64
	for _, c := range eng.calls {
		if r, ok := c.args.(*utils.TPRateRALs); ok {
			slot := r.RateSlots[0]
			if slot.RateUnit != "1" || slot.RateIncrement != "1" {
				t.Fatalf("rate slot = %+v, want one step of a place per usage unit", slot)
			}
			rates = append(rates, slot.Rate)
		}
	}
	if want := []float64{1, 1e-3, 1e-6, 1e-9}; !reflect.DeepEqual(rates[:4], want) {
		t.Fatalf("a row's rates %v, want its places %v", rates[:4], want)
	}
	if got := eng.charges(); got[0].method != utils.APIerSv1DebitAmount || got[len(got)-1].method != utils.CDRsV2ProcessEvent {
		t.Fatalf("charges %+v, want the amount refused, then the place", got)
	}
}

// A sheet the engine lost is loaded again and a charge started by places charged.
func TestALostSheetIsLoadedAgain(t *testing.T) {
	eng := &fakeEngine{cost: 0.000375, placed: map[string]bool{utils.Sha1("01JF8Z5Q3T/llm/text_in#6"): true,
		utils.Sha1("01JF8Z5Q3T/llm/text_out#6"): true}}
	s := stMethod(contract.MethodUsage)
	if _, err := apply(t.Context(), eng, s, decodeFixture(t, contract.SubjectUsage, "usage.json")); err != nil {
		t.Fatal(err)
	}
	id := sheetID("r-acme", mustSheet(t, "card-7", "openai", "gpt-4o-mini"))
	eng.lost = map[string]bool{sheetSubject(id): true}
	line := decodeFixture(t, contract.SubjectUsage, "usage_rated.json")
	charges, err := apply(t.Context(), eng, s, line)
	if err != nil || len(charges) != 1 || !charges[0].Billed {
		t.Fatalf("charges %+v (%v), want the line charged after loading the sheet again", charges, err)
	}
}

// A card the system of record does not know refuses the line rather than guessing its price.
func TestAnUnknownCardRefusesTheLine(t *testing.T) {
	s := stMethod(contract.MethodUsage)
	s.Sheets = sheetError("price card card-7 of r-acme not found")
	_, err := apply(t.Context(), &fakeEngine{cost: 0.1}, s, decodeFixture(t, contract.SubjectUsage, "usage.json"))
	if !errors.Is(err, errRefused) {
		t.Fatalf("apply = %v, want refused", err)
	}
}

type sheetError string

func (e sheetError) Sheet(_ context.Context, req contract.SheetRequest) (*contract.Sheet, error) {
	return &contract.Sheet{V: contract.Version, Tenant: req.Tenant, CardVersion: req.CardVersion, Error: string(e)}, nil
}

func TestScaled(t *testing.T) {
	for in, want := range map[contract.Decimal]time.Duration{
		"0": 0, "1": 1_000_000, "67.42": 67_420_000, "0.000001": 1,
	} {
		if got, err := scaled(in); err != nil || got != want {
			t.Errorf("scaled(%s) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []contract.Decimal{"0.0000001", "99999999999999999999"} {
		if _, err := scaled(in); err == nil {
			t.Errorf("scaled(%s) gave no error", in)
		}
	}
}

func TestEscapeKeepsKeySeparatorsOut(t *testing.T) {
	if got := escape("a/b:c%"); got != "a%2Fb%3Ac%25" {
		t.Fatalf("escape = %s", got)
	}
}

type fakeParents map[contract.AccountRef]contract.AccountRef

func newFakeParents() fakeParents { return fakeParents{} }

func (f fakeParents) Parent(_ context.Context, tenant, account string) (*contract.AccountRef, error) {
	if p, ok := f[contract.AccountRef{Tenant: tenant, Account: account}]; ok {
		return &p, nil
	}
	return nil, nil
}

func (f fakeParents) SetParent(_ context.Context, tenant, account string, parent *contract.AccountRef) error {
	if parent == nil {
		delete(f, contract.AccountRef{Tenant: tenant, Account: account})
		return nil
	}
	f[contract.AccountRef{Tenant: tenant, Account: account}] = *parent
	return nil
}

func (f fakeParents) Children(_ context.Context, tenant, account string) ([]contract.AccountRef, error) {
	var out []contract.AccountRef
	for child, p := range f {
		if p == (contract.AccountRef{Tenant: tenant, Account: account}) {
			out = append(out, child)
		}
	}
	return out, nil
}

func (f fakeParents) HasChildren(_ context.Context, tenant, account string) (bool, error) {
	for _, p := range f {
		if p == (contract.AccountRef{Tenant: tenant, Account: account}) {
			return true, nil
		}
	}
	return false, nil
}

func TestResellerCustomerUsageChargesTheParentAtTheWholesaleCard(t *testing.T) {
	eng := &fakeEngine{cost: 0.1}
	parents := newFakeParents()
	if _, err := apply(t.Context(), eng, st(parents), decodeFixture(t, contract.SubjectAccount, "account_reseller_customer.json")); err != nil {
		t.Fatal(err)
	}
	eng.calls = nil
	charges, err := apply(t.Context(), eng, st(parents), decodeFixture(t, contract.SubjectUsage, "usage_reseller_customer.json"))
	if err != nil {
		t.Fatal(err)
	}
	if len(charges) != 2 || charges[0].Layer != contract.LayerOwn || charges[1].Layer != contract.LayerWholesale ||
		charges[1].Account != "acc-acme" || charges[1].CardVersion != "wholesale-acme-2" ||
		charges[0].Cost != "0.000600000" || charges[0].Key == charges[1].Key {
		t.Fatalf("charges %+v", charges)
	}
	// both layers priced by the holder at their own cards; per-minute billing takes no money for the line
	if evs := eng.charges(); len(evs) != 0 {
		t.Fatalf("engine asked %+v, want nothing for lines only priced", evs)
	}
}

func TestUsageWithoutWholesaleCardIsRefusedForAResellerCustomer(t *testing.T) {
	parents := newFakeParents()
	parents[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] = contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	eng := &fakeEngine{cost: 0.1}
	_, err := apply(t.Context(), eng, st(parents), decodeFixture(t, contract.SubjectUsage, "usage.json"))
	if !errors.Is(err, errRefused) || len(eng.calls) != 0 {
		t.Fatalf("apply error = %v after %d calls, want errRefused before any", err, len(eng.calls))
	}
}

func TestTwoLevelsOfParentsAreRefused(t *testing.T) {
	ref := func(tenant, account string) *contract.AccountRef {
		return &contract.AccountRef{Tenant: tenant, Account: account}
	}
	account := func(tenant, acc string, parent *contract.AccountRef) *contract.Account {
		return &contract.Account{V: 1, Tenant: tenant, Account: acc, Status: contract.AccountActive,
			Parent: parent}
	}
	parents := newFakeParents()
	eng := &fakeEngine{}
	if _, err := apply(t.Context(), eng, st(parents), account("r-acme", "cust-9", ref("platform", "acc-acme"))); err != nil {
		t.Fatal(err)
	}
	// the parent takes a parent
	if _, err := apply(t.Context(), eng, st(parents), account("platform", "acc-acme", ref("platform", "acc-top"))); !errors.Is(err, errRefused) {
		t.Errorf("parent taking a parent: %v, want errRefused", err)
	}
	// a child names a child as its parent
	if _, err := apply(t.Context(), eng, st(parents), account("r-acme", "cust-10", ref("r-acme", "cust-9"))); !errors.Is(err, errRefused) {
		t.Errorf("parent with a parent: %v, want errRefused", err)
	}
}

// stMethod is a state whose account r-acme/acc-1 bills by method.
func stMethod(method string) state {
	s := st(newFakeParents())
	s.Settings.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] =
		Settings{Status: contract.AccountActive, BillingMethod: method}
	return s
}

func TestBillingMethodDecidesWhatTakesMoney(t *testing.T) {
	for _, tc := range []struct {
		method, fixture string
		wantBilled      bool
	}{
		{contract.MethodUsage, "usage.json", true},
		{contract.MethodUsage, "usage_call_seconds.json", true}, // the base: taken under either method
		{contract.MethodUsage, "usage_tenant_key.json", false},  // paid with the tenant's own key
		{contract.MethodMinute, "usage.json", false},
		{contract.MethodMinute, "usage_call_seconds.json", true},
		{"", "usage_call_seconds.json", true}, // an account the holder has no settings for bills per minute
	} {
		t.Run(tc.method+"/"+tc.fixture, func(t *testing.T) {
			eng := &fakeEngine{cost: 0.000375}
			s := stMethod(tc.method)
			if tc.method == "" {
				s = st(newFakeParents())
			}
			charges, err := apply(t.Context(), eng, s, decodeFixture(t, contract.SubjectUsage, tc.fixture))
			if err != nil {
				t.Fatal(err)
			}
			if debits := len(eng.debits()); (debits == 1) != tc.wantBilled || charges[0].Billed != tc.wantBilled {
				t.Fatalf("%d debits, billed %v; want billed %v", debits, charges[0].Billed, tc.wantBilled)
			}
		})
	}
}

// Per minute, the call's duration is charged at each model's per-minute price once per model, whichever of the
// duration and the usage lines comes first.
func TestMinutesAreChargedOncePerModelInAnyOrder(t *testing.T) {
	usage := func(name, model, keyOwner string) *contract.Usage {
		u := decodeFixture(t, contract.SubjectUsage, name).(*contract.Usage)
		if model != "" {
			u.LineID, u.Model = u.LineID+"/"+model, model
		}
		if keyOwner != "" {
			u.KeyOwner = contract.KeyOwner(keyOwner)
		}
		return u
	}
	eng := &fakeEngine{cost: 0.01}
	s := stMethod(contract.MethodMinute)
	minutes := func(charges []contract.Charge) map[string]bool {
		out := map[string]bool{}
		for _, c := range charges {
			if c.Dimension == contract.DimensionCallSeconds {
				out[c.Key] = c.Billed
			}
		}
		return out
	}
	// a usage line before the duration: nothing per minute yet
	before, err := apply(t.Context(), eng, s, usage("usage.json", "", ""))
	if err != nil || len(minutes(before)) != 0 {
		t.Fatalf("before the duration: %+v (%v)", before, err)
	}
	// the duration charges the platform and the model seen so far
	dur, err := apply(t.Context(), eng, s, usage("usage_call_seconds.json", "", ""))
	if err != nil {
		t.Fatal(err)
	}
	if got := minutes(dur); len(got) != 2 || !got["01JF8Z5Q3T/call_seconds"] ||
		!got["01JF8Z5Q3T/call_seconds/llm/gpt-4o-mini"] {
		t.Fatalf("duration charges %v", got)
	}
	// another line of the same model: its key again, so the engine's money records charge it once
	again, err := apply(t.Context(), eng, s, usage("usage_rated.json", "", ""))
	if err != nil {
		t.Fatal(err)
	}
	if got := minutes(again); len(got) != 1 || !got["01JF8Z5Q3T/call_seconds/llm/gpt-4o-mini"] {
		t.Fatalf("same model again %v", got)
	}
	// a model on the tenant's own key is priced per minute, never billed
	byok, err := apply(t.Context(), eng, s, usage("usage.json", "gpt-4.1", "tenant"))
	if err != nil {
		t.Fatal(err)
	}
	if got := minutes(byok); len(got) != 1 || got["01JF8Z5Q3T/call_seconds/llm/gpt-4.1"] {
		t.Fatalf("own-key model %v", got)
	}
	// a model the card has no per-minute row for adds nothing per minute
	none, err := apply(t.Context(), eng, s, usage("usage_seconds.json", "eleven_flash_v2_5", ""))
	if err != nil || len(minutes(none)) != 0 {
		t.Fatalf("model without a per-minute price: %+v (%v)", none, err)
	}
	// per usage too
	u := stMethod(contract.MethodUsage)
	u.Calls = s.Calls
	charges, err := apply(t.Context(), eng, u, usage("usage_seconds.json", "eleven_flash_v2_5", ""))
	if err != nil || len(charges) != 1 || !charges[0].Billed || charges[0].Dimension != "seconds" {
		t.Fatalf("usage-billed line of a model without a per-minute price: %+v (%v)", charges, err)
	}
}

// Per usage, the call's base is still taken; the models' per-minute items are only priced.
func TestUsageMethodTakesTheBaseAndPricesTheModelMinutes(t *testing.T) {
	eng := &fakeEngine{cost: 0.01}
	s := stMethod(contract.MethodUsage)
	if _, err := apply(t.Context(), eng, s, decodeFixture(t, contract.SubjectUsage, "usage.json")); err != nil {
		t.Fatal(err)
	}
	charges, err := apply(t.Context(), eng, s, decodeFixture(t, contract.SubjectUsage, "usage_call_seconds.json"))
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, c := range charges {
		got[c.Key] = c.Billed
	}
	want := map[string]bool{"01JF8Z5Q3T/call_seconds": true, "01JF8Z5Q3T/call_seconds/llm/gpt-4o-mini": false}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("charges %v, want %v", got, want)
	}
}

func TestProviderCostIsTheBasePriceInEffect(t *testing.T) {
	eng := &fakeEngine{cost: 0.000375}
	charges, err := apply(t.Context(), eng, st(newFakeParents()), decodeFixture(t, contract.SubjectUsage, "usage_rated.json"))
	if err != nil {
		t.Fatal(err)
	}
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	// 310 tokens at 0.60 per million
	if charges[0].ProviderCost != "0.000186000" || charges[0].CostFrom == nil || !charges[0].CostFrom.Equal(from) {
		t.Fatalf("charge %+v, want provider cost 0.000186000 from %v", charges[0], from)
	}
}

// st is a holder state in which the fixtures' calls that name their cards (01JF8Z5Q3T, 01JF9A) were answered:
// their lines are priced at once.
func st(p Parents) state {
	return state{Parents: p, Settings: newFakeCreditStore(), Calls: newFakeCallLines(), Cards: answeredCards(p),
		Sheets: newFakeSheets()}
}

// answeredCards holds the stamps of the fixtures' calls that name their cards, as their answers made them: with the
// parent the call's account has in parents, set before the test applies anything.
func answeredCards(parents Parents) *fakeCards {
	cards := newFakeCards()
	parent := func(account string) *contract.AccountRef {
		p, err := parents.Parent(context.Background(), "r-acme", account)
		if err != nil {
			panic(err)
		}
		return p
	}
	cards.stamps["01JF8Z5Q3T"] = Stamp{At: time.Date(2026, 12, 5, 10, 0, 5, 0, time.UTC), Card: "card-7",
		Parent: parent("acc-1")}
	cards.stamps["01JF9A"] = Stamp{At: time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC), Card: "acme-card-3",
		WholesaleCard: "wholesale-acme-2", Parent: parent("cust-9")}
	return cards
}

// A credit other than a top-up gets a balance of its own, ending at its expiry; a top-up goes to the main balance,
// weight 0, spent last.
func TestCreditIsItsOwnBalanceAndTopUpsGoToMain(t *testing.T) {
	eng := &fakeEngine{}
	for _, f := range []string{"credit_plan.json", "credit_topup.json"} {
		if _, err := applyCredit(t.Context(), eng, decodeFixture(t, contract.SubjectCredit, f).(*contract.Credit),
			time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	credit, money := eng.calls[0].args.(*v1.AttrTopUpOnce), eng.calls[1].args.(*v1.AttrTopUpOnce)
	if credit.BalanceID != "credit_plan-sub-9.3" || credit.Weight <= 0 || credit.Value != 5 ||
		!credit.ExpiryTime.Equal(time.Date(2027, 1, 5, 0, 0, 0, 0, time.UTC)) {
		t.Fatalf("plan credit %+v", credit)
	}
	if money.BalanceID != mainBalance || money.Weight != 0 || !money.ExpiryTime.IsZero() {
		t.Fatalf("top-up %+v", money)
	}
}

// Spend order: plan credit first (sooner expiry first), then other credit by soonest expiry, then credit without
// expiry; top-ups (weight 0) last.
func TestSpendWeightOrdersTheCredits(t *testing.T) {
	at := func(d int) *time.Time { x := time.Date(2027, 1, d, 0, 0, 0, 0, time.UTC); return &x }
	order := []float64{
		spendWeight(contract.SourcePlan, at(5)),
		spendWeight(contract.SourcePlan, at(6)),
		spendWeight(contract.SourcePlan, nil),
		spendWeight(contract.SourcePromotional, at(2)),
		spendWeight(contract.SourceGoodwill, at(3)),
		spendWeight(contract.SourceStaff, nil),
		0,
	}
	for i := 1; i < len(order); i++ {
		if !(order[i-1] > order[i]) {
			t.Errorf("weight %d (%v) is not above weight %d (%v)", i-1, order[i-1], i, order[i])
		}
	}
}

// A reseller's customer line: what it cost us goes on the reseller's wholesale charge, never on the charge in the
// reseller's tenant.
func TestProviderCostGoesOnTheWholesaleCharge(t *testing.T) {
	eng := &fakeEngine{cost: 0.000375}
	parents := newFakeParents()
	parents[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] = contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	line := decodeFixture(t, contract.SubjectUsage, "usage_rated.json").(*contract.Usage)
	line.WholesaleCardVersion = "2026-12"
	charges, err := apply(t.Context(), eng, st(parents), line)
	if err != nil {
		t.Fatal(err)
	}
	if len(charges) != 2 || charges[0].Tenant != "r-acme" || charges[1].Tenant != "platform" {
		t.Fatalf("charges %+v, want the customer's then the reseller's", charges)
	}
	if charges[0].ProviderCost != "" || charges[0].CostFrom != nil {
		t.Fatalf("customer charge %+v carries our provider cost", charges[0])
	}
	if charges[1].ProviderCost != "0.000186000" || charges[1].CostFrom == nil {
		t.Fatalf("wholesale charge %+v, want provider cost 0.000186000", charges[1])
	}
}

// A line of an account the engine does not have is refused, not retried: retrying holds up every later message.
func TestALineOfAnUnknownAccountIsRefused(t *testing.T) {
	eng := &noAccountEngine{fakeEngine{cost: 0.1}}
	_, err := apply(t.Context(), eng, stMethod(contract.MethodUsage), decodeFixture(t, contract.SubjectUsage, "usage.json"))
	if !errors.Is(err, errRefused) {
		t.Fatalf("apply = %v, want refused", err)
	}
}

// noAccountEngine has no account for any charge.
type noAccountEngine struct{ fakeEngine }

func (e *noAccountEngine) Call(ctx context.Context, method string, args, reply any) error {
	if isCharge(method) {
		return utils.ErrAccountNotFound
	}
	return e.fakeEngine.Call(ctx, method, args, reply)
}

// What a charge took past every credit lands on the engine's own balance below zero: to billing that is the
// account's one balance, with the top-ups, never refused, so a line the engine already debited is never lost.
func TestDebitsPastEveryCreditAreTheBalanceGoingBelowZero(t *testing.T) {
	ec := &engine.EventCost{AccountSummary: &engine.AccountSummary{BalanceSummaries: engine.BalanceSummaries{
		{ID: creditPrefix + "plan-1", Type: utils.MetaMonetary, Initial: 0.02, Value: 0, Weight: 20},
		{ID: mainBalance, Type: utils.MetaMonetary, Initial: 0.01, Value: 0, Weight: 10},
		{ID: utils.MetaDefault, Type: utils.MetaMonetary, Initial: 0, Value: -0.05},
	}}}
	got, err := debitsOf(ec)
	if err != nil {
		t.Fatal(err)
	}
	want := []contract.Debit{{Credit: "plan-1", Amount: "0.020000000"}, {TopUps: true, Amount: "0.010000000"},
		{TopUps: true, Amount: "0.050000000"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("debits %+v, want %+v", got, want)
	}
}

// A credit fills the balance below zero first; a credit other than a top-up says what it filled, once per credit.
func TestACreditSaysWhatItFilledOfTheNegative(t *testing.T) {
	at := time.Date(2027, 1, 5, 0, 0, 3, 0, time.UTC)
	eng := &fakeEngine{filled: 0.012}
	plan := decodeFixture(t, contract.SubjectCredit, "credit_plan.json").(*contract.Credit)
	fill, err := applyCredit(t.Context(), eng, plan, at)
	if err != nil {
		t.Fatal(err)
	}
	want := &contract.Fill{V: contract.Version, Key: "fill:" + plan.Tenant + "/" + plan.CreditID, CreditID: plan.CreditID,
		Tenant: plan.Tenant, Account: plan.Account, Amount: "0.012000000", At: at}
	if !reflect.DeepEqual(fill, want) {
		t.Fatalf("fill %+v, want %+v", fill, want)
	}
	// a top-up fills the same balance billing keeps: nothing to tell
	if fill, err := applyCredit(t.Context(), eng, decodeFixture(t, contract.SubjectCredit,
		"credit_topup.json").(*contract.Credit), at); err != nil || fill != nil {
		t.Fatalf("top-up fill %+v (%v), want none", fill, err)
	}
	eng.filled = 0
	if fill, err := applyCredit(t.Context(), eng, plan, at); err != nil || fill != nil {
		t.Fatalf("fill %+v (%v), want none when nothing is below zero", fill, err)
	}
}

// answerEngine answers every call with err.
type answerEngine struct {
	fakeEngine
	err error
}

func (e *answerEngine) Call(context.Context, string, any, any) error { return e.err }

// An engine that does not answer (still starting) is told apart from one that answers with an error, so the holder
// waits for the first and stops on the second.
func TestCheckEngineTellsAnUnansweringEngineApart(t *testing.T) {
	err := CheckEngine(t.Context(), &answerEngine{err: errors.New("dial tcp 127.0.0.1:2013: connection refused")})
	if !errors.Is(err, ErrEngineUnanswered) {
		t.Fatalf("refused connection: %v", err)
	}
	err = CheckEngine(t.Context(), &answerEngine{err: birpc.ServerError("NOT_FOUND")})
	if err == nil || errors.Is(err, ErrEngineUnanswered) {
		t.Fatalf("engine's own error: %v", err)
	}
}

// A debit whose answer tells only part of what it took (a credit left out of the account summary) is charged with
// its evidence marked missing, as one that tells nothing is.
func TestADebitTellingPartOfWhatItTookMissesEvidence(t *testing.T) {
	for name, tc := range map[string]struct {
		summary engine.BalanceSummaries
		missing bool
	}{
		"all told": {engine.BalanceSummaries{{ID: creditPrefix + "promo", Type: utils.MetaMonetary, Initial: 0.0001,
			Weight: 20}, {ID: mainBalance, Type: utils.MetaMonetary, Initial: 10, Value: 9.999725}}, false},
		"part told": {engine.BalanceSummaries{{ID: mainBalance, Type: utils.MetaMonetary, Initial: 10,
			Value: 9.999725}}, true},
		"none told": {nil, true},
	} {
		t.Run(name, func(t *testing.T) {
			eng := &fakeEngine{amounts: map[string]engine.AmountDebited{"01JF8Z5Q3T/llm/text_in": {Cost: 0.000375,
				AccountSummary: &engine.AccountSummary{Tenant: "r-acme", AccountID: "acc-1",
					BalanceSummaries: tc.summary}}}}
			charges, err := apply(t.Context(), eng, stMethod(contract.MethodUsage),
				decodeFixture(t, contract.SubjectUsage, "usage.json"))
			if err != nil || len(charges) != 1 || charges[0].EvidenceMissing != tc.missing {
				t.Fatalf("charges %+v (%v), want evidence missing %v", charges, err, tc.missing)
			}
		})
	}
}
