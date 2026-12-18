// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

type fakeCards struct {
	readTogether int // AccrualAndAccrued calls
	stamps       map[string]Stamp
	callSheets   map[string]string
	sheets       map[string]*contract.Sheet
	accrued      map[string]Accrued
	accruals     map[string]Accrual
	kept         map[string]time.Duration
	applied      map[string]time.Time
}

func newFakeCards() *fakeCards {
	return &fakeCards{stamps: map[string]Stamp{}, callSheets: map[string]string{}, sheets: map[string]*contract.Sheet{},
		accrued: map[string]Accrued{}, accruals: map[string]Accrual{}, kept: map[string]time.Duration{},
		applied: map[string]time.Time{}}
}

func (f *fakeCards) Accrual(_ context.Context, chargeKey string) (*Accrual, error) {
	if a, ok := f.accruals[chargeKey]; ok {
		return &a, nil
	}
	return nil, nil
}

func (f *fakeCards) Accrued(_ context.Context, key string) (Accrued, error) {
	if a, ok := f.accrued[key]; ok {
		return Accrued{Count: new(big.Rat).Set(a.Count), Amount: new(big.Rat).Set(a.Amount)}, nil
	}
	return Accrued{Count: new(big.Rat), Amount: new(big.Rat)}, nil
}

func (f *fakeCards) AccrualAndAccrued(ctx context.Context, chargeKey, key string) (*Accrual, Accrued, error) {
	f.readTogether++
	a, _ := f.Accrual(ctx, chargeKey)
	total, _ := f.Accrued(ctx, key)
	return a, total, nil
}

func (f *fakeCards) Accrue(_ context.Context, key, chargeKey, _ string, total Accrued, a Accrual,
	keep time.Duration) error {
	if _, ok := f.accruals[chargeKey]; ok {
		return nil
	}
	f.accruals[chargeKey], f.accrued[key], f.kept[key] = a, total, keep
	return nil
}

func (f *fakeCards) RefuseCharge(_ context.Context, chargeKey, _ string, a Accrual) error {
	if _, ok := f.accruals[chargeKey]; !ok {
		f.accruals[chargeKey] = a
	}
	return nil
}

func (f *fakeCards) Stamp(_ context.Context, callID string, s Stamp) (Stamp, error) {
	if old, ok := f.stamps[callID]; ok {
		return old, nil
	}
	f.stamps[callID] = s
	return s, nil
}

func (f *fakeCards) Stamped(_ context.Context, callID string) (*Stamp, error) {
	if s, ok := f.stamps[callID]; ok {
		return &s, nil
	}
	return nil, nil
}

func (f *fakeCards) CallSheet(_ context.Context, callID, key string) (string, error) {
	return f.callSheets[callID+"|"+key], nil
}

func (f *fakeCards) SetCallSheet(_ context.Context, callID, key, id string) (string, error) {
	if old, ok := f.callSheets[callID+"|"+key]; ok {
		return old, nil
	}
	f.callSheets[callID+"|"+key] = id
	return id, nil
}

func (f *fakeCards) Applied(_ context.Context, callID, lineID string, at time.Time) (time.Time, bool, error) {
	if old, ok := f.applied[callID+"|"+lineID]; ok {
		return old, false, nil
	}
	f.applied[callID+"|"+lineID] = at
	return at, true, nil
}

func (f *fakeCards) PutSheet(_ context.Context, id string, s *contract.Sheet) error {
	f.sheets[id] = s
	return nil
}

func (f *fakeCards) Sheet(_ context.Context, id string) (*contract.Sheet, error) {
	return f.sheets[id], nil
}

// fakeSheets answers sheet requests from prices by card and model (card "*" for any card) and costs by provider and
// model, leaving out unpriced "card/model|dimension" prices.
type fakeSheets struct {
	prices   map[string][]contract.SheetRow
	costs    map[string][]contract.SheetRow
	unpriced map[string]bool
	asked    []contract.SheetRequest
}

func row(dimension, unit, price string) contract.SheetRow {
	return contract.SheetRow{Dimension: dimension, Unit: contract.Decimal(unit), UnitPrice: contract.Decimal(price)}
}

// ownModel is the model the tests' seller names its own items (role base) by.
const ownModel = "platform"

func newFakeSheets() *fakeSheets {
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	cost := func(dimension, unit, price string) contract.SheetRow {
		r := row(dimension, unit, price)
		r.From = &from
		return r
	}
	return &fakeSheets{
		prices: map[string][]contract.SheetRow{
			"*/gpt-4o-mini": {row("text_in", "1000000", "0.30"), row("text_out", "1000000", "1.20"),
				row(contract.DimensionCallSeconds, "60", "0.08")},
			"*/gpt-4.1":           {row(contract.DimensionCallSeconds, "60", "0.10")},
			"*/eleven_flash_v2_5": {row("characters", "1000", "0.15"), row("seconds", "60", "0.01")},
			"*/outbound":          {row("seconds", "60", "0.024")},
			"*/" + ownModel: {row(contract.DimensionCallSeconds, "60", "0.05"),
				row(contract.DimensionTransfer, "1", "0.10"), row(contract.DimensionBurstSeconds, "60", "0.02")},
		},
		costs: map[string][]contract.SheetRow{
			"openai/gpt-4o-mini": {cost("text_in", "1000000", "0.15"), cost("text_out", "1000000", "0.60")},
		},
		unpriced: map[string]bool{},
	}
}

func (f *fakeSheets) Sheet(_ context.Context, req contract.SheetRequest) (*contract.Sheet, error) {
	f.asked = append(f.asked, req)
	rows, ok := f.prices[req.CardVersion+"/"+req.Model]
	if !ok {
		rows = f.prices["*/"+req.Model]
	}
	out := &contract.Sheet{V: contract.Version, Tenant: req.Tenant, CardVersion: req.CardVersion,
		Provider: req.Provider, Model: req.Model, At: req.At}
	for _, r := range rows {
		if !f.unpriced[req.CardVersion+"/"+req.Model+"|"+r.Dimension] {
			out.Prices = append(out.Prices, r)
		}
	}
	if req.Provider != "" {
		out.Costs = f.costs[req.Provider+"/"+req.Model]
	}
	return out, nil
}

// A sender that names no card or rate gets the card the account is on and a rate estimated from that card's
// per-minute rows: the platform's and each model the call uses. The stamp holds for the call's later lines even after
// the account moves to another card.
func TestAnUnstampedCallTakesTheAccountsCardAndEstimatedRate(t *testing.T) {
	s := st(newFakeParents())
	eng := &fakeEngine{}
	store := s.Settings.(*fakeCreditStore)
	acme := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-9"}

	answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json").(*contract.CallAnswered)
	answered.Models = []string{ownModel, "gpt-4o-mini", "gpt-4o-mini", "unpriced-model"}
	if _, err := apply(t.Context(), eng, s, answered); err != nil {
		t.Fatal(err)
	}
	// 0.05/60 for the seller's own model + 0.08/60 for the model, counted once; a model without a per-minute row adds nothing
	if answered.CardVersion != "card-9" || answered.Rate != "0.002166666667" {
		t.Fatalf("answer stamped %q at %q, want card-9 at 0.13/60", answered.CardVersion, answered.Rate)
	}

	store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-10"}
	line := decodeFixture(t, contract.SubjectUsage, "usage_unstamped.json").(*contract.Usage)
	if ready, err := stampUsage(t.Context(), eng, s, line); err != nil || !ready {
		t.Fatal(ready, err)
	}
	if line.CardVersion != "card-9" {
		t.Fatalf("line priced at %q, want the call's card-9", line.CardVersion)
	}
}

// A call of an account on no card cannot be priced: its messages are refused, not guessed at.
func TestACallOfAnAccountOnNoCardIsRefused(t *testing.T) {
	s := st(newFakeParents())
	_, err := apply(t.Context(), &fakeEngine{}, s, decodeFixture(t, contract.SubjectCallAnswered,
		"call_answered_unstamped.json"))
	if !errors.Is(err, errRefused) {
		t.Fatalf("apply error = %v, want refused", err)
	}
}

// A reseller's customer's call is stamped with the reseller's card too, and its wholesale rate estimated from it.
func TestAResellersCustomersCallIsStampedWithBothCards(t *testing.T) {
	parents := newFakeParents()
	customer := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	reseller := contract.AccountRef{Tenant: "platform", Account: "acc-reseller"}
	parents[customer] = reseller
	s := st(parents)
	store := s.Settings.(*fakeCreditStore)
	store.settings[customer] = Settings{Status: contract.AccountActive, CardVersion: "retail"}
	store.settings[reseller] = Settings{Status: contract.AccountActive, CardVersion: "wholesale"}
	sheets := s.Sheets.(*fakeSheets)
	sheets.prices["retail/"+ownModel] = []contract.SheetRow{row(contract.DimensionCallSeconds, "1", "0.002")}
	sheets.prices["wholesale/"+ownModel] = []contract.SheetRow{row(contract.DimensionCallSeconds, "1", "0.001")}

	answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json").(*contract.CallAnswered)
	if _, err := apply(t.Context(), &fakeEngine{}, s, answered); err != nil {
		t.Fatal(err)
	}
	if answered.WholesaleCardVersion != "wholesale" || answered.Rate != "0.002" || answered.WholesaleRate != "0.001" {
		t.Fatalf("answer %+v, want both cards and rates", answered)
	}
}

// A call answered while its account already has as many calls under way as its concurrency came past the plan's
// lines: its duration is charged again as burst_seconds. One within the lines, or with no burst row on its card, adds
// nothing.
func TestACallPastThePlansLinesIsChargedItsBurstSeconds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		running  int
		unpriced bool
		want     bool
	}{
		{"within the lines", 1, false, false},
		{"past the lines", 2, false, true},
		{"past the lines, no burst row", 2, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := st(newFakeParents())
			var unpriced []contract.Notice
			s.Unpriced = &unpriced
			eng := &fakeEngine{cost: 0.01}
			if tc.unpriced {
				s.Sheets.(*fakeSheets).unpriced["card-9/platform|burst_seconds"] = true
			}
			store := s.Settings.(*fakeCreditStore)
			acme := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
			lines := 2
			store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-9", Concurrency: &lines}
			for i := range tc.running {
				store.calls[fmt.Sprint("other-", i)] = Call{CallID: fmt.Sprint("other-", i), Account: acme,
					AnsweredAt: time.Now()}
			}
			// an ended call no longer holds a line
			store.calls["ended"] = Call{CallID: "ended", Account: acme, EndedAt: time.Now()}
			answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json")
			if _, err := apply(t.Context(), eng, s, answered); err != nil {
				t.Fatal(err)
			}
			duration := decodeFixture(t, contract.SubjectUsage, "usage_call_seconds.json").(*contract.Usage)
			duration.CallID, duration.LineID, duration.Tenant, duration.Account = "01JF8Z5Q3U",
				"01JF8Z5Q3U/call_seconds", "platform", "acc-acme"
			duration.CardVersion = ""
			charges, err := apply(t.Context(), eng, s, duration)
			if err != nil {
				t.Fatal(err)
			}
			var burst []contract.Charge
			for _, c := range charges {
				if c.Dimension == contract.DimensionBurstSeconds {
					burst = append(burst, c)
				}
			}
			// burst seconds no row prices are told, never dropped unseen
			if n := len(unpriced); tc.unpriced && (n != 1 || unpriced[0].Line != "01JF8Z5Q3U/call_seconds/burst") ||
				!tc.unpriced && n != 0 {
				t.Fatalf("unpriced notices %+v (priced %v)", unpriced, !tc.unpriced)
			}
			if !tc.want {
				if len(burst) != 0 {
					t.Fatalf("burst charges %+v, want none", burst)
				}
				return
			}
			if len(burst) != 1 || burst[0].Key != "01JF8Z5Q3U/call_seconds/burst" || !burst[0].Billed ||
				burst[0].Count != duration.Count {
				t.Fatalf("burst charges %+v, want the duration once more, billed", burst)
			}
		})
	}
}

// orderState is an account on card-9 with a call answered at 10:00:05, and a gpt-4o-mini line of it at 10:00:30.
func orderState(t *testing.T) (state, *contract.CallAnswered, *contract.Usage) {
	t.Helper()
	s := st(newFakeParents())
	s.Settings.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "platform", Account: "acc-acme"}] =
		Settings{Status: contract.AccountActive, CardVersion: "card-9", BillingMethod: contract.MethodUsage}
	answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json").(*contract.CallAnswered)
	answered.Models = []string{ownModel, "gpt-4o-mini"}
	line := &contract.Usage{V: contract.Version, LineID: "01JF8Z5Q3U/llm/text_in", CallID: "01JF8Z5Q3U",
		Tenant: "platform", Account: "acc-acme", OccurredAt: time.Date(2026, 12, 5, 10, 0, 30, 0, time.UTC),
		Role: "llm", Provider: "openai", Model: "gpt-4o-mini", Dimension: "text_in", Count: "1000",
		KeyOwner: contract.KeyOwnerSeller}
	return s, answered, line
}

// A call's price time is its answer, whatever order its messages arrive in: a line that comes before the answer
// waits, and the answer prices it as it prices a line that comes after. The reviewer's X and Y calls debit the same.
func TestALineBeforeTheAnswerWaitsAndIsPricedAtTheAnswer(t *testing.T) {
	run := func(lineFirst bool) ([]contract.Charge, []contract.SheetRequest) {
		s, answered, line := orderState(t)
		var released []contract.Usage
		var waits bool
		s.Released, s.Waits = &released, &waits
		eng := &fakeEngine{cost: 0.0003}
		var out []contract.Charge
		msgs := []any{answered, line}
		if lineFirst {
			msgs = []any{line, answered}
		}
		for _, m := range msgs {
			charges, err := apply(t.Context(), eng, s, m)
			if err != nil {
				t.Fatal(err)
			}
			out = append(out, charges...)
		}
		if lineFirst && (!waits || len(released) != 1 || released[0].CardVersion != "card-9") {
			t.Fatalf("waits %v, released %+v: want the line kept, then released priced at card-9", waits, released)
		}
		if !lineFirst && (waits || len(released) != 0) {
			t.Fatalf("waits %v, released %+v: want the line priced at once", waits, released)
		}
		return out, s.Sheets.(*fakeSheets).asked
	}
	x, xAsked := run(true)
	y, yAsked := run(false)
	if len(x) != 1 || len(y) != 1 || x[0].Cost != y[0].Cost || x[0].CardVersion != y[0].CardVersion {
		t.Fatalf("line first %+v, answer first %+v: want one equal charge", x, y)
	}
	answeredAt := time.Date(2026, 12, 5, 10, 0, 5, 0, time.UTC)
	for _, r := range append(xAsked, yAsked...) {
		if !r.At.Equal(answeredAt) {
			t.Fatalf("prices asked at %v (%+v), want the answer's time %v", r.At, r, answeredAt)
		}
	}
}

// A grant before the answer is priced at the cards now, for admission only: it fixes neither the call's stamp nor
// its sheets, so the answer prices the call at answered_at.
func TestAGrantBeforeTheAnswerFixesNothing(t *testing.T) {
	s, answered, line := orderState(t)
	eng := &fakeEngine{cost: 0.0003}
	grant := &contract.GrantRequest{V: contract.Version, CallID: answered.CallID, Seq: 1, Tenant: "platform",
		Account: "acc-acme", Models: answered.Models, WantSeconds: 30}
	if _, err := stampGrant(t.Context(), eng, s, grant, nil); err != nil {
		t.Fatal(err)
	}
	if grant.CardVersion != "card-9" || grant.Rate != "0.002166666667" {
		t.Fatalf("grant %+v, want card-9 at the estimated 0.13/60", grant)
	}
	cards := s.Cards.(*fakeCards)
	if _, ok := cards.stamps[answered.CallID]; ok || len(cards.callSheets) != 0 {
		t.Fatalf("stamps %+v, call sheets %+v: a grant fixed the call's price", cards.stamps, cards.callSheets)
	}
	sheets := s.Sheets.(*fakeSheets)
	sheets.asked = nil
	for _, m := range []any{answered, line} {
		if _, err := apply(t.Context(), eng, s, m); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range sheets.asked {
		if !r.At.Equal(answered.AnsweredAt) {
			t.Fatalf("prices asked at %v, want the answer's time", r.At)
		}
	}
	if stamp := cards.stamps[answered.CallID]; !stamp.At.Equal(answered.AnsweredAt) {
		t.Fatalf("stamp %+v, want the answer's time", stamp)
	}
}

// A call that ended unanswered is priced at its earliest line; a line after the end takes that stamp. A call that
// ended unanswered before any line came is stamped by its first line.
func TestAnUnansweredCallIsPricedAtItsEarliestLine(t *testing.T) {
	s, answered, line := orderState(t)
	earlier := *line
	earlier.LineID, earlier.Dimension, earlier.OccurredAt = "01JF8Z5Q3U/llm/text_out", "text_out",
		line.OccurredAt.Add(-10*time.Second)
	late := *line
	late.LineID, late.OccurredAt = "01JF8Z5Q3U/llm/text_in/2", line.OccurredAt.Add(time.Minute)
	eng := &fakeEngine{cost: 0.0003}
	var released []contract.Usage
	s.Released = &released
	var charges []contract.Charge
	for _, m := range []any{line, &earlier,
		&contract.CallEnded{V: contract.Version, CallID: answered.CallID, EndedAt: line.OccurredAt}, &late} {
		c, err := apply(t.Context(), eng, s, m)
		if err != nil {
			t.Fatal(err)
		}
		charges = append(charges, c...)
	}
	if len(charges) != 3 || len(released) != 2 || released[0].LineID != earlier.LineID {
		t.Fatalf("charges %+v, released %+v: want both waiting lines, earliest first, then the late one", charges,
			released)
	}
	if stamp := s.Cards.(*fakeCards).stamps[answered.CallID]; !stamp.At.Equal(earlier.OccurredAt) ||
		stamp.Card != "card-9" {
		t.Fatalf("stamp %+v, want card-9 at the earliest line %v", stamp, earlier.OccurredAt)
	}

	s, answered, line = orderState(t)
	if _, err := apply(t.Context(), eng, s, &contract.CallEnded{V: contract.Version, CallID: answered.CallID,
		EndedAt: line.OccurredAt}); err != nil {
		t.Fatal(err)
	}
	if c, err := apply(t.Context(), eng, s, line); err != nil || len(c) != 1 {
		t.Fatalf("late line charges %+v, %v: want it priced at once", c, err)
	}
	if stamp := s.Cards.(*fakeCards).stamps[answered.CallID]; !stamp.At.Equal(line.OccurredAt) {
		t.Fatalf("stamp %+v, want the line's own time", stamp)
	}
}

// A call whose answer never comes keeps its lines waiting, unpriced rather than priced at a guessed time, and its
// owner is told once after an hour. The answer, when it comes, prices them; the credit states hear of each line then.
func TestLinesWaitingForAnAnswerAreToldOnceThenPricedByIt(t *testing.T) {
	eng := &fakeEngine{cost: 0.0003}
	pos := &fakePositions{}
	h := newTestHolder(eng, pos)
	h.Credit.Store.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "platform", Account: "acc-acme"}] =
		Settings{Status: contract.AccountActive, CardVersion: "card-9", BillingMethod: contract.MethodUsage}
	_, answered, line := orderState(t)
	data, err := json.Marshal(line)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, data); err != nil {
		t.Fatal(err)
	}
	out := h.Credit.Out.(*fakePublisher)
	if len(out.charges) != 0 || pos.applied != 1 {
		t.Fatalf("charges %+v, applied %d: want the line kept, the position moved", out.charges, pos.applied)
	}
	now := time.Now()
	for _, at := range []time.Time{now, now.Add(2 * time.Hour), now.Add(3 * time.Hour)} {
		if _, err := h.noticeWaiting(t.Context(), at); err != nil {
			t.Fatal(err)
		}
	}
	if len(out.notices) != 1 || out.notices[0].Kind != contract.NoticeUsageWaiting ||
		out.notices[0].CallID != answered.CallID || out.notices[0].Lines != 1 || out.notices[0].Account != "acc-acme" {
		t.Fatalf("notices %+v, want one usage_waiting for the call", out.notices)
	}
	data, err = json.Marshal(answered)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.handle(t.Context(), 1, 2, contract.SubjectCallAnswered, data); err != nil {
		t.Fatal(err)
	}
	if len(out.charges) != 1 || out.charges[0].Key != line.LineID {
		t.Fatalf("charges %+v, want the waiting line charged by the answer", out.charges)
	}
	if left, _ := h.Calls.Pending(t.Context(), answered.CallID); len(left) != 0 {
		t.Fatalf("lines still waiting %+v", left)
	}
}

// A line of a call answered while its account was linked charges the parent at the wholesale card however late it
// comes, the link ended or not; a call answered before the link charges no parent.
func TestALineChargesTheParentItsCallWasAnsweredWith(t *testing.T) {
	linked := newFakeParents()
	linked[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] = contract.AccountRef{Tenant: "platform",
		Account: "acc-acme"}
	for _, c := range []struct {
		name             string
		atAnswer, now    fakeParents
		wantParentCharge bool
	}{
		{"link ended since", linked, newFakeParents(), true},
		{"link made since", newFakeParents(), linked, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := st(c.now)
			s.Cards = answeredCards(c.atAnswer)
			line := decodeFixture(t, contract.SubjectUsage, "usage_rated.json").(*contract.Usage)
			line.WholesaleCardVersion = "2026-12"
			charges, err := apply(t.Context(), &fakeEngine{cost: 0.000375}, s, line)
			if err != nil {
				t.Fatal(err)
			}
			if got := len(charges) == 2 && charges[1].Tenant == "platform"; got != c.wantParentCharge {
				t.Fatalf("charges %+v, parent charged %v", charges, got)
			}
		})
	}
}

// A line of no call (a service's work outside a call) is priced at once at the card its account was on when it
// occurred, stamped alone under the line, with no per-minute item; a replay prices it the same.
func TestALineOfNoCallIsPricedAtOnceAtItsOwnTime(t *testing.T) {
	s, _, line := orderState(t)
	var waits bool
	s.Waits = &waits
	eng := &fakeEngine{cost: 0.0003}
	callless := *line
	callless.CallID, callless.LineID = "", "kb-ingest-7/input_text"
	first, err := apply(t.Context(), eng, s, &callless)
	if err != nil {
		t.Fatal(err)
	}
	if waits || len(first) != 1 || first[0].CallID != "" || first[0].CardVersion != "card-9" {
		t.Fatalf("waits %v, charges %+v: want one charge at card-9 with no call, at once", waits, first)
	}
	stamp, ok := s.Cards.(*fakeCards).stamps["line:"+callless.LineID]
	if !ok || !stamp.At.Equal(callless.OccurredAt) {
		t.Fatalf("stamps %+v, want the line stamped alone at its own time", s.Cards.(*fakeCards).stamps)
	}
	for _, r := range s.Sheets.(*fakeSheets).asked {
		if !r.At.Equal(callless.OccurredAt) {
			t.Fatalf("prices asked at %v, want the line's own time", r.At)
		}
	}
	again := callless
	again.CardVersion = ""
	replay, err := apply(t.Context(), eng, s, &again)
	if err != nil || len(replay) != 1 || replay[0].Cost != first[0].Cost || replay[0].Key != first[0].Key {
		t.Fatalf("replay %+v, %v: want the same charge", replay, err)
	}
}

// A call's first grant prices it at the cards; its next grants, and a repeat of any, are answered from what the
// credit holds of the call without asking a sheet again.
func TestOnlyACallsFirstGrantIsPriced(t *testing.T) {
	s, answered, _ := orderState(t)
	eng := &fakeEngine{cost: 0.0003, balances: map[string]float64{"platform/acc-acme": 10}}
	c := &Credit{Config: testCreditConfig, Engine: eng, Parents: newFakeParents(),
		Store: s.Settings.(*fakeCreditStore), Out: &fakePublisher{}}
	if err := c.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := c.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "acc-acme",
		Status: contract.AccountActive}); err != nil {
		t.Fatal(err)
	}
	ref := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	s.Settings.(*fakeCreditStore).settings[ref] = Settings{Status: contract.AccountActive, CardVersion: "card-9",
		BillingMethod: contract.MethodUsage}
	sheets := s.Sheets.(*fakeSheets)
	ask := func(seq int) contract.GrantReply {
		t.Helper()
		req := &contract.GrantRequest{V: contract.Version, CallID: answered.CallID, Seq: seq, Tenant: "platform",
			Account: "acc-acme", Models: answered.Models, WantSeconds: 30}
		reply, err := grant(t.Context(), eng, s, c, req, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		if reply.Refused != "" || reply.GrantedSeconds == 0 {
			t.Fatalf("grant %d: %+v, want time granted", seq, reply)
		}
		return reply
	}
	first := ask(1)
	if len(sheets.asked) == 0 {
		t.Fatal("the first grant asked no sheet")
	}
	asked := len(sheets.asked)
	if again := ask(1); again != first {
		t.Fatalf("repeat %+v, want the first reply %+v", again, first)
	}
	ask(2)
	if len(sheets.asked) != asked {
		t.Fatalf("%d sheets asked after the first grant, want none", len(sheets.asked)-asked)
	}
}

// A burst call's grant is held at its burst price too: each of its seconds is charged twice (burstOf).
func TestABurstCallsGrantIsHeldAtItsBurstPriceToo(t *testing.T) {
	for _, tc := range []struct {
		name    string
		running int
		want    contract.Decimal
	}{
		{"within the lines", 1, "0.000833333333"}, // 0.05/60
		{"past the lines", 2, "0.001166666667"},   // (0.05 + 0.02)/60
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := st(newFakeParents())
			store := s.Settings.(*fakeCreditStore)
			acme := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
			lines := 2
			store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-9", Concurrency: &lines}
			for i := range tc.running {
				store.calls[fmt.Sprint("other-", i)] = Call{CallID: fmt.Sprint("other-", i), Account: acme,
					AnsweredAt: time.Now()}
			}
			grant := &contract.GrantRequest{V: contract.Version, CallID: "new", Tenant: "platform",
				Account: "acc-acme", Models: []string{ownModel}, WantSeconds: 30}
			if _, err := stampGrant(t.Context(), &fakeEngine{}, s, grant, nil); err != nil {
				t.Fatal(err)
			}
			if grant.Rate != tc.want {
				t.Fatalf("rate %s, want %s", grant.Rate, tc.want)
			}
		})
	}
}
