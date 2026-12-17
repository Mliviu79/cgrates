// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
)

// parentlessEngine has no account for the charges of one account: a parent the engine does not have.
type parentlessEngine struct {
	fakeEngine
	tenant, account string
}

func (e *parentlessEngine) Call(ctx context.Context, method string, args, reply any) error {
	if tenant, account, ok := chargeTo(method, args); ok && tenant == e.tenant && account == e.account {
		e.calls = append(e.calls, call{method, args})
		return utils.ErrAccountNotFound
	}
	return e.fakeEngine.Call(ctx, method, args, reply)
}

// linkedHolder is a holder whose acc-1 is a child of platform/acc-acme, both billed per usage, and the usage line of
// that call with its wholesale card.
func linkedHolder(t *testing.T, eng Engine, pos Positions) (*Holder, []byte) {
	t.Helper()
	h := newTestHolder(eng, pos)
	h.Parents.(fakeParents)[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] =
		contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	h.Cards = answeredCards(h.Parents)
	settings := h.Credit.Store.(*fakeCreditStore).settings
	for _, a := range []contract.AccountRef{{Tenant: "r-acme", Account: "acc-1"}, {Tenant: "platform", Account: "acc-acme"}} {
		settings[a] = Settings{Status: contract.AccountActive, BillingMethod: contract.MethodUsage}
	}
	line := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
	line.WholesaleCardVersion = "wholesale-acme-2"
	data, err := json.Marshal(line)
	if err != nil {
		t.Fatal(err)
	}
	return h, data
}

// A line whose parent is refused after its own account was charged is partially applied: the charge made is
// published, the refusal told, and the message kept with that outcome and the charge it made; the position moves.
// Sent again (a replay), it comes to the same outcome: the engine answers the charge made from its money record and
// refuses the parent again, as nothing later in the stream, the parent's account message included, ran before it.
func TestAParentRefusedAfterTheChildsChargeIsPartiallyApplied(t *testing.T) {
	eng := &parentlessEngine{fakeEngine: fakeEngine{cost: 0.1}, tenant: "platform", account: "acc-acme"}
	pos := &fakePositions{applied: 6}
	h, data := linkedHolder(t, eng, pos)
	out := h.Credit.Out.(*fakePublisher)
	for _, prev := range []uint64{6, 6} {
		pos.applied = prev
		if err := h.handle(t.Context(), prev, 7, contract.SubjectUsage, data); err != nil {
			t.Fatal(err)
		}
	}
	if pos.applied != 7 || len(pos.refused) != 2 {
		t.Fatalf("applied %d, refused %+v: want two entries (first run, replay) and the position at 7", pos.applied,
			pos.refused)
	}
	for _, r := range pos.refused {
		if r.Outcome != OutcomePartiallyApplied || len(r.Charges) != 1 || r.Charges[0] != "01JF8Z5Q3T/llm/text_in" {
			t.Fatalf("refused entry %+v: want partially applied with the child's charge", r)
		}
	}
	if len(out.charges) != 2 || out.charges[0].Account != "acc-1" || out.charges[0].Key != out.charges[1].Key {
		t.Fatalf("charges published %+v: want the child's, once per run under one key", out.charges)
	}
	var notices []contract.Notice
	for _, n := range out.notices {
		if n.Kind == contract.NoticePartiallyApplied {
			notices = append(notices, n)
		}
	}
	if len(notices) != 2 || notices[0].Line != "01JF8Z5Q3T/llm/text_in" || len(notices[0].Charges) != 1 ||
		notices[0].Reason == "" {
		t.Fatalf("partially applied notices %+v", notices)
	}
}

// A line refused before it took anything keeps today's outcome: refused, no charge.
func TestALineRefusedBeforeAnyChargeIsRefused(t *testing.T) {
	eng := &parentlessEngine{fakeEngine: fakeEngine{cost: 0.1}, tenant: "r-acme", account: "acc-1"}
	pos := &fakePositions{}
	h, data := linkedHolder(t, eng, pos)
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, data); err != nil {
		t.Fatal(err)
	}
	if len(pos.refused) != 1 || pos.refused[0].Outcome != OutcomeRefused || len(pos.refused[0].Charges) != 0 ||
		len(h.Credit.Out.(*fakePublisher).charges) != 0 {
		t.Fatalf("refused %+v, charges %+v", pos.refused, h.Credit.Out.(*fakePublisher).charges)
	}
}

// A tiered line refused counts nothing in its accumulation: the next line is priced as if it never came. Its accrual
// is not kept either, so a replay prices it again on the same accumulation.
func TestARefusedTieredLineMovesNoTier(t *testing.T) {
	s := tieredState(t, contract.AccumulateCycle) // 2000 at 3 per 1000, past it 1
	refused := &noAccountEngine{fakeEngine{}}
	if _, err := apply(t.Context(), refused, s, usageLine(t, "c1/llm/text_in/1", "1500")); err == nil {
		t.Fatal("want the line refused")
	}
	if n := len(s.Cards.(*fakeCards).accrued) + len(s.Cards.(*fakeCards).accruals); n != 0 {
		t.Fatalf("a refused line counted: accrued %+v accruals %+v", s.Cards.(*fakeCards).accrued,
			s.Cards.(*fakeCards).accruals)
	}
	charges, err := apply(t.Context(), &fakeEngine{}, s, usageLine(t, "c1/llm/text_in/2", "1500"))
	if err != nil {
		t.Fatal(err)
	}
	if len(charges) != 1 || charges[0].Cost != "4.500000000" {
		t.Fatalf("charges %+v: want 1500 at 3 per 1000 (4.5), as the first line of the cycle", charges)
	}
}

// A waiting line the answer releases, refused for its parent after its own account was charged, keeps that charge:
// it is applied with the answer's, and told as partially applied; the answer itself applies.
func TestAReleasedLineRefusedForItsParentKeepsItsChildsCharge(t *testing.T) {
	s, answered, line := orderState(t)
	parents := s.Parents.(fakeParents)
	parent := contract.AccountRef{Tenant: "platform", Account: "acc-parent"}
	parents[contract.AccountRef{Tenant: line.Tenant, Account: line.Account}] = parent
	answered.WholesaleCardVersion = "wholesale-acme-2"
	line.WholesaleCardVersion = "wholesale-acme-2"
	s.Settings.(*fakeCreditStore).settings[parent] = Settings{Status: contract.AccountActive, CardVersion: "card-9",
		BillingMethod: contract.MethodUsage}
	var released []contract.Usage
	var notices []contract.Notice
	var taken []contract.Charge
	var waits bool
	s.Released, s.Waits, s.Unpriced, s.Taken = &released, &waits, &notices, &taken
	eng := &parentlessEngine{fakeEngine: fakeEngine{cost: 0.0003}, tenant: parent.Tenant, account: parent.Account}
	if _, err := apply(t.Context(), eng, s, line); err != nil || !waits {
		t.Fatalf("line: %v, waits %v; want it kept for the answer", err, waits)
	}
	charges, err := apply(t.Context(), eng, s, answered)
	if err != nil {
		t.Fatalf("answer: %v", err)
	}
	if len(charges) != 1 || charges[0].Account != line.Account || charges[0].Tenant != line.Tenant {
		t.Fatalf("answer's charges %+v: want the released line's own charge", charges)
	}
	if len(notices) != 1 || notices[0].Kind != contract.NoticePartiallyApplied || notices[0].Line != line.LineID ||
		len(notices[0].Charges) != 1 || notices[0].Charges[0] != charges[0].Key {
		t.Fatalf("notices %+v: want the line told as partially applied", notices)
	}
}

// accrueFailsOnce loses the first tier count: the holder stops after the line's money was taken and before its tier
// is counted.
type accrueFailsOnce struct {
	*fakeCards
	failed bool
}

func (a *accrueFailsOnce) Accrue(ctx context.Context, key, chargeKey, call string, total Accrued, ac Accrual,
	keep time.Duration) error {
	if !a.failed {
		a.failed = true
		return errors.New("holder stopped")
	}
	return a.fakeCards.Accrue(ctx, key, chargeKey, call, total, ac, keep)
}

// A line whose money was taken and whose tier was not yet counted (the holder stopped in between) is applied again
// on replay: it asks the engine the same request, so the engine answers it from its money record and takes
// nothing more, and its tier is counted exactly once, at the same amount.
func TestALineTakenButNotCountedIsCountedOnceOnReplay(t *testing.T) {
	s := tieredState(t, contract.AccumulateCycle)
	cards := &accrueFailsOnce{fakeCards: s.Cards.(*fakeCards)}
	s.Cards = cards
	eng := &fakeEngine{}
	if _, err := apply(t.Context(), eng, s, usageLine(t, "c1/llm/text_in/1", "1500")); err == nil ||
		errors.Is(err, errRefused) {
		t.Fatalf("first run = %v, want a retried failure", err)
	}
	firstRequests := eng.charges()
	eng.calls = nil
	charges, err := apply(t.Context(), eng, s, usageLine(t, "c1/llm/text_in/1", "1500"))
	if err != nil {
		t.Fatal(err)
	}
	replay := eng.charges()
	if len(firstRequests) == 0 || len(replay) != len(firstRequests) {
		t.Fatalf("requests %d then %d, want the same", len(firstRequests), len(replay))
	}
	for i := range replay {
		if a, b := firstRequests[i].args, replay[i].args; !reflect.DeepEqual(a, b) {
			t.Fatalf("request %d: %+v then %+v; the engine would not know it as a repeat", i, a, b)
		}
	}
	if len(charges) != 1 || charges[0].Cost != "4.500000000" {
		t.Fatalf("charges %+v, want 4.5 as the first line of the cycle", charges)
	}
	var counted []Accrued
	for k, a := range cards.accrued {
		if !strings.Contains(k, "/cost") { // the provider cost's own running total
			counted = append(counted, a)
		}
	}
	if len(counted) != 1 || counted[0].Count.Cmp(rat(t, "1500")) != 0 || counted[0].Amount.Cmp(rat(t, "4.5")) != 0 {
		t.Fatalf("accumulation %+v, want the line counted once: 1500 for 4.5", counted)
	}
	// the next line is priced on it: 2500 reach the second tier, all at 1 per 1000; the line pays its 1000 at 1 and the
	// earlier 1500 are owed back what they paid above it (4.5 - 1.5)
	next, err := apply(t.Context(), eng, s, usageLine(t, "c1/llm/text_in/2", "1000"))
	if err != nil || len(next) != 1 || next[0].Cost != "1.000000000" || next[0].Adjustment != "3.000000000" {
		t.Fatalf("next line %+v (%v): want cost 1 and adjustment 3", next, err)
	}
}

// A line charged to the child whose parent's card then has no price for it keeps the child's charge: it is published,
// and the line is told unpriced for the parent. Money taken is never dropped as unpriced.
func TestAParentWithNoPriceKeepsTheChildsCharge(t *testing.T) {
	eng := &fakeEngine{}
	pos := &fakePositions{}
	h, data := linkedHolder(t, eng, pos)
	h.Sheets.(*fakeSheets).unpriced["wholesale-acme-2/gpt-4o-mini|text_in"] = true
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, data); err != nil {
		t.Fatal(err)
	}
	out := h.Credit.Out.(*fakePublisher)
	if pos.applied != 1 || len(pos.refused) != 0 {
		t.Fatalf("applied %d refused %+v: want applied", pos.applied, pos.refused)
	}
	if len(out.charges) != 1 || out.charges[0].Account != "acc-1" || out.charges[0].Partial {
		t.Fatalf("charges %+v: want the child's whole charge", out.charges)
	}
	var unpricedN int
	for _, n := range out.notices {
		if n.Kind == contract.NoticeUsageUnpriced {
			unpricedN++
		}
	}
	if unpricedN != 1 {
		t.Fatalf("notices %+v: want one usage_unpriced", out.notices)
	}
}

// A line partially applied keeps its outcome for good: sent again at a later position, after the refused parent's
// account came to exist, the parent is refused again and never charged; the child's charge is answered as before.
func TestARefusedParentIsNeverChargedByTheSameLineLater(t *testing.T) {
	eng := &parentlessEngine{fakeEngine: fakeEngine{cost: 0.1}, tenant: "platform", account: "acc-acme"}
	pos := &fakePositions{}
	h, data := linkedHolder(t, eng, pos)
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, data); err != nil {
		t.Fatal(err)
	}
	eng.account = "" // the parent's account now exists
	if err := h.handle(t.Context(), 1, 9, contract.SubjectUsage, data); err != nil {
		t.Fatal(err)
	}
	for _, c := range h.Credit.Out.(*fakePublisher).charges {
		if c.Account == "acc-acme" {
			t.Fatalf("the parent was charged by the line sent again: %+v", c)
		}
	}
	parentAsks := 0
	for _, c := range eng.charges() {
		if tenant, _, _ := chargeTo(c.method, c.args); tenant == "platform" {
			parentAsks++
		}
	}
	if parentAsks != 1 {
		t.Fatalf("the parent was asked %d times, want once (the first run, refused)", parentAsks)
	}
	if len(pos.refused) != 2 || pos.refused[1].Outcome != OutcomePartiallyApplied {
		t.Fatalf("refused %+v: want the line partially applied both times", pos.refused)
	}
}

// A line that only rated its child (per-minute account: the usage takes no money) before the parent was refused
// moved no money: a plain refusal, nothing published.
func TestARefusalAfterOnlyRatingIsAPlainRefusal(t *testing.T) {
	eng := &parentlessEngine{fakeEngine: fakeEngine{cost: 0.1}, tenant: "platform", account: "acc-acme"}
	pos := &fakePositions{}
	h, data := linkedHolder(t, eng, pos)
	h.Credit.Store.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] =
		Settings{Status: contract.AccountActive, BillingMethod: contract.MethodMinute}
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, data); err != nil {
		t.Fatal(err)
	}
	if len(pos.refused) != 1 || pos.refused[0].Outcome != OutcomeRefused || len(pos.refused[0].Charges) != 0 ||
		len(h.Credit.Out.(*fakePublisher).charges) != 0 {
		t.Fatalf("refused %+v, charges %+v: want a plain refusal", pos.refused, h.Credit.Out.(*fakePublisher).charges)
	}
}
