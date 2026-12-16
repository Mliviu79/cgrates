// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
)

type fakePositions struct {
	applied uint64
	refused []Refused
}

func (p *fakePositions) Applied(context.Context) (uint64, error) { return p.applied, nil }

func (p *fakePositions) Advance(_ context.Context, prev, seq uint64) error {
	if p.applied != prev {
		return ErrPositionMoved
	}
	p.applied = seq
	return nil
}

func (p *fakePositions) Refuse(_ context.Context, prev uint64, r Refused) error {
	if p.applied != prev {
		return ErrPositionMoved
	}
	p.refused = append(p.refused, r)
	p.applied = r.Seq
	return nil
}

// flakyEngine fails its first failures charges.
type flakyEngine struct {
	fakeEngine
	failures int
}

func (f *flakyEngine) Call(ctx context.Context, method string, args, reply any) error {
	if f.failures > 0 && method == utils.CDRsV2ProcessEvent {
		f.failures--
		f.calls = append(f.calls, call{method, args})
		return errors.New("engine down")
	}
	return f.fakeEngine.Call(ctx, method, args, reply)
}

func newTestHolder(eng Engine, pos Positions) *Holder {
	parents := newFakeParents()
	return &Holder{Engine: eng, Positions: pos, Parents: parents, Calls: newFakeCallLines(), Cards: answeredCards(parents),
		Sheets: newFakeSheets(), Credit: &Credit{Config: testCreditConfig, Engine: eng, Parents: parents, Store: newFakeCreditStore(),
			Out: &fakePublisher{}, accounts: map[contract.AccountRef]*account{}}, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		CallTimeout: time.Second, MaxBackoff: time.Millisecond}
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("../contract/testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestHandleRetriesUntilAppliedThenAdvances(t *testing.T) {
	eng := &flakyEngine{fakeEngine: fakeEngine{cost: 0.1}, failures: 2}
	pos := &fakePositions{applied: 6}
	if err := newTestHolder(eng, pos).handle(t.Context(), 6, 7, time.Now(), contract.SubjectUsage,
		readFixture(t, "usage.json")); err != nil {
		t.Fatal(err)
	}
	charges := 0
	for _, c := range eng.calls {
		if c.method == utils.CDRsV2ProcessEvent {
			charges++
		}
	}
	if charges != 3 || pos.applied != 7 {
		t.Fatalf("%d charge attempts, applied %d; want 3 and 7", charges, pos.applied)
	}
}

func TestHandleRefusesAnInvalidMessageAndMovesOn(t *testing.T) {
	eng := &fakeEngine{}
	pos := &fakePositions{}
	if err := newTestHolder(eng, pos).handle(t.Context(), 0, 3, time.Now(), contract.SubjectUsage,
		readFixture(t, "refused/usage_unknown_key_owner.json")); err != nil {
		t.Fatal(err)
	}
	if len(eng.calls) != 0 || len(pos.refused) != 1 || pos.applied != 3 {
		t.Fatalf("%d calls, refused %+v, applied %d", len(eng.calls), pos.refused, pos.applied)
	}
}

func TestHandleWaitsOnANewerContractVersion(t *testing.T) {
	eng := &fakeEngine{}
	pos := &fakePositions{applied: 2}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := newTestHolder(eng, pos).handle(ctx, 2, 3, time.Now(), contract.SubjectCredit,
		readFixture(t, "refused/credit_unknown_version.json"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("handle error = %v, want the deadline", err)
	}
	if len(eng.calls) != 0 || len(pos.refused) != 0 || pos.applied != 2 {
		t.Fatalf("%d calls, refused %+v, applied %d; want nothing applied", len(eng.calls), pos.refused,
			pos.applied)
	}
}

func TestHandleRefusesWhatTheStateRefuses(t *testing.T) {
	eng := &fakeEngine{cost: 0.1}
	pos := &fakePositions{}
	h := newTestHolder(eng, pos)
	h.Parents.(fakeParents)[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] =
		contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	h.Cards = answeredCards(h.Parents) // the call was answered while linked
	if err := h.handle(t.Context(), 0, 4, time.Now(), contract.SubjectUsage, readFixture(t, "usage.json")); err != nil {
		t.Fatal(err)
	}
	if len(pos.refused) != 1 || pos.applied != 4 {
		t.Fatalf("refused %+v, applied %d; want one refused at 4", pos.refused, pos.applied)
	}
}

func TestHandleStopsWhenThePositionMovedBack(t *testing.T) {
	eng := &fakeEngine{cost: 0.1}
	pos := &fakePositions{applied: 3} // Redis lost the writes of 4 and 5
	err := newTestHolder(eng, pos).handle(t.Context(), 5, 6, time.Now(), contract.SubjectUsage, readFixture(t, "usage.json"))
	if !errors.Is(err, ErrPositionMoved) {
		t.Fatalf("handle error = %v, want ErrPositionMoved", err)
	}
	if pos.applied != 3 {
		t.Fatalf("applied %d, want the recovered 3 kept", pos.applied)
	}
}

// A credit that filled its account's balance below zero has the fill published before the message counts as applied.
func TestHandlePublishesWhatACreditFilled(t *testing.T) {
	eng := &fakeEngine{filled: 0.5}
	pos := &fakePositions{}
	h := newTestHolder(eng, pos)
	if err := h.handle(t.Context(), 0, 1, time.Now(), contract.SubjectCredit, readFixture(t, "credit_plan.json")); err != nil {
		t.Fatal(err)
	}
	fills := h.Credit.Out.(*fakePublisher).fills
	if len(fills) != 1 || fills[0].Amount != "0.500000000" || fills[0].Key != contract.FillKey(fills[0].Tenant, fills[0].CreditID) ||
		pos.applied != 1 {
		t.Fatalf("fills %+v, applied %d", fills, pos.applied)
	}
}
