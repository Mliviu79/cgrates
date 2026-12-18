// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
)

type fakePositions struct {
	mu      sync.Mutex
	applied uint64
	refused []Refused
	stream  string
}

func (p *fakePositions) Stream(context.Context) (string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stream, nil
}

func (p *fakePositions) SetStream(_ context.Context, id string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stream = id
	return nil
}

func (p *fakePositions) Applied(context.Context) (uint64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.applied, nil
}

func (p *fakePositions) Advance(_ context.Context, prev, seq uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.applied != prev {
		return ErrPositionMoved
	}
	p.applied = seq
	return nil
}

func (p *fakePositions) Keep(_ context.Context, r Refused) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, kept := range p.refused {
		if kept.Seq == r.Seq {
			return nil
		}
	}
	p.refused = append(p.refused, r)
	return nil
}

func (p *fakePositions) Refuse(_ context.Context, prev uint64, r Refused) error {
	p.mu.Lock()
	defer p.mu.Unlock()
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
	if f.failures > 0 && isCharge(method) {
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
			Out: &fakePublisher{}, accounts: map[contract.AccountRef]*account{},
			calls: newCallIndex()}, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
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
	h := newTestHolder(eng, pos)
	h.Credit.Store.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] =
		Settings{Status: contract.AccountActive, BillingMethod: contract.MethodUsage}
	if err := h.handle(t.Context(), 6, 7, contract.SubjectUsage, readFixture(t, "usage.json")); err != nil {
		t.Fatal(err)
	}
	charges := len(eng.charges())
	if charges != 3 || pos.applied != 7 {
		t.Fatalf("%d charge attempts, applied %d; want 3 and 7", charges, pos.applied)
	}
}

func TestHandleRefusesAnInvalidMessageAndMovesOn(t *testing.T) {
	eng := &fakeEngine{}
	pos := &fakePositions{}
	if err := newTestHolder(eng, pos).handle(t.Context(), 0, 3, contract.SubjectUsage,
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
	err := newTestHolder(eng, pos).handle(ctx, 2, 3, contract.SubjectCredit,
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
	if err := h.handle(t.Context(), 0, 4, contract.SubjectUsage, readFixture(t, "usage.json")); err != nil {
		t.Fatal(err)
	}
	if len(pos.refused) != 1 || pos.applied != 4 {
		t.Fatalf("refused %+v, applied %d; want one refused at 4", pos.refused, pos.applied)
	}
}

func TestHandleStopsWhenThePositionMovedBack(t *testing.T) {
	eng := &fakeEngine{cost: 0.1}
	pos := &fakePositions{applied: 3} // Redis lost the writes of 4 and 5
	err := newTestHolder(eng, pos).handle(t.Context(), 5, 6, contract.SubjectUsage, readFixture(t, "usage.json"))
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
	if err := h.handle(t.Context(), 0, 1, contract.SubjectCredit, readFixture(t, "credit_plan.json")); err != nil {
		t.Fatal(err)
	}
	fills := h.Credit.Out.(*fakePublisher).fills
	if len(fills) != 1 || fills[0].Amount != "0.500000" || fills[0].Key != contract.FillKey(fills[0].Tenant, fills[0].CreditID) ||
		pos.applied != 1 {
		t.Fatalf("fills %+v, applied %d", fills, pos.applied)
	}
}

// A line the holder takes off the stream is counted against its limits before its part past them is priced: the
// second line past the max is charged again at the card's burst price, as the holder applies it.
func TestHandleChargesTheBurstOfALinePastItsLimit(t *testing.T) {
	eng := &fakeEngine{cost: 0.1}
	pos := &fakePositions{}
	h := newTestHolder(eng, pos)
	sheets := h.Sheets.(*fakeSheets)
	sheets.prices["*/gpt-4o-mini"] = append(sheets.prices["*/gpt-4o-mini"],
		row(contract.BurstDimension("text_in"), "1000000", "0.90"))
	if err := h.Credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "r-acme", Account: "acc-1",
		Status: contract.AccountActive, CardVersion: "card-7", Limits: []contract.Limit{
			{Metric: "text_in", Period: contract.PeriodCycle, Max: "2000", Burst: "1000"}}}); err != nil {
		t.Fatal(err)
	}
	data := readFixture(t, "usage.json")
	second := []byte(strings.Replace(string(data), "01JF8Z5Q3T/llm/text_in", "01JF8Z5Q3T/llm/text_in/2", 1))
	for i, msg := range [][]byte{data, second} {
		if err := h.handle(t.Context(), uint64(i), uint64(i+1), contract.SubjectUsage, msg); err != nil {
			t.Fatal(err)
		}
	}
	var past []contract.Charge
	for _, c := range h.Credit.Out.(*fakePublisher).charges {
		if c.Dimension == "text_in_burst" {
			past = append(past, c)
		}
	}
	if len(pos.refused) != 0 || len(past) != 1 || past[0].Key != "01JF8Z5Q3T/llm/text_in/2/limit" ||
		past[0].Count != "500" {
		t.Fatalf("refused %+v, burst charges %+v; want 500 past the max charged once, on the second line",
			pos.refused, past)
	}
}

// The credit states follow the money: a line whose call was stamped under one parent refreshes that parent's state,
// not the parent the account has since moved to.
func TestALineRefreshesThePayersItCharged(t *testing.T) {
	eng := &fakeEngine{cost: 0.1}
	pos := &fakePositions{}
	h := newTestHolder(eng, pos)
	stamped := &contract.AccountRef{Tenant: "platform", Account: "r-old"}
	cards := h.Cards.(*fakeCards)
	s := cards.stamps["01JF8Z5Q3T"]
	s.Parent, s.WholesaleCard = stamped, "card-7"
	cards.stamps["01JF8Z5Q3T"] = s
	if err := h.Parents.SetParent(t.Context(), "r-acme", "acc-1",
		&contract.AccountRef{Tenant: "platform", Account: "r-new"}); err != nil {
		t.Fatal(err)
	}
	for _, ref := range []contract.AccountRef{{Tenant: "r-acme", Account: "acc-1"}, *stamped} {
		if err := h.Credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: ref.Tenant, Account: ref.Account,
			Status: contract.AccountActive, CardVersion: "card-7", BillingMethod: contract.MethodUsage}); err != nil {
			t.Fatal(err)
		}
	}
	eng.calls = nil
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, readFixture(t, "usage.json")); err != nil {
		t.Fatal(err)
	}
	read := map[string]bool{}
	for _, c := range eng.calls {
		if a, ok := c.args.(*utils.AttrGetAccount); ok {
			read[a.Tenant+"/"+a.Account] = true
		}
	}
	var payers []string
	for _, c := range h.Credit.Out.(*fakePublisher).charges {
		payers = append(payers, fmt.Sprintf("%s/%s billed=%v", c.Tenant, c.Account, c.Billed))
	}
	if len(pos.refused) != 0 || !read["r-acme/acc-1"] || !read["platform/r-old"] || read["platform/r-new"] {
		t.Fatalf("refused %+v, charged %v, balances read %v; want the account and its stamped parent read",
			pos.refused, payers, read)
	}
}

// The rated records of a message go out with its charges, one per charge.
func TestHandlePublishesTheRatedRecordsWithTheCharges(t *testing.T) {
	eng := &fakeEngine{cost: 0.1}
	pos := &fakePositions{}
	h := newTestHolder(eng, pos)
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, readFixture(t, "usage.json")); err != nil {
		t.Fatal(err)
	}
	pub := h.Credit.Out.(*fakePublisher)
	if len(pub.charges) == 0 || len(pub.rated) != len(pub.charges) {
		t.Fatalf("%d charges, %d rated records; want one record per charge", len(pub.charges), len(pub.rated))
	}
	for _, r := range pub.rated {
		if !strings.HasSuffix(r.ID, "/"+utils.MetaDefault) || !strings.Contains(string(r.Data), `"Cost"`) {
			t.Errorf("rated record %s %s: want CGRID/run and the rated event", r.ID, r.Data)
		}
	}
}

// A debit the engine answers as made now tells the account's balance: the credit takes it from the answer and reads
// nothing more from the engine. A debit answered from an earlier request's record tells the balance of then, so the
// credit reads the balance from the engine instead.
func TestTheBalanceADebitLeftIsTakenFromItsAnswerOnlyWhenMadeNow(t *testing.T) {
	for _, fresh := range []bool{true, false} {
		t.Run(fmt.Sprint("fresh=", fresh), func(t *testing.T) {
			eng := &fakeEngine{cost: 0.1, balances: map[string]float64{"r-acme/acc-1": 10},
				fresh: map[string]bool{"r-acme/acc-1": fresh}}
			h := newTestHolder(eng, &fakePositions{})
			ref := contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}
			if err := h.Credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: ref.Tenant, Account: ref.Account,
				Status: contract.AccountActive, CardVersion: "card-7", BillingMethod: contract.MethodUsage}); err != nil {
				t.Fatal(err)
			}
			eng.calls = nil
			if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, readFixture(t, "usage.json")); err != nil {
				t.Fatal(err)
			}
			reads := 0
			for _, c := range eng.calls {
				if a, ok := c.args.(*utils.AttrGetAccount); ok && a.Account == ref.Account {
					reads++
				}
			}
			h.Credit.mu.Lock()
			balance := h.Credit.accounts[ref].balance
			h.Credit.mu.Unlock()
			want, wantReads := 10.0, 1
			if fresh {
				want, wantReads = 9, 0
			}
			if reads != wantReads || balance != want {
				t.Fatalf("balance %v after %d engine reads, want %v after %d", balance, reads, want, wantReads)
			}
		})
	}
}

// One debit of a message that did not tell the account's balance makes the credit read it, whatever the message's
// other debits told.
func TestOneUntoldDebitMakesTheBalanceRead(t *testing.T) {
	ref := contract.AccountRef{Tenant: "t", Account: "a"}
	st := state{Money: map[contract.AccountRef]Money{}}
	st.debited(ref, Money{{Value: 5}})
	st.debited(ref, nil)
	st.debited(ref, Money{{Value: 4}})
	if got, ok := st.Money[ref]; !ok || got != nil {
		t.Fatalf("money %v, want the account known as unknown", got)
	}
}

// A line that debited nothing leaves its account's money as last taken: it is not read again. A withdrawal, money
// taken outside a line, has it read again.
func TestOnlyALineThatTookMoneyOrAWithdrawalHasTheBalanceTakenAgain(t *testing.T) {
	eng := &fakeEngine{cost: 0.1, balances: map[string]float64{"r-acme/acc-1": 10}}
	h := newTestHolder(eng, &fakePositions{})
	ref := contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}
	if err := h.Credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: ref.Tenant, Account: ref.Account,
		Status: contract.AccountActive, CardVersion: "card-7", BillingMethod: contract.MethodUsage}); err != nil {
		t.Fatal(err)
	}
	reads := func() int {
		n := 0
		for _, c := range eng.calls {
			if a, ok := c.args.(*utils.AttrGetAccount); ok && a.Account == ref.Account {
				n++
			}
		}
		return n
	}
	eng.calls = nil
	var line map[string]any
	if err := json.Unmarshal(readFixture(t, "usage.json"), &line); err != nil {
		t.Fatal(err)
	}
	line["key_owner"] = contract.KeyOwnerCustomer // the customer's own provider key: rated, nothing debited
	data, _ := json.Marshal(line)
	if err := h.handle(t.Context(), 0, 1, contract.SubjectUsage, data); err != nil {
		t.Fatal(err)
	}
	if n := reads(); n != 0 {
		t.Fatalf("%d balance reads after a line that debited nothing, want 0", n)
	}
	if err := h.handle(t.Context(), 1, 2, contract.SubjectWithdrawal, readFixture(t, "withdrawal_topups.json")); err != nil {
		t.Fatal(err)
	}
	if n := reads(); n != 1 {
		t.Fatalf("%d balance reads after a withdrawal, want 1", n)
	}
}

// A credit the engine will never take (its id reused with other content, or an amount the balances cannot keep) is
// kept as refused, told to the system of record, and the holder goes on to the next message, rather than asking the
// engine again for good.
func TestACreditTheEngineRefusesIsKeptAsRefused(t *testing.T) {
	for _, engErr := range []error{utils.ErrIDReused, utils.ErrInvalidAmount} {
		h := newTestHolder(&fakeEngine{err: engErr}, &fakePositions{})
		data, err := json.Marshal(contract.Credit{V: contract.Version, CreditID: "c1", Tenant: "t", Account: "a",
			Amount: "1", Source: "topup"})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		refused, _, err := h.process(ctx, 1, contract.SubjectCredit, data)
		cancel()
		if err != nil || refused == nil || refused.Outcome != OutcomeRefused {
			t.Fatalf("%v: refused %+v, error %v; want the credit kept as refused", engErr, refused, err)
		}
		notices := h.Credit.Out.(*fakePublisher).notices
		if len(notices) != 1 || notices[0].Kind != contract.NoticeCreditRefused || notices[0].CreditID != "c1" {
			t.Fatalf("%v: notices %+v, want the credit's refusal told", engErr, notices)
		}
	}
}

// A withdrawal the engine will never take is kept as refused and told to the system of record.
func TestAWithdrawalTheEngineRefusesIsTold(t *testing.T) {
	h := newTestHolder(&fakeEngine{err: utils.ErrIDReused}, &fakePositions{})
	data, err := json.Marshal(contract.Withdrawal{V: contract.Version, WithdrawalID: "w1", Tenant: "t", Account: "a",
		Amount: "1"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	refused, _, err := h.process(ctx, 1, contract.SubjectWithdrawal, data)
	notices := h.Credit.Out.(*fakePublisher).notices
	if err != nil || refused == nil || len(notices) != 1 || notices[0].Kind != contract.NoticeCreditRefused ||
		notices[0].WithdrawalID != "w1" {
		t.Fatalf("refused %+v, error %v, notices %+v; want it refused and told", refused, err, notices)
	}
}

// A line is applied at the time the stream stored its message, not at the clock's: applied again by a holder that lost
// its record of the first time (Redis restored from a snapshot, its last writes lost) it is debited as of the same
// time, so it falls in the same period and cycle and its rated record is the same.
func TestALineIsAppliedAtTheTimeTheStreamStoredIt(t *testing.T) {
	data, err := os.ReadFile("../contract/testdata/usage.json")
	if err != nil {
		t.Fatal(err)
	}
	stored := time.Date(2026, 12, 18, 2, 50, 7, 300_000_000, time.UTC)
	for pass := range 2 { // the second holder has none of the first one's records: a replay after Redis lost them
		eng := &fakeEngine{cost: 0.1}
		h := newTestHolder(eng, &fakePositions{})
		h.Credit.Store.(*fakeCreditStore).settings[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}] =
			Settings{Status: contract.AccountActive, BillingMethod: contract.MethodUsage}
		ctx, cancel := context.WithTimeout(withStoredAt(t.Context(), stored), 3*time.Second)
		refused, done, err := h.process(ctx, 1, contract.SubjectUsage, data)
		if err == nil && refused == nil {
			err = done(ctx)
		}
		cancel()
		if err != nil || refused != nil {
			t.Fatalf("pass %d: refused %+v, %v", pass, refused, err)
		}
		if d := eng.debits(); len(d) != 1 || !d[0].At.Equal(stored.Truncate(time.Second)) {
			t.Fatalf("pass %d: debits %+v, want one as of %v", pass, d, stored.Truncate(time.Second))
		}
	}
}
