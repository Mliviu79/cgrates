package holder

import (
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// TestKeptDecisionsMatchOnesWorkedOutFromEveryCall runs random grants, answers and ends on a parent and its children
// and checks, after each and at later times, that what a decision reads of each account (kept from the last change)
// is what going over every call again gives.
func TestKeptDecisionsMatchOnesWorkedOutFromEveryCall(t *testing.T) {
	for seed := range uint64(40) {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 7))
			f := newCreditFixture(t)
			parent := &contract.AccountRef{Tenant: "platform", Account: "r"}
			f.account("platform", "r", 3+r.Float64()*5, nil)
			f.account("r-x", "a", 2+r.Float64()*3, parent)
			f.account("r-x", "b", 2+r.Float64()*3, parent)
			f.account("platform", "c", 1+r.Float64()*2, nil)
			type callState struct {
				tenant, acc string
				wholesale   string
				seq         int
				answered    bool
				ended       bool
			}
			calls := map[string]*callState{}
			for i := range 8 {
				cs := &callState{tenant: "r-x", acc: "a", wholesale: "0.004"}
				switch i % 4 {
				case 1:
					cs.acc = "b"
				case 2:
					cs.tenant, cs.acc, cs.wholesale = "platform", "c", ""
				case 3:
					cs.tenant, cs.acc, cs.wholesale = "platform", "r", ""
				}
				calls["k"+strconv.Itoa(i)] = cs
			}
			now := f.start
			compared := 0
			for step := range 120 {
				id := "k" + strconv.Itoa(r.IntN(len(calls)))
				cs := calls[id]
				switch op := r.IntN(15); {
				case op == 12: // the account's money moves (a top-up, a debit of a line): its kept result stands
					f.eng.balances[cs.tenant+"/"+cs.acc] += r.Float64() - 0.3
					if err := f.credit.OnMoney(t.Context(), contract.AccountRef{Tenant: cs.tenant, Account: cs.acc},
						nil); err != nil {
						t.Fatalf("step %d money: %v", step, err)
					}
				case op >= 13: // a usage line no limit of the account counts
					if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: id + "/t" + strconv.Itoa(step),
						CallID: id, Tenant: cs.tenant, Account: cs.acc, Dimension: "text_in", Count: "120"}); err != nil {
						t.Fatalf("step %d usage: %v", step, err)
					}
				case cs.ended:
				case op < 6:
					req := &contract.GrantRequest{V: 1, CallID: id, Seq: cs.seq, Tenant: cs.tenant, Account: cs.acc,
						CardVersion: "c", Rate: "0.01", WholesaleRate: contract.Decimal(cs.wholesale),
						WantSeconds: 5 + r.IntN(60)}
					if _, err := f.credit.Grant(t.Context(), req, now); err != nil {
						t.Fatalf("step %d grant: %v", step, err)
					}
					cs.seq++
				case op < 8 && cs.seq > 0 && !cs.answered:
					if err := f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: id,
						Tenant: cs.tenant, Account: cs.acc, CardVersion: "c", Rate: "0.01",
						WholesaleRate: contract.Decimal(cs.wholesale), AnsweredAt: now}); err != nil {
						t.Fatalf("step %d answer: %v", step, err)
					}
					cs.answered = true
				case op == 8 && cs.seq > 0:
					if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: id, EndedAt: now,
						Answered: cs.answered, Tenant: cs.tenant, Account: cs.acc}); err != nil {
						t.Fatalf("step %d end: %v", step, err)
					}
					cs.ended = true
				case op >= 9 && cs.seq > 0: // a charge of the call, and of its parent's wholesale part
					charged := []contract.Charge{{CallID: id, Tenant: cs.tenant, Account: cs.acc, Billed: true,
						Cost: contract.Decimal(strconv.FormatFloat(r.Float64()*0.05, 'f', 6, 64)), AppliedAt: now}}
					if cs.wholesale != "" {
						charged = append(charged, contract.Charge{CallID: id, Tenant: "platform", Account: "r",
							Billed: true, Cost: "0.002", AppliedAt: now})
					}
					for _, ch := range charged {
						if err := f.credit.OnCharge(t.Context(), ch); err != nil {
							t.Fatalf("step %d charge: %v", step, err)
						}
					}
				}
				if r.IntN(4) == 0 { // the credit's tick: lets go of ended calls, keeps every other kept result
					if err := f.credit.Tick(t.Context(), now); err != nil {
						t.Fatalf("step %d tick: %v", step, err)
					}
				}
				for _, later := range []time.Duration{0, 200 * time.Millisecond, 700 * time.Millisecond} {
					compared += checkKept(t, f.credit, now.Add(later), step)
				}
				now = now.Add(time.Duration(r.IntN(1500)) * time.Millisecond)
			}
			if compared < 50 {
				t.Fatalf("%d kept results compared, want 50 or more", compared)
			}
			t.Logf("%d kept results compared", compared)
		})
	}
}

// checkKept compares, for each account with a kept result standing at now, the kept result with one worked out from
// every call, and how many it compared.
func checkKept(t *testing.T, c *Credit, now time.Time, step int) int {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for ref, a := range c.accounts {
		p := c.live(a, now)
		if p == nil {
			continue
		}
		n++
		fresh, err := c.prepare(t.Context(), ref, a, now)
		if err != nil {
			t.Fatal(err)
		}
		kAcct, kCamps, kCredit := p.at(a, now)
		fAcct, fCamps, fCredit := fresh.at(a, now)
		if !near(kCredit, fCredit) || !near(kAcct.avail, fAcct.avail) || !near(kAcct.lowAvail, fAcct.lowAvail) ||
			kAcct.running != fAcct.running || !near(kAcct.maxRate, fAcct.maxRate) || len(kCamps) != len(fCamps) {
			t.Fatalf("step %d, %v at +%s: kept %+v credit %v, from every call %+v credit %v", step, ref,
				now.Sub(p.from), kAcct, kCredit, fAcct, fCredit)
		}
	}
	return n
}

func near(a, b float64) bool { return math.Abs(a-b) <= 1e-9*max(1, math.Abs(a), math.Abs(b)) }

// A child's grant that takes its parent's credit low pushes the parent's state with the grant, not at the next tick.
func TestAChildsGrantPushesItsParentsState(t *testing.T) {
	f := newCreditFixture(t)
	reseller := &contract.AccountRef{Tenant: "platform", Account: "r"}
	f.account("platform", "r", 0.7, nil)
	f.account("r-x", "cust", 100, reseller)
	if got := f.state("platform.r"); got != StateHealthy {
		t.Fatalf("reseller %s before the grant, want healthy", got)
	}
	r, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: "g1", Tenant: "r-x", Account: "cust",
		CardVersion: "c", Rate: "0.02", WholesaleRate: "0.01", WantSeconds: 60}, f.start)
	if err != nil || r.GrantedSeconds != 60 {
		t.Fatalf("grant %+v (%v)", r, err)
	}
	if got := f.state("platform.r"); got != StateLow { // 0.6 of 0.7 held for the child's call
		t.Fatalf("reseller %s after its child's grant, want low", got)
	}
}

// TestKeptCallTimeLimitsMatchOnesWorkedOutFromEveryCall runs random grants, answers, ends and counted call time on an
// account with a day's call time limit, and checks at each step and later that what a decision reads from the kept
// evaluation (the limit spent, and the seconds a grant may take) is what going over every call gives.
func TestKeptCallTimeLimitsMatchOnesWorkedOutFromEveryCall(t *testing.T) {
	for seed := range uint64(40) {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 11))
			f := newCreditFixture(t)
			f.eng.balances["platform/a"] = 1e6
			day := 200 + r.IntN(2000)
			if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
				Status: contract.AccountActive, TimeZone: "UTC", Limits: []contract.Limit{{
					Metric: contract.DimensionCallSeconds, Period: contract.PeriodDay, Max: contract.Decimal(strconv.Itoa(day))}}}); err != nil {
				t.Fatal(err)
			}
			ref := contract.AccountRef{Tenant: "platform", Account: "a"}
			type callState struct {
				seq             int
				answered, ended bool
			}
			calls := map[string]*callState{}
			for i := range 6 {
				calls["k"+strconv.Itoa(i)] = &callState{}
			}
			now := f.start
			fast, compared := 0, 0
			for step := range 150 {
				id := "k" + strconv.Itoa(r.IntN(len(calls)))
				cs := calls[id]
				switch op := r.IntN(10); {
				case cs.ended:
				case op < 5:
					if _, err := f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: id, Seq: cs.seq,
						Tenant: "platform", Account: "a", CardVersion: "c", Rate: "0.01",
						WantSeconds: 5 + r.IntN(60)}, now); err != nil {
						t.Fatalf("step %d grant: %v", step, err)
					}
					cs.seq++
				case op < 7 && cs.seq > 0 && !cs.answered:
					if err := f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: id,
						Tenant: "platform", Account: "a", CardVersion: "c", Rate: "0.01", AnsweredAt: now}); err != nil {
						t.Fatalf("step %d answer: %v", step, err)
					}
					cs.answered = true
				case op == 7 && cs.seq > 0:
					if err := f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: id, EndedAt: now,
						Answered: cs.answered, Tenant: "platform", Account: "a"}); err != nil {
						t.Fatalf("step %d end: %v", step, err)
					}
					cs.ended = true
				case op >= 8: // call time an earlier call counted
					if err := f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: "old" + strconv.Itoa(step),
						CallID: "old" + strconv.Itoa(step), Tenant: "platform", Account: "a", OccurredAt: now,
						Dimension: contract.DimensionCallSeconds, Count: contract.Decimal(strconv.Itoa(1 + r.IntN(30)))}); err != nil {
						t.Fatalf("step %d usage: %v", step, err)
					}
				}
				for _, later := range []time.Duration{0, 300 * time.Millisecond, 900 * time.Millisecond} {
					at := now.Add(later)
					f.credit.mu.Lock()
					a := f.credit.accounts[ref]
					if _, _, _, err := f.credit.evaluate(t.Context(), ref, a, at); err != nil {
						t.Fatal(err)
					}
					p := f.credit.live(a, at)
					plain, _, err := f.credit.callSecondsLeft(t.Context(), ref, a, at, false)
					if err != nil {
						t.Fatal(err)
					}
					if p.limitOut != (plain <= 0) {
						t.Fatalf("step %d +%s: kept limit spent %v, from every call %v left", step, later, p.limitOut,
							plain)
					}
					for id := range calls {
						call := a.calls[id]
						if call == nil {
							call = &Call{CallID: id}
						}
						need := 1 + r.IntN(90)
						kept, err := f.credit.limitSeconds(t.Context(), ref, a, call, at, need)
						if err != nil {
							t.Fatal(err)
						}
						granted, _, err := f.credit.callSecondsLeft(t.Context(), ref, a, at, true)
						if err != nil {
							t.Fatal(err)
						}
						exact := int(math.Floor(granted))
						if min(kept, need) != min(exact, need) || (kept <= 0) != (exact <= 0) {
							t.Fatalf("step %d +%s call %s need %d: kept %d, from every call %d", step, later, id, need,
								kept, exact)
						}
						if p.limitFloor(at) >= float64(need) {
							fast++
						}
						compared++
					}
					f.credit.mu.Unlock()
				}
				now = now.Add(time.Duration(r.IntN(3000)) * time.Millisecond)
			}
			if fast == 0 || fast == compared && compared < 100 {
				t.Fatalf("%d compared, %d without going over every call: want the kept limits used", compared, fast)
			}
			t.Logf("%d compared, %d without going over every call", compared, fast)
		})
	}
}

// What evaluate kept of an account with a day budget stands only until the day ends: the next day spends from
// nothing, and a ticks' kept result must not carry the old day's spend past midnight.
func TestAKeptEvaluationEndsWithItsBudgetsPeriod(t *testing.T) {
	f := newCreditFixture(t)
	f.budgets("platform", "a", 100, contract.Budget{Scope: contract.ScopeAccount, Amount: "1",
		Period: contract.PeriodDay})
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	midnight := time.Date(f.start.Year(), f.start.Month(), f.start.Day()+1, 0, 0, 0, 0, time.UTC)
	before := midnight.Add(-300 * time.Millisecond)
	f.credit.mu.Lock()
	defer f.credit.mu.Unlock()
	a := f.credit.accounts[ref]
	p, err := f.credit.prepare(t.Context(), ref, a, before)
	if err != nil {
		t.Fatal(err)
	}
	a.prep = p
	if f.credit.live(a, before) == nil {
		t.Fatal("nothing kept before midnight")
	}
	if f.credit.live(a, midnight.Add(100*time.Millisecond)) != nil {
		t.Fatal("the day's kept evaluation stands past midnight")
	}
}
