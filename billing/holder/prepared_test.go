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
				switch op := r.IntN(10); {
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
				}
				for _, later := range []time.Duration{0, 200 * time.Millisecond, 700 * time.Millisecond} {
					compared += checkKept(t, f.credit, now.Add(later), step)
				}
				now = now.Add(time.Duration(r.IntN(1500)) * time.Millisecond)
			}
			if compared < 100 {
				t.Fatalf("%d kept results compared, want 100 or more", compared)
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
