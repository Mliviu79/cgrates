// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// everythingDue makes every account and call of the credit due and its evaluations worked out again: the next Tick
// judges all of them, as a tick going over everything each second would.
func everythingDue(c *Credit) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.changed()
	for _, a := range c.accounts {
		c.setDeadline(a.deadline(), dueNow)
		for id := range a.calls {
			c.setDeadline(a.callDeadline(id), dueNow)
		}
	}
}

// TestDeadlinesJudgeAsATickOverEverythingWould runs the same random grants, answers, ends, charges and money on two
// credits, one ticking on its deadlines alone and one judging every account and call each second, and checks that
// both push the same states and send the same commands at the same seconds.
func TestDeadlinesJudgeAsATickOverEverythingWould(t *testing.T) {
	for seed := range uint64(30) {
		t.Run(strconv.FormatUint(seed, 10), func(t *testing.T) {
			r := rand.New(rand.NewPCG(seed, 11))
			queued, every := newCreditFixture(t), newCreditFixture(t)
			every.start = queued.start
			both := []*creditFixture{queued, every}
			parent := &contract.AccountRef{Tenant: "platform", Account: "r"}
			balances := []float64{1 + r.Float64()*2, 0.5 + r.Float64(), 0.5 + r.Float64(), 0.3 + r.Float64()}
			for _, f := range both {
				f.account("platform", "r", balances[0], nil)
				f.account("r-x", "a", balances[1], parent)
				f.account("r-x", "b", balances[2], parent)
				f.account("platform", "c", balances[3], nil)
			}
			type callState struct {
				tenant, acc, wholesale string
				seq                    int
				answered, ended        bool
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
			judged := 0
			for second := range 400 {
				now := queued.start.Add(time.Duration(second) * time.Second)
				if r.IntN(3) == 0 {
					id := "k" + strconv.Itoa(r.IntN(len(calls)))
					cs := calls[id]
					ref := contract.AccountRef{Tenant: cs.tenant, Account: cs.acc}
					op, want, cost, money := r.IntN(12), 5+r.IntN(60), r.Float64()*0.05, r.Float64()-0.3
					for _, f := range both {
						var err error
						switch {
						case op == 11:
							f.eng.balances[cs.tenant+"/"+cs.acc] += money
							err = f.credit.OnMoney(t.Context(), ref, nil)
						case cs.ended:
						case op < 6:
							_, err = f.credit.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: id, Seq: cs.seq,
								Tenant: cs.tenant, Account: cs.acc, CardVersion: "c", Rate: "0.01",
								WholesaleRate: contract.Decimal(cs.wholesale), WantSeconds: want}, now)
						case op < 8 && cs.seq > 0 && !cs.answered:
							err = f.credit.OnAnswered(t.Context(), &contract.CallAnswered{V: 1, CallID: id,
								Tenant: cs.tenant, Account: cs.acc, CardVersion: "c", Rate: "0.01",
								WholesaleRate: contract.Decimal(cs.wholesale), AnsweredAt: now})
						case op == 8 && cs.seq > 0:
							err = f.credit.OnEnded(t.Context(), &contract.CallEnded{V: 1, CallID: id, EndedAt: now,
								Answered: cs.answered, Tenant: cs.tenant, Account: cs.acc})
						case op >= 9 && cs.seq > 0:
							err = f.credit.OnCharge(t.Context(), contract.Charge{CallID: id, Tenant: cs.tenant,
								Account: cs.acc, Billed: true, AppliedAt: now,
								Cost: contract.Decimal(strconv.FormatFloat(cost, 'f', 6, 64))})
						}
						if err != nil {
							t.Fatalf("second %d op %d: %v", second, op, err)
						}
					}
					switch {
					case cs.ended || op >= 9:
					case op < 6:
						cs.seq++
					case op < 8 && cs.seq > 0 && !cs.answered:
						cs.answered = true
					case op == 8 && cs.seq > 0:
						cs.ended = true
					}
				}
				everythingDue(every.credit)
				for _, f := range both {
					if err := f.credit.Tick(t.Context(), now); err != nil {
						t.Fatalf("second %d tick: %v", second, err)
					}
				}
				q, e := queued.out, every.out
				// commands of one second go out in no set order (accounts and calls are maps)
				if len(q.entitled) != len(e.entitled) || !sameStates(q.entitled, e.entitled) ||
					!slices.Equal(sentSorted(q), sentSorted(e)) {
					t.Fatalf("second %d: on deadlines %v %v, every second %v %v", second, q.entitled,
						sentSorted(q), e.entitled, sentSorted(e))
				}
				q.commands, q.reasons, e.commands, e.reasons = nil, nil, nil, nil
				judged++
			}
			t.Logf("%d seconds compared", judged)
		})
	}
}

// sentSorted is the commands sent, each with its reason, sorted.
func sentSorted(p *fakePublisher) []string {
	out := make([]string, len(p.commands))
	for i, c := range p.commands {
		out[i] = c.callID + " " + c.cmd + " " + p.reasons[i]
	}
	slices.Sort(out)
	return out
}

func sameStates(a, b map[string]string) bool {
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

// TestAQuietCreditTicksOnNothing checks that a credit whose calls run on their grants has nothing due until the
// earliest of them runs out: no account is judged on the clock alone.
func TestAQuietCreditTicksOnNothing(t *testing.T) {
	f := newCreditFixture(t)
	f.account("platform", "a", 100, nil)
	req := grantRequest(0, 60)
	if _, err := f.credit.Grant(t.Context(), req, f.start); err != nil {
		t.Fatal(err)
	}
	f.answer("g1", "platform", "a", "0.01")
	next := f.credit.Next()
	if next.IsZero() || next.Before(f.start.Add(59*time.Second)) {
		t.Fatalf("next deadline %v after start, want once the 60 s grant runs out or later", next.Sub(f.start))
	}
	pushes := f.out.pushes
	for s := range 59 {
		f.at(float64(s))
	}
	if f.out.pushes != pushes {
		t.Fatalf("%d entitlements pushed while nothing was due", f.out.pushes-pushes)
	}
}
