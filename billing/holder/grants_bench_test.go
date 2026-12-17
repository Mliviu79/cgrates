// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"strconv"
	"testing"

	"github.com/cgrates/cgrates/billing/contract"
)

// BenchmarkGrantDecision is a running call's next grant decided in memory (no I/O but the fake store), for an
// account with N running calls, or a parent paying for N children's calls.
func BenchmarkGrantDecision(b *testing.B) {
	for _, n := range []int{10, 1000} {
		for _, shared := range []bool{false, true} {
			b.Run("calls="+strconv.Itoa(n)+",parent="+strconv.FormatBool(shared), func(b *testing.B) {
				f := newCreditFixture(&testing.T{})
				parent := contract.AccountRef{Tenant: "platform", Account: "p"}
				f.eng.balances["platform/p"] = 1e9
				_ = f.credit.OnAccount(b.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "p",
					Status: contract.AccountActive})
				acc := func(i int) string {
					if shared {
						return "c" + strconv.Itoa(i)
					}
					return "a"
				}
				for i := range n {
					name := acc(i)
					if _, ok := f.eng.balances["platform/"+name]; !ok {
						f.eng.balances["platform/"+name] = 1e9
						var p *contract.AccountRef
						if shared {
							p = &parent
							f.parents[contract.AccountRef{Tenant: "platform", Account: name}] = parent
						}
						_ = f.credit.OnAccount(b.Context(), &contract.Account{V: 1, Tenant: "platform",
							Account: name, Status: contract.AccountActive, Parent: p})
					}
					r := &contract.GrantRequest{V: 1, CallID: callName(i, 0), Tenant: "platform",
						Account: name, CardVersion: "c", Rate: "0.01", WholesaleRate: "0.005", WantSeconds: 60}
					if _, err := f.credit.Grant(b.Context(), r, f.start); err != nil {
						b.Fatal(err)
					}
				}
				// each call asks its next grant in turn; after 60 grants (an hour of 60 s grants) it ends and another
				// takes its place, outside the time measured
				for i := 0; b.Loop(); i++ {
					round, k := i/n, i%n
					if round > 0 && round%60 == 0 {
						b.StopTimer()
						_ = f.credit.OnEnded(b.Context(), &contract.CallEnded{V: 1, CallID: callName(k, round/60-1),
							EndedAt: f.start, Tenant: "platform", Account: acc(k)})
						if k == n-1 {
							_ = f.credit.Tick(b.Context(), f.start)
						}
						b.StartTimer()
					}
					req := &contract.GrantRequest{V: 1, CallID: callName(k, round/60), Seq: round % 60,
						Tenant: "platform", Account: acc(k), CardVersion: "c", Rate: "0.01",
						WholesaleRate: "0.005", WantSeconds: 60}
					if _, err := f.credit.Grant(b.Context(), req, f.start); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func callName(k, generation int) string {
	return "k" + strconv.Itoa(k) + "g" + strconv.Itoa(generation)
}
