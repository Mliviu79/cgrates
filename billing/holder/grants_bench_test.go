// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"strconv"
	"testing"
	"time"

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

// BenchmarkGrantAfterUsage is a renewal of one of 1000 running calls on one account after a usage line of another of
// its calls moved its money: the usage path (OnUsage, OnMoney) and the grant together.
func BenchmarkGrantAfterUsage(b *testing.B) {
	const n = 1000
	f := newCreditFixture(&testing.T{})
	f.eng.balances["platform/a"] = 1e9
	_ = f.credit.OnAccount(b.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive})
	ref := contract.AccountRef{Tenant: "platform", Account: "a"}
	for i := range n {
		r := &contract.GrantRequest{V: 1, CallID: callName(i, 0), Tenant: "platform", Account: "a", CardVersion: "c",
			Rate: "0.01", WantSeconds: 60}
		if _, err := f.credit.Grant(b.Context(), r, f.start); err != nil {
			b.Fatal(err)
		}
	}
	for i := 0; b.Loop(); i++ {
		round, k := i/n, i%n
		if round > 0 && round%60 == 0 {
			b.StopTimer()
			_ = f.credit.OnEnded(b.Context(), &contract.CallEnded{V: 1, CallID: callName(k, round/60-1),
				EndedAt: f.start, Tenant: "platform", Account: "a"})
			if k == n-1 {
				_ = f.credit.Tick(b.Context(), f.start)
			}
			b.StartTimer()
		}
		other := callName((k+n/2)%n, round/60)
		if err := f.credit.OnUsage(b.Context(), contract.Usage{V: 1, LineID: other + "/" + strconv.Itoa(i),
			CallID: other, Tenant: "platform", Account: "a", Dimension: "text_in", Count: "100"}); err != nil {
			b.Fatal(err)
		}
		if err := f.credit.OnMoney(b.Context(), ref, Debited{ref: Money{{Value: 1e9 - float64(i)}}}); err != nil {
			b.Fatal(err)
		}
		req := &contract.GrantRequest{V: 1, CallID: callName(k, round/60), Seq: round % 60, Tenant: "platform",
			Account: "a", CardVersion: "c", Rate: "0.01", WantSeconds: 60}
		if _, err := f.credit.Grant(b.Context(), req, time.Now()); err != nil { // the clock usage and money read
			b.Fatal(err)
		}
	}
}

// BenchmarkGrantOnACallTimeLimitedAccount asks next grants of answered calls on an account with a day call-time
// limit far from reached: the call time left comes from the kept evaluation, not from every call.
func BenchmarkGrantOnACallTimeLimitedAccount(b *testing.B) {
	const n = 1000
	f := newCreditFixture(&testing.T{})
	f.eng.balances["platform/a"] = 1e9
	_ = f.credit.OnAccount(b.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, TimeZone: "UTC", Limits: []contract.Limit{{
			Metric: contract.DimensionCallSeconds, Period: contract.PeriodDay, Max: "100000000"}}})
	start := func(round, k int) {
		id := callName(k, round)
		r := &contract.GrantRequest{V: 1, CallID: id, Tenant: "platform", Account: "a", CardVersion: "c",
			Rate: "0.01", WantSeconds: 60}
		if _, err := f.credit.Grant(b.Context(), r, f.start); err != nil {
			b.Fatal(err)
		}
		if err := f.credit.OnAnswered(b.Context(), &contract.CallAnswered{V: 1, CallID: id, AnsweredAt: f.start,
			Tenant: "platform", Account: "a", CardVersion: "c", Rate: "0.01"}); err != nil {
			b.Fatal(err)
		}
	}
	for i := range n {
		start(0, i)
	}
	for i := 0; b.Loop(); i++ {
		round, k := i/n, i%n
		if round > 0 && round%60 == 0 {
			b.StopTimer()
			_ = f.credit.OnEnded(b.Context(), &contract.CallEnded{V: 1, CallID: callName(k, round/60-1),
				EndedAt: f.start, Answered: true, Tenant: "platform", Account: "a"})
			start(round/60, k)
			if k == n-1 {
				_ = f.credit.Tick(b.Context(), f.start)
			}
			b.StartTimer()
		}
		req := &contract.GrantRequest{V: 1, CallID: callName(k, round/60), Seq: round%60 + 1, Tenant: "platform",
			Account: "a", CardVersion: "c", Rate: "0.01", WantSeconds: 60}
		if _, err := f.credit.Grant(b.Context(), req, f.start); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkTick runs the credit's tick over 1,000 accounts of 10 answered calls each, a tick a second as the holder
// does, with a renewal of one call of each account between ticks.
func BenchmarkTick(b *testing.B) {
	const accounts, calls = 1000, 10
	f := newCreditFixture(&testing.T{})
	acc := func(i int) string { return "a" + strconv.Itoa(i) }
	for i := range accounts {
		f.eng.balances["platform/"+acc(i)] = 1e9
		_ = f.credit.OnAccount(b.Context(), &contract.Account{V: 1, Tenant: "platform", Account: acc(i),
			Status: contract.AccountActive})
		for k := range calls {
			id := acc(i) + "/" + strconv.Itoa(k)
			r := &contract.GrantRequest{V: 1, CallID: id, Tenant: "platform", Account: acc(i), CardVersion: "c",
				Rate: "0.01", WantSeconds: 60}
			if _, err := f.credit.Grant(b.Context(), r, f.start); err != nil {
				b.Fatal(err)
			}
			if err := f.credit.OnAnswered(b.Context(), &contract.CallAnswered{V: 1, CallID: id, AnsweredAt: f.start,
				Tenant: "platform", Account: acc(i), CardVersion: "c", Rate: "0.01"}); err != nil {
				b.Fatal(err)
			}
		}
	}
	now := f.start
	seq := 0
	for b.Loop() {
		now = now.Add(time.Second)
		if err := f.credit.Tick(b.Context(), now); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		seq++
		if seq < 60 {
			for i := range accounts {
				req := &contract.GrantRequest{V: 1, CallID: acc(i) + "/" + strconv.Itoa(seq%calls), Seq: seq/calls + 1,
					Tenant: "platform", Account: acc(i), CardVersion: "c", Rate: "0.01", WantSeconds: 60}
				_, _ = f.credit.Grant(b.Context(), req, now)
			}
		}
		b.StartTimer()
	}
}
