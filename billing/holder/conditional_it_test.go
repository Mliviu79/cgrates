//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"math/big"
	"strconv"
	"strings"
	"testing"
	"time"

	v1 "github.com/cgrates/cgrates/apier/v1"
	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// conditionalPrefix is the holder prefix the conditional tests use: the engine at BILLING_CONDITION_ENGINE must allow
// it (data_db.opts.redisMoneyConditionPrefixes) and keep its DataDB in BILLING_CONDITION_DB of the Redis at
// BILLING_REDIS.
const conditionalPrefix = "cjoin:"

// moneyEngine sends the money requests (and account reads) to the real engine and the rest to a fake one: the
// prices come from the test's sheets, the money and the condition from the engine.
type moneyEngine struct {
	real  Engine
	fake  *fakeEngine
	calls map[string]int
}

func (e *moneyEngine) Call(ctx context.Context, method string, args, reply any) error {
	switch method {
	case utils.APIerSv1DebitAmount, utils.APIerSv1DebitAmountIf, utils.APIerSv2GetAccount:
		e.calls[method]++
		err := e.real.Call(ctx, method, args, reply)
		if err != nil {
			e.calls[method+" "+err.Error()]++
		}
		return err
	}
	return e.fake.Call(ctx, method, args, reply)
}

type conditionalRig struct {
	s     state
	ref   state
	r     *RedisCards
	rc    rueidis.Client
	eng   *moneyEngine
	fence *Fence
	rpc   *RPCEngine
	acc   string
}

// conditionalSetup is the tiered state of the call accumulation on the real engine's Redis, with the fence raised to
// generation 7 and conditions on as CheckMoneyConditions says. The account is not made yet.
func conditionalSetup(t *testing.T) *conditionalRig {
	t.Helper()
	db, err := strconv.Atoi(envOr("BILLING_CONDITION_DB", "12"))
	if err != nil {
		t.Fatal(err)
	}
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: db, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rc.Close)
	rpc, err := NewRPCEngine(envOr("BILLING_CONDITION_ENGINE", "127.0.0.1:2013"), CodecGOB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rpc.Close() })
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	r := &RedisCards{Client: rc, Prefix: conditionalPrefix + run + ":"}
	if r.MoneyConditions, err = CheckMoneyConditions(t.Context(), rpc, r.Prefix, db); err != nil {
		t.Fatal(err)
	}
	if !r.MoneyConditions {
		t.Fatalf("the engine takes no money condition on %s in database %d", r.Prefix, db)
	}
	s := tieredState(t, contract.AccumulateCall)
	for id, stamp := range s.Cards.(*fakeCards).stamps {
		if _, err := r.Stamp(t.Context(), id, stamp); err != nil {
			t.Fatal(err)
		}
	}
	s.Cards = r
	s.Accumulations = &keyLocks{}
	fence := &Fence{Client: rc, Key: r.Prefix + "fence"}
	if err := fence.Raise(t.Context(), 7); err != nil {
		t.Fatal(err)
	}
	acc := "acc-" + run
	// the account's settings, as the account message made them in the reference state; the engine's account is
	// made by makeAccount
	cs := s.Settings.(*fakeCreditStore)
	cs.settings[contract.AccountRef{Tenant: "r-acme", Account: acc}] =
		cs.settings[contract.AccountRef{Tenant: "r-acme", Account: "acc-1"}]
	return &conditionalRig{s: s, ref: tieredState(t, contract.AccumulateCall), r: r, rc: rc, fence: fence, rpc: rpc,
		acc: acc, eng: &moneyEngine{real: rpc, fake: &fakeEngine{}, calls: map[string]int{}}}
}

func (g *conditionalRig) line(t *testing.T, id, count string) *contract.Usage {
	m := usageLine(t, id, count)
	m.Account = g.acc
	return m
}

func (g *conditionalRig) refLine(t *testing.T, id, count string) *contract.Usage {
	return usageLine(t, id, count) // the reference state's own account
}

func (g *conditionalRig) apply(t *testing.T, m *contract.Usage) ([]contract.Charge, error) {
	return apply(t.Context(), fencedEngine{Engine: g.eng, fence: g.fence}, g.s, m)
}

func (g *conditionalRig) makeAccount(t *testing.T, value float64) {
	t.Helper()
	var reply string
	if err := g.rpc.Call(t.Context(), utils.APIerSv1SetAccount,
		&utils.AttrSetAccount{Tenant: "r-acme", Account: g.acc}, &reply); err != nil {
		t.Fatal(err)
	}
	if err := g.rpc.Call(t.Context(), utils.APIerSv1AddBalance, &v1.AttrAddBalance{Tenant: "r-acme",
		Account: g.acc, BalanceType: utils.MetaMonetary, Value: value,
		Balance: map[string]any{utils.ID: "main"}}, &reply); err != nil {
		t.Fatal(err)
	}
}

func (g *conditionalRig) balance(t *testing.T) *big.Rat {
	t.Helper()
	var acc engine.Account
	if err := g.rpc.Call(t.Context(), utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: "r-acme", Account: g.acc}, &acc); err != nil {
		t.Fatal(err)
	}
	v, _ := new(big.Rat).SetString(strconv.FormatFloat(acc.BalanceMap[utils.MetaMonetary].GetTotalValue(), 'f', 6, 64))
	return v
}

func (g *conditionalRig) accrued(t *testing.T) map[string]string {
	t.Helper()
	keys, err := g.rc.Do(t.Context(), g.rc.B().Keys().Pattern(g.r.Prefix+"accrued:*").Build()).AsStrSlice()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, k := range keys {
		m, err := g.rc.Do(t.Context(), g.rc.B().Hgetall().Key(k).Build()).AsStrMap()
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(k, "/cost/") {
			out["count"], out["amount"] = m["count"], m["amount"]
		}
	}
	return out
}

// samePublished compares what two charges publish, apart from the evidence of the balances each engine kept.
func samePublished(t *testing.T, i int, got, want contract.Charge) {
	t.Helper()
	if got.Key != want.Key || got.Cost != want.Cost || got.Adjustment != want.Adjustment || got.Count != want.Count ||
		got.Layer != want.Layer || got.CardVersion != want.CardVersion || got.Billed != want.Billed {
		t.Fatalf("line %d: charge %+v, want %+v", i, got, want)
	}
}

func cost(t *testing.T, cs []contract.Charge) *big.Rat {
	sum := new(big.Rat)
	for _, c := range cs {
		v, ok := new(big.Rat).SetString(string(c.Cost))
		if !ok {
			t.Fatal(c.Cost)
		}
		if c.Billed {
			sum.Add(sum, v)
		}
	}
	return sum
}

// A billed call's lines are charged with their count in the accumulation in one engine write: the first on the
// normal path (DebitAmount with the condition), the next on the direct one (DebitAmountIf), each charge as the
// holder alone would publish it, a repeat answered without a second debit, a stale hint falling back to the normal
// path, and the same line with another count refused.
func TestConditionalDebitsAgainstTheEngine(t *testing.T) {
	g := conditionalSetup(t)
	// no account yet: refused, nothing counted
	if _, err := g.apply(t, g.line(t, "c/llm/text_in/0", "1500")); !errors.Is(err, errRefused) {
		t.Fatalf("missing account: %v, want refused", err)
	}
	if a := g.accrued(t); a["count"] != "" {
		t.Fatalf("a refused line counted: %v", a)
	}
	g.makeAccount(t, 100)
	start := g.balance(t)
	var taken []contract.Charge
	for i, q := range []string{"1500", "1000", "99", "400", "16"} {
		id := "c/llm/text_in/" + strconv.Itoa(i+1)
		if i == 3 { // a stale hint: the engine's check fails, the normal path charges the line
			for k := range g.r.hints.values {
				g.r.hints.put(k, hintOf(Accrued{Count: rat(t, "1"), Amount: rat(t, "1")}))
			}
		}
		want, err := apply(t.Context(), &fakeEngine{}, g.ref, g.refLine(t, id, q))
		if err != nil {
			t.Fatal(err)
		}
		got, err := g.apply(t, g.line(t, id, q))
		if err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
		if len(got) != len(want) {
			t.Fatalf("line %d: %d charges, want %d", i, len(got), len(want))
		}
		for j := range got {
			want[j].Account = g.acc
			samePublished(t, i, got[j], want[j])
		}
		taken = append(taken, got...)
		if i == 1 { // asked again: the same charge, no second debit
			again, err := g.apply(t, g.line(t, id, q))
			if err != nil || len(again) != len(got) {
				t.Fatalf("repeat: %v, %v", again, err)
			}
			for j := range again {
				samePublished(t, i, again[j], got[j])
			}
			changed := g.line(t, id, "7")
			if _, err := g.apply(t, changed); !errors.Is(err, errRefused) {
				t.Fatalf("the line with another count: %v, want refused", err)
			}
		}
	}
	if g.eng.calls[utils.APIerSv1DebitAmountIf] == 0 {
		t.Fatalf("no line took the direct path: calls %v", g.eng.calls)
	}
	failed := 0
	for k, n := range g.eng.calls {
		if strings.HasPrefix(k, utils.APIerSv1DebitAmountIf+" ") && strings.Contains(k, utils.ErrMoneyCondition.Error()) {
			failed += n
		}
	}
	if failed == 0 {
		t.Fatalf("the stale hint failed no condition: calls %v", g.eng.calls)
	}
	if left := new(big.Rat).Sub(start, cost(t, taken)); g.balance(t).Cmp(left) != 0 {
		t.Fatalf("balance %s, want %s (each charge taken once)", g.balance(t).FloatString(6), left.FloatString(6))
	}
	// the accumulation holds what the reference holds: every line counted once
	refCards := g.ref.Cards.(*fakeCards)
	for k, a := range refCards.accrued {
		if strings.Contains(k, "/cost/") {
			continue
		}
		h := hintOf(a)
		if got := g.accrued(t); got["count"] != h.count || got["amount"] != h.amount {
			t.Fatalf("accumulation %v, want count %s amount %s", got, h.count, h.amount)
		}
	}
}

// A holder whose fence was raised by another takes no money and counts nothing, on either path.
func TestConditionalDebitsAreFenced(t *testing.T) {
	g := conditionalSetup(t)
	g.makeAccount(t, 100)
	if _, err := g.apply(t, g.line(t, "c/llm/text_in/1", "1500")); err != nil {
		t.Fatal(err)
	}
	start, before := g.balance(t), g.accrued(t)
	other := &Fence{Client: g.rc, Key: g.fence.Key}
	if err := other.Raise(t.Context(), 8); err != nil {
		t.Fatal(err)
	}
	_, err := g.apply(t, g.line(t, "c/llm/text_in/2", "1000"))
	if err == nil || !strings.Contains(err.Error(), utils.ErrMoneyFenced.Error()) {
		t.Fatalf("stale holder: %v, want %v", err, utils.ErrMoneyFenced)
	}
	if g.balance(t).Cmp(start) != 0 {
		t.Fatalf("balance %s after a fenced debit, want %s", g.balance(t).FloatString(6), start.FloatString(6))
	}
	if after := g.accrued(t); after["count"] != before["count"] || after["amount"] != before["amount"] {
		t.Fatalf("accumulation %v after a fenced debit, want %v", after, before)
	}
}
