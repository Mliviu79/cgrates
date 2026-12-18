//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"math/big"
	"reflect"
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

// conditionalPrefix is the holder prefix the conditional tests use: the engine at BILLING_CONDITION_ENGINE (GOB,
// default 127.0.0.1:2013) must allow it (data_db.opts.redisMoneyConditionPrefixes) and keep its DataDB in
// BILLING_CONDITION_DB (default 12) of the Redis at BILLING_REDIS, as testdata/condition-engine/cgrates.json does:
//
//	cgr-engine -config_path=billing/holder/testdata/condition-engine
//	BILLING_REDIS=127.0.0.1:6379 go test -tags integration -run Conditional ./billing/holder/
//
// The tests whose names start with TestFakeEngineConditional need only the Redis.
const conditionalPrefix = "cjoin:"

// moneyEngine sends the money requests (and account reads) to the real engine and the rest to a fake one: the
// prices come from the test's sheets, the money and the condition from the engine.
type moneyEngine struct {
	real Engine
	fake *fakeEngine
	// log is each money request: its method, then "+cond" when it carried a condition, "written" when the engine
	// wrote it, or the error
	log []string
}

func (e *moneyEngine) Call(ctx context.Context, method string, args, reply any) error {
	switch method {
	case utils.APIerSv1DebitAmount, utils.APIerSv1DebitAmountIf:
		entry := method
		if args.(*v1.AttrDebitAmount).Condition != nil {
			entry += "+cond"
		}
		err := e.real.Call(ctx, method, args, reply)
		switch {
		case err != nil:
			entry += " " + err.Error()
		case reply.(*engine.AmountDebited).ConditionWritten:
			entry += " written"
		}
		e.log = append(e.log, entry)
		return err
	case utils.APIerSv2GetAccount:
		return e.real.Call(ctx, method, args, reply)
	}
	return e.fake.Call(ctx, method, args, reply)
}

// since is the money requests logged from i on.
func (e *moneyEngine) since(i int) string { return strings.Join(e.log[i:], "; ") }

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
		acc: acc, eng: &moneyEngine{real: rpc, fake: &fakeEngine{}}}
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

// accrued is every accumulation the rig's prefix keeps, apart from the provider costs, by its key without the prefix:
// "count amount".
func (g *conditionalRig) accrued(t *testing.T) map[string]string {
	t.Helper()
	return accruedUnder(t, g.rc, g.r.Prefix)
}

func accruedUnder(t *testing.T, rc rueidis.Client, prefix string) map[string]string {
	t.Helper()
	keys, err := rc.Do(t.Context(), rc.B().Keys().Pattern(prefix+"accrued:*").Build()).AsStrSlice()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]string{}
	for _, k := range keys {
		m, err := rc.Do(t.Context(), rc.B().Hgetall().Key(k).Build()).AsStrMap()
		if err != nil {
			t.Fatal(err)
		}
		if k = strings.TrimPrefix(k, prefix+"accrued:"); !strings.Contains(k, "/cost/") {
			out[k] = m["count"] + " " + m["amount"]
		}
	}
	return out
}

// refAccrued is the reference state's accumulations as accrued tells them, for the account acc.
func refAccrued(ref state, acc string) map[string]string {
	out := map[string]string{}
	for k, a := range ref.Cards.(*fakeCards).accrued {
		if !strings.Contains(k, "/cost/") {
			h := hintOf(a)
			out[strings.Replace(k, "/acc-1/", "/"+acc+"/", 1)] = h.count + " " + h.amount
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
	// how each line is debited: the first on the normal path with its condition written, the next on the direct path,
	// the stale one on the direct path, failing its check, then on the normal path
	normal := utils.APIerSv1DebitAmount + "+cond written"
	direct := utils.APIerSv1DebitAmountIf + "+cond written"
	paths := []string{normal, direct, direct,
		utils.APIerSv1DebitAmountIf + "+cond SERVER_ERROR: " + utils.ErrMoneyCondition.Error() + "; " + normal, direct}
	for i, q := range []string{"1500", "1000", "99", "400", "16"} {
		id := "c/llm/text_in/" + strconv.Itoa(i+1)
		if i == 3 { // a stale hint: the engine's check fails, the normal path charges the line
			for k := range g.r.hints.values {
				g.r.hints.put(k, hintOf(Accrued{Count: rat(t, "1"), Amount: rat(t, "1")}))
			}
		}
		logged := len(g.eng.log)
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
		if path := g.eng.since(logged); path != paths[i] {
			t.Fatalf("line %d debited as %q, want %q", i, path, paths[i])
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
	if !g.r.conditional() {
		t.Fatal("conditions turned off by a check that only failed")
	}
	if left := new(big.Rat).Sub(start, cost(t, taken)); g.balance(t).Cmp(left) != 0 {
		t.Fatalf("balance %s, want %s (each charge taken once)", g.balance(t).FloatString(6), left.FloatString(6))
	}
	// the accumulations hold what the reference holds: every line counted once
	if got, want := g.accrued(t), refAccrued(g.ref, g.acc); !reflect.DeepEqual(got, want) || len(got) == 0 {
		t.Fatalf("accumulations %v, want %v", got, want)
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
	fenced := "SERVER_ERROR: " + utils.ErrMoneyFenced.Error()
	for i, want := range []string{utils.APIerSv1DebitAmountIf + "+cond " + fenced,
		utils.APIerSv1DebitAmount + "+cond " + fenced} {
		if i == 1 {
			g.r.Forget() // no sheet kept for the call: the normal path
		}
		logged := len(g.eng.log)
		_, err := g.apply(t, g.line(t, "c/llm/text_in/"+strconv.Itoa(i+2), "1000"))
		if err == nil || !strings.Contains(err.Error(), utils.ErrMoneyFenced.Error()) {
			t.Fatalf("stale holder: %v, want %v", err, utils.ErrMoneyFenced)
		}
		if got := g.eng.since(logged); got != want {
			t.Fatalf("debited as %q, want %q", got, want)
		}
		if g.balance(t).Cmp(start) != 0 {
			t.Fatalf("balance %s after a fenced debit, want %s", g.balance(t).FloatString(6), start.FloatString(6))
		}
		if after := g.accrued(t); !reflect.DeepEqual(after, before) {
			t.Fatalf("accumulations %v after a fenced debit, want %v", after, before)
		}
	}
}

// condEngine is a fake engine that answers DebitAmountIf with ifErr and a DebitAmount carrying a condition with
// condErr, if set; otherwise as fakeEngine, which writes no condition (an engine that predates them).
type condEngine struct {
	fakeEngine
	ifErr, condErr error
	log            []string
}

func (e *condEngine) Call(ctx context.Context, method string, args, reply any) error {
	if d, ok := args.(*v1.AttrDebitAmount); ok {
		entry := method
		if d.Condition != nil {
			entry += "+cond"
		}
		e.log = append(e.log, entry)
		if method == utils.APIerSv1DebitAmountIf && e.ifErr != nil {
			return e.ifErr
		}
		if d.Condition != nil && e.condErr != nil {
			return e.condErr
		}
	}
	return e.fakeEngine.Call(ctx, method, args, reply)
}

// fakeConditionalState is the tiered state of the call accumulation on Redis, with conditions on.
func fakeConditionalState(t *testing.T) (state, *RedisCards, rueidis.Client) {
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
	s := tieredState(t, contract.AccumulateCall)
	r := &RedisCards{Client: rc, Prefix: conditionalPrefix + "fake" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":",
		MoneyConditions: true}
	for id, stamp := range s.Cards.(*fakeCards).stamps {
		if _, err := r.Stamp(t.Context(), id, stamp); err != nil {
			t.Fatal(err)
		}
	}
	s.Cards = r
	s.Accumulations = &keyLocks{}
	return s, r, rc
}

// fakeCalls applies a call's lines through eng and checks each charge and the accumulation against the holder alone.
func fakeCalls(t *testing.T, eng Engine, s state, rc rueidis.Client, r *RedisCards) {
	t.Helper()
	ref := tieredState(t, contract.AccumulateCall)
	for i, q := range []string{"1500", "1000", "99", "400"} {
		id := "c/llm/text_in/" + strconv.Itoa(i+1)
		want, err := apply(t.Context(), &fakeEngine{}, ref, usageLine(t, id, q))
		if err != nil {
			t.Fatal(err)
		}
		got, err := apply(t.Context(), eng, s, usageLine(t, id, q))
		if err != nil {
			t.Fatalf("line %d: %v", i, err)
		}
		for j := range got {
			samePublished(t, i, got[j], want[j])
		}
	}
	if got, want := accruedUnder(t, rc, r.Prefix), refAccrued(ref, "acc-1"); !reflect.DeepEqual(got, want) {
		t.Fatalf("accumulations %v, want %v", got, want)
	}
}

// An engine that predates conditions writes none, and has no DebitAmountIf: the holder counts each charge itself,
// turns conditions off at the first refusal and sends no more.
func TestFakeEngineConditionalOlderEngineTurnsConditionsOff(t *testing.T) {
	s, r, rc := fakeConditionalState(t)
	eng := &condEngine{ifErr: errors.New("rpc: can't find method " + utils.APIerSv1DebitAmountIf),
		fakeEngine: fakeEngine{fresh: map[string]bool{"r-acme/acc-1": true}}}
	fakeCalls(t, eng, s, rc, r)
	want := []string{utils.APIerSv1DebitAmount + "+cond", utils.APIerSv1DebitAmountIf + "+cond",
		utils.APIerSv1DebitAmount, utils.APIerSv1DebitAmount, utils.APIerSv1DebitAmount}
	if !reflect.DeepEqual(eng.log, want) {
		t.Fatalf("debits %v, want %v", eng.log, want)
	}
	if r.conditional() {
		t.Fatal("conditions still on after the engine refused one")
	}
}

// A condition that fails on the normal path is dropped and the debit asked again without it, the holder counting the
// charge itself; conditions stay on.
func TestFakeEngineConditionalFailedCheckIsAskedAgainWithout(t *testing.T) {
	s, r, rc := fakeConditionalState(t)
	eng := &condEngine{condErr: errors.New("SERVER_ERROR: " + utils.ErrMoneyCondition.Error()),
		fakeEngine: fakeEngine{fresh: map[string]bool{"r-acme/acc-1": true}}}
	fakeCalls(t, eng, s, rc, r)
	normal := []string{utils.APIerSv1DebitAmount + "+cond", utils.APIerSv1DebitAmount}
	want := normal
	for range 3 { // the next lines try the direct path first
		want = append(append(want, utils.APIerSv1DebitAmountIf+"+cond"), normal...)
	}
	if !reflect.DeepEqual(eng.log, want) {
		t.Fatalf("debits %v, want %v", eng.log, want)
	}
	if !r.conditional() {
		t.Fatal("conditions turned off by a check that only failed")
	}
}
