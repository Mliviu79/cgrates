//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

func joinedState(t *testing.T, scope string) (state, *RedisCards) {
	t.Helper()
	rc, e := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")}, SelectDB: 11, DisableCache: true})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(rc.Close)
	s := tieredState(t, scope)
	r := &RedisCards{Client: rc, Prefix: "join_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	for id, stamp := range s.Cards.(*fakeCards).stamps {
		if _, e := r.Stamp(t.Context(), id, stamp); e != nil {
			t.Fatal(e)
		}
	}
	s.Cards = r
	s.Accumulations = &keyLocks{}
	return s, r
}

func TestRedisJoinDifferential(t *testing.T) {
	for _, scope := range []string{contract.AccumulateCall, contract.AccumulateAccount, contract.AccumulateCycle} {
		t.Run(scope, func(t *testing.T) {
			ctx := t.Context()
			s, r := joinedState(t, scope)
			ref := tieredState(t, scope)
			eng := &fakeEngine{}
			for i, q := range []string{"1500", "1000", "0.125", "99", "400", "16", "700", "1025", "6", "1"} {
				m := usageLine(t, "c/llm/text_in/"+strconv.Itoa(i), q)
				m.KeyOwner = contract.KeyOwnerCustomer
				if i == 3 {
					// Force a stale nonzero prediction without modifying authoritative totals.
					for k := range r.hints.values {
						r.hints.put(k, hintOf(Accrued{Count: rat(t, "1"), Amount: rat(t, "1")}))
					}
				}
				if i == 6 {
					r.Forget()
				}
				want, e := apply(ctx, &fakeEngine{}, ref, m)
				if e != nil {
					t.Fatal(e)
				}
				got, e := apply(ctx, eng, s, m)
				if e != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("%d got %+v err %v want %+v", i, got, e, want)
				}
				if i == 1 || i == 7 {
					replay, err := apply(ctx, eng, s, m)
					if err != nil || !reflect.DeepEqual(got, replay) {
						t.Fatal("retry", err, replay)
					}
					changed := *m
					changed.Count = "7"
					if _, e = apply(ctx, eng, s, &changed); !errors.Is(e, errRefused) {
						t.Fatal("changed replay accepted", e)
					}
				}
			}
			if len(eng.debits()) != 0 {
				t.Fatal("unexpected debit")
			}
		})
	}
}

func TestRedisJoinRefusedDebitDoesNotMoveTier(t *testing.T) {
	ctx := t.Context()
	s, _ := joinedState(t, contract.AccumulateCall)
	run := func(id string, eng Engine) ([]contract.Charge, error) {
		return apply(ctx, eng, s, usageLine(t, id, "1500"))
	}
	if _, err := run("bad", &noAccountEngine{}); !errors.Is(err, errRefused) {
		t.Fatal(err)
	}
	eng := &fakeEngine{}
	first, e := run("first", eng)
	if e != nil || len(first) != 1 || first[0].Cost != "4.500000" {
		t.Fatal(first, e)
	}
	if _, err := run("bad-again", &noAccountEngine{}); !errors.Is(err, errRefused) {
		t.Fatal(err)
	}
	second, e := run("second", eng)
	if e != nil || len(second) != 1 || second[0].Cost != "1.500000" || second[0].Adjustment != "3.000000" {
		t.Fatal(second, e)
	}
}
