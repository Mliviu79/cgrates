// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// A second grant of a model at the same card is held at the price kept from the first: the system of record is
// asked once.
func TestGrantsOfAModelAskItsPriceOnce(t *testing.T) {
	s, answered, _ := orderState(t)
	s.Estimates = &rateCache{}
	sheets := s.Sheets.(*fakeSheets)
	sheets.asked = nil
	for _, id := range []string{"x1", "x2", "x3"} {
		grant := &contract.GrantRequest{V: contract.Version, CallID: id, Tenant: "platform", Account: "acc-acme",
			Models: answered.Models, WantSeconds: 30}
		if _, err := stampGrant(t.Context(), &fakeEngine{}, s, grant); err != nil {
			t.Fatal(err)
		}
		if grant.Rate != "0.002166666667" {
			t.Fatalf("grant of %s at %s, want 0.13/60", id, grant.Rate)
		}
	}
	if len(sheets.asked) != len(answered.Models) {
		t.Fatalf("%d sheets asked for 3 grants, want one per model (%d)", len(sheets.asked), len(answered.Models))
	}
}

// A price older than EstimateFresh still answers while it is asked again in the background; a failed ask keeps it.
func TestAnOldEstimateAnswersWhileAskedAgain(t *testing.T) {
	var r rateCache
	var asked atomic.Int32
	next := make(chan *big.Rat, 1)
	price := func(context.Context) (*big.Rat, error) {
		asked.Add(1)
		rate, ok := <-next
		if !ok {
			return nil, errors.New("unreachable")
		}
		return rate, nil
	}
	now := time.Now()
	next <- big.NewRat(1, 100)
	if got, err := r.rate(t.Context(), "k", now, price); err != nil || got.Cmp(big.NewRat(1, 100)) != 0 {
		t.Fatalf("first: %v %v", got, err)
	}
	if got, _ := r.rate(t.Context(), "k", now.Add(time.Second), price); got.Cmp(big.NewRat(1, 100)) != 0 ||
		asked.Load() != 1 {
		t.Fatalf("fresh: %v after %d asks, want the kept one without asking", got, asked.Load())
	}
	later := now.Add(EstimateFresh)
	if got, _ := r.rate(t.Context(), "k", later, price); got.Cmp(big.NewRat(1, 100)) != 0 {
		t.Fatalf("old: %v, want the kept one while asked again", got)
	}
	if got, _ := r.rate(t.Context(), "k", later, price); got.Cmp(big.NewRat(1, 100)) != 0 {
		t.Fatalf("old, asked already: %v", got)
	}
	next <- big.NewRat(2, 100) // the background ask's answer
	deadline := time.Now().Add(5 * time.Second)
	for {
		r.mu.Lock()
		got, asking := r.m["k"].rate, r.m["k"].asking
		r.mu.Unlock()
		if !asking && got.Cmp(big.NewRat(2, 100)) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("kept %v, want the newer price", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if asked.Load() != 2 {
		t.Fatalf("%d asks, want 2 (one in the background)", asked.Load())
	}
	close(next) // the next background ask fails: the price kept stands
	if got, _ := r.rate(t.Context(), "k", time.Now().Add(2*EstimateFresh), price); got.Cmp(big.NewRat(2, 100)) != 0 {
		t.Fatalf("after a failed ask: %v", got)
	}
}
