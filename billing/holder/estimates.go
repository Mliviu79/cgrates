// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"math/big"
	"sync"
	"time"
)

// EstimateFresh is how long a per-second price kept for grants stands before it is asked again. A grant of a call
// not yet answered is held at an estimate that fixes nothing (stampGrant): the call's answer stamps its price, and
// its usage lines are priced at the sheets they pin. A price older than this is still used while it is asked again
// in the background, so no grant waits for the system of record but the first of a card and model.
const EstimateFresh = time.Minute

// maxRefused is how many prices are kept before stale refusals are forgotten.
const maxRefused = 10_000

// estimateAsk bounds a background ask for a price.
const estimateAsk = 10 * time.Second

// maxEstimateAsks bounds the background asks under way: past it a stale price is kept and asked again by a later
// grant, so a stalled system of record never piles up goroutines.
const maxEstimateAsks = 16

// rateCache keeps per-second prices by key (tenant, card, model, burst). The zero value is ready.
type rateCache struct {
	mu     sync.Mutex
	m      map[string]*keptRate
	asking int // background asks under way (maxEstimateAsks)
	// life ends the background asks: the holder's run (Holder.Run sets it before anything asks); nil leaves each ask
	// to its own timeout
	life context.Context
}

type keptRate struct {
	rate *big.Rat
	// refused is the system of record's refusal (errRefused) when it gives no price: kept as a price is, so the
	// grants of a card and model it no longer prices are refused without asking it on the request
	refused error
	at      time.Time
	asking  bool
}

// rate is the price kept under key, asked with price when none is kept; one older than EstimateFresh is asked again
// in the background (once at a time) while the kept one answers.
func (r *rateCache) rate(ctx context.Context, key string, now time.Time,
	price func(context.Context) (*big.Rat, error)) (*big.Rat, error) {
	r.mu.Lock()
	k, ok := r.m[key]
	if ok && k.refused != nil && !k.asking && now.Sub(k.at) >= EstimateFresh {
		ok = false // a refusal stands only while fresh: one older is asked again here, the price may be given now
	}
	var kept *big.Rat
	var refused error
	if ok {
		kept, refused = k.rate, k.refused // read under the lock: a background ask replaces them
		if !k.asking && now.Sub(k.at) >= EstimateFresh && r.asking < maxEstimateAsks {
			k.asking = true
			r.asking++
			life := r.life
			if life == nil {
				life = context.WithoutCancel(ctx)
			}
			go r.ask(life, key, price)
		}
	}
	r.mu.Unlock()
	if ok {
		return kept, refused
	}
	rate, err := price(ctx)
	if err != nil && !errors.Is(err, errRefused) {
		return nil, err
	}
	r.put(key, rate, err, now)
	return rate, err
}

// ask asks a kept price again. A price the system of record no longer gives (errRefused) is kept as that refusal,
// asked again after EstimateFresh as a price is; any other failure keeps what was kept, asked again by the next grant.
func (r *rateCache) ask(ctx context.Context, key string, price func(context.Context) (*big.Rat, error)) {
	ctx, cancel := context.WithTimeout(ctx, estimateAsk)
	defer cancel()
	rate, err := price(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.asking--
	k := r.m[key]
	k.asking = false
	switch {
	case err == nil, errors.Is(err, errRefused):
		k.rate, k.refused, k.at = rate, err, time.Now()
	}
}

// kept tells whether rate answers key without asking for its price on the request.
func (r *rateCache) kept(key string, now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	k, ok := r.m[key]
	return ok && (k.refused == nil || k.asking || now.Sub(k.at) < EstimateFresh)
}

func (r *rateCache) put(key string, rate *big.Rat, refused error, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]*keptRate{}
	}
	if k, ok := r.m[key]; ok && k.asking {
		return // a background ask brings a newer one
	}
	if refused != nil && len(r.m) >= maxRefused {
		for k, kept := range r.m { // refusals of cards and models no longer asked are not kept for good
			if kept.refused != nil && !kept.asking && at.Sub(kept.at) >= EstimateFresh {
				delete(r.m, k)
			}
		}
	}
	r.m[key] = &keptRate{rate: rate, refused: refused, at: at}
}
