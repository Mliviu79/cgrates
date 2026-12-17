// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"math/big"
	"sync"
	"time"
)

// EstimateFresh is how long a per-second price kept for grants stands before it is asked again. A grant of a call
// not yet answered is held at an estimate that fixes nothing (stampGrant): the call's answer stamps its price, and
// its usage lines are priced at the sheets they pin. A price older than this is still used while it is asked again
// in the background, so no grant waits for the system of record but the first of a card and model.
const EstimateFresh = time.Minute

// estimateAsk bounds a background ask for a price.
const estimateAsk = 10 * time.Second

// rateCache keeps per-second prices by key (tenant, card, model, burst). The zero value is ready.
type rateCache struct {
	mu sync.Mutex
	m  map[string]*keptRate
}

type keptRate struct {
	rate   *big.Rat
	at     time.Time
	asking bool
}

// rate is the price kept under key, asked with price when none is kept; one older than EstimateFresh is asked again
// in the background (once at a time) while the kept one answers.
func (r *rateCache) rate(ctx context.Context, key string, now time.Time,
	price func(context.Context) (*big.Rat, error)) (*big.Rat, error) {
	r.mu.Lock()
	k, ok := r.m[key]
	if ok && !k.asking && now.Sub(k.at) >= EstimateFresh {
		k.asking = true
		go r.ask(context.WithoutCancel(ctx), key, price)
	}
	r.mu.Unlock()
	if ok {
		return k.rate, nil
	}
	rate, err := price(ctx)
	if err != nil {
		return nil, err
	}
	r.put(key, rate, now)
	return rate, nil
}

// ask asks a kept price again; a failed ask keeps the old one, asked again by the next grant.
func (r *rateCache) ask(ctx context.Context, key string, price func(context.Context) (*big.Rat, error)) {
	ctx, cancel := context.WithTimeout(ctx, estimateAsk)
	defer cancel()
	rate, err := price(ctx)
	r.mu.Lock()
	defer r.mu.Unlock()
	k := r.m[key]
	k.asking = false
	if err == nil {
		k.rate, k.at = rate, time.Now()
	}
}

func (r *rateCache) put(key string, rate *big.Rat, at time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.m == nil {
		r.m = map[string]*keptRate{}
	}
	if k, ok := r.m[key]; ok && k.asking {
		return // a background ask brings a newer one
	}
	r.m[key] = &keptRate{rate: rate, at: at}
}
