// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"testing"

	"github.com/cgrates/cgrates/billing/contract"
)

type fakeCards struct {
	stamps map[string]Stamp
	rates  map[string]map[string]float64
}

func newFakeCards() *fakeCards {
	return &fakeCards{stamps: map[string]Stamp{}, rates: map[string]map[string]float64{}}
}

func (f *fakeCards) Stamp(_ context.Context, callID string, s Stamp) (Stamp, error) {
	if old, ok := f.stamps[callID]; ok {
		return old, nil
	}
	f.stamps[callID] = s
	return s, nil
}

func (f *fakeCards) Stamped(_ context.Context, callID string) (*Stamp, error) {
	if s, ok := f.stamps[callID]; ok {
		return &s, nil
	}
	return nil, nil
}

func (f *fakeCards) PutRates(_ context.Context, tenant, card string, rates map[string]float64) error {
	f.rates[tenant+":"+card] = rates
	return nil
}

func (f *fakeCards) Rates(_ context.Context, tenant, card string) (map[string]float64, error) {
	return f.rates[tenant+":"+card], nil
}

// A sender that names no card or rate gets the card the account is on and a rate estimated from that card's
// per-minute rows: the platform's and each model the call uses. The stamp holds for the call's later lines even after
// the account moves to another card.
func TestAnUnstampedCallTakesTheAccountsCardAndEstimatedRate(t *testing.T) {
	s := st(newFakeParents())
	eng := &fakeEngine{}
	prices := decodeFixture(t, contract.SubjectPrices, "prices.json").(*contract.Prices)
	prices.Tenant, prices.CardVersion = "platform", "card-9"
	if _, err := apply(t.Context(), eng, s, prices); err != nil {
		t.Fatal(err)
	}
	store := s.Settings.(*fakeCreditStore)
	acme := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-9"}

	answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json").(*contract.CallAnswered)
	answered.Models = []string{"gpt-4o-mini", "gpt-4o-mini", "unpriced-model"}
	if _, err := apply(t.Context(), eng, s, answered); err != nil {
		t.Fatal(err)
	}
	// 0.05/60 for the platform + 0.08/60 for the model, counted once; a model without a per-minute row adds nothing
	if answered.CardVersion != "card-9" || answered.Rate != "0.0021666666666666666" {
		t.Fatalf("answer stamped %q at %q, want card-9 at 0.13/60", answered.CardVersion, answered.Rate)
	}

	store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-10"}
	line := decodeFixture(t, contract.SubjectUsage, "usage_unstamped.json").(*contract.Usage)
	if err := stampUsage(t.Context(), s, line); err != nil {
		t.Fatal(err)
	}
	if line.CardVersion != "card-9" {
		t.Fatalf("line priced at %q, want the call's card-9", line.CardVersion)
	}
}

// A call of an account on no card cannot be priced: its messages are refused, not guessed at.
func TestACallOfAnAccountOnNoCardIsRefused(t *testing.T) {
	s := st(newFakeParents())
	_, err := apply(t.Context(), &fakeEngine{}, s, decodeFixture(t, contract.SubjectUsage, "usage_unstamped.json"))
	if !errors.Is(err, errRefused) {
		t.Fatalf("apply error = %v, want refused", err)
	}
}

// A reseller's customer's call is stamped with the reseller's card too, and its wholesale rate estimated from it.
func TestAResellersCustomersCallIsStampedWithBothCards(t *testing.T) {
	parents := newFakeParents()
	customer := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	reseller := contract.AccountRef{Tenant: "platform", Account: "acc-reseller"}
	parents[customer] = reseller
	s := st(parents)
	store := s.Settings.(*fakeCreditStore)
	store.settings[customer] = Settings{Status: contract.AccountActive, CardVersion: "retail"}
	store.settings[reseller] = Settings{Status: contract.AccountActive, CardVersion: "wholesale"}
	cards := s.Cards.(*fakeCards)
	cards.rates["platform:retail"] = map[string]float64{platformModel: 0.002}
	cards.rates["platform:wholesale"] = map[string]float64{platformModel: 0.001}

	answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json").(*contract.CallAnswered)
	if _, err := apply(t.Context(), &fakeEngine{}, s, answered); err != nil {
		t.Fatal(err)
	}
	if answered.WholesaleCardVersion != "wholesale" || answered.Rate != "0.002" || answered.WholesaleRate != "0.001" {
		t.Fatalf("answer %+v, want both cards and rates", answered)
	}
}
