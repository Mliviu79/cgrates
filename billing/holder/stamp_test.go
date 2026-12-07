// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

type fakeCards struct {
	stamps     map[string]Stamp
	callSheets map[string]string
	sheets     map[string]*contract.Sheet
}

func newFakeCards() *fakeCards {
	return &fakeCards{stamps: map[string]Stamp{}, callSheets: map[string]string{}, sheets: map[string]*contract.Sheet{}}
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

func (f *fakeCards) CallSheet(_ context.Context, callID, key string) (string, error) {
	return f.callSheets[callID+"|"+key], nil
}

func (f *fakeCards) SetCallSheet(_ context.Context, callID, key, id string) (string, error) {
	if old, ok := f.callSheets[callID+"|"+key]; ok {
		return old, nil
	}
	f.callSheets[callID+"|"+key] = id
	return id, nil
}

func (f *fakeCards) PutSheet(_ context.Context, id string, s *contract.Sheet) error {
	f.sheets[id] = s
	return nil
}

func (f *fakeCards) Sheet(_ context.Context, id string) (*contract.Sheet, error) {
	return f.sheets[id], nil
}

// fakeSheets answers sheet requests from prices by card and model (card "*" for any card) and costs by provider and
// model, leaving out unpriced "card/model|dimension" prices.
type fakeSheets struct {
	prices   map[string][]contract.SheetRow
	costs    map[string][]contract.SheetRow
	unpriced map[string]bool
	asked    []contract.SheetRequest
}

func row(dimension, unit, price string) contract.SheetRow {
	return contract.SheetRow{Dimension: dimension, Unit: contract.Decimal(unit), UnitPrice: contract.Decimal(price)}
}

func newFakeSheets() *fakeSheets {
	from := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	cost := func(dimension, unit, price string) contract.SheetRow {
		r := row(dimension, unit, price)
		r.From = &from
		return r
	}
	return &fakeSheets{
		prices: map[string][]contract.SheetRow{
			"*/gpt-4o-mini": {row("text_in", "1000000", "0.30"), row("text_out", "1000000", "1.20"),
				row(contract.DimensionCallSeconds, "60", "0.08")},
			"*/gpt-4.1":           {row(contract.DimensionCallSeconds, "60", "0.10")},
			"*/eleven_flash_v2_5": {row("characters", "1000", "0.15"), row("seconds", "60", "0.01")},
			"*/outbound":          {row("seconds", "60", "0.024")},
			"*/" + platformModel: {row(contract.DimensionCallSeconds, "60", "0.05"),
				row(contract.DimensionTransfer, "1", "0.10"), row(contract.DimensionBurstSeconds, "60", "0.02")},
		},
		costs: map[string][]contract.SheetRow{
			"openai/gpt-4o-mini": {cost("text_in", "1000000", "0.15"), cost("text_out", "1000000", "0.60")},
		},
		unpriced: map[string]bool{},
	}
}

func (f *fakeSheets) Sheet(_ context.Context, req contract.SheetRequest) (*contract.Sheet, error) {
	f.asked = append(f.asked, req)
	rows, ok := f.prices[req.CardVersion+"/"+req.Model]
	if !ok {
		rows = f.prices["*/"+req.Model]
	}
	out := &contract.Sheet{V: contract.Version, Tenant: req.Tenant, CardVersion: req.CardVersion,
		Provider: req.Provider, Model: req.Model, At: req.At}
	for _, r := range rows {
		if !f.unpriced[req.CardVersion+"/"+req.Model+"|"+r.Dimension] {
			out.Prices = append(out.Prices, r)
		}
	}
	if req.Provider != "" {
		out.Costs = f.costs[req.Provider+"/"+req.Model]
	}
	return out, nil
}

// A sender that names no card or rate gets the card the account is on and a rate estimated from that card's
// per-minute rows: the platform's and each model the call uses. The stamp holds for the call's later lines even after
// the account moves to another card.
func TestAnUnstampedCallTakesTheAccountsCardAndEstimatedRate(t *testing.T) {
	s := st(newFakeParents())
	eng := &fakeEngine{}
	store := s.Settings.(*fakeCreditStore)
	acme := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
	store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-9"}

	answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json").(*contract.CallAnswered)
	answered.Models = []string{"gpt-4o-mini", "gpt-4o-mini", "unpriced-model"}
	if _, err := apply(t.Context(), eng, s, answered); err != nil {
		t.Fatal(err)
	}
	// 0.05/60 for the platform + 0.08/60 for the model, counted once; a model without a per-minute row adds nothing
	if answered.CardVersion != "card-9" || answered.Rate != "0.002166666667" {
		t.Fatalf("answer stamped %q at %q, want card-9 at 0.13/60", answered.CardVersion, answered.Rate)
	}

	store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-10"}
	line := decodeFixture(t, contract.SubjectUsage, "usage_unstamped.json").(*contract.Usage)
	if err := stampUsage(t.Context(), eng, s, line); err != nil {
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
	sheets := s.Sheets.(*fakeSheets)
	sheets.prices["retail/"+platformModel] = []contract.SheetRow{row(contract.DimensionCallSeconds, "1", "0.002")}
	sheets.prices["wholesale/"+platformModel] = []contract.SheetRow{row(contract.DimensionCallSeconds, "1", "0.001")}

	answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json").(*contract.CallAnswered)
	if _, err := apply(t.Context(), &fakeEngine{}, s, answered); err != nil {
		t.Fatal(err)
	}
	if answered.WholesaleCardVersion != "wholesale" || answered.Rate != "0.002" || answered.WholesaleRate != "0.001" {
		t.Fatalf("answer %+v, want both cards and rates", answered)
	}
}

// A call answered while its account already has as many calls under way as its concurrency came past the plan's
// lines: its duration is charged again as burst_seconds. One within the lines, or with no burst row on its card, adds
// nothing.
func TestACallPastThePlansLinesIsChargedItsBurstSeconds(t *testing.T) {
	for _, tc := range []struct {
		name     string
		running  int
		unpriced bool
		// pooled: the lines are a pool of 2 shared with acc-beta, which runs sibling calls; own is the account's own
		// limit beside it (0 for none)
		pooled  bool
		sibling int
		own     int
		want    bool
	}{
		{name: "within the lines", running: 1},
		{name: "past the lines", running: 2, want: true},
		{name: "past the lines, no burst row", running: 2, unpriced: true},
		{name: "room in the pool", pooled: true, running: 1},
		{name: "pool full with another account's call", pooled: true, running: 1, sibling: 1, want: true},
		{name: "own allocation full, pool has room", pooled: true, running: 1, own: 1, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := st(newFakeParents())
			eng := &fakeEngine{cost: 0.01}
			if tc.unpriced {
				s.Sheets.(*fakeSheets).unpriced["card-9/platform|burst_seconds"] = true
			}
			store := s.Settings.(*fakeCreditStore)
			acme := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
			lines := 2
			settings := Settings{Status: contract.AccountActive, CardVersion: "card-9", Concurrency: &lines}
			if tc.pooled {
				pool := &contract.Pool{ID: "sub-1", Concurrency: 2}
				settings.Concurrency, settings.Pool = nil, pool
				if tc.own > 0 {
					settings.Concurrency = &tc.own
				}
				beta := contract.AccountRef{Tenant: "platform", Account: "acc-beta"}
				store.settings[beta] = Settings{Status: contract.AccountActive, Pool: pool}
				for i := range tc.sibling {
					store.calls[fmt.Sprint("sibling-", i)] = Call{CallID: fmt.Sprint("sibling-", i), Account: beta}
				}
				// an account of another pool takes none of its lines
				gamma := contract.AccountRef{Tenant: "platform", Account: "acc-gamma"}
				store.settings[gamma] = Settings{Status: contract.AccountActive, Pool: &contract.Pool{ID: "sub-2", Concurrency: 1}}
				store.calls["gamma"] = Call{CallID: "gamma", Account: gamma}
			}
			store.settings[acme] = settings
			for i := range tc.running {
				store.calls[fmt.Sprint("other-", i)] = Call{CallID: fmt.Sprint("other-", i), Account: acme}
			}
			// an ended call no longer holds a line
			store.calls["ended"] = Call{CallID: "ended", Account: acme, EndedAt: time.Now()}
			answered := decodeFixture(t, contract.SubjectCallAnswered, "call_answered_unstamped.json")
			if _, err := apply(t.Context(), eng, s, answered); err != nil {
				t.Fatal(err)
			}
			duration := decodeFixture(t, contract.SubjectUsage, "usage_call_seconds.json").(*contract.Usage)
			duration.CallID, duration.LineID, duration.Tenant, duration.Account = "01JF8Z5Q3U",
				"01JF8Z5Q3U/call_seconds", "platform", "acc-acme"
			duration.CardVersion = ""
			charges, err := apply(t.Context(), eng, s, duration)
			if err != nil {
				t.Fatal(err)
			}
			var burst []contract.Charge
			for _, c := range charges {
				if c.Dimension == contract.DimensionBurstSeconds {
					burst = append(burst, c)
				}
			}
			if !tc.want {
				if len(burst) != 0 {
					t.Fatalf("burst charges %+v, want none", burst)
				}
				return
			}
			if len(burst) != 1 || burst[0].Key != "01JF8Z5Q3U/call_seconds/burst" || !burst[0].Billed ||
				burst[0].Count != duration.Count {
				t.Fatalf("burst charges %+v, want the duration once more, billed", burst)
			}
		})
	}
}
