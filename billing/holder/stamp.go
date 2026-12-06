// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// Stamp is what a call is priced with for its whole life: the account's card and its parent's, and the per-second
// rates its credit states count. The first message of a call that the holder sees fixes it: a sender may name the
// cards and rates itself; what it leaves empty comes from the card each account is on (its account message's
// card_version) and, for a rate, from the card's per-minute rows of the platform and of the call's models.
type Stamp struct {
	Card          string           `json:"card"`
	WholesaleCard string           `json:"wholesale_card,omitempty"`
	Rate          contract.Decimal `json:"rate"`
	WholesaleRate contract.Decimal `json:"wholesale_rate,omitempty"`
	// Burst marks a call that came while the account already had as many calls under way as its concurrency: the
	// runtime took it past the plan's lines, and its duration is also charged as burst_seconds.
	Burst bool `json:"burst,omitempty"`
}

// Cards keeps calls' stamps and the per-minute rows of price cards.
type Cards interface {
	// Stamp stores the call's stamp unless it has one, and returns the stored one.
	Stamp(ctx context.Context, callID string, s Stamp) (Stamp, error)
	// Stamped returns the call's stamp, nil when it has none.
	Stamped(ctx context.Context, callID string) (*Stamp, error)
	// PutRates stores a card's per-second call price per model.
	PutRates(ctx context.Context, tenant, card string, rates map[string]float64) error
	// Rates returns a card's per-second call price per model; empty for a card with no per-minute rows.
	Rates(ctx context.Context, tenant, card string) (map[string]float64, error)
}

// platformModel is the model of a card's row for the platform's own per-minute price, the call's base.
const platformModel = contract.ModelPlatform

// stampOf returns the call's stamp: the stored one, else one made from what the message names and the accounts'
// cards, stored for the call's later messages.
func stampOf(ctx context.Context, st state, tenant, account, callID, card, wholesaleCard string,
	rate, wholesaleRate contract.Decimal, models []string) (Stamp, error) {
	if s, err := st.Cards.Stamped(ctx, callID); err != nil || s != nil {
		if err != nil {
			return Stamp{}, fmt.Errorf("read the stamp of call %s: %w", callID, err)
		}
		return *s, nil
	}
	s := Stamp{Card: card, WholesaleCard: wholesaleCard, Rate: rate, WholesaleRate: wholesaleRate}
	var err error
	if s.Burst, err = pastLines(ctx, st, contract.AccountRef{Tenant: tenant, Account: account}, callID); err != nil {
		return Stamp{}, err
	}
	if s.Card == "" {
		if s.Card, err = cardOf(ctx, st, contract.AccountRef{Tenant: tenant, Account: account}); err != nil {
			return Stamp{}, err
		}
	}
	if s.Rate == "" {
		if s.Rate, err = estimate(ctx, st, tenant, s.Card, models); err != nil {
			return Stamp{}, err
		}
	}
	parent, err := st.Parents.Parent(ctx, tenant, account)
	if err != nil {
		return Stamp{}, fmt.Errorf("read parent: %w", err)
	}
	if parent != nil {
		if s.WholesaleCard == "" {
			if s.WholesaleCard, err = cardOf(ctx, st, *parent); err != nil {
				return Stamp{}, err
			}
		}
		if s.WholesaleRate == "" {
			if s.WholesaleRate, err = estimate(ctx, st, parent.Tenant, s.WholesaleCard, models); err != nil {
				return Stamp{}, err
			}
		}
	}
	return st.Cards.Stamp(ctx, callID, s)
}

// pastLines reports whether the account already has as many other calls under way as its concurrency allows, so the
// call is one the runtime took past the plan's lines. An account billing sets no concurrency for has no burst.
func pastLines(ctx context.Context, st state, ref contract.AccountRef, callID string) (bool, error) {
	s, err := st.Settings.Settings(ctx, ref)
	if err != nil {
		return false, fmt.Errorf("read settings of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	if s == nil || s.Concurrency == nil {
		return false, nil
	}
	calls, err := st.Settings.Calls(ctx)
	if err != nil {
		return false, fmt.Errorf("read the calls under way: %w", err)
	}
	others := 0
	for _, c := range calls {
		if c.Account == ref && c.CallID != callID && c.EndedAt.IsZero() {
			others++
		}
	}
	return others >= *s.Concurrency, nil
}

// cardOf is the card the account is on; an account without one cannot be priced.
func cardOf(ctx context.Context, st state, ref contract.AccountRef) (string, error) {
	s, err := st.Settings.Settings(ctx, ref)
	if err != nil {
		return "", fmt.Errorf("read settings of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	if s == nil || s.CardVersion == "" {
		return "", fmt.Errorf("%w: account %s/%s is on no price card", errRefused, ref.Tenant, ref.Account)
	}
	return s.CardVersion, nil
}

// estimate is what a call costs per second at the card: the platform's per-minute row and each model's.
func estimate(ctx context.Context, st state, tenant, card string, models []string) (contract.Decimal, error) {
	rates, err := st.Cards.Rates(ctx, tenant, card)
	if err != nil {
		return "", fmt.Errorf("read the rates of card %s: %w", card, err)
	}
	sum := rates[platformModel]
	seen := map[string]bool{}
	for _, m := range models {
		if !seen[m] {
			seen[m] = true
			sum += rates[m]
		}
	}
	return contract.Decimal(strconv.FormatFloat(sum, 'f', -1, 64)), nil
}

// stampAnswered fills what a call's answer left empty from the call's stamp.
func stampAnswered(ctx context.Context, st state, m *contract.CallAnswered) error {
	s, err := stampOf(ctx, st, m.Tenant, m.Account, m.CallID, m.CardVersion, m.WholesaleCardVersion, m.Rate,
		m.WholesaleRate, m.Models)
	if err != nil {
		return err
	}
	m.CardVersion, m.WholesaleCardVersion = s.Card, s.WholesaleCard
	m.Rate, m.WholesaleRate = s.Rate, s.WholesaleRate
	return nil
}

// stampUsage fills the cards a usage line left empty from its call's stamp.
func stampUsage(ctx context.Context, st state, m *contract.Usage) error {
	if m.CardVersion != "" {
		return nil
	}
	s, err := stampOf(ctx, st, m.Tenant, m.Account, m.CallID, "", m.WholesaleCardVersion, "", "", nil)
	if err != nil {
		return err
	}
	m.CardVersion = s.Card
	if m.WholesaleCardVersion == "" {
		m.WholesaleCardVersion = s.WholesaleCard
	}
	return nil
}

// stampGrant fills what a grant request left empty from its call's stamp.
func stampGrant(ctx context.Context, st state, m *contract.GrantRequest) error {
	s, err := stampOf(ctx, st, m.Tenant, m.Account, m.CallID, m.CardVersion, "", m.Rate, m.WholesaleRate, m.Models)
	if err != nil {
		return err
	}
	m.CardVersion = s.Card
	if m.Rate == "" {
		m.Rate = s.Rate
	}
	if m.WholesaleRate == "" {
		m.WholesaleRate = s.WholesaleRate
	}
	return nil
}

// RedisCards keeps stamps under Prefix+"stamp:"+callID for as long as a call's lines (callLinesTTL), and a card's
// rates in the hash Prefix+"rates:"+tenant+":"+card.
type RedisCards struct {
	Client rueidis.Client
	Prefix string
}

// Stamp implements Cards.
func (r *RedisCards) Stamp(ctx context.Context, callID string, s Stamp) (Stamp, error) {
	b, err := json.Marshal(s)
	if err != nil {
		return Stamp{}, err
	}
	key := r.Prefix + "stamp:" + callID
	res := r.Client.DoMulti(ctx,
		r.Client.B().Set().Key(key).Value(string(b)).Nx().Ex(callLinesTTL).Build(),
		r.Client.B().Get().Key(key).Build())
	if err := res[0].Error(); err != nil && !rueidis.IsRedisNil(err) {
		return Stamp{}, err
	}
	stored, err := res[1].ToString()
	if err != nil {
		return Stamp{}, err
	}
	var out Stamp
	return out, json.Unmarshal([]byte(stored), &out)
}

// Stamped implements Cards.
func (r *RedisCards) Stamped(ctx context.Context, callID string) (*Stamp, error) {
	s, err := r.Client.Do(ctx, r.Client.B().Get().Key(r.Prefix+"stamp:"+callID).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out Stamp
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (r *RedisCards) ratesKey(tenant, card string) string {
	return r.Prefix + "rates:" + tenant + ":" + card
}

// PutRates implements Cards. A card version never changes, so writing its rates again writes the same values.
func (r *RedisCards) PutRates(ctx context.Context, tenant, card string, rates map[string]float64) error {
	if len(rates) == 0 {
		return nil
	}
	cmd := r.Client.B().Hset().Key(r.ratesKey(tenant, card)).FieldValue()
	for model, rate := range rates {
		cmd = cmd.FieldValue(model, strconv.FormatFloat(rate, 'g', -1, 64))
	}
	return r.Client.Do(ctx, cmd.Build()).Error()
}

// Rates implements Cards.
func (r *RedisCards) Rates(ctx context.Context, tenant, card string) (map[string]float64, error) {
	m, err := r.Client.Do(ctx, r.Client.B().Hgetall().Key(r.ratesKey(tenant, card)).Build()).AsStrMap()
	if err != nil {
		return nil, err
	}
	out := make(map[string]float64, len(m))
	for model, s := range m {
		v, err := strconv.ParseFloat(s, 64)
		if err != nil {
			return nil, fmt.Errorf("rate of %s on card %s: %w", model, card, err)
		}
		out[model] = v
	}
	return out, nil
}

// cardRates are a price card's per-second call prices per model, from its call_seconds rows.
func cardRates(m *contract.Prices) (map[string]float64, error) {
	out := map[string]float64{}
	for _, row := range m.Rows {
		if row.Dimension != contract.DimensionCallSeconds {
			continue
		}
		unit, err := strconv.ParseFloat(string(row.Unit), 64)
		if err != nil || unit <= 0 {
			return nil, fmt.Errorf("%s call_seconds unit %q", row.Model, row.Unit)
		}
		price, err := strconv.ParseFloat(string(row.UnitPrice), 64)
		if err != nil {
			return nil, fmt.Errorf("%s call_seconds unit_price %q", row.Model, row.UnitPrice)
		}
		out[row.Model] = price / unit
	}
	return out, nil
}
