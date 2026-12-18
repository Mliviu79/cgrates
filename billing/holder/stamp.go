// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

// Stamp is what a call is priced with for its whole life: the account's card and its parent's, the time the cards'
// prices are read at, and the per-second rates its credit states count. The call's answer fixes it, at answered_at,
// whatever order the call's messages arrive in: a sender may name the cards and rates itself; what it leaves empty
// comes from the card each account is on (its account message's card_version) and, for a rate, from the card's
// per-minute prices of the call's models (the seller's own model of its base items among them). A call that ended
// unanswered is stamped at its earliest line's occurred_at. A grant before the answer is priced at the cards now, as
// an estimate for admission only, and fixes nothing; a usage line before the answer waits (CallLines.Pend).
type Stamp struct {
	// At is when the call was answered (else, for a call that ended unanswered, its earliest line's occurred_at): its
	// prices are the cards' prices then.
	At            time.Time `json:"at,omitzero"`
	Card          string    `json:"card"`
	WholesaleCard string    `json:"wholesale_card,omitempty"`
	// Parent is the account's parent when the call was stamped: its lines are charged to it at WholesaleCard
	// whenever they come, its link ended or not.
	Parent        *contract.AccountRef `json:"parent,omitempty"`
	Rate          contract.Decimal     `json:"rate"`
	WholesaleRate contract.Decimal     `json:"wholesale_rate,omitempty"`
	// Burst marks a call that came while the account already had as many calls under way as its concurrency: the
	// runtime took it past the plan's lines, and its duration is also charged as burst_seconds.
	Burst bool `json:"burst,omitempty"`
}

// Cards keeps calls' stamps and the sheets their models are priced at.
type Cards interface {
	// Stamp stores the call's stamp unless it has one, and returns the stored one.
	Stamp(ctx context.Context, callID string, s Stamp) (Stamp, error)
	// Stamped returns the call's stamp, nil when it has none.
	Stamped(ctx context.Context, callID string) (*Stamp, error)
	// CallSheet returns the id of the sheet the call prices key (tenant/card/provider/model) at, "" when none yet.
	CallSheet(ctx context.Context, callID, key string) (string, error)
	// SetCallSheet records the call's sheet for key unless it has one, and returns the recorded id.
	SetCallSheet(ctx context.Context, callID, key, id string) (string, error)
	// PutSheet keeps a sheet loaded into the engine, by its id.
	PutSheet(ctx context.Context, id string, s *contract.Sheet) error
	// Sheet returns a kept sheet, nil when none.
	Sheet(ctx context.Context, id string) (*contract.Sheet, error)
	// Applied records when a line (of the call or line stamp key callID) was first applied, at, unless it was
	// already, and returns the recorded time: a retry or a replay of the line takes its money at the same time.
	// first is true when this call recorded it: the line was never applied before, so nothing of it is kept yet.
	Applied(ctx context.Context, callID, lineID string, at time.Time) (applied time.Time, first bool, err error)
	Accruals
}

// stampOf returns the call's stamp: the stored one, else one made from what the message names and the accounts'
// cards at, stored for the call's later messages.
func stampOf(ctx context.Context, eng Engine, st state, at time.Time, tenant, account, callID, card,
	wholesaleCard string, rate, wholesaleRate contract.Decimal, models []string) (Stamp, error) {
	if s, err := st.Cards.Stamped(ctx, callID); err != nil || s != nil {
		if err != nil {
			return Stamp{}, fmt.Errorf("read the stamp of call %s: %w", callID, err)
		}
		return *s, nil
	}
	s, err := makeStamp(ctx, eng, st, at, tenant, account, callID, callID, card, wholesaleCard, rate, wholesaleRate,
		models, nil)
	if err != nil {
		return Stamp{}, err
	}
	return st.Cards.Stamp(ctx, callID, s)
}

// makeStamp makes a stamp at from what a message names and the accounts' cards. sheetCall is the call whose sheets
// the rates are read at and recorded for; "" records none, as for an estimate.
func makeStamp(ctx context.Context, eng Engine, st state, at time.Time, tenant, account, callID, sheetCall, card,
	wholesaleCard string, rate, wholesaleRate contract.Decimal, models []string, burst *bool) (Stamp, error) {
	s := Stamp{At: at.UTC(), Card: card, WholesaleCard: wholesaleCard, Rate: rate, WholesaleRate: wholesaleRate}
	var err error
	// a line of no call takes no line: it is no call past the plan's lines; a call that took a line was told which
	switch {
	case burst != nil:
		s.Burst = *burst
	case !strings.HasPrefix(callID, calllessPrefix):
		if s.Burst, err = pastLines(ctx, st, contract.AccountRef{Tenant: tenant, Account: account}, callID); err != nil {
			return Stamp{}, err
		}
	}
	if s.Card == "" {
		if s.Card, err = cardOf(ctx, st, contract.AccountRef{Tenant: tenant, Account: account}); err != nil {
			return Stamp{}, err
		}
	}
	if s.Rate == "" {
		if s.Rate, err = estimate(ctx, eng, st, sheetCall, s.At, tenant, s.Card, models, s.Burst); err != nil {
			return Stamp{}, err
		}
	}
	parent, err := st.Parents.Parent(ctx, tenant, account)
	if err != nil {
		return Stamp{}, fmt.Errorf("read parent: %w", err)
	}
	if parent != nil {
		s.Parent = parent
		if s.WholesaleCard == "" {
			if s.WholesaleCard, err = cardOf(ctx, st, *parent); err != nil {
				return Stamp{}, err
			}
		}
		if s.WholesaleRate == "" {
			if s.WholesaleRate, err = estimate(ctx, eng, st, sheetCall, s.At, parent.Tenant, s.WholesaleCard,
				models, s.Burst); err != nil {
				return Stamp{}, err
			}
		}
	}
	return s, nil
}

// pastLines reports whether the call is one taken past its plan's lines: the line it took says so (Authorize), else
// the account already has as many other calls under way as its concurrency allows. A call that took no line on an
// account billing sets no concurrency for has no burst.
func pastLines(ctx context.Context, st state, ref contract.AccountRef, callID string) (bool, error) {
	s, err := pricingSettings(ctx, st.Settings, ref)
	if err != nil {
		return false, fmt.Errorf("read settings of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	var lines *int
	if s != nil {
		lines = s.Concurrency
	}
	past, err := st.Settings.PastLines(ctx, ref, callID, lines)
	if err != nil {
		return false, fmt.Errorf("count the calls under way: %w", err)
	}
	return past, nil
}

// cardOf is the card the account is on; an account without one cannot be priced.
func cardOf(ctx context.Context, st state, ref contract.AccountRef) (string, error) {
	s, err := pricingSettings(ctx, st.Settings, ref)
	if err != nil {
		return "", fmt.Errorf("read settings of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	if s == nil || s.CardVersion == "" {
		return "", fmt.Errorf("%w: account %s/%s is on no price card", errRefused, ref.Tenant, ref.Account)
	}
	return s.CardVersion, nil
}

// errNoPrices is a model the card prices nothing of: a grant for a call on it is refused as invalid (errRefused), as
// is one naming no model, rather than priced at nothing.
var errNoPrices = fmt.Errorf("%w: the card prices nothing of the model", errRefused)

// estimate is what a call costs per second at the card: the per-minute prices of each of its models, and for a
// burst call their burst prices too.
func estimate(ctx context.Context, eng Engine, st state, callID string, at time.Time, tenant, card string,
	models []string, burst bool) (contract.Decimal, error) {
	models = slices.Compact(slices.Sorted(slices.Values(models)))
	if err := callSheets(ctx, st, callID, at, tenant, card, models); err != nil {
		return "", err
	}
	kept := callID == "" && st.Estimates != nil // an estimate that fixes nothing: the prices kept for the card
	if kept {
		if err := askEstimates(ctx, st, at, tenant, card, models, burst); err != nil {
			return "", err
		}
	}
	sum := new(big.Rat)
	for _, m := range models {
		price := func(ctx context.Context) (*big.Rat, error) {
			return modelPerSecond(ctx, eng, st, callID, at, tenant, card, m, burst)
		}
		var rate *big.Rat
		var err error
		if kept {
			rate, err = st.Estimates.rate(ctx, estimateKey(tenant, card, m, burst), time.Now(), price)
		} else {
			rate, err = price(ctx)
		}
		if errors.Is(err, errNoPrices) && callID != "" {
			// a call already under way, stamped at its first line: it is priced line by line, an unpriced line is
			// told (a notice), not refused
			rate, err = new(big.Rat), nil
		}
		if err != nil {
			return "", err
		}
		sum.Add(sum, rate)
	}
	return contract.Decimal(trimZeros(sum.FloatString(12))), nil
}

// estimateKey is the key a model's per-second price at a card is kept under for grants.
func estimateKey(tenant, card, model string, burst bool) string {
	return tenant + "/" + card + "/" + model + "/" + strconv.FormatBool(burst)
}

// askEstimates asks the prices of the models whose price is not kept for grants in one request and keeps them, so
// a grant on models no call had before waits for one answer, not one per model. Without a system of record that
// answers several models at once, each is asked by itself as its price is needed.
func askEstimates(ctx context.Context, st state, at time.Time, tenant, card string, models []string, burst bool) error {
	ms, ok := st.Sheets.(manySheets)
	if !ok {
		return nil
	}
	now := time.Now()
	req := contract.SheetsRequest{V: contract.Version, Tenant: tenant, CardVersion: card, At: at.UTC()}
	for _, m := range models {
		if !st.Estimates.kept(estimateKey(tenant, card, m, burst), now) {
			req.Models = append(req.Models, contract.SheetModel{Model: m})
		}
	}
	if len(req.Models) == 0 {
		return nil
	}
	got, err := ms.SheetsOf(ctx, req)
	if err != nil {
		return err
	}
	for i := range got {
		m, s := req.Models[i].Model, &got[i]
		var rate *big.Rat
		if s.Error != "" {
			err = fmt.Errorf("%w: prices of %s at card %s of %s: %s", errRefused, m, card, tenant, s.Error)
		} else {
			rate, err = sheetPerSecond(s, tenant, card, m, burst)
		}
		st.Estimates.put(estimateKey(tenant, card, m, burst), rate, err, now)
	}
	return nil
}

// modelPerSecond is what a second of a call costs at the card for one model: its call_seconds price, and for a
// burst call its burst price too.
func modelPerSecond(ctx context.Context, eng Engine, st state, callID string, at time.Time, tenant, card, model string,
	burst bool) (*big.Rat, error) {
	p, err := sheetFor(ctx, eng, st, callID, at, tenant, card, "", model)
	if err != nil {
		return nil, err
	}
	return sheetPerSecond(p.sheet, tenant, card, model, burst)
}

// sheetPerSecond is what a second of a call costs at a model's sheet: its call_seconds price, and for a burst call
// its burst price too.
func sheetPerSecond(sheet *contract.Sheet, tenant, card, model string, burst bool) (*big.Rat, error) {
	if len(sheet.Prices) == 0 {
		return nil, fmt.Errorf("%w: card %s of %s, model %s", errNoPrices, card, tenant, model)
	}
	rate, err := perSecond(sheet)
	if err != nil {
		return nil, fmt.Errorf("%w: card %s of %s, model %s: %v", errRefused, card, tenant, model, err)
	}
	if burst { // each second of a burst call is charged again at the burst price (burstOf)
		b, err := perSecondOf(sheet, contract.DimensionBurstSeconds)
		if err != nil {
			return nil, fmt.Errorf("%w: card %s of %s, model %s: %v", errRefused, card, tenant, model, err)
		}
		rate = new(big.Rat).Add(rate, b)
	}
	return rate, nil
}

// trimZeros drops a decimal's trailing zeros after the point.
func trimZeros(d string) string {
	if !strings.Contains(d, ".") {
		return d
	}
	return strings.TrimSuffix(strings.TrimRight(d, "0"), ".")
}

// stampAnswered fills what a call's answer left empty from the call's stamp.
func stampAnswered(ctx context.Context, eng Engine, st state, m *contract.CallAnswered) error {
	s, err := stampOf(ctx, eng, st, m.AnsweredAt, m.Tenant, m.Account, m.CallID, m.CardVersion, m.WholesaleCardVersion, m.Rate,
		m.WholesaleRate, m.Models)
	if err != nil {
		return err
	}
	m.CardVersion, m.WholesaleCardVersion = s.Card, s.WholesaleCard
	m.Rate, m.WholesaleRate = s.Rate, s.WholesaleRate
	return nil
}

// stampUsage fills the cards a usage line left empty from its call's stamp, and reports whether the line can be
// priced now. A line of a call not yet answered cannot: it waits for the answer, or for the call's end without one,
// which stamps the call at its earliest line. After such an end a late line stamps the call at its own occurred_at
// unless a line did before.
func stampUsage(ctx context.Context, eng Engine, st state, m *contract.Usage) (bool, error) {
	s, err := st.Cards.Stamped(ctx, m.CallID)
	if err != nil {
		return false, fmt.Errorf("read the stamp of call %s: %w", m.CallID, err)
	}
	if s == nil {
		ended, err := st.Calls.EndedUnanswered(ctx, m.CallID)
		if err != nil || !ended {
			return false, err
		}
		stamp, err := stampOf(ctx, eng, st, m.OccurredAt, m.Tenant, m.Account, m.CallID, "", m.WholesaleCardVersion,
			"", "", nil)
		if err != nil {
			return false, err
		}
		s = &stamp
	}
	if m.CardVersion == "" {
		m.CardVersion = s.Card
	}
	if m.WholesaleCardVersion == "" {
		m.WholesaleCardVersion = s.WholesaleCard
	}
	return true, nil
}

// stampGrant fills what a grant request left empty from its call's stamp, or, before the call is answered, from an
// estimate at the cards now that fixes nothing.
// burst is what the line the call took says of it (Authorize); nil when it took none.
func stampGrant(ctx context.Context, eng Engine, st state, m *contract.GrantRequest, burst *bool) (Stamp, error) {
	stored, err := st.Cards.Stamped(ctx, m.CallID)
	if err != nil {
		return Stamp{}, fmt.Errorf("read the stamp of call %s: %w", m.CallID, err)
	}
	var s Stamp
	if stored != nil {
		s = *stored
	} else if m.Rate == "" && len(m.Models) == 0 {
		return Stamp{}, fmt.Errorf("%w: call %s names no model to price", errRefused, m.CallID)
	} else if s, err = makeStamp(ctx, eng, st, time.Now(), m.Tenant, m.Account, m.CallID, "", m.CardVersion, "",
		m.Rate, m.WholesaleRate, m.Models, burst); err != nil {
		return Stamp{}, err
	}
	m.CardVersion = s.Card
	if m.Rate == "" {
		m.Rate = s.Rate
	}
	if m.WholesaleRate == "" {
		m.WholesaleRate = s.WholesaleRate
	}
	return s, nil
}

// RedisCards keeps stamps under Prefix+"stamp:"+callID and a call's sheet ids in the hash Prefix+"sheets:"+callID,
// both kept for good (a call's last line may come any time later), and sheets under Prefix+"sheet:"+id.
type RedisCards struct {
	Client rueidis.Client
	Prefix string
	// MoneyConditions says the engine stores a billed charge's count in its accumulation with the charge's debit,
	// in one write (a money condition, CheckMoneyConditions); off, the holder counts it after the debit.
	MoneyConditions bool
	conditionsOff   atomic.Bool // the engine refused a condition since: counted after the debit from then on

	// stamps, call sheet ids and sheets read are kept in the process (kept): a call's stamp and sheet ids are
	// written once, and a sheet id names its content. Only what is in Redis is kept: an archived call's keys come
	// back from the archive as they were.
	index      kept[string, map[string]indexedRow]
	hints      kept[string, totalHint] // never authoritative, checked at commit
	stamps     kept[string, Stamp]     // immutable after insertion
	callSheets kept[string, string]    // by call + "|" + key
	sheets     kept[string, *contract.Sheet]
}

// Stamp implements Cards.
func (r *RedisCards) Stamp(ctx context.Context, callID string, s Stamp) (Stamp, error) {
	b, err := json.Marshal(s)
	if err != nil {
		return Stamp{}, err
	}
	key := r.Prefix + "stamp:" + callID
	res := r.Client.DoMulti(ctx,
		r.Client.B().Set().Key(key).Value(string(b)).Nx().Build(),
		r.Client.B().Get().Key(key).Build())
	if err := res[0].Error(); err != nil && !rueidis.IsRedisNil(err) {
		return Stamp{}, err
	}
	stored, err := res[1].ToString()
	if err != nil {
		return Stamp{}, err
	}
	return r.keepStamp(callID, stored)
}

func (r *RedisCards) keepStamp(callID, raw string) (Stamp, error) {
	var out Stamp
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return Stamp{}, err
	}
	r.stamps.put(callID, out)
	return out.copyStamp(), nil
}

// Parent may be retained by the caller. Never share that pointer with the cache.
func (s Stamp) copyStamp() Stamp {
	if s.Parent != nil {
		p := *s.Parent
		s.Parent = &p
	}
	return s
}

// Stamped implements Cards.
func (r *RedisCards) Stamped(ctx context.Context, callID string) (*Stamp, error) {
	if cached, ok := r.stamps.get(callID); ok {
		out := cached.copyStamp()
		return &out, nil
	}
	raw, err := r.Client.Do(ctx, r.Client.B().Get().Key(r.Prefix+"stamp:"+callID).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out, err := r.keepStamp(callID, raw)
	if err != nil {
		return nil, err
	}
	return &out, nil
}
