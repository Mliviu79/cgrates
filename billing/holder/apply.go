// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"cmp"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/cgrates/apier/v1"
	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// unitScale is the number of engine usage nanoseconds in one counted unit, so counts keep six decimals.
const unitScale = 1_000_000

// mainBalance is the monetary balance top-ups go to and usage is debited from.
const mainBalance = "main"

// ratingActivation activates every card's rating plans from the start: a card is chosen by its version, stamped at
// admission, never by time.
const ratingActivation = "2000-01-01T00:00:00Z"

// errRefused is a message that the contract allows on its own but the holder's state does not, such as an account
// that would make two levels of parents. It is kept aside like a message that breaks the contract.
var errRefused = errors.New("message refused")

// wholesaleSuffix tells a parent's charge for a usage line from the account's own charge.
const wholesaleSuffix = "/wholesale"

// errRating is a usage line the engine could not price, such as one naming a card or a model the engine lacks.
var errRating = errors.New("usage line not rated")

// errNoPrice is a line whose card has no row for its model and dimension.
var errNoPrice = fmt.Errorf("%w: no price on the card", errRating)

// noPrice tells whether the engine's answer says the card has no rating plan for the line.
func noPrice(v any) bool {
	return strings.Contains(fmt.Sprint(v), utils.ErrRatingPlanNotFound.Error())
}

// state is what the holder keeps beside the engine's money.
type state struct {
	Parents Parents
	// Settings holds each account's billing method, from its account messages.
	Settings SettingsReader
	// Calls joins each call's duration with the models it used.
	Calls CallLines
	// Cards keeps calls' stamps and price cards' per-minute rates.
	Cards Cards
}

// SettingsReader reads an account's settings; nil when the holder has none.
type SettingsReader interface {
	Settings(ctx context.Context, a contract.AccountRef) (*Settings, error)
	// Calls are the calls under way, which tell whether a new call comes past its account's lines.
	Calls(ctx context.Context) ([]Call, error)
}

// apply hands one decoded message to the engine. Applying a message again changes no money.
// It returns the charges a usage line made, to be published once the message is applied.
func apply(ctx context.Context, eng Engine, st state, msg any) ([]contract.Charge, error) {
	switch m := msg.(type) {
	case *contract.Usage:
		if err := stampUsage(ctx, st, m); err != nil {
			return nil, err
		}
		return applyUsage(ctx, eng, st, m)
	case *contract.Credit:
		return nil, applyCredit(ctx, eng, m)
	case *contract.Account:
		return nil, applyAccount(ctx, eng, st.Parents, m)
	case *contract.Prices:
		if m.Kind == contract.CardKindCost && m.Tenant != costTenant {
			return nil, fmt.Errorf("%w: cost card %s on tenant %s: cost cards belong to %s", errRefused,
				m.CardVersion, m.Tenant, costTenant)
		}
		if err := applyPrices(ctx, eng, m); err != nil {
			return nil, err
		}
		if m.Kind == contract.CardKindCost {
			return nil, nil
		}
		rates, err := cardRates(m)
		if err != nil {
			return nil, fmt.Errorf("%w: card %s: %v", errRefused, m.CardVersion, err)
		}
		return nil, st.Cards.PutRates(ctx, m.Tenant, m.CardVersion, rates)
	case *contract.CallAnswered:
		// the answer drives the credit state, which the usage lines settle; its stamp prices them
		return nil, stampAnswered(ctx, st, m)
	case *contract.CallEnded:
		return nil, nil
	default:
		return nil, fmt.Errorf("no engine call for %T", msg)
	}
}

// usageFlags rate and debit a line without storing a CDR: a stored CDR would outlive a lost money write after a
// Redis crash and turn the replay into a refund. The account's money records answer a repeat.
var usageFlags = []string{
	utils.MetaRALs, utils.MetaReprocess,
	utils.MetaStore + utils.InInFieldSep + utils.FalseStr,
	utils.MetaExport + utils.InInFieldSep + utils.FalseStr,
	utils.MetaChargers + utils.InInFieldSep + utils.FalseStr,
	utils.MetaAttributes + utils.InInFieldSep + utils.FalseStr,
	utils.MetaThresholds + utils.InInFieldSep + utils.FalseStr,
	utils.MetaStats + utils.InInFieldSep + utils.FalseStr,
}

// payer is an account a line is charged to, with its card and billing method.
type payer struct {
	layer, tenant, account, card, method string
	keySuffix                            string
}

// applyUsage prices a call's line for the account and, when it has one, its parent, and takes money as each one's
// billing method says. A call reports its duration once (dimension call_seconds, priced at the platform's
// per-minute row) and its usage per model. The duration at the platform's row is the base and is charged under
// either method. Per minute, the duration is also charged at the per-minute row of each model the call used (key
// <duration line>/<role>/<model>), and the usage is only priced; per usage, the usage is charged and the models'
// per-minute items only priced. Either way both are priced, so the methods can be compared on real calls. Only
// lines paid with our key take money. The platform's other items (contract.ModelPlatform) are charged under either
// method too.
func applyUsage(ctx context.Context, eng Engine, st state, m *contract.Usage) ([]contract.Charge, error) {
	payers, err := payersOf(ctx, st, m)
	if err != nil {
		return nil, err
	}
	if m.Dimension == contract.DimensionCallSeconds {
		duration, err := st.Calls.Duration(ctx, *m)
		if err != nil {
			return nil, fmt.Errorf("record the call's duration: %w", err)
		}
		out, err := chargeItem(ctx, eng, payers, m, m.LineID, anyMethod)
		if err != nil {
			return nil, err
		}
		burst, err := burstOf(ctx, eng, st, m)
		if err != nil {
			return nil, err
		}
		out = append(out, burst...)
		models, err := st.Calls.Models(ctx, m.CallID)
		if err != nil {
			return nil, fmt.Errorf("read the call's models: %w", err)
		}
		for _, model := range models {
			charges, err := chargeMinutes(ctx, eng, payers, &duration, &model)
			if err != nil {
				return nil, err
			}
			out = append(out, charges...)
		}
		return out, nil
	}
	if m.Model == contract.ModelPlatform {
		return platformItem(ctx, eng, payers, m)
	}
	out, err := chargeItem(ctx, eng, payers, m, m.LineID, contract.MethodUsage)
	if errors.Is(err, errNoPrice) {
		// a dimension the card does not price moves no money: providers report more of their usage than a card
		// needs to price, and one unpriced dimension must not hold up every line behind it
		out, err = nil, nil
	}
	if err != nil {
		return nil, err
	}
	if m.KeyOwner == contract.KeyOwnerPlatform && len(out) > 0 {
		// the provider cost goes on the charge to the account that pays us: the platform's margin is read there, and
		// a reseller's own tenant never carries what the line cost us; a line no cost card prices has no known cost
		version, cost, err := providerCost(ctx, eng, m)
		if err != nil && !errors.Is(err, errRating) {
			return nil, err
		}
		ours := &out[len(out)-1]
		ours.CostCardVersion, ours.ProviderCost = version, cost
	}
	duration, err := st.Calls.Model(ctx, *m)
	if err != nil {
		return nil, fmt.Errorf("record the call's model: %w", err)
	}
	if duration != nil {
		charges, err := chargeMinutes(ctx, eng, payers, duration, m)
		if err != nil {
			return nil, err
		}
		out = append(out, charges...)
	}
	return out, nil
}

// platformItem charges one of the platform's own items other than the call's duration, a transfer or a stored
// recording's seconds, under either billing method. It is no model's usage, so it adds no per-minute item, and has no
// provider cost. A card with no row for it moves no money.
func platformItem(ctx context.Context, eng Engine, payers []payer, m *contract.Usage) ([]contract.Charge, error) {
	out, err := chargeItem(ctx, eng, payers, m, m.LineID, anyMethod)
	if errors.Is(err, errNoPrice) {
		return nil, nil
	}
	return out, err
}

// burstOf charges a burst call's duration a second time as dimension burst_seconds (key <duration line>/burst), under
// either billing method: the premium for a call past the plan's lines. A card with no burst_seconds row adds nothing.
func burstOf(ctx context.Context, eng Engine, st state, m *contract.Usage) ([]contract.Charge, error) {
	stamp, err := st.Cards.Stamped(ctx, m.CallID)
	if err != nil {
		return nil, fmt.Errorf("read the stamp of call %s: %w", m.CallID, err)
	}
	if stamp == nil || !stamp.Burst {
		return nil, nil
	}
	item := *m
	item.Dimension, item.LineID = contract.DimensionBurstSeconds, m.LineID+"/burst"
	payers, err := payersOf(ctx, st, &item)
	if err != nil {
		return nil, err
	}
	out, err := chargeItem(ctx, eng, payers, &item, item.LineID, anyMethod)
	if errors.Is(err, errNoPrice) {
		return nil, nil
	}
	return out, err
}

// payersOf returns the account and, when it has one, its parent at the wholesale card.
func payersOf(ctx context.Context, st state, m *contract.Usage) ([]payer, error) {
	own, err := methodOf(ctx, st, contract.AccountRef{Tenant: m.Tenant, Account: m.Account})
	if err != nil {
		return nil, err
	}
	out := []payer{{contract.LayerOwn, m.Tenant, m.Account, m.CardVersion, own, ""}}
	parent, err := st.Parents.Parent(ctx, m.Tenant, m.Account)
	if err != nil {
		return nil, fmt.Errorf("read parent: %w", err)
	}
	if parent == nil {
		return out, nil
	}
	if m.WholesaleCardVersion == "" {
		return nil, fmt.Errorf("%w: %s: account %s/%s has a parent and the line has no wholesale_card_version",
			errRefused, m.LineID, m.Tenant, m.Account)
	}
	method, err := methodOf(ctx, st, *parent)
	if err != nil {
		return nil, err
	}
	return append(out, payer{contract.LayerWholesale, parent.Tenant, parent.Account, m.WholesaleCardVersion, method,
		wholesaleSuffix}), nil
}

// methodOf is the account's billing method; minute when the holder has none.
func methodOf(ctx context.Context, st state, ref contract.AccountRef) (string, error) {
	s, err := st.Settings.Settings(ctx, ref)
	if err != nil {
		return "", fmt.Errorf("read settings of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	if s == nil || s.BillingMethod == "" {
		return contract.MethodMinute, nil
	}
	return s.BillingMethod, nil
}

// anyMethod marks an item every billing method takes money for: the platform's own items.
const anyMethod = ""

// chargeItem prices one item for every payer, taking money from those whose method is the item's.
func chargeItem(ctx context.Context, eng Engine, payers []payer, m *contract.Usage, key,
	itemMethod string) ([]contract.Charge, error) {
	out := make([]contract.Charge, 0, len(payers))
	for _, p := range payers {
		bill := itemMethod == anyMethod || p.method == itemMethod
		c, err := charge(ctx, eng, m, p.tenant, p.account, p.card, key+p.keySuffix, bill)
		if err != nil {
			return nil, err
		}
		c.Layer = p.layer
		out = append(out, c)
	}
	return out, nil
}

// chargeMinutes prices the call's duration at a model's per-minute row, once per call and model (the key). The
// model's line says who paid for it: a model on the tenant's own key adds nothing to take. The card decides what a
// minute of each model costs: a model it has no per-minute row for (a carrier's seconds, say) adds nothing.
func chargeMinutes(ctx context.Context, eng Engine, payers []payer, duration,
	model *contract.Usage) ([]contract.Charge, error) {
	item := *duration
	item.Role, item.Provider, item.Model, item.KeyOwner = model.Role, model.Provider, model.Model, model.KeyOwner
	out := make([]contract.Charge, 0, len(payers))
	for _, p := range payers {
		bill := p.method == contract.MethodMinute
		c, err := charge(ctx, eng, &item, p.tenant, p.account, p.card,
			duration.LineID+"/"+model.Role+"/"+model.Model+p.keySuffix, bill)
		if errors.Is(err, errNoPrice) {
			continue
		}
		if err != nil {
			return nil, err
		}
		c.Layer = p.layer
		out = append(out, c)
	}
	return out, nil
}

// charge prices a line for an account at a card and, when bill is set and the line is paid with our key, takes
// the price from the account; otherwise the line is only rated.
func charge(ctx context.Context, eng Engine, m *contract.Usage, tenant, account, cardVersion, key string,
	bill bool) (contract.Charge, error) {
	usage, err := scaled(m.Count)
	if err != nil {
		return contract.Charge{}, fmt.Errorf("count: %w", err)
	}
	billed := bill && m.KeyOwner == contract.KeyOwnerPlatform
	reqType := utils.MetaRated
	if billed {
		reqType = utils.MetaPostpaid
	}
	args := &engine.ArgV1ProcessEvent{
		Flags: usageFlags,
		CGREvent: utils.CGREvent{
			Tenant: tenant,
			ID:     utils.GenUUID(), // a fixed id would let the engine's response cache answer a replay
			Event: map[string]any{
				utils.CGRID:        lineCGRID(key),
				utils.RunID:        utils.MetaDefault,
				utils.OriginID:     key,
				utils.OriginHost:   "billing",
				utils.ToR:          utils.MetaGeneric,
				utils.RequestType:  reqType,
				utils.Tenant:       tenant,
				utils.AccountField: account,
				utils.Subject:      ratingSubject(cardVersion, m.Model),
				utils.Category:     escape(m.Dimension),
				utils.Destination:  utils.MetaAny,
				utils.SetupTime:    m.OccurredAt,
				utils.AnswerTime:   m.OccurredAt,
				utils.Usage:        usage,
			},
		},
	}
	var out []*utils.EventWithFlags
	if err := eng.Call(ctx, utils.CDRsV2ProcessEvent, args, &out); err != nil {
		if noPrice(err) {
			return contract.Charge{}, fmt.Errorf("%w: %s: %v", errNoPrice, key, err)
		}
		return contract.Charge{}, err
	}
	if len(out) == 0 {
		return contract.Charge{}, fmt.Errorf("%w: %s: no rated event", errRating, key)
	}
	var total float64
	var debits []contract.Debit
	for _, ev := range out {
		cost, err := utils.IfaceAsFloat64(ev.Event[utils.Cost])
		if err != nil || cost < 0 {
			if noPrice(ev.Event[utils.ExtraInfo]) {
				return contract.Charge{}, fmt.Errorf("%w: %s: %v", errNoPrice, key, ev.Event[utils.ExtraInfo])
			}
			return contract.Charge{}, fmt.Errorf("%w: %s: %v", errRating, key, ev.Event[utils.ExtraInfo])
		}
		total += cost
		if billed {
			d, err := debitsOf(ev.Event[utils.CostDetails])
			if err != nil {
				return contract.Charge{}, fmt.Errorf("%w: %s: debits: %v", errRating, key, err)
			}
			debits = append(debits, d...)
		}
	}
	return contract.Charge{V: contract.Version, Key: key, LineID: m.LineID, CallID: m.CallID, Tenant: tenant,
		Account: account, OrgID: m.OrgID, CampaignID: m.CampaignID, OccurredAt: m.OccurredAt, Role: m.Role,
		Provider: m.Provider, Model: m.Model, Dimension: m.Dimension, Count: m.Count, KeyOwner: m.KeyOwner,
		CardVersion: cardVersion, Billed: billed, Debits: debits,
		Cost: contract.Decimal(strconv.FormatFloat(total, 'f', MinRoundingDecimals, 64))}, nil
}

// debitsOf reads what a debit took from each monetary balance from the event's cost details: each balance's value
// before the debit less its value after, spent first listed first (by weight, as the engine spends).
func debitsOf(details any) ([]contract.Debit, error) {
	if details == nil {
		return nil, nil
	}
	raw, err := json.Marshal(details)
	if err != nil {
		return nil, err
	}
	var ec engine.EventCost
	if err := json.Unmarshal(raw, &ec); err != nil {
		return nil, err
	}
	if ec.AccountSummary == nil {
		return nil, nil
	}
	summaries := slices.Clone(ec.AccountSummary.BalanceSummaries)
	slices.SortStableFunc(summaries, func(a, b *engine.BalanceSummary) int {
		if c := cmp.Compare(b.Weight, a.Weight); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	var out []contract.Debit
	for _, b := range summaries {
		if b.Type != utils.MetaMonetary || b.Initial-b.Value <= 0 {
			continue
		}
		d := contract.Debit{Amount: contract.Decimal(strconv.FormatFloat(b.Initial-b.Value, 'f',
			MinRoundingDecimals, 64))}
		switch {
		case b.ID == mainBalance:
			d.TopUps = true
		case strings.HasPrefix(b.ID, creditPrefix):
			d.Credit = strings.TrimPrefix(b.ID, creditPrefix)
		default:
			return nil, fmt.Errorf("balance %s is not a credit", b.ID)
		}
		out = append(out, d)
	}
	return out, nil
}

// costTenant holds the cards that price what usage costs us.
const costTenant = "platform"

// providerCost prices a line at the cost card in effect when it happened: what the provider charges us for it.
// Nothing is debited. A line no cost card prices has no provider cost (empty version and cost): its charge still
// applies, and the missing cost shows in the charge feed rather than stopping the stream.
func providerCost(ctx context.Context, eng Engine, m *contract.Usage) (string, contract.Decimal, error) {
	usage, err := scaled(m.Count)
	if err != nil {
		return "", "", fmt.Errorf("count: %w", err)
	}
	var ec engine.EventCost
	err = eng.Call(ctx, utils.APIerSv1GetCost, &v1.AttrGetCost{Tenant: costTenant, Category: escape(m.Dimension),
		Subject: costSubject(m.Provider, m.Model), AnswerTime: m.OccurredAt.Format(time.RFC3339),
		Destination: utils.MetaAny, Usage: strconv.FormatInt(int64(usage), 10)}, &ec)
	if err != nil && strings.Contains(err.Error(), utils.ErrRatingPlanNotFound.Error()) {
		return "", "", nil
	}
	if err != nil {
		return "", "", fmt.Errorf("%w: %s at the cost cards: %v", errRating, m.LineID, err)
	}
	version := ""
	for _, rf := range ec.RatingFilters {
		if id, ok := rf[utils.RatingPlanID].(string); ok {
			if v, ok := costCardOf(id); ok {
				version = v
			}
		}
	}
	return version, contract.Decimal(strconv.FormatFloat(ec.GetCost(), 'f', MinRoundingDecimals, 64)), nil
}

// costSubject names the engine rating subject of one model across the cost cards: each cost card adds its rating
// plan to it, active from the card's effective time.
func costSubject(provider, model string) string {
	return "cost/" + escape(provider) + "/" + escape(model)
}

// costPlanPrefix starts the rating plan id of a cost card row; the version follows, so a priced line names its card.
const costPlanPrefix = "RPC_"

func costPlanID(version, provider, model, dimension string) string {
	return costPlanPrefix + version + "_" + idOf(provider, model, dimension)
}

// costCardOf returns the cost card version of a rating plan id made by costPlanID.
func costCardOf(planID string) (string, bool) {
	rest, ok := strings.CutPrefix(planID, costPlanPrefix)
	i := strings.LastIndexByte(rest, '_')
	if !ok || i <= 0 {
		return "", false
	}
	return rest[:i], true
}

// applyCredit adds a credit once per id. Top-ups go to the main balance, which never expires and is spent last;
// every other credit is a balance of its own (creditPrefix + credit id), ending at its expiry, weighted by
// spendWeight so the engine debits in the set order.
func applyCredit(ctx context.Context, eng Engine, m *contract.Credit) error {
	value, err := strconv.ParseFloat(string(m.Amount), 64)
	if err != nil {
		return fmt.Errorf("amount: %w", err)
	}
	attr := &v1.AttrTopUpOnce{Tenant: m.Tenant, Account: m.Account, BalanceID: mainBalance, Value: value,
		Key: m.CreditID}
	if m.Source != contract.SourceTopUp {
		attr.BalanceID, attr.Weight = creditPrefix+m.CreditID, spendWeight(m.Source, m.ExpiresAt)
		if m.ExpiresAt != nil {
			attr.ExpiryTime = *m.ExpiresAt
		}
	}
	var reply string
	return eng.Call(ctx, utils.APIerSv1TopUpOnce, attr, &reply)
}

// creditPrefix starts the id of a balance holding one credit other than a top-up.
const creditPrefix = "credit_"

// Spend order, as engine weights (the higher is debited first; the main balance of top-ups has weight 0): plan
// credit first, then credit by soonest expiry, then credit without expiry. Within a tier the sooner expiry weighs
// more; a credit without expiry counts as expiring at noExpiry. Unix seconds stay far below the tier gap, and the
// engine breaks equal weights by balance id, so the order is total.
const (
	planTier   = 4e12
	creditTier = 2e12
	noExpiry   = 1e11 // year 5138
)

func spendWeight(source string, expires *time.Time) float64 {
	tier, at := float64(creditTier), float64(noExpiry)
	if source == contract.SourcePlan {
		tier = planTier
	}
	if expires != nil {
		at = float64(expires.Unix())
	}
	return tier - at
}

// applyAccount creates the account and records its parent, refusing a second level: a parent has no parent and an
// account with children takes none.
func applyAccount(ctx context.Context, eng Engine, parents Parents, m *contract.Account) error {
	if m.Parent != nil {
		grand, err := parents.Parent(ctx, m.Parent.Tenant, m.Parent.Account)
		if err != nil {
			return fmt.Errorf("read parent: %w", err)
		}
		if grand != nil {
			return fmt.Errorf("%w: parent %s/%s has a parent itself", errRefused, m.Parent.Tenant, m.Parent.Account)
		}
		children, err := parents.HasChildren(ctx, m.Tenant, m.Account)
		if err != nil {
			return fmt.Errorf("read children: %w", err)
		}
		if children {
			return fmt.Errorf("%w: account %s/%s is a parent and cannot take one", errRefused, m.Tenant, m.Account)
		}
	}
	var reply string
	if err := eng.Call(ctx, utils.APIerSv1SetAccount, &utils.AttrSetAccount{Tenant: m.Tenant, Account: m.Account},
		&reply); err != nil {
		return err
	}
	return parents.SetParent(ctx, m.Tenant, m.Account, m.Parent)
}

// applyPrices loads each row of a card as its own rating plan and binds it to the card's rating subject for the
// row's model, under the row's dimension.
func applyPrices(ctx context.Context, eng Engine, m *contract.Prices) error {
	tpID := "card_" + idOf(m.Tenant, m.CardVersion)
	for _, row := range m.Rows {
		if err := loadRow(ctx, eng, tpID, m, row); err != nil {
			return fmt.Errorf("%s %s: %w", row.Model, row.Dimension, err)
		}
	}
	return nil
}

func loadRow(ctx context.Context, eng Engine, tpID string, m *contract.Prices, row contract.PriceRow) error {
	unit, err := scaled(row.Unit)
	if err != nil {
		return fmt.Errorf("unit: %w", err)
	}
	price, err := strconv.ParseFloat(string(row.UnitPrice), 64)
	if err != nil {
		return fmt.Errorf("unit_price: %w", err)
	}
	id := idOf(m.Tenant, m.CardVersion, row.Provider, row.Model, row.Dimension)
	planID := "RP_" + id
	profile := &utils.AttrSetRatingProfile{
		Tenant: m.Tenant, Category: escape(row.Dimension), Subject: ratingSubject(m.CardVersion, row.Model),
		Overwrite:             true,
		RatingPlanActivations: []*utils.TPRatingActivation{{ActivationTime: ratingActivation, RatingPlanId: planID}},
	}
	if m.Kind == contract.CardKindCost {
		// one subject per model across cost cards, each card active from its effective time
		planID = costPlanID(m.CardVersion, row.Provider, row.Model, row.Dimension)
		profile = &utils.AttrSetRatingProfile{
			Tenant: m.Tenant, Category: escape(row.Dimension), Subject: costSubject(row.Provider, row.Model),
			RatingPlanActivations: []*utils.TPRatingActivation{{
				ActivationTime: m.EffectiveAt.UTC().Format(time.RFC3339), RatingPlanId: planID}},
		}
	}
	var reply string
	calls := []struct {
		method string
		args   any
	}{
		{utils.APIerSv1SetTPRate, &utils.TPRateRALs{TPid: tpID, ID: "RT_" + id, RateSlots: []*utils.RateSlot{{
			Rate:               price,
			RateUnit:           strconv.FormatInt(int64(unit), 10),
			RateIncrement:      strconv.Itoa(unitScale), // one counted unit
			GroupIntervalStart: "0",
		}}}},
		{utils.APIerSv1SetTPDestinationRate, &utils.TPDestinationRate{TPid: tpID, ID: "DR_" + id,
			DestinationRates: []*utils.DestinationRate{{
				DestinationId: utils.MetaAny, RateId: "RT_" + id,
				RoundingMethod: utils.MetaRoundingMiddle, RoundingDecimals: 12,
			}}}},
		{utils.APIerSv1SetTPRatingPlan, &utils.TPRatingPlan{TPid: tpID, ID: planID,
			RatingPlanBindings: []*utils.TPRatingPlanBinding{{
				DestinationRatesId: "DR_" + id, TimingId: utils.MetaAny, Weight: 10,
			}}}},
		{utils.APIerSv1LoadRatingPlan, &v1.AttrLoadRatingPlan{TPid: tpID, RatingPlanId: planID}},
	}
	for _, c := range calls {
		if err := eng.Call(ctx, c.method, c.args, &reply); err != nil {
			return fmt.Errorf("%s: %w", c.method, err)
		}
	}
	if m.Kind == contract.CardKindCost {
		// the profile keeps every card's activation, so a replayed card must not add its own twice
		var rp engine.RatingProfile
		err := eng.Call(ctx, utils.APIerSv1GetRatingProfile, &utils.AttrGetRatingProfile{Tenant: m.Tenant,
			Category: profile.Category, Subject: profile.Subject}, &rp)
		if err != nil && err.Error() != utils.ErrNotFound.Error() {
			return fmt.Errorf("%s: %w", utils.APIerSv1GetRatingProfile, err)
		}
		for _, a := range rp.RatingPlanActivations {
			if a.RatingPlanId == planID {
				return nil
			}
		}
	}
	if err := eng.Call(ctx, utils.APIerSv1SetRatingProfile, profile, &reply); err != nil {
		return fmt.Errorf("%s: %w", utils.APIerSv1SetRatingProfile, err)
	}
	return nil
}

// scaled turns a decimal count of units into engine usage, refusing more than six decimals.
func scaled(d contract.Decimal) (time.Duration, error) {
	r, ok := new(big.Rat).SetString(string(d))
	if !ok {
		return 0, fmt.Errorf("%q is not a decimal", d)
	}
	r.Mul(r, new(big.Rat).SetInt64(unitScale))
	if !r.IsInt() {
		return 0, fmt.Errorf("%q has more than six decimals", d)
	}
	if !r.Num().IsInt64() {
		return 0, fmt.Errorf("%q is too large", d)
	}
	return time.Duration(r.Num().Int64()), nil
}

// ratingSubject names the engine rating subject of one model on one card. A version is immutable, so the
// engine's cached rating plans never go stale.
func ratingSubject(cardVersion, model string) string {
	return escape(cardVersion) + "/" + escape(model)
}

// escape keeps the engine's key separator out of names it builds keys from.
func escape(s string) string {
	return strings.NewReplacer("%", "%25", "/", "%2F", utils.ConcatenatedKeySep, "%3A").Replace(s)
}

// lineCGRID is the engine's id of a usage line; the account's money record for it is keyed by this id.
func lineCGRID(lineID string) string { return utils.Sha1(lineID) }

// idOf names engine tariff objects after the parts that make them unique.
func idOf(parts ...string) string {
	h := sha1.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:20]
}

// MinRoundingDecimals is the fewest decimals the engine may keep: it rounds each counted unit's cost, and a token
// can cost a few tenths of a millionth.
const MinRoundingDecimals = 9

// CheckEngine refuses an engine that would round the cost of a counted unit away.
func CheckEngine(ctx context.Context, eng Engine) error {
	var general map[string]any
	if err := eng.Call(ctx, utils.ConfigSv1GetConfig,
		&config.SectionWithAPIOpts{Section: config.GENERAL_JSN}, &general); err != nil {
		return fmt.Errorf("read engine config: %w", err)
	}
	section, _ := general[config.GENERAL_JSN].(map[string]any)
	decimals, err := utils.IfaceAsTInt64(section[utils.RoundingDecimalsCfg])
	if err != nil {
		return fmt.Errorf("engine rounding decimals: %w", err)
	}
	if decimals < MinRoundingDecimals {
		return fmt.Errorf("engine keeps %d decimals, want at least %d (general.rounding_decimals)", decimals,
			MinRoundingDecimals)
	}
	return nil
}
