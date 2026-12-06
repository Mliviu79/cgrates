// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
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

// state is what the holder keeps beside the engine's money.
type state struct {
	Parents    Parents
	Allowances Allowances
}

// apply hands one decoded message to the engine. Applying a message again changes no money.
// It returns the charges a usage line made, to be published once the message is applied.
func apply(ctx context.Context, eng Engine, st state, msg any) ([]contract.Charge, error) {
	parents := st.Parents
	switch m := msg.(type) {
	case *contract.Usage:
		return applyUsage(ctx, eng, st, m)
	case *contract.Allowance:
		return nil, st.Allowances.Add(ctx, *m)
	case *contract.TopUp:
		return nil, applyTopUp(ctx, eng, m)
	case *contract.Account:
		return nil, applyAccount(ctx, eng, parents, m)
	case *contract.Prices:
		if m.Kind == contract.CardKindCost && m.Tenant != costTenant {
			return nil, fmt.Errorf("%w: cost card %s on tenant %s: cost cards belong to %s", errRefused,
				m.CardVersion, m.Tenant, costTenant)
		}
		return nil, applyPrices(ctx, eng, m)
	case *contract.CallAnswered, *contract.CallEnded:
		return nil, nil // they drive the credit state, which the usage lines settle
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

// applyUsage charges the account at its card and, when the account has a parent, the parent at the wholesale card.
// Each charge has its own key, so a replay redoes only the one that is missing.
func applyUsage(ctx context.Context, eng Engine, st state, m *contract.Usage) ([]contract.Charge, error) {
	parent, err := st.Parents.Parent(ctx, m.Tenant, m.Account)
	if err != nil {
		return nil, fmt.Errorf("read parent: %w", err)
	}
	if parent != nil && m.WholesaleCardVersion == "" {
		return nil, fmt.Errorf("%w: %s: account %s/%s has a parent and the line has no wholesale_card_version",
			errRefused, m.LineID, m.Tenant, m.Account)
	}
	owns, err := chargeOwn(ctx, eng, st, m)
	if err != nil {
		return nil, err
	}
	// the provider cost goes on the charge to the account that pays us: the platform's margin is read there, and a
	// reseller's own tenant never carries what the line cost us
	ours := &owns[0]
	if parent != nil {
		bill := m.WholesaleBill
		if bill == "" {
			bill = m.Bill
		}
		wholesale, err := charge(ctx, eng, m, parent.Tenant, parent.Account, m.WholesaleCardVersion,
			m.LineID+wholesaleSuffix, bill)
		if err != nil {
			return nil, err
		}
		wholesale.Layer = contract.LayerWholesale
		owns = append(owns, wholesale)
		ours = &owns[len(owns)-1]
	}
	if m.KeyOwner == contract.KeyOwnerPlatform && m.Dimension != contract.DimensionCallSeconds {
		version, cost, err := providerCost(ctx, eng, m)
		if err != nil {
			return nil, err
		}
		ours.CostCardVersion, ours.ProviderCost = version, cost
	}
	return owns, nil
}

// chargeOwn charges the account's own layer. A charged call-second line paid with our key first uses the
// account's included seconds for its role: that part is only priced (key line/included), the rest is charged.
func chargeOwn(ctx context.Context, eng Engine, st state, m *contract.Usage) ([]contract.Charge, error) {
	if m.Dimension != contract.DimensionCallSeconds || m.Bill != contract.BillCharge ||
		m.KeyOwner != contract.KeyOwnerPlatform {
		own, err := charge(ctx, eng, m, m.Tenant, m.Account, m.CardVersion, m.LineID, m.Bill)
		own.Layer = contract.LayerOwn
		return []contract.Charge{own}, err
	}
	units, err := scaled(m.Count)
	if err != nil {
		return nil, fmt.Errorf("count: %w", err)
	}
	covered, err := st.Allowances.Cover(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account}, m.Role,
		m.OccurredAt, m.LineID, int64(units))
	if err != nil {
		return nil, fmt.Errorf("use included seconds: %w", err)
	}
	var out []contract.Charge
	if covered > 0 {
		part := *m
		part.Count = unscaled(covered)
		inc, err := charge(ctx, eng, &part, m.Tenant, m.Account, m.CardVersion, m.LineID+includedSuffix,
			contract.BillRate)
		if err != nil {
			return nil, err
		}
		inc.Layer, inc.Included = contract.LayerOwn, true
		out = append(out, inc)
	}
	if rest := int64(units) - covered; rest > 0 || covered == 0 {
		part := *m
		part.Count = unscaled(rest)
		own, err := charge(ctx, eng, &part, m.Tenant, m.Account, m.CardVersion, m.LineID, m.Bill)
		if err != nil {
			return nil, err
		}
		own.Layer = contract.LayerOwn
		out = append(out, own)
	}
	return out, nil
}

// includedSuffix tells the part of a line that included seconds covered.
const includedSuffix = "/included"

// unscaled writes scaled units back as a decimal count.
func unscaled(units int64) contract.Decimal {
	r := new(big.Rat).SetFrac64(units, unitScale)
	s := r.FloatString(6)
	s = strings.TrimRight(strings.TrimRight(s, "0"), ".")
	if s == "" || s == "-" {
		s = "0"
	}
	return contract.Decimal(s)
}

// charge prices a line for an account at a card and, when bill is charge and the line is paid with our key, takes
// the price from the account; otherwise the line is only rated.
func charge(ctx context.Context, eng Engine, m *contract.Usage, tenant, account, cardVersion, key string,
	bill contract.Bill) (contract.Charge, error) {
	usage, err := scaled(m.Count)
	if err != nil {
		return contract.Charge{}, fmt.Errorf("count: %w", err)
	}
	billed := bill == contract.BillCharge && m.KeyOwner == contract.KeyOwnerPlatform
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
		return contract.Charge{}, err
	}
	if len(out) == 0 {
		return contract.Charge{}, fmt.Errorf("%w: %s: no rated event", errRating, key)
	}
	var total float64
	for _, ev := range out {
		cost, err := utils.IfaceAsFloat64(ev.Event[utils.Cost])
		if err != nil || cost < 0 {
			return contract.Charge{}, fmt.Errorf("%w: %s: %v", errRating, key, ev.Event[utils.ExtraInfo])
		}
		total += cost
	}
	return contract.Charge{V: contract.Version, Key: key, LineID: m.LineID, CallID: m.CallID, Tenant: tenant,
		Account: account, OrgID: m.OrgID, CampaignID: m.CampaignID, OccurredAt: m.OccurredAt, Role: m.Role,
		Provider: m.Provider, Model: m.Model, Dimension: m.Dimension, Count: m.Count, KeyOwner: m.KeyOwner,
		CardVersion: cardVersion, Billed: billed,
		Cost: contract.Decimal(strconv.FormatFloat(total, 'f', MinRoundingDecimals, 64))}, nil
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
		Subject: costSubject(m.Model), AnswerTime: m.OccurredAt.Format(time.RFC3339),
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
func costSubject(model string) string { return "cost/" + escape(model) }

// costPlanPrefix starts the rating plan id of a cost card row; the version follows, so a priced line names its card.
const costPlanPrefix = "RPC_"

func costPlanID(version, model, dimension string) string {
	return costPlanPrefix + version + "_" + idOf(model, dimension)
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

func applyTopUp(ctx context.Context, eng Engine, m *contract.TopUp) error {
	value, err := strconv.ParseFloat(string(m.Amount), 64)
	if err != nil {
		return fmt.Errorf("amount: %w", err)
	}
	var reply string
	return eng.Call(ctx, utils.APIerSv1TopUpOnce, &v1.AttrTopUpOnce{
		Tenant: m.Tenant, Account: m.Account, BalanceID: mainBalance, Value: value, Key: m.TopUpID,
	}, &reply)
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
	id := idOf(m.Tenant, m.CardVersion, row.Model, row.Dimension)
	planID := "RP_" + id
	profile := &utils.AttrSetRatingProfile{
		Tenant: m.Tenant, Category: escape(row.Dimension), Subject: ratingSubject(m.CardVersion, row.Model),
		Overwrite:             true,
		RatingPlanActivations: []*utils.TPRatingActivation{{ActivationTime: ratingActivation, RatingPlanId: planID}},
	}
	if m.Kind == contract.CardKindCost {
		// one subject per model across cost cards, each card active from its effective time
		planID = costPlanID(m.CardVersion, row.Model, row.Dimension)
		profile = &utils.AttrSetRatingProfile{
			Tenant: m.Tenant, Category: escape(row.Dimension), Subject: costSubject(row.Model),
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
