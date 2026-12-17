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
	"log/slog"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/birpc"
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

// ratingActivation activates every sheet's rating plans from the start: a call's sheets are chosen when it is
// answered, never by the engine's clock.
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

// noAccount tells whether the engine's answer says the line's account does not exist: no account message created it.
// Retrying cannot help and would hold up every message behind the line, so the line is refused and kept.
func noAccount(v any) bool {
	return strings.Contains(fmt.Sprint(v), utils.ErrAccountNotFound.Error())
}

// noPrice tells whether the engine's answer says the card has no rating plan for the line.
func noPrice(v any) bool {
	return strings.Contains(fmt.Sprint(v), utils.ErrRatingPlanNotFound.Error())
}

// idReused tells whether the engine's answer says the request reuses an id it has a money record of with other
// content (the same line, credit or withdrawal sent again changed), or that the record's result was altered since it
// was written. It is neither charged again nor taken as the earlier one, so the line is refused and kept for an
// operator.
func idReused(v any) bool {
	s := fmt.Sprint(v)
	return strings.Contains(s, utils.ErrIDReused.Error()) || strings.Contains(s, utils.ErrMoneyRecordAltered.Error())
}

// state is what the holder keeps beside the engine's money.
type state struct {
	Parents Parents
	// Settings holds each account's billing method, from its account messages.
	Settings SettingsReader
	// Calls joins each call's duration with the models it used.
	Calls CallLines
	// Cards keeps calls' stamps and the sheets their models are priced at.
	Cards Cards
	// Sheets asks what a card charges for a model.
	Sheets Sheets
	// Limits tells how much of a line was past its metric's limits; nil charges nothing past them.
	Limits Limits
	// Log tells of the usage that moved no money because no card prices it; nil logs nothing.
	Log *slog.Logger
	// Now is when a line is applied: a tiered row counts it in the billing cycle holding it.
	Now func() time.Time
	// Unpriced collects a notice for each usage line no card priced, published once the message is applied; nil
	// keeps none.
	Unpriced *[]contract.Notice
	// Waits is set when a usage line waits for its call's answer; Released collects the waiting lines a call's
	// answer or end applied. The credit states hear of each line when it is applied, not when it waits. nil keeps
	// none.
	Waits    *bool
	Released *[]contract.Usage
	// Taken collects every charge made, in order, including one whose line was then refused for another payer or
	// place: a refused message's money already taken is published, never dropped (partially applied). nil keeps none.
	Taken *[]contract.Charge
	// Money collects, for each account the message debited, the account as its last debit left it, nil once one of
	// its debits did not leave it known (answered from an earlier request's money record): the credit then reads the
	// balance from the engine. nil keeps none.
	Money Debited
}

// debited records what a debit left an account with: known, or nil when the debit did not tell.
func (s state) debited(ref contract.AccountRef, known Money) {
	if s.Money == nil {
		return
	}
	if prev, ok := s.Money[ref]; ok && prev == nil {
		return // an earlier debit of this message left it unknown
	}
	s.Money[ref] = known
}

// took records a charge made.
func (st state) took(c contract.Charge) {
	if st.Taken != nil {
		*st.Taken = append(*st.Taken, c)
	}
}

// takenSince returns the charges made since the first n.
func (st state) takenSince(n int) []contract.Charge {
	if st.Taken == nil || len(*st.Taken) <= n {
		return nil
	}
	return slices.Clone((*st.Taken)[n:])
}

// tookMoney tells whether a charge made since the first n took money (Billed), not only rated a line.
func (st state) tookMoney(n int) bool {
	for _, c := range st.takenSince(n) {
		if c.Billed {
			return true
		}
	}
	return false
}

// takenCount is how many charges were made so far.
func (st state) takenCount() int {
	if st.Taken == nil {
		return 0
	}
	return len(*st.Taken)
}

// partiallyApplied tells of a line refused after some of its charges were made: what it names was taken and is
// published; the rest never is.
func partiallyApplied(m *contract.Usage, taken []contract.Charge, reason error, at time.Time) contract.Notice {
	keys := make([]string, len(taken))
	for i, c := range taken {
		keys[i] = c.Key
	}
	return contract.Notice{V: contract.Version, Tenant: m.Tenant, Account: m.Account,
		Kind: contract.NoticePartiallyApplied, CallID: m.CallID, Line: m.LineID, Provider: m.Provider, Model: m.Model,
		Dimension: m.Dimension, Reason: reason.Error(), Charges: keys, At: at}
}

// Limits counts a usage line against its account's limits, once however often it is counted, and says how much of it
// was past them: the most past any one of them.
type Limits interface {
	// first says the line was never applied before (Cards.Applied): what it was past them is what counting it
	// finds, with nothing kept from an earlier count to read back.
	Count(ctx context.Context, u contract.Usage, first bool) (float64, error)
}

// SettingsReader reads an account's settings; nil when the holder has none.
type SettingsReader interface {
	Settings(ctx context.Context, a contract.AccountRef) (*Settings, error)
	// Calls are the calls under way, which tell whether a new call comes past its account's lines.
	Calls(ctx context.Context) ([]Call, error)
}

// apply hands one decoded message to the engine. Applying a message again changes no money.
// It returns the charges a usage line made, to be published once the message is applied. A credit goes through
// applyCredit, which returns what it filled.
func apply(ctx context.Context, eng Engine, st state, msg any) ([]contract.Charge, error) {
	switch m := msg.(type) {
	case *contract.Usage:
		if m.CallID == "" {
			return applyCallless(ctx, eng, st, m)
		}
		ready, err := stampUsage(ctx, eng, st, m)
		if err != nil {
			return nil, err
		}
		if !ready {
			if st.Waits != nil {
				*st.Waits = true
			}
			if err := st.Calls.Pend(ctx, *m, pricing{st: st}.now()); err != nil {
				return nil, fmt.Errorf("keep line %s until its call is answered: %w", m.LineID, err)
			}
			return nil, nil
		}
		return applyUsage(ctx, eng, st, m)
	case *contract.Withdrawal:
		return nil, applyWithdrawal(ctx, eng, m)
	case *contract.Account:
		return nil, applyAccount(ctx, eng, st.Parents, m)
	case *contract.CallAnswered:
		// the answer drives the credit state, which the usage lines settle; its stamp prices them, those that came
		// before it included
		if err := stampAnswered(ctx, eng, st, m); err != nil {
			return nil, err
		}
		return release(ctx, eng, st, m.CallID)
	case *contract.CallEnded:
		return endCall(ctx, eng, st, m)
	default:
		return nil, fmt.Errorf("no engine call for %T", msg)
	}
}

// endCall stamps a call that ended unanswered at its earliest waiting line and applies its lines; a later line takes
// that stamp, or makes it if none came before. A call that ended answered but whose answer has not come keeps its
// lines waiting for it.
func endCall(ctx context.Context, eng Engine, st state, m *contract.CallEnded) ([]contract.Charge, error) {
	if m.Answered {
		return nil, nil
	}
	if err := st.Calls.EndUnanswered(ctx, m.CallID); err != nil {
		return nil, fmt.Errorf("record the end of call %s: %w", m.CallID, err)
	}
	stamp, err := st.Cards.Stamped(ctx, m.CallID)
	if err != nil || stamp != nil {
		if err != nil {
			return nil, fmt.Errorf("read the stamp of call %s: %w", m.CallID, err)
		}
		return release(ctx, eng, st, m.CallID)
	}
	lines, err := st.Calls.Pending(ctx, m.CallID)
	if err != nil || len(lines) == 0 {
		return nil, err
	}
	first := lines[0]
	if _, err := stampOf(ctx, eng, st, first.OccurredAt, first.Tenant, first.Account, m.CallID, "",
		first.WholesaleCardVersion, "", "", nil); err != nil {
		return nil, err
	}
	return release(ctx, eng, st, m.CallID)
}

// release applies the lines that waited for the call's stamp, earliest first, and collects them in st.Released, to
// be let go (CallLines.Release) once the credit states heard of them. Applying a line again changes no money, so a
// release cut short is applied again with the message that made it.
func release(ctx context.Context, eng Engine, st state, callID string) ([]contract.Charge, error) {
	lines, err := st.Calls.Pending(ctx, callID)
	if err != nil {
		return nil, fmt.Errorf("read the waiting lines of call %s: %w", callID, err)
	}
	var out []contract.Charge
	for i := range lines {
		line := &lines[i]
		if _, err := stampUsage(ctx, eng, st, line); err != nil {
			return nil, err
		}
		before := st.takenCount()
		charges, err := applyUsage(ctx, eng, st, line)
		if errors.Is(err, errRefused) {
			// one refused line must not hold up the call's others or the answer that released it. It is told, like a
			// line no card prices; what it took before the refusal is published with the answer's charges
			if taken := st.takenSince(before); st.tookMoney(before) {
				out = append(out, taken...)
				if st.Unpriced != nil {
					*st.Unpriced = append(*st.Unpriced, partiallyApplied(line, taken, err, pricing{st: st}.now().UTC()))
				}
			} else {
				unpriced(ctx, st, line, err)
			}
		} else if err != nil {
			return nil, err
		}
		out = append(out, charges...)
		if st.Released != nil {
			*st.Released = append(*st.Released, *line)
		}
	}
	return out, nil
}

// applyCallless prices a line of no call at the cards its accounts were on when it occurred: it is stamped alone,
// under its own key (stampKey), so a replay prices it the same. It has no call to wait for and adds no per-minute item.
func applyCallless(ctx context.Context, eng Engine, st state, m *contract.Usage) ([]contract.Charge, error) {
	s, err := stampOf(ctx, eng, st, m.OccurredAt, m.Tenant, m.Account, stampKey(m), m.CardVersion,
		m.WholesaleCardVersion, "", "", nil)
	if err != nil {
		return nil, err
	}
	m.CardVersion, m.WholesaleCardVersion = s.Card, s.WholesaleCard
	return applyUsage(ctx, eng, st, m)
}

// stampKey is what a line's stamp and sheets are kept under: its call, or for a line of no call the line itself.
func stampKey(m *contract.Usage) string {
	if m.CallID != "" {
		return m.CallID
	}
	return "line:" + m.LineID
}

// usageFlags rate and debit a line; the engine's cdrs.store_cdrs says whether it keeps the rated record in its
// StorDB. The account's money records answer a repeat, so a record kept from before a Redis crash never undoes the
// replay's charge (engine/cdrs.go).
var usageFlags = []string{
	utils.MetaRALs, utils.MetaReprocess,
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
// billing method says. A call reports its duration once (dimension call_seconds, priced at the per-minute row of the
// seller's own model) and its usage per model. The duration at that row is the base and is charged under either
// method. Per minute, the duration is also charged at the per-minute row of each model the call used (key
// <duration line>/<role>/<model>), and the usage is only priced; per usage, the usage is charged and the models'
// per-minute items only priced. Either way both are priced, so the methods can be compared on real calls. Only
// lines paid with the seller's key take money. The seller's other own items (contract.RoleBase) are charged under
// either method too.
// The part of a line past its metric's limits is charged a second time at the card's burst price (limitBurstOf).
func applyUsage(ctx context.Context, eng Engine, st state, m *contract.Usage) ([]contract.Charge, error) {
	pr := pricing{eng: eng, st: st, callID: stampKey(m), at: m.OccurredAt, lineStart: st.takenCount()}
	stamp, err := st.Cards.Stamped(ctx, stampKey(m))
	if err != nil {
		return nil, fmt.Errorf("read the stamp of %s: %w", stampKey(m), err)
	}
	if stamp != nil && !stamp.At.IsZero() {
		pr.at = stamp.At
	}
	// the line's money is taken as of when it was first applied: its processed time, never its usage time nor when it
	// reached billing, and the same on a retry or a replay. The engine's money records know a repeat by the line's id,
	// never by this time
	if pr.applied, pr.first, err = st.Cards.Applied(ctx, stampKey(m), m.LineID,
		pr.now().UTC().Truncate(time.Second)); err != nil {
		return nil, fmt.Errorf("record when line %s was applied: %w", m.LineID, err)
	}
	out, err := applyLine(ctx, pr, m)
	if err != nil {
		return nil, err
	}
	burst, err := limitBurstOf(ctx, pr, m)
	if err != nil {
		return nil, err
	}
	return append(out, burst...), nil
}

// applyLine charges a line at its own dimension, and the items it brings (a burst call's premium, its models'
// minutes, the provider's cost).
func applyLine(ctx context.Context, pr pricing, m *contract.Usage) ([]contract.Charge, error) {
	st := pr.st
	payers, err := payersOf(ctx, st, m)
	if err != nil {
		return nil, err
	}
	if m.Dimension == contract.DimensionCallSeconds {
		duration, err := st.Calls.Duration(ctx, *m)
		if err != nil {
			return nil, fmt.Errorf("record the call's duration: %w", err)
		}
		out, err := chargeItem(ctx, pr, payers, m, m.LineID, anyMethod)
		if err != nil {
			return nil, err
		}
		burst, err := burstOf(ctx, pr, m)
		if err != nil {
			return nil, err
		}
		out = append(out, burst...)
		models, err := st.Calls.Models(ctx, m.CallID)
		if err != nil {
			return nil, fmt.Errorf("read the call's models: %w", err)
		}
		for _, model := range models {
			charges, err := chargeMinutes(ctx, pr, payers, &duration, &model)
			if err != nil {
				return nil, err
			}
			out = append(out, charges...)
		}
		return out, nil
	}
	if m.Role == contract.RoleBase {
		return baseItem(ctx, pr, payers, m)
	}
	out, err := chargeItem(ctx, pr, payers, m, m.LineID, contract.MethodUsage)
	if errors.Is(err, errNoPrice) {
		// a dimension the card does not price moves no money: providers report more of their usage than a card
		// needs to price, and one unpriced dimension must not hold up every line behind it. It is told, so a model
		// the catalogue lacks is not charged nothing unseen.
		unpriced(ctx, st, m, err)
		err = nil
	}
	if err != nil {
		return nil, err
	}
	if m.KeyOwner == contract.KeyOwnerSeller && len(out) == len(payers) {
		// the provider cost goes on the charge to the topmost payer, the account of the tenant whose key paid the
		// provider: its margin is read there, and a child tenant never carries what the line cost its parent; a
		// dimension with no base price has no known cost. The catalogue's cost is the same at every card, so that
		// payer's sheet tells it.
		p, err := pr.sheet(ctx, payers[len(payers)-1], m)
		if err != nil {
			return nil, err
		}
		ours := &out[len(out)-1]
		if ours.ProviderCost, ours.CostFrom, err = providerCost(ctx, pr, payers[len(payers)-1], p.sheet, m,
			ours.Key); err != nil {
			return nil, err
		}
	}
	if m.CallID == "" { // no call, so no duration to price the model's minutes at
		return out, nil
	}
	duration, err := st.Calls.Model(ctx, *m)
	if err != nil {
		return nil, fmt.Errorf("record the call's model: %w", err)
	}
	if duration != nil {
		charges, err := chargeMinutes(ctx, pr, payers, duration, m)
		if err != nil {
			return nil, err
		}
		out = append(out, charges...)
	}
	return out, nil
}

// unpriced tells of a usage line that moved no money: logged, and a usage_unpriced notice once the message is
// applied.
func unpriced(ctx context.Context, st state, m *contract.Usage, reason error) {
	if st.Log != nil {
		st.Log.WarnContext(ctx, "usage line not priced", "line", m.LineID, "provider", m.Provider, "model", m.Model,
			"dimension", m.Dimension, "key_owner", m.KeyOwner, "reason", reason.Error())
	}
	if st.Unpriced != nil {
		*st.Unpriced = append(*st.Unpriced, contract.Notice{V: contract.Version, Tenant: m.Tenant,
			Account: m.Account, Kind: contract.NoticeUsageUnpriced, Line: m.LineID, Provider: m.Provider,
			Model: m.Model, Dimension: m.Dimension, Reason: reason.Error(), At: pricing{st: st}.now().UTC()})
	}
}

// baseItem charges one of the seller's own items (RoleBase) other than the call's duration, a transfer or a stored
// recording's seconds, under either billing method. It is no model's usage, so it adds no per-minute item, and has no
// provider cost. A card with no row for it moves no money and is told (usage_unpriced), as an unpriced model line is:
// a seller's own measure must never vanish unseen.
func baseItem(ctx context.Context, pr pricing, payers []payer, m *contract.Usage) ([]contract.Charge, error) {
	out, err := chargeItem(ctx, pr, payers, m, m.LineID, anyMethod)
	if errors.Is(err, errNoPrice) {
		unpriced(ctx, pr.st, m, err)
		return out, nil
	}
	return out, err
}

// burstOf charges a burst call's duration a second time as dimension burst_seconds (key <duration line>/burst), under
// either billing method: the premium for a call past the plan's lines. A card with no burst_seconds row adds nothing.
func burstOf(ctx context.Context, pr pricing, m *contract.Usage) ([]contract.Charge, error) {
	st := pr.st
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
	out, err := chargeItem(ctx, pr, payers, &item, item.LineID, anyMethod)
	if errors.Is(err, errNoPrice) {
		unpriced(ctx, st, &item, err)
		return out, nil
	}
	return out, err
}

// limitBurstOf counts a line against its metric's limits (Limits.Count) once it is priced, so a refused line is never
// counted, and charges the part past them a second time, as dimension
// contract.BurstDimension (key <line>/limit), at the account's own card: its burst price of the metric. The limits are
// the account's plan, so a parent's wholesale card never charges it, and it is the seller's charge whoever's key
// paid the provider. A card with no burst price for the metric adds nothing and is told (usage_unpriced).
func limitBurstOf(ctx context.Context, pr pricing, m *contract.Usage) ([]contract.Charge, error) {
	if pr.st.Limits == nil {
		return nil, nil
	}
	beyond, err := pr.st.Limits.Count(ctx, *m, pr.first)
	if err != nil {
		return nil, fmt.Errorf("count line %s against its limits: %w", m.LineID, err)
	}
	if beyond <= 0 {
		return nil, nil
	}
	payers, err := payersOf(ctx, pr.st, m)
	if err != nil {
		return nil, err
	}
	item := *m
	item.Dimension, item.LineID = contract.BurstDimension(m.Dimension), m.LineID+"/limit"
	item.KeyOwner, item.Count = contract.KeyOwnerSeller, contract.Decimal(strconv.FormatFloat(
		math.Round(beyond*unitScale)/unitScale, 'f', -1, 64))
	out, err := chargeItem(ctx, pr, payers[:1], &item, item.LineID, anyMethod)
	if errors.Is(err, errNoPrice) {
		unpriced(ctx, pr.st, &item, err)
		return out, nil
	}
	return out, err
}

// payersOf returns the account and, when it had one at its call's stamp, that parent at the wholesale card: a line
// of a call made while the account was linked charges the parent however late it comes.
func payersOf(ctx context.Context, st state, m *contract.Usage) ([]payer, error) {
	own, err := methodOf(ctx, st, contract.AccountRef{Tenant: m.Tenant, Account: m.Account})
	if err != nil {
		return nil, err
	}
	out := []payer{{contract.LayerOwn, m.Tenant, m.Account, m.CardVersion, own, ""}}
	parent, err := stampedParent(ctx, st, m)
	if err != nil {
		return nil, err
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

// stampedParent is the parent the line's call (or the line, of no call) was stamped with. A stamp made before stamps named the parent and
// with a wholesale card is the account's parent now.
func stampedParent(ctx context.Context, st state, m *contract.Usage) (*contract.AccountRef, error) {
	s, err := st.Cards.Stamped(ctx, stampKey(m))
	if err != nil {
		return nil, fmt.Errorf("read the stamp of %s: %w", stampKey(m), err)
	}
	if s == nil {
		return nil, fmt.Errorf("%w: %s: %s has no stamp", errRefused, m.LineID, stampKey(m))
	}
	if s.Parent != nil || s.WholesaleCard == "" {
		return s.Parent, nil
	}
	parent, err := st.Parents.Parent(ctx, m.Tenant, m.Account)
	if err != nil {
		return nil, fmt.Errorf("read parent: %w", err)
	}
	return parent, nil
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

// anyMethod marks an item every billing method takes money for: the seller's own items (contract.RoleBase).
const anyMethod = ""

// chargeItem prices one item for every payer, taking money from those whose method is the item's.
// A payer whose card has no price for the item (errNoPrice) after money was taken for an earlier payer, or for an
// earlier place of its own, returns the charges made with the error: the caller tells the item unpriced and keeps
// them, as money taken is never dropped.
func chargeItem(ctx context.Context, pr pricing, payers []payer, m *contract.Usage, key,
	itemMethod string) ([]contract.Charge, error) {
	out := make([]contract.Charge, 0, len(payers))
	for _, p := range payers {
		bill := itemMethod == anyMethod || p.method == itemMethod
		c, err := charge(ctx, pr, m, p, key+p.keySuffix, bill)
		if c.Key != "" {
			out = append(out, c)
		}
		if errors.Is(err, errNoPrice) && len(out) > 0 {
			return out, err
		}
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// chargeMinutes prices the call's duration at a model's per-minute row, once per call and model (the key). The
// model's line says who paid for it: a model on the tenant's own key adds nothing to take. The card decides what a
// minute of each model costs: a model it has no per-minute row for (a carrier's seconds, say) adds nothing.
func chargeMinutes(ctx context.Context, pr pricing, payers []payer, duration,
	model *contract.Usage) ([]contract.Charge, error) {
	item := *duration
	item.Role, item.Provider, item.Model, item.KeyOwner = model.Role, model.Provider, model.Model, model.KeyOwner
	out := make([]contract.Charge, 0, len(payers))
	for _, p := range payers {
		bill := p.method == contract.MethodMinute
		c, err := charge(ctx, pr, &item, p, duration.LineID+"/"+model.Role+"/"+model.Model+p.keySuffix, bill)
		if errors.Is(err, errNoPrice) {
			if c.Key != "" { // places taken before the price went missing: kept
				out = append(out, c)
			}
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

// pricing reads a call's prices: each model's sheet at a card, as the prices stood when the call was answered.
type pricing struct {
	eng    Engine
	st     state
	callID string
	at     time.Time
	// applied is when the line is applied: what it spends is the credit spendable then, and its charges say so.
	applied time.Time
	// first is true when the line is applied for the first time (Cards.Applied), not retried nor replayed.
	first bool
	// lineStart is how many charges the message made before this line (state.Taken).
	lineStart int
}

// now is when the line is applied.
func (pr pricing) now() time.Time {
	if pr.st.Now == nil {
		return time.Now()
	}
	return pr.st.Now()
}

// sheet is the call's sheet of the line's model at the payer's card.
func (pr pricing) sheet(ctx context.Context, p payer, m *contract.Usage) (priced, error) {
	return sheetFor(ctx, pr.eng, pr.st, pr.callID, pr.at, p.tenant, p.card, m.Provider, m.Model)
}

// charge prices a line for a payer at the call's sheet of the line's model and, when bill is set and the line is paid
// with the seller's key, takes the price from the account; otherwise the line is only rated. Every row rates the
// amount its accumulation says the line adds (tiers.go): a unit row's is the call's running total (callTotal), so a
// call's measured quantity costs the same however it is split into lines. A dimension the sheet has no price for is
// errNoPrice. A sheet the engine lost is loaded again.
func charge(ctx context.Context, pr pricing, m *contract.Usage, p payer, key string,
	bill bool) (contract.Charge, error) {
	billed := bill && m.KeyOwner == contract.KeyOwnerSeller
	// the sheet is known first (held in process), so the charge's record and its accumulation are read together; a
	// sheet that cannot price the line is told only after a refusal kept for the charge, as before
	sheet, sheetErr := pr.sheet(ctx, p, m)
	var tiered *contract.SheetRow
	if sheetErr == nil {
		if row, ok := sheet.rowOf(m.Dimension); ok {
			total := callTotal(row)
			tiered = &total
		}
	}
	earlier, err := chargedBefore(ctx, pr, m, p, key, billed, tiered)
	if err != nil {
		return contract.Charge{}, err
	}
	if earlier.done != nil && earlier.done.Refused != "" {
		err := fmt.Errorf("%w: %s: refused before, for good: %s", errRefused, key, earlier.done.Refused)
		if t := earlier.done.Taken; t != nil {
			if r, ok := pr.eng.(*ratedEngine); ok {
				r.keep(keptRecords(earlier.done.Rated))
			}
			pr.st.took(*t)
			if t.Billed { // money taken by an earlier attempt, told by no answer now: the balance is read again
				pr.st.debited(contract.AccountRef{Tenant: t.Tenant, Account: t.Account}, nil)
			}
			return *t, err
		}
		return contract.Charge{}, err
	}
	if sheetErr != nil {
		return contract.Charge{}, sheetErr
	}
	row, ok := sheet.rowOf(m.Dimension)
	if !ok {
		return contract.Charge{}, fmt.Errorf("%w: %s: card %s has no %s price for %s/%s", errNoPrice, key, p.card,
			m.Dimension, m.Provider, m.Model)
	}
	amount, adjustment, count, err := accrue(ctx, pr, p, m, callTotal(row), key, billed, earlier)
	if err != nil {
		return contract.Charge{}, err
	}
	parts, err := amountParts(amount)
	if err != nil {
		return contract.Charge{}, fmt.Errorf("%w: %s: %v", errRefused, key, err)
	}
	recorded := 0 // the rated records kept before this charge's
	if r, ok := pr.eng.(*ratedEngine); ok {
		recorded = len(r.taken())
	}
	ref := contract.AccountRef{Tenant: p.tenant, Account: p.account}
	debited := func(known Money) { pr.st.debited(ref, known) }
	c, err := rate(ctx, pr.eng, m, parts, p.tenant, p.account, sheet.id, key, pr.applied, bill, debited)
	if errors.Is(err, errNoPrice) {
		if err := loadSheet(ctx, pr.eng, p.tenant, sheet.id, sheet.sheet); err != nil {
			return contract.Charge{}, err
		}
		c, err = rate(ctx, pr.eng, m, parts, p.tenant, p.account, sheet.id, key, pr.applied, bill, debited)
	}
	c.CardVersion = p.card
	c.Layer = p.layer
	if err != nil && errors.Is(err, errRefused) {
		if c.Key != "" {
			c.Partial = true
			pr.st.took(c)
		}
		// after money was taken for the line (an earlier payer or place), the refusal is its outcome for good: the
		// same line sent again is refused again, never charged for what it was refused
		if pr.st.tookMoney(pr.lineStart) {
			refusal := Accrual{Hash: earlier.hash, Refused: err.Error()}
			if c.Key != "" {
				refusal.Taken = &c
				if r, ok := pr.eng.(*ratedEngine); ok {
					refusal.Rated = keepRated(r.since(recorded))
				}
			}
			if err := pr.st.Cards.RefuseCharge(ctx, key, stampKey(m), refusal); err != nil {
				return contract.Charge{}, fmt.Errorf("keep the refusal of %s: %w", key, err)
			}
		}
		if c.Key != "" {
			return c, err
		}
		return contract.Charge{}, err
	}
	if err != nil {
		if c.Key == "" || !errors.Is(err, errNoPrice) {
			return contract.Charge{}, err
		}
		// places taken before one was refused or lost its price: returned with the error, never counted in a tier
		c.Partial = true
		pr.st.took(c)
		return c, err
	}
	if err := count(ctx); err != nil {
		return contract.Charge{}, err
	}
	if adjustment.Sign() != 0 {
		c.Adjustment = contract.Decimal(adjustment.FloatString(MinRoundingDecimals))
	}
	pr.st.took(c)
	return c, nil
}

// rate takes a line's amount for a payer. A billed line is one exact debit in the engine (APIerSv1.DebitAmount),
// keyed by the charge, whatever its size; a line that is only priced asks nothing of the engine: the holder priced it.
// Each makes its rated record here (when the engine eng is a ratedEngine). A charge that was started place by place,
// before amount debits, is finished that way (rateByPlaces): the engine refuses its amount debit while a money record
// of one of its places exists, so no charge is ever taken twice across the change.
// The debit judges which credits are spendable at applied, when the line is applied, never when the usage happened:
// a late line spends what is spendable now, never a credit whose period has closed.
// debited is told what the debit left the account with (nil when it did not tell: answered from its record).
func rate(ctx context.Context, eng Engine, m *contract.Usage, parts []amountPart, tenant, account, sheetID,
	key string, applied time.Time, bill bool, debited func(Money)) (contract.Charge, error) {
	billed := bill && m.KeyOwner == contract.KeyOwnerSeller
	var billionths int64
	for _, part := range parts {
		billionths += part.steps * stepOf(part.place)
	}
	amount := float64(billionths) / amountScale
	to := tenantAccount{tenant, account}
	if !billed || billionths == 0 {
		c := chargeOf(m, to, key, applied, billed, amount, nil)
		keepRecord(eng, m, c, sheetID, nil)
		return c, nil
	}
	places := make([]string, len(parts))
	for i, part := range parts {
		places[i] = lineCGRID(key + "#" + part.place)
	}
	var out engine.AmountDebited
	err := eng.Call(ctx, utils.APIerSv1DebitAmount, &v1.AttrDebitAmount{Tenant: tenant, Account: account, Key: key,
		Category: m.Dimension, Amount: amount, At: applied, Places: places}, &out)
	switch {
	case err != nil && strings.Contains(err.Error(), utils.ErrChargedByPlaces.Error()):
		return rateByPlaces(ctx, eng, m, parts, tenant, account, sheetID, key, applied, bill, debited)
	case err != nil && noAccount(err):
		return contract.Charge{}, fmt.Errorf("%w: %s: account %s/%s: %v", errRefused, key, tenant, account, err)
	case err != nil && idReused(err):
		return contract.Charge{}, fmt.Errorf("%w: %s: %v", errRefused, key, err)
	case err != nil:
		return contract.Charge{}, err
	}
	debits := debitsOfSummary(out.AccountSummary)
	if out.Fresh {
		debited(moneyOfSummary(out.AccountSummary, tenant, account))
	} else {
		debited(nil)
	}
	c := chargeOf(m, to, key, applied, true, out.Cost, debits)
	c.EvidenceMissing = !debitsAddUpTo(debits, c.Cost)
	keepRecord(eng, m, c, sheetID, out.AccountSummary)
	return c, nil
}

// debitsAddUpTo tells whether a charge's debits add up to its cost: evidence of all it took, not of part of it. Each
// debit is read from float balances at nine decimals, so the sum may be off by half a billionth per debit.
func debitsAddUpTo(debits []contract.Debit, cost contract.Decimal) bool {
	sum := new(big.Rat)
	for _, d := range debits {
		a, ok := new(big.Rat).SetString(string(d.Amount))
		if !ok {
			return false
		}
		sum.Add(sum, a)
	}
	want, ok := new(big.Rat).SetString(string(cost))
	if !ok {
		return false
	}
	off := sum.Sub(sum, want)
	return off.Abs(off).Cmp(big.NewRat(int64(len(debits)), 2*amountScale)) <= 0
}

// stepOf is a place's step in billionths of a money unit.
func stepOf(place string) int64 {
	for _, p := range amountPlaces {
		if p.name == place {
			return p.step
		}
	}
	return 0
}

// keepRecord makes a charge's rated record, as the engine's rated event of it would read, and keeps it with the
// message's records when the holder publishes them (eng a ratedEngine). Its usage is the amount in billionths, its
// cost details the cost and, for a debit, the account before and after it.
func keepRecord(eng Engine, m *contract.Usage, c contract.Charge, sheetID string, summary *engine.AccountSummary) {
	r, ok := eng.(*ratedEngine)
	if !ok {
		return
	}
	cost, _ := strconv.ParseFloat(string(c.Cost), 64)
	reqType := utils.MetaRated
	if c.Billed {
		reqType = utils.MetaPostpaid
	}
	cgrID := lineCGRID(c.Key)
	usage := time.Duration(math.Round(cost * amountScale))
	data, err := json.Marshal(ratedEvent{
		Account: c.Account, AnswerTime: c.AppliedAt, CGRID: cgrID, Category: m.Dimension, Cost: cost,
		CostDetails: &engine.EventCost{CGRID: cgrID, RunID: utils.MetaDefault, StartTime: c.AppliedAt,
			Usage: &usage, Cost: &cost, AccountSummary: summary},
		CostSource: "billing", Destination: utils.MetaAny, OriginHost: "billing", OriginID: c.Key,
		RequestType: reqType, RunID: utils.MetaDefault, SetupTime: c.AppliedAt, Subject: sheetSubject(sheetID),
		Tenant: c.Tenant, ToR: utils.MetaGeneric, Usage: usage,
	})
	if err != nil { // plain values always encode
		return
	}
	r.keep([]contract.RatedRecord{{ID: cgrID + "/" + utils.MetaDefault, Data: data}})
}

// ratedEvent is the rated record keepRecord writes: the engine's CDR event fields (utils.CGRID and the rest), in the
// order encoding/json gives a map of them, so its bytes are those of the event map the engine's CDRs are made from.
type ratedEvent struct {
	Account     string            `json:"Account"`
	AnswerTime  time.Time         `json:"AnswerTime"`
	CGRID       string            `json:"CGRID"`
	Category    string            `json:"Category"`
	Cost        float64           `json:"Cost"`
	CostDetails *engine.EventCost `json:"CostDetails"`
	CostSource  string            `json:"CostSource"`
	Destination string            `json:"Destination"`
	OriginHost  string            `json:"OriginHost"`
	OriginID    string            `json:"OriginID"`
	RequestType string            `json:"RequestType"`
	RunID       string            `json:"RunID"`
	SetupTime   time.Time         `json:"SetupTime"`
	Subject     string            `json:"Subject"`
	Tenant      string            `json:"Tenant"`
	ToR         string            `json:"ToR"`
	Usage       time.Duration     `json:"Usage"`
}

// rateByPlaces debits a line's amount at a sheet in the engine, place by place (amountParts): the format of the
// charges made before amount debits, which a charge started that way finishes in. A line that adds nothing asks nothing of the engine. Each place is an event of its own (key#place), so
// a replay is answered from the account's money records place by place.
// The engine judges which credits are spendable at the event's time, so the event is at applied, when the line is
// applied, never when the usage happened: a late line spends what is spendable now (the current credits, the
// top-ups, below zero past them), never a credit whose period has closed. Its price is the call's sheet, chosen
// when the call was answered (ratingActivation).
// A place refused after earlier ones were taken returns the charge of those (its Key set) with the error.
// A billed place with a cost and no debits was answered from a money record that keeps no evidence: the charge
// says so (EvidenceMissing).
// debited is told, for each place debited, what the debit left the account with (nil when it did not tell).
func rateByPlaces(ctx context.Context, eng Engine, m *contract.Usage, parts []amountPart, tenant, account, sheetID,
	key string, applied time.Time, bill bool, debited func(Money)) (contract.Charge, error) {
	billed := bill && m.KeyOwner == contract.KeyOwnerSeller
	var total float64
	var debits []contract.Debit
	var missing bool
	for i, part := range parts {
		cost, d, err := ratePart(ctx, eng, m, part, tenant, account, sheetID, key, applied, billed, debited)
		if err != nil {
			if i == 0 {
				return contract.Charge{}, err
			}
			c := chargeOf(m, tenantAccount{tenant, account}, key, applied, billed, total, debits)
			c.EvidenceMissing = missing
			return c, err
		}
		total += cost
		debits = mergeDebits(debits, d)
		missing = missing || billed && cost > 0 && len(d) == 0
	}
	c := chargeOf(m, tenantAccount{tenant, account}, key, applied, billed, total, debits)
	c.EvidenceMissing = missing
	return c, nil
}

// mergeDebits adds what a place took to what the line's earlier places took, balance by balance, keeping the order
// the balances were spent in.
func mergeDebits(into, more []contract.Debit) []contract.Debit {
	for _, d := range more {
		i := slices.IndexFunc(into, func(x contract.Debit) bool { return x.Credit == d.Credit && x.TopUps == d.TopUps })
		if i < 0 {
			into = append(into, d)
			continue
		}
		a, _ := new(big.Rat).SetString(string(into[i].Amount))
		b, _ := new(big.Rat).SetString(string(d.Amount))
		into[i].Amount = contract.Decimal(a.Add(a, b).FloatString(MinRoundingDecimals))
	}
	return into
}

// ratePart rates one place of a line's amount in the engine, debiting the account when billed, and returns its cost
// and the debits that took it. A debit tells debited what it left the account with.
func ratePart(ctx context.Context, eng Engine, m *contract.Usage, part amountPart, tenant, account, sheetID,
	key string, applied time.Time, billed bool, debited func(Money)) (float64, []contract.Debit, error) {
	reqType := utils.MetaRated
	if billed {
		reqType = utils.MetaPostpaid
	}
	partKey := key + "#" + part.place
	args := &engine.ArgV1ProcessEvent{
		Flags: usageFlags,
		CGREvent: utils.CGREvent{
			Tenant: tenant,
			ID:     utils.GenUUID(), // a fixed id would let the engine's response cache answer a replay
			Event: map[string]any{
				utils.CGRID:        lineCGRID(partKey),
				utils.RunID:        utils.MetaDefault,
				utils.OriginID:     partKey,
				utils.OriginHost:   "billing",
				utils.ToR:          utils.MetaGeneric,
				utils.RequestType:  reqType,
				utils.Tenant:       tenant,
				utils.AccountField: account,
				utils.Subject:      sheetSubject(sheetID),
				utils.Category:     placeCategory(m.Dimension, part.place),
				utils.Destination:  utils.MetaAny,
				utils.SetupTime:    applied,
				utils.AnswerTime:   applied,
				utils.Usage:        time.Duration(part.steps),
			},
		},
	}
	var out []*utils.EventWithFlags
	if err := eng.Call(ctx, utils.CDRsV2ProcessEvent, args, &out); err != nil {
		if noAccount(err) {
			return 0, nil, fmt.Errorf("%w: %s: account %s/%s: %v", errRefused, key, tenant, account, err)
		}
		if idReused(err) {
			return 0, nil, fmt.Errorf("%w: %s: %v", errRefused, key, err)
		}
		if noPrice(err) {
			return 0, nil, fmt.Errorf("%w: %s: %v", errNoPrice, key, err)
		}
		return 0, nil, err
	}
	if len(out) == 0 {
		return 0, nil, fmt.Errorf("%w: %s: no rated event", errRating, key)
	}
	var total float64
	var debits []contract.Debit
	for _, ev := range out {
		cost, err := utils.IfaceAsFloat64(ev.Event[utils.Cost])
		if err != nil || cost < 0 {
			if noAccount(ev.Event[utils.ExtraInfo]) {
				return 0, nil, fmt.Errorf("%w: %s: account %s/%s: %v", errRefused, key, tenant, account,
					ev.Event[utils.ExtraInfo])
			}
			if idReused(ev.Event[utils.ExtraInfo]) {
				return 0, nil, fmt.Errorf("%w: %s: %v", errRefused, key, ev.Event[utils.ExtraInfo])
			}
			if noPrice(ev.Event[utils.ExtraInfo]) {
				return 0, nil, fmt.Errorf("%w: %s: %v", errNoPrice, key, ev.Event[utils.ExtraInfo])
			}
			return 0, nil, fmt.Errorf("%w: %s: %v", errRating, key, ev.Event[utils.ExtraInfo])
		}
		total += cost
		if billed {
			d, err := debitsOf(ev.Event[utils.CostDetails])
			if err != nil {
				// the cost details cannot be read: asking again reads the same, so the line is refused and kept
				// for an operator
				return 0, nil, fmt.Errorf("%w: %s: debits: %v", errRefused, key, err)
			}
			debits = append(debits, d...)
			debited(moneyOf(ev.Event, tenant, account))
		}
	}
	return total, debits, nil
}

// moneyOf is the account's money as the debit of a rated event left it, nil unless the engine marks the event as
// debited by this request (engine.FreshBalance): a debit answered from an earlier request's money record carries the
// account as it was then.
func moneyOf(ev map[string]any, tenant, account string) Money {
	if fresh, _ := ev[engine.FreshBalance].(bool); !fresh {
		return nil
	}
	raw, err := json.Marshal(ev[utils.CostDetails])
	if err != nil {
		return nil
	}
	var ec engine.EventCost
	if err := json.Unmarshal(raw, &ec); err != nil {
		return nil
	}
	return moneyOfSummary(ec.AccountSummary, tenant, account)
}

// moneyOfSummary is the account's money as an account summary tells it after a debit, nil when it is not the
// account's.
func moneyOfSummary(as *engine.AccountSummary, tenant, account string) Money {
	if as == nil || as.Tenant != tenant || as.AccountID != account {
		return nil
	}
	money := Money{}
	for _, b := range as.BalanceSummaries {
		if b.Type == utils.MetaMonetary {
			money = append(money, MoneyBalance{Value: b.Value, Expires: b.Expires})
		}
	}
	return money
}

// tenantAccount is the account a charge is made to.
type tenantAccount struct{ tenant, account string }

// chargeOf is the charge of a line to an account: what it cost and, when billed, the debits that took it.
func chargeOf(m *contract.Usage, to tenantAccount, key string, applied time.Time, billed bool, cost float64,
	debits []contract.Debit) contract.Charge {
	return contract.Charge{V: contract.Version, Key: key, LineID: m.LineID, CallID: m.CallID, Tenant: to.tenant,
		Account: to.account, Resources: m.Resources, OccurredAt: m.OccurredAt, AppliedAt: applied, Role: m.Role,
		Provider: m.Provider, Model: m.Model, Dimension: m.Dimension, Count: m.Count, KeyOwner: m.KeyOwner,
		Billed: billed, Debits: debits,
		Cost: contract.Decimal(strconv.FormatFloat(cost, 'f', MinRoundingDecimals, 64))}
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
	return debitsOfSummary(ec.AccountSummary), nil
}

// debitsOfSummary is what a debit took from each monetary balance, from its account summary: each balance's value
// before less after, in spending order (weight, then id).
func debitsOfSummary(as *engine.AccountSummary) []contract.Debit {
	if as == nil {
		return nil
	}
	summaries := slices.Clone(as.BalanceSummaries)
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
		case strings.HasPrefix(b.ID, creditPrefix):
			d.Credit = strings.TrimPrefix(b.ID, creditPrefix)
		default:
			// the top-ups' main balance, and past every credit the engine's own (*default), below zero: to billing
			// one balance, which the next credit in fills first
			d.TopUps = true
		}
		out = append(out, d)
	}
	return out
}

// applyCredit adds a credit once per id, first filling the account's balance below zero (the engine fills its
// default balance, where charges past every credit go, before the credit's own). Top-ups go to the main balance,
// which never expires and is spent last; every other credit is a balance of its own (creditPrefix + credit id),
// ending at its expiry, weighted by spendWeight so the engine debits in the set order. For a credit other than a
// top-up that filled anything it returns the fill, to publish: to billing the top-ups and the negative are one
// balance, so a top-up's fill moves nothing it keeps apart.
func applyCredit(ctx context.Context, eng Engine, m *contract.Credit, at time.Time) (*contract.Fill, error) {
	value, err := strconv.ParseFloat(string(m.Amount), 64)
	if err != nil {
		return nil, fmt.Errorf("amount: %w", err)
	}
	attr := &v1.AttrTopUpOnce{Tenant: m.Tenant, Account: m.Account, BalanceID: mainBalance, Value: value,
		Key: onceKey(m.Tenant, m.Account, m.CreditID)}
	if m.Source != contract.SourceTopUp {
		attr.BalanceID, attr.Weight = creditPrefix+m.CreditID, spendWeight(m.Source, m.ExpiresAt)
		if m.ExpiresAt != nil {
			attr.ExpiryTime = *m.ExpiresAt
		}
	}
	var filled float64
	if err := eng.Call(ctx, utils.APIerSv1TopUpOnce, attr, &filled); err != nil {
		if idReused(err) {
			return nil, fmt.Errorf("%w: credit %s: %v", errRefused, m.CreditID, err)
		}
		return nil, err
	}
	if filled <= 0 || m.Source == contract.SourceTopUp {
		return nil, nil
	}
	return &contract.Fill{V: contract.Version, Key: contract.FillKey(m.Tenant, m.CreditID), CreditID: m.CreditID,
		Tenant: m.Tenant, Account: m.Account, At: at,
		Amount: contract.Decimal(strconv.FormatFloat(filled, 'f', MinRoundingDecimals, 64))}, nil
}

// applyWithdrawal takes a withdrawal back once per id from the top-ups' main balance, or from one credit's own
// balance; the engine never takes a balance below zero.
func applyWithdrawal(ctx context.Context, eng Engine, m *contract.Withdrawal) error {
	value, err := strconv.ParseFloat(string(m.Amount), 64)
	if err != nil {
		return fmt.Errorf("amount: %w", err)
	}
	attr := &v1.AttrWithdrawOnce{Tenant: m.Tenant, Account: m.Account, BalanceID: mainBalance, Value: value,
		Key: onceKey(m.Tenant, m.Account, m.WithdrawalID)}
	if m.CreditID != "" {
		attr.BalanceID = creditPrefix + m.CreditID
	}
	var taken float64
	if err := eng.Call(ctx, utils.APIerSv1WithdrawOnce, attr, &taken); err != nil {
		if idReused(err) {
			return fmt.Errorf("%w: withdrawal %s: %v", errRefused, m.WithdrawalID, err)
		}
		return err
	}
	return nil
}

// onceKey is the engine key that applies a credit or withdrawal id of an account once: the engine's keys are
// installation-wide, ids only unique within their tenant.
func onceKey(tenant, account, id string) string { return tenant + "/" + account + "/" + id }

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

// keyEscaper keeps the engine's key separator out of names it builds keys from; built once, safe for concurrent use.
var keyEscaper = strings.NewReplacer("%", "%25", "/", "%2F", utils.ConcatenatedKeySep, "%3A")

// escape keeps the engine's key separator out of names it builds keys from.
func escape(s string) string { return keyEscaper.Replace(s) }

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

// ErrEngineUnanswered: the engine did not answer, as while it is still starting.
var ErrEngineUnanswered = errors.New("engine did not answer")

// CheckEngine refuses an engine that would round the cost of a counted unit away. An engine that does not answer is
// ErrEngineUnanswered.
func CheckEngine(ctx context.Context, eng Engine) error {
	var general map[string]any
	if err := eng.Call(ctx, utils.ConfigSv1GetConfig,
		&config.SectionWithAPIOpts{Section: config.GENERAL_JSN}, &general); err != nil {
		var server birpc.ServerError
		if errors.As(err, &server) {
			return fmt.Errorf("read engine config: %w", err)
		}
		return fmt.Errorf("%w: read engine config: %w", ErrEngineUnanswered, err)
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

// DefaultRetentionMargin is how much longer than the replay horizon the engine must keep its money records: room for
// a recovery that takes days, clocks that differ and messages applied late.
const DefaultRetentionMargin = 14 * 24 * time.Hour

// CheckMoneyRecordRetention refuses to run when the engine may forget that a charge was taken before that charge can
// come again: its money records must outlive the replay horizon by margin. The horizon is the longest a message can
// come back to be applied: the stream's own retention (none: for good), or longer where another source can bring an
// old message back (a restored backup, a kept refusal applied by hand), given as horizon. Records kept for good always
// pass.
func CheckMoneyRecordRetention(ctx context.Context, eng Engine, streamMaxAge, horizon, margin time.Duration) error {
	var section map[string]any
	if err := eng.Call(ctx, utils.ConfigSv1GetConfig,
		&config.SectionWithAPIOpts{Section: config.DATADB_JSN}, &section); err != nil {
		return fmt.Errorf("read engine data_db config: %w", err)
	}
	db, _ := section[config.DATADB_JSN].(map[string]any)
	opts, _ := db[utils.OptsCfg].(map[string]any)
	raw, _ := opts[utils.RedisMoneyRecordTTLCfg].(string)
	ttl, err := utils.ParseDurationWithNanosecs(raw)
	if err != nil {
		return fmt.Errorf("engine data_db.opts.%s %q: %w", utils.RedisMoneyRecordTTLCfg, raw, err)
	}
	if ttl == 0 {
		return nil
	}
	if streamMaxAge == 0 && horizon == 0 {
		return fmt.Errorf("the engine forgets money records after %s, but the stream keeps messages for good: a "+
			"message applied again later would be charged again (set data_db.opts.%s to 0, or give the stream a "+
			"max age)", ttl, utils.RedisMoneyRecordTTLCfg)
	}
	if need := max(streamMaxAge, horizon) + margin; ttl < need {
		return fmt.Errorf("the engine forgets money records after %s, want at least %s (replay horizon %s + "+
			"margin %s): a message applied again later would be charged again", ttl, need,
			max(streamMaxAge, horizon), margin)
	}
	return nil
}
