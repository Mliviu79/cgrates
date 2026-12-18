// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"cmp"
	"context"
	"crypto/sha1"
	"encoding/hex"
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

// unspendable tells whether the engine's answer says the account cannot be spent from as it stands: disabled, a
// blocker balance in the way, or a shared balance (an amount debit spends none). Asking again changes nothing until an operator changes the account.
func unspendable(v any) bool {
	s := fmt.Sprint(v)
	return strings.Contains(s, utils.ErrAccountDisabled.Error()) ||
		strings.Contains(s, utils.ErrInsufficientCreditBalanceBlocker.Error()) ||
		strings.Contains(s, utils.ErrSharedBalance.Error())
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

// conditionNotTaken tells whether the engine did not take a debit's money condition, and so took no money: the
// condition no longer held (utils.ErrMoneyCondition), the engine cannot check it (utils.ErrNotImplemented, an invalid
// condition) or predates it (no such method). Asked without the condition, the debit is the same request.
func conditionNotTaken(v any) bool {
	s := fmt.Sprint(v)
	return strings.Contains(s, utils.ErrMoneyCondition.Error()) ||
		strings.Contains(s, utils.ErrMoneyConditionInvalid.Error()) ||
		strings.Contains(s, utils.ErrNotImplemented.Error()) ||
		strings.Contains(s, "can't find method") || strings.Contains(s, "can't find service")
}

// invalidAmount tells whether the engine refused an amount it cannot keep exactly (not finite, below zero, or finer
// than its balances' smallest unit): asked again, it is refused again.
func invalidAmount(v any) bool {
	return strings.Contains(fmt.Sprint(v), utils.ErrInvalidAmount.Error())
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
	// Accumulations serializes the lines of one accumulation within the process; nil holds nothing (one worker per
	// payer tree already applies them one at a time).
	Accumulations *keyLocks
	// Estimates keeps the per-second prices a grant of a call not yet answered is held at; nil asks each time.
	Estimates *rateCache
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
	// charges are the line's charges so far: their budgets are counted in the same write.
	Count(ctx context.Context, u contract.Usage, first bool, charges []contract.Charge) (float64, error)
}

// SettingsReader reads an account's settings; nil when the holder has none.
type SettingsReader interface {
	Settings(ctx context.Context, a contract.AccountRef) (*Settings, error)
	// PastLines tells whether the call comes past its account's lines: the line it took was a burst line, or, for a
	// call that took none, the account sets lines (nil: none) and has as many other calls under way.
	PastLines(ctx context.Context, a contract.AccountRef, callID string, lines *int) (bool, error)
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
			// kept as of the clock, not the line's applied time: the waiting is noticed by the clock (noticeWaiting),
			// and a holder catching up applies the call's answer after it, in its turn
			if err := st.Calls.Pend(ctx, *m, time.Now()); err != nil {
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
// lines waiting for it. Either way the call's holds are let go and what they kept refunded: a line after that is
// debited on its own.
func endCall(ctx context.Context, eng Engine, st state, m *contract.CallEnded) ([]contract.Charge, error) {
	if m.Answered {
		return nil, nil
	}
	return endUnanswered(ctx, eng, st, m)
}

// endUnanswered applies the lines of a call that ended unanswered (endCall).
func endUnanswered(ctx context.Context, eng Engine, st state, m *contract.CallEnded) ([]contract.Charge, error) {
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
	return calllessPrefix + m.LineID
}

// calllessPrefix starts the stamp key of a line of no call.
const calllessPrefix = "line:"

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
	at := pr.now().UTC().Truncate(time.Second)
	payers, payerErr := payersOf(ctx, st, m)
	var joined bool
	if payerErr == nil && len(payers) > 0 {
		joined, err = pr.tryJoin(ctx, m, payers[0], at)
	}
	if err == nil && !joined {
		err = pr.recordApplication(ctx, m, payers, at)
	}
	defer pr.read.release()
	if err != nil {
		return nil, fmt.Errorf("record when line %s was applied: %w", m.LineID, err)
	}
	if payerErr != nil {
		return nil, payerErr
	}
	out, err := applyLine(ctx, pr, m, payers)
	if err != nil {
		return nil, err
	}
	burst, err := limitBurstOf(ctx, pr, m, out)
	if err != nil {
		return nil, err
	}
	return append(out, burst...), nil
}

// applyLine charges a line at its own dimension, and the items it brings (a burst call's premium, its models'
// minutes, the provider's cost).
func applyLine(ctx context.Context, pr pricing, m *contract.Usage, payers []payer) ([]contract.Charge, error) {
	st := pr.st
	if m.Dimension == contract.DimensionCallSeconds {
		var duration contract.Usage
		var models []contract.Usage
		var err error
		lines, joined := st.Calls.(*RedisCallLines)
		if joined {
			duration, models, err = lines.durationAndModels(ctx, *m)
		} else {
			duration, err = st.Calls.Duration(ctx, *m)
		}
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
		if !joined {
			models, err = st.Calls.Models(ctx, m.CallID)
		}
		if err != nil {
			return nil, fmt.Errorf("read the call's models: %w", err)
		}
		for _, model := range models {
			charges, err := chargeMinutes(ctx, pr, payers, m.LineID, &duration, &model)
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
		charges, err := chargeMinutes(ctx, pr, payers, m.LineID, duration, m)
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
func limitBurstOf(ctx context.Context, pr pricing, m *contract.Usage, charges []contract.Charge,
) ([]contract.Charge, error) {
	if pr.st.Limits == nil {
		return nil, nil
	}
	beyond, err := pr.st.Limits.Count(ctx, *m, pr.first, charges)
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
	s, err := pricingSettings(ctx, st.Settings, ref)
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
// The minutes are the duration's whichever line brings them (the duration line, or a model's line after it, every one
// of which asks for them again): they are taken as of when the duration line was applied, so a replay that reaches
// their key from another line, or in another order, makes the same charge.
func chargeMinutes(ctx context.Context, pr pricing, payers []payer, lineID string, duration,
	model *contract.Usage) ([]contract.Charge, error) {
	if duration.LineID != lineID {
		applied, _, err := pr.st.Cards.Applied(ctx, pr.callID, duration.LineID, pr.applied)
		if err != nil {
			return nil, fmt.Errorf("read when the duration %s was applied: %w", duration.LineID, err)
		}
		pr.applied = applied
	}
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
	read   *firstRead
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
	return lookupSheet(ctx, pr.eng, pr.st, pr.callID, pr.at, p.tenant, p.card, m.Provider, m.Model, pr.read)
}

// charge prices a line for a payer at the call's sheet of the line's model and, when bill is set and the line is paid
// with the seller's key, takes the price from the account; otherwise the line is only rated. Every row rates the
// amount its accumulation says the line adds (tiers.go): a unit row's is the call's running total (callTotal), so a
// call's measured quantity costs the same however it is split into lines. A dimension the sheet has no price for is
// errNoPrice. A sheet the engine lost is loaded again.
func charge(ctx context.Context, pr pricing, m *contract.Usage, p payer, key string,
	bill bool) (contract.Charge, error) {
	billed := bill && m.KeyOwner == contract.KeyOwnerSeller
	if f := pr.read; f != nil && f.paid != nil && f.key == key && billed {
		c := *f.paid
		f.paid = nil
		pr.st.took(c)
		return c, nil
	}
	if f := pr.read; f != nil && f.ready != nil && f.key == key && !billed {
		ready := f.ready
		f.ready = nil
		defer f.release()
		return finishPriced(ctx, pr, m, p, key, bill, ready.sheet, ready.value, ready.adjustment, ready.hash, nil, func(context.Context) error { return nil })
	}
	// the sheet is known first (held in process), so the charge's record and its accumulation are read together; a
	// sheet that cannot price the line is told only after a refusal kept for the charge, as before
	sheet, sheetErr := pr.sheet(ctx, p, m)
	var ir indexedRow
	var tiered *contract.SheetRow
	if sheetErr == nil {
		var ok bool
		if ir, ok = getRow(pr.st.Cards, sheet, m.Dimension); ok {
			total := callTotal(ir.row)
			tiered = &total
		}
	}
	earlier, err := chargedBefore(ctx, pr, m, p, key, billed, tiered)
	if err != nil {
		return contract.Charge{}, err
	}
	defer earlier.unlock()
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
	row := ir.row
	earlier.plan = ir.plan
	if tiered == nil {
		return contract.Charge{}, fmt.Errorf("%w: %s: card %s has no %s price for %s/%s", errNoPrice, key, p.card,
			m.Dimension, m.Provider, m.Model)
	}
	if billed && earlier.done == nil && callTotal(row).Accumulate == contract.AccumulateCall {
		if r, ok := pr.st.Cards.(*RedisCards); ok && r.conditional() {
			earlier.tier = &optionalTier{cards: r}
		}
	}
	amount, adjustment, count, err := accrue(ctx, pr, p, m, callTotal(row), key, billed, earlier)
	if err != nil {
		return contract.Charge{}, err
	}
	billionths, err := amountBillionths(amount)
	if err != nil {
		return contract.Charge{}, fmt.Errorf("%w: %s: %v", errRefused, key, err)
	}
	return finishPriced(ctx, pr, m, p, key, bill, sheet, billionths, adjustment, earlier.hash, earlier.tier, count)
}

func finishPriced(ctx context.Context, pr pricing, m *contract.Usage, p payer, key string, bill bool, sheet priced, billionths int64, adjustment *big.Rat, hash string, tier *optionalTier, count func(context.Context) error) (contract.Charge, error) {
	var err error
	recorded := 0 // the rated records kept before this charge's
	if r, ok := pr.eng.(*ratedEngine); ok {
		recorded = len(r.taken())
	}
	ref := contract.AccountRef{Tenant: p.tenant, Account: p.account}
	debited := func(known Money) { pr.st.debited(ref, known) }
	var c contract.Charge
	c, err = rate(ctx, pr.eng, m, billionths, p, sheet.id, key, pr.applied, bill, debited, tier, adjustment)
	if err != nil && errors.Is(err, errRefused) {
		if c.Key != "" {
			c.Partial = true
			pr.st.took(c)
		}
		// after money was taken for the line (an earlier payer or place), the refusal is its outcome for good: the
		// same line sent again is refused again, never charged for what it was refused
		if pr.st.tookMoney(pr.lineStart) {
			refusal := Accrual{Hash: hash, Refused: err.Error()}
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
		return contract.Charge{}, err
	}
	if err := count(ctx); err != nil {
		return contract.Charge{}, err
	}
	pr.st.took(c)
	return c, nil
}

// finalCharge is the one place a charge is made, whichever path priced and took it (the normal path, the conditional
// debit, a line only rated): what it cost and took, the card version and layer it was priced at, the adjustment its
// accumulation made, and its rated record. A line charged on one path and replayed on another publishes the same
// charge. debited says the engine took it (debits and summary are then its answer).
func finalCharge(eng Engine, m *contract.Usage, p payer, key, sheetID string, applied time.Time, billed, debited bool,
	cost float64, debits []contract.Debit, summary *engine.AccountSummary, adjustment *big.Rat) contract.Charge {
	c := chargeOf(m, tenantAccount{p.tenant, p.account}, key, applied, billed, cost, debits)
	if debited {
		c.EvidenceMissing = !debitsAddUpTo(debits, c.Cost)
	}
	c.CardVersion, c.Layer = p.card, p.layer
	if adjustment != nil && adjustment.Sign() != 0 {
		c.Adjustment = contract.Decimal(fixedString(adjustment, RoundingDecimals))
	}
	keepRecord(eng, m, c, sheetID, summary)
	return c
}

// rate takes a line's amount for a payer. A billed line is one exact debit in the engine (APIerSv1.DebitAmount),
// keyed by the charge, whatever its size; a line that is only priced asks nothing of the engine: the holder priced it.
// Each makes its rated record here (when the engine eng is a ratedEngine).
// The debit judges which credits are spendable at applied, when the line is applied, never when the usage happened:
// a late line spends what is spendable now, never a credit whose period has closed.
// debited is told what the debit left the account with (nil when it did not tell: answered from its record).
func rate(ctx context.Context, eng Engine, m *contract.Usage, billionths int64, p payer, sheetID, key string,
	applied time.Time, bill bool, debited func(Money), tier *optionalTier, adjustment *big.Rat) (contract.Charge, error) {
	billed := bill && m.KeyOwner == contract.KeyOwnerSeller
	amount := float64(billionths) / amountScale
	if !billed || billionths == 0 {
		return finalCharge(eng, m, p, key, sheetID, applied, billed, false, amount, nil, nil, adjustment), nil
	}
	cost, debits, summary, err := debitAmount(ctx, eng, p.tenant, p.account, key, m.Dimension, amount, applied,
		debited, tier)
	if err != nil {
		return contract.Charge{}, err
	}
	return finalCharge(eng, m, p, key, sheetID, applied, true, true, cost, debits, summary, adjustment), nil
}

// debitAmount takes amount from the account once per key (APIerSv1.DebitAmount) and returns what it cost, what it
// took from each balance and the account summary; debited is told what it left the account with. tier, if it holds a
// condition, is sent with the debit and says whether the engine stored it; a condition the engine refuses or that no
// longer holds is dropped and the debit asked again without it, the holder then counting the charge itself: the
// holder read the accumulation under its lock, so only a stored form other than its own fails the check.
func debitAmount(ctx context.Context, eng Engine, tenant, account, key, category string, amount float64,
	applied time.Time, debited func(Money), tier *optionalTier) (float64, []contract.Debit, *engine.AccountSummary, error) {
	var out engine.AmountDebited
	req := &v1.AttrDebitAmount{Tenant: tenant, Account: account, Key: key, Category: category, Amount: amount,
		At: applied}
	if tier != nil {
		req.Condition = tier.cond
	}
	err := eng.Call(ctx, utils.APIerSv1DebitAmount, req, &out)
	if err != nil && req.Condition != nil && conditionNotTaken(err) {
		tier.cards.conditionsRefused(err)
		req.Condition, out = nil, engine.AmountDebited{}
		err = eng.Call(ctx, utils.APIerSv1DebitAmount, req, &out)
	}
	if err == nil && req.Condition != nil && out.Fresh {
		tier.stored = out.ConditionWritten
	}
	switch {
	case err != nil && noAccount(err):
		return 0, nil, nil, fmt.Errorf("%w: %s: account %s/%s: %v", errRefused, key, tenant, account, err)
	case err != nil && (idReused(err) || unspendable(err) || invalidAmount(err)):
		return 0, nil, nil, fmt.Errorf("%w: %s: %v", errRefused, key, err)
	case err != nil:
		return 0, nil, nil, err
	}
	if out.Fresh {
		debited(moneyOfSummary(out.AccountSummary, tenant, account))
	} else {
		debited(nil)
	}
	return out.Cost, debitsOfSummary(out.AccountSummary), out.AccountSummary, nil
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
	e := ratedEvent{
		Account: c.Account, AnswerTime: c.AppliedAt, CGRID: cgrID, Category: m.Dimension, Cost: cost,
		CostDetails: &engine.EventCost{CGRID: cgrID, RunID: utils.MetaDefault, StartTime: c.AppliedAt,
			Usage: &usage, Cost: &cost, AccountSummary: summary},
		CostSource: "billing", Destination: utils.MetaAny, OriginHost: "billing", OriginID: c.Key,
		RequestType: reqType, RunID: utils.MetaDefault, SetupTime: c.AppliedAt, Subject: sheetSubject(sheetID),
		Tenant: c.Tenant, ToR: utils.MetaGeneric, Usage: usage,
	}
	data, err := e.appendJSON(make([]byte, 0, 512))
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
		Cost: contract.Decimal(strconv.FormatFloat(cost, 'f', RoundingDecimals, 64))}
}

// sortedSummaries is an account summary's balances in spending order: highest weight first, then by id.
func sortedSummaries(as *engine.AccountSummary) []*engine.BalanceSummary {
	if as == nil {
		return nil
	}
	var summaries []*engine.BalanceSummary
	for _, b := range as.BalanceSummaries {
		if b.Type == utils.MetaMonetary && !(b.Initial-b.Value <= 0) {
			summaries = append(summaries, b)
		}
	}
	slices.SortStableFunc(summaries, func(a, b *engine.BalanceSummary) int {
		if c := cmp.Compare(b.Weight, a.Weight); c != 0 {
			return c
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return summaries
}

// debitsOfSummary is what a debit took from each monetary balance, from its account summary: each balance's value
// before less after, in spending order (weight, then id).
func debitsOfSummary(as *engine.AccountSummary) []contract.Debit {
	if as == nil {
		return nil
	}
	var out []contract.Debit
	for _, b := range sortedSummaries(as) {

		d := contract.Debit{Amount: contract.Decimal(strconv.FormatFloat(b.Initial-b.Value, 'f',
			RoundingDecimals, 64))}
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
	if err := sameDecimals(m.Decimals); err != nil {
		return nil, fmt.Errorf("%w: credit %s: %v", errRefused, m.CreditID, err)
	}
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
		if idReused(err) || invalidAmount(err) {
			return nil, fmt.Errorf("%w: credit %s: %v", errRefused, m.CreditID, err)
		}
		return nil, err
	}
	if filled <= 0 || m.Source == contract.SourceTopUp {
		return nil, nil
	}
	return &contract.Fill{V: contract.Version, Key: contract.FillKey(m.Tenant, m.CreditID), CreditID: m.CreditID,
		Tenant: m.Tenant, Account: m.Account, At: at,
		Amount: contract.Decimal(strconv.FormatFloat(filled, 'f', RoundingDecimals, 64))}, nil
}

// applyWithdrawal takes a withdrawal back once per id from the top-ups' main balance, or from one credit's own
// balance; the engine never takes a balance below zero.
func applyWithdrawal(ctx context.Context, eng Engine, m *contract.Withdrawal) error {
	if err := sameDecimals(m.Decimals); err != nil {
		return fmt.Errorf("%w: withdrawal %s: %v", errRefused, m.WithdrawalID, err)
	}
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
		if idReused(err) || invalidAmount(err) {
			return fmt.Errorf("%w: withdrawal %s: %v", errRefused, m.WithdrawalID, err)
		}
		return err
	}
	return nil
}

// sameDecimals checks that the system of record keeps credits to the engine's decimals (RoundingDecimals): with
// other decimals the ledger and the balances would keep amounts apart. A message that does not say is not checked.
func sameDecimals(d *int) error {
	if d != nil && *d != RoundingDecimals {
		return fmt.Errorf("the system of record keeps credits to %d decimals, the engine to %d", *d, RoundingDecimals)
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

// RoundingDecimals is the decimals amounts keep: the engine's general.rounding_decimals, which CheckEngine adopts
// before the holder applies anything (useDecimals). A line is charged the change it makes to a running total rounded
// once, so a call differs from its exact price by half a unit of the last decimal at most per row however many lines
// it has. Read only once the holder runs.
var RoundingDecimals = 6

// maxDecimals is the most decimals amounts can keep: they are counted in billionths (amountScale).
const maxDecimals = 9

// useDecimals makes amounts keep n decimals, the engine's.
func useDecimals(n int) error {
	if n < 0 || n > maxDecimals {
		return fmt.Errorf("engine keeps %d decimals, want 0 to %d (general.rounding_decimals)", n, maxDecimals)
	}
	RoundingDecimals = n
	roundingScale = new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil)
	return nil
}

// AmountUnit is the smallest amount kept, in billionths: one unit of the last of RoundingDecimals.
func AmountUnit() int64 { return amountScale / roundingScale.Int64() }

// ErrEngineUnanswered: the engine did not answer, as while it is still starting.
var ErrEngineUnanswered = errors.New("engine did not answer")

// CheckEngine reads the decimals the engine keeps and makes amounts keep them (RoundingDecimals); it refuses more
// than maxDecimals. An engine that does not answer is ErrEngineUnanswered.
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
	return useDecimals(int(decimals))
}

// DefaultRetentionMargin is the margin of ReplayWindow.
const DefaultRetentionMargin = 14 * 24 * time.Hour

// ReplayWindow is how long after its first application a message can come back to be applied: the stream keeps it
// for streamMaxAge (0: for good), and another source (a restored backup republishing old rows, a kept refusal applied
// by hand) can bring it back up to horizon later and then into the stream again, plus margin for a recovery that takes
// days, clocks that differ and messages applied late. 0 means for good.
func ReplayWindow(streamMaxAge, horizon, margin time.Duration) time.Duration {
	if streamMaxAge == 0 {
		return 0
	}
	return streamMaxAge + horizon + margin
}

// CheckMoneyRecordRetention refuses to run when the engine may forget that a charge was taken before that charge can
// come again: its money records must outlive ReplayWindow. Records kept for good always pass; an engine that does not
// say how long it keeps them never does.
func CheckMoneyRecordRetention(ctx context.Context, eng Engine, streamMaxAge, horizon, margin time.Duration) error {
	var section map[string]any
	if err := eng.Call(ctx, utils.ConfigSv1GetConfig,
		&config.SectionWithAPIOpts{Section: config.DATADB_JSN}, &section); err != nil {
		return fmt.Errorf("read engine data_db config: %w", err)
	}
	db, _ := section[config.DATADB_JSN].(map[string]any)
	opts, _ := db[utils.OptsCfg].(map[string]any)
	raw, ok := opts[utils.RedisMoneyRecordTTLCfg].(string)
	if !ok {
		return fmt.Errorf("engine does not say how long it keeps money records (data_db.opts.%s)",
			utils.RedisMoneyRecordTTLCfg)
	}
	ttl, err := utils.ParseDurationWithNanosecs(raw)
	if err != nil {
		return fmt.Errorf("engine data_db.opts.%s %q: %w", utils.RedisMoneyRecordTTLCfg, raw, err)
	}
	if ttl == 0 {
		return nil
	}
	need := ReplayWindow(streamMaxAge, horizon, margin)
	if need == 0 {
		return fmt.Errorf("the engine forgets money records after %s, but the stream keeps messages for good: a "+
			"message applied again later would be charged again (set data_db.opts.%s to 0, or give the stream a "+
			"max age)", ttl, utils.RedisMoneyRecordTTLCfg)
	}
	if ttl < need {
		return fmt.Errorf("the engine forgets money records after %s, want at least %s (stream %s + replay "+
			"horizon %s + margin %s): a message applied again later would be charged again", ttl, need,
			streamMaxAge, horizon, margin)
	}
	return nil
}
