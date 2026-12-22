// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/guardian"
	"github.com/cgrates/cgrates/utils"
)

// amountKeyPrefix keeps the keys of amount debits apart from the keys of rated debits, refunds and top-ups.
const amountKeyPrefix = "amount:"

// AmountDebit is one exact amount to take from an account's monetary balances, priced by the caller: the engine
// rates nothing. Key is the charge's own id; At is when the charge was first applied, which decides the balances
// past their expiry.
type AmountDebit struct {
	// Condition, if any, is checked and written with the money, atomically (MoneyCondition).
	Condition *MoneyCondition
	// Allowances, if any, are applied to allowances with the money, in order and atomically (AllowanceStep).
	Allowances []*AllowanceStep
	Tenant     string
	Account    string
	Key        string
	Category   string // what the amount is for, kept with the debit as its evidence
	Amount     float64
	At         time.Time
	APIOpts    map[string]any // utils.OptsMoneyFenceKey and utils.OptsMoneyFence fence the write
	// Legs are further accounts of the tenant debited in the same write, each its own amount, with the same category
	// and At: a call charged to its account and to every account above it, all or none (linked transfers). Each
	// account appears once, the debit's own included.
	Legs []*AmountLeg
	// Priced are amounts the engine adds from registered calculations of the quantities the steps post on
	// accumulators (PricedQuantity), priced under the accumulators' locks.
	Priced []*PricedQuantity
	// Identity, when set, is what makes the request the same request: its money record hash covers the account
	// and Identity only, not the amounts and steps derived from it. A repeat of the key with the same Identity is
	// answered from the record whatever it derived this time (a caller whose own state moved since, applying the
	// same operation again); another Identity is refused (utils.ErrIDReused). Stripe idempotency keys.
	Identity string
}

// AmountLeg is one further account an AmountDebit debits, and its amount.
type AmountLeg struct {
	Account string
	Amount  float64
}

// AmountDebited is what an amount debit did: the amount and the account before and after it (AccountSummary, each
// balance's Initial and Value). Fresh is false when the debit was answered from its money record: the account
// summary is then the one of the first debit, not the account now.
type AmountDebited struct {
	// ConditionWritten is true when the request's Condition held and was written with the money. An engine that
	// knows no condition leaves it false.
	ConditionWritten bool
	Cost             float64
	AccountSummary   *AccountSummary
	Fresh            bool
	// Allowances is what each of the request's AllowanceSteps did, as first done when answered from the record.
	Allowances []*AllowanceDone `json:",omitempty"`
	// Legs is what each of the request's Legs took, in its order.
	Legs []*LegDebited `json:",omitempty"`
	// Priced is what each of the request's Priced took, as first done when answered from the record.
	Priced []*PricedDone `json:",omitempty"`
}

// LegDebited is what an AmountLeg took: its cost and its account before and after.
type LegDebited struct {
	Account        string
	Cost           float64
	AccountSummary *AccountSummary
}

// DebitAmount takes d.Amount from the account once per key: from its monetary balances in spending order (highest
// weight first, then by id), skipping disabled ones and ones expired at d.At, each down to zero, and what is left from
// its default balance, below zero. Each of d.Legs is taken from its account the same way, in the same write. The
// accounts and the key's money record are stored in one write; a repeat finds the
// record and is answered from it, and a repeat of the key with another account, category or amount is refused
// (utils.ErrIDReused). It refuses a missing account (utils.ErrAccountNotFound), a disabled one
// (utils.ErrAccountDisabled) and an account with shared balances, which it does not spend (utils.ErrSharedBalance: apart from
// utils.ErrNotImplemented, which says the DataDB keeps no money records).
// As a rated debit does, it counts what each balance gave in the account's unit counters and runs the account's
// action triggers, which drop the balances expired by now (rals.remove_expired); it runs them once, after the answer
// is taken, so a credit spendable at At and expired since is still told as spent. It publishes the account to the
// thresholds and stats rals is connected to, as a rated debit does. fltrS is what the triggers' filters are checked with.
// d.APIOpts may fence the write (utils.OptsMoneyFence). It needs a DataDB that stores money records.
func DebitAmount(d AmountDebit, fltrS *FilterS) (*AmountDebited, error) {
	if d.Key == utils.EmptyString || d.Account == utils.EmptyString || d.Tenant == utils.EmptyString || d.At.IsZero() {
		return nil, utils.NewErrMandatoryIeMissing("Key", utils.AccountField, utils.Tenant, "At")
	}
	if err := checkAmount("Amount", d.Amount, true); err != nil {
		return nil, err
	}
	accIDs, err := debitAccountIDs(d)
	if err != nil {
		return nil, err
	}
	fence, err := moneyFenceOf(d.APIOpts)
	if err != nil {
		return nil, err
	}
	if d.Condition != nil {
		if err := checkMoneyCondition(d.Condition, fence); err != nil {
			return nil, err
		}
	}
	if len(d.Priced) != 0 {
		if err := checkPriced(d); err != nil {
			return nil, err
		}
	}
	if _, ok := dm.moneyWriter(); !ok {
		return nil, utils.ErrNotImplemented
	}
	var allowances []Resources // each step's
	if len(d.Allowances) != 0 {
		for _, s := range d.Allowances {
			if err := s.check(); err != nil {
				return nil, err
			}
		}
		if _, ok := dm.dataDB.(allowanceWriter); !ok {
			return nil, fmt.Errorf("%w: the DataDB stores no allowances with money", utils.ErrNotImplemented)
		}
	}
	req := moneyRequest{Key: amountKeyPrefix + utils.ConcatenatedKey(accIDs[0], d.Key),
		Hash:  contentHash(amountContent(accIDs[0], d)...),
		fence: fence, at: d.At}
	// every account's lock, in one order for every debit: two debits of the same accounts never wait on each other
	lockIDs := make([]string, len(accIDs))
	for i, id := range accIDs {
		lockIDs[i] = utils.AccountPrefix + id
	}
	slices.Sort(lockIDs)
	if key := debitGroupKey(d, accIDs); key != utils.EmptyString { // the tree's debits share their locks' acquisition
		return runGrouped(key, lockIDs, allowanceSet{tnt: d.Tenant, steps: d.Allowances},
			func(allowances []Resources) (out *AmountDebited, err error) {
				for i := 0; ; i++ { // under the locks: a kept account another write changed is read again
					out, err = debitAmountLocked(accIDs, d, req, fltrS, allowances)
					if err == nil || err.Error() != utils.ErrAccountChanged.Error() || i == accountChangedRetries {
						return out, err
					}
				}
			})
	}
	if len(d.Allowances) != 0 { // the resources first, then the accounts: nothing takes an account's lock and then a resource's
		var unlock func()
		if allowances, unlock, err = lockAllowances(d.Tenant, d.Allowances); err != nil {
			return nil, err
		}
		defer unlock()
	}
	var out *AmountDebited
	for i := 0; ; i++ {
		err = guardian.Guardian.Guard(func() error {
			var errDebit error
			out, errDebit = debitAmountLocked(accIDs, d, req, fltrS, allowances)
			return errDebit
		}, config.CgrConfig().GeneralCfg().LockingTimeout, lockIDs...)
		if err == nil || err.Error() != utils.ErrAccountChanged.Error() || i == accountChangedRetries {
			return out, err
		}
	}
}

// debitAccountIDs is the tenant:account of the debit's own account, then of each leg, in order; it refuses a leg
// without an account or a valid amount, and an account named twice.
func debitAccountIDs(d AmountDebit) ([]string, error) {
	ids := []string{utils.ConcatenatedKey(d.Tenant, d.Account)}
	for i, l := range d.Legs {
		if l == nil || l.Account == utils.EmptyString {
			return nil, utils.NewErrMandatoryIeMissing(fmt.Sprintf("Legs[%d].Account", i))
		}
		if err := checkAmount(fmt.Sprintf("Legs[%d].Amount", i), l.Amount, true); err != nil {
			return nil, err
		}
		id := utils.ConcatenatedKey(d.Tenant, l.Account)
		if slices.Contains(ids, id) {
			return nil, fmt.Errorf("%w: account %s debited twice", utils.ErrInvalidAmount, id)
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// exactUnits is how many of its smallest units (general rounding_decimals) a balance adds and takes exactly: a value
// of n units is the float64 nearest n/10^decimals, and a sum of two such, rounded, is again the nearest while
// float64's error on it stays under half a unit. 2^50 leaves a factor of four: 1.1 thousand million credits at six
// decimals.
const exactUnits = 1 << 50

// checkAmount refuses an amount that is not a finite number of zero or more, and with whole, one that is not a whole
// number of the balances' smallest unit (general rounding_decimals): the balance would round it (Balance.SetValue)
// and the money record would hold another amount than the account moved. A whole amount's shortest form (its money
// record hash) is then its one canonical form.
// An amount past exactUnits smallest units is refused too: near there a float64 no longer tells neighbouring amounts
// apart, and a debit could move none or another.
func checkAmount(name string, amount float64, whole bool) error {
	if math.IsNaN(amount) || math.IsInf(amount, 0) || amount < 0 {
		return fmt.Errorf("%w: %s %v is not a finite amount of zero or more", utils.ErrInvalidAmount, name, amount)
	}
	if !whole {
		return nil
	}
	decimals := config.CgrConfig().GeneralCfg().RoundingDecimals
	if amount*math.Pow10(decimals) > exactUnits {
		return fmt.Errorf("%w: %s %v is past what a balance keeps exactly at %d decimals", utils.ErrInvalidAmount,
			name, amount, decimals)
	}
	if exact, err := strconv.ParseFloat(strconv.FormatFloat(amount, 'f', decimals, 64), 64); err != nil ||
		exact != amount {
		return fmt.Errorf("%w: %s %v has more than %d decimals", utils.ErrInvalidAmount, name, amount, decimals)
	}
	return nil
}

// amountContent is what a debit's money record hash covers: a repeat of the key with any of it other is refused.
func amountContent(accID string, d AmountDebit) []string {
	if d.Identity != utils.EmptyString {
		return []string{accID, "identity", d.Identity}
	}
	f := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	content := []string{accID, d.Category, f(d.Amount)}
	for _, s := range d.Allowances {
		content = append(content, s.content()...)
	}
	for _, l := range d.Legs {
		content = append(content, "leg", l.Account, f(l.Amount))
	}
	for _, p := range d.Priced {
		content = append(content, p.content()...)
	}
	return content
}

func debitAmountLocked(accIDs []string, d AmountDebit, req moneyRequest, fltrS *FilterS,
	allowances []Resources) (*AmountDebited, error) {
	// a debit is written without reading its key first: the write refuses a key already recorded (utils.ErrExists)
	// before it changes anything, and the debit is then answered from its record. Each account comes from the last
	// debit of it when one kept it (debitAccounts), so a debit is one round trip when nothing else wrote them
	out, err := debitAmountFresh(accIDs, d, req, fltrS, allowances)
	if err == nil || err.Error() == utils.ErrAccountChanged.Error() || err.Error() == utils.ErrMoneyFenced.Error() {
		return out, err
	}
	// anything else may be a repeat: one recorded is answered from its record, whatever the accounts are now
	rec, rerr := dm.moneyRecord(req)
	if rerr == utils.ErrNotFound {
		return nil, err
	}
	if rerr != nil {
		return nil, rerr
	}
	if err := rec.sameRequest(req); err != nil {
		return nil, err
	}
	if err := rec.verified(); err != nil {
		return nil, err
	}
	if rec.CallCost == nil || len(rec.Legs) != len(d.Legs) {
		return nil, utils.ErrIDReused
	}
	if err := triggersAgain(accIDs[0], rec.CallCost.AccountSummary, fltrS); err != nil {
		return nil, err
	}
	out = &AmountDebited{Cost: rec.CallCost.Cost, AccountSummary: rec.CallCost.AccountSummary,
		Allowances: rec.Allowances, Priced: rec.Priced}
	for i, cc := range rec.Legs {
		if err := triggersAgain(accIDs[i+1], cc.AccountSummary, fltrS); err != nil {
			return nil, err
		}
		out.Legs = append(out.Legs, &LegDebited{Account: d.Legs[i].Account, Cost: cc.Cost,
			AccountSummary: cc.AccountSummary})
	}
	return out, nil
}

// debited is one account a debit took from: the account as it leaves it, its summary before, and its call cost.
type debited struct {
	acc     *Account
	initial *AccountSummary
	cc      *CallCost
}

// debitAmountFresh debits an amount not recorded yet. It refuses one recorded with utils.ErrExists, before anything
// is written.
func debitAmountFresh(accIDs []string, d AmountDebit, req moneyRequest, fltrS *FilterS,
	allowances []Resources) (*AmountDebited, error) {
	amounts := []float64{d.Amount}
	for _, l := range d.Legs {
		amounts = append(amounts, l.Amount)
	}
	took := make([]debited, len(accIDs))
	accs := make([]*Account, len(accIDs))
	spendable := make(map[string]float64, len(accIDs))
	var priced []*PricedDone
	var unchanged map[string]bool
	steps := d.Allowances
	if len(d.Priced) != 0 {
		var err error
		if amounts, priced, steps, err = priceQuantities(d, allowances, amounts); err != nil {
			return nil, err
		}
	}
	for i, accID := range accIDs {
		var err error
		if took[i], err = debitOne(accID, amounts[i], d); err != nil {
			return nil, err
		}
		accs[i] = took[i].acc
		if amounts[i] == 0 { // nothing taken: the account is as read (debitOne)
			if unchanged == nil {
				unchanged = make(map[string]bool, len(accIDs))
			}
			unchanged[accID] = true
		}
		spendable[accID] = spendableSteps(took[i].acc, d.Category, d.At)
	}
	rec := &MoneyRecord{Key: req.Key, Hash: req.Hash, CallCost: took[0].cc, CreatedAt: time.Now(), fence: req.fence,
		at: req.at, condition: d.Condition, Priced: priced, unchanged: unchanged}
	for _, t := range took[1:] {
		rec.Legs = append(rec.Legs, t.cc)
	}
	undo := func() {}
	if len(d.Allowances) != 0 {
		// judged on the accounts as this debit leaves them: a credit claim and the debit it pays for see one state
		done, changed, undoSteps, err := applyAllowances(allowances, steps, d.Tenant, accIDs[0], spendable)
		if err != nil {
			return nil, err
		}
		rec.Allowances, rec.resources, undo = done, changed, undoSteps
	}
	if err := dm.setAccountsWithRecord(accs, rec); err != nil { // sealed by the write
		undo()          // memory never shows what was not stored
		return nil, err // the accounts taken out are not kept: changed for a debit that did not happen
	}
	for _, r := range rec.resources { // stored with the money
		r.Stored()
		if r.dirty != nil {
			*r.dirty = false
		}
	}
	for _, t := range took {
		afterDebit(t, fltrS)
	}
	out := &AmountDebited{Cost: took[0].cc.Cost, AccountSummary: took[0].cc.AccountSummary, Fresh: true,
		ConditionWritten: d.Condition != nil, Allowances: rec.Allowances, Priced: priced}
	for i, t := range took[1:] {
		out.Legs = append(out.Legs, &LegDebited{Account: d.Legs[i].Account, Cost: t.cc.Cost,
			AccountSummary: t.cc.AccountSummary})
	}
	return out, nil
}

// debitOne takes amount from the account accID in memory: from its monetary balances usable for d's category at
// d.At in spending order, the rest from its default balance, below zero. Nothing is stored.
func debitOne(accID string, amount float64, d AmountDebit) (debited, error) {
	acc := takeDebitAccount(accID)
	if acc == nil {
		var err error
		if acc, err = dm.GetAccount(accID); err == utils.ErrNotFound {
			return debited{}, utils.ErrAccountNotFound
		} else if err != nil {
			return debited{}, err
		}
	}
	if acc.Disabled {
		return debited{}, utils.ErrAccountDisabled
	}
	initial := acc.AsAccountSummary()
	// what is taken, and told as the cost, is the amount at the engine's rounding: a finer amount never records a
	// cost that moved no money
	amount = utils.Round(amount, globalRoundingDecimals, utils.MetaRoundingMiddle)
	_, account := utils.SplitConcatenatedKey(accID)[0], utils.SplitConcatenatedKey(accID)[1]
	cc := &CallCost{Category: d.Category, Tenant: d.Tenant, Account: account, Subject: account, Cost: amount}
	left := amount
	for _, b := range acc.getBalancesForPrefix(utils.MetaAny, d.Category, utils.MetaMonetary, "", d.At) {
		if len(b.SharedGroups) != 0 {
			return debited{}, utils.ErrSharedBalance
		}
		if left <= 0 {
			break
		}
		if b.GetValue() > 0 {
			take := min(left, b.GetValue())
			b.SubtractValue(take)
			acc.UnitCounters.addUnits(take, utils.MetaMonetary, cc, b)
			left = utils.Round(left-take, globalRoundingDecimals, utils.MetaRoundingMiddle)
		}
		// a blocker is the last balance spent, as in a rated debit, also once it is empty
		if b.Blocker && left > 0 {
			return debited{}, utils.ErrInsufficientCreditBalanceBlocker
		}
	}
	if left > 0 {
		acc.GetDefaultMoneyBalance().SubtractValue(left)
		acc.UnitCounters.addUnits(left, utils.MetaMonetary, cc, &Balance{Value: left})
	}
	// what each balance gave is told before the action triggers run (they drop the balances expired by now, and a
	// credit spendable at d.At that has expired since must still be told as spent)
	summary := acc.AsAccountSummary()
	summary.SetInitialValue(initial)
	cc.AccountSummary = summary
	return debited{acc: acc, initial: initial, cc: cc}, nil
}

// afterDebit runs what follows a stored debit of one account: its action triggers, the store of balances they
// dropped, the kept copy for the next debit, and its publication.
func afterDebit(t debited, fltrS *FilterS) {
	acc := t.acc
	// the triggers run once, after the units are counted (a rated debit runs them per balance), and only once the
	// debit is stored with its money record: a trigger that fires stores the account itself, and before the write it
	// would keep the debit without its record, which a replay of the charge would then take again
	version, kept := acc.Version, acc.balanceCount()
	acc.ExecuteActionTriggers(nil, fltrS)
	// the triggers drop the balances expired by now; when no trigger stored the account, it is stored without them,
	// as a rated debit stores it. The debit is already stored, so a failure here only leaves them for the next write.
	if acc.Version == version && acc.balanceCount() < kept {
		if err := dm.SetAccount(acc); err != nil {
			utils.Logger.Warning(fmt.Sprintf("<%s> account %s keeps its expired balances: %v",
				utils.RALService, acc.ID, err))
		}
	} else if acc.Version == version && len(acc.ActionTriggers) == 0 {
		keepDebitAccount(acc) // as stored: the next debit of it starts from it
	}
	// as a rated debit's balances do, once the debit is stored: to the thresholds and stats rals is connected to
	initBal := make(map[string]float64, len(t.initial.BalanceSummaries))
	for _, b := range t.initial.BalanceSummaries {
		initBal[b.UUID] = b.Value
	}
	acc.Publish(initBal)
}

// balanceCount is the number of balances the account holds, of every type.
func (acc *Account) balanceCount() (n int) {
	for _, bs := range acc.BalanceMap {
		n += len(bs)
	}
	return n
}

// triggersAgain runs the account's action triggers for the balances a stored debit spent, when the debit is asked
// again: the triggers run after the debit is stored, and a crash between the two would otherwise leave them never
// run. A trigger that ran is marked executed with the account it stored, so it does not run twice.
func triggersAgain(accID string, spent *AccountSummary, fltrS *FilterS) error {
	acc, err := dm.GetAccount(accID)
	if err == utils.ErrNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	if len(acc.ActionTriggers) == 0 || spent == nil {
		return nil
	}
	uuids := make(map[string]bool, len(spent.BalanceSummaries))
	for _, b := range spent.BalanceSummaries {
		if b.Initial != b.Value {
			uuids[b.UUID] = true
		}
	}
	for _, bs := range acc.BalanceMap {
		for _, b := range bs {
			if uuids[b.Uuid] {
				b.dirty = true
			}
		}
	}
	acc.ExecuteActionTriggers(nil, fltrS)
	return nil
}
