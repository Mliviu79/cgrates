// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"fmt"
	"math"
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
}

// DebitAmount takes d.Amount from the account once per key: from its monetary balances in spending order (highest
// weight first, then by id), skipping disabled ones and ones expired at d.At, each down to zero, and what is left from
// its default balance, below zero. The account and the key's money record are stored in one write; a repeat finds the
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
	fence, err := moneyFenceOf(d.APIOpts)
	if err != nil {
		return nil, err
	}
	if d.Condition != nil {
		if err := checkMoneyCondition(d.Condition, fence); err != nil {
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
		// the resources first, then the account: nothing takes an account's lock and then a resource's
		var unlock func()
		if allowances, unlock, err = lockAllowances(d.Tenant, d.Allowances); err != nil {
			return nil, err
		}
		defer unlock()
	}
	accID := utils.ConcatenatedKey(d.Tenant, d.Account)
	req := moneyRequest{Key: amountKeyPrefix + utils.ConcatenatedKey(accID, d.Key),
		Hash:  contentHash(amountContent(accID, d)...),
		fence: fence}
	var out *AmountDebited
	for i := 0; ; i++ {
		err = guardian.Guardian.Guard(func() error {
			var errDebit error
			out, errDebit = debitAmountLocked(accID, d, req, fltrS, allowances)
			return errDebit
		}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.AccountPrefix+accID)
		if err == nil || err.Error() != utils.ErrAccountChanged.Error() || i == accountChangedRetries {
			return out, err
		}
	}
}

// checkAmount refuses an amount that is not a finite number of zero or more, and with whole, one that is not a whole
// number of the balances' smallest unit (general rounding_decimals): the balance would round it (Balance.SetValue)
// and the money record would hold another amount than the account moved. A whole amount's shortest form (its money
// record hash) is then its one canonical form.
func checkAmount(name string, amount float64, whole bool) error {
	if math.IsNaN(amount) || math.IsInf(amount, 0) || amount < 0 {
		return fmt.Errorf("%w: %s %v is not a finite amount of zero or more", utils.ErrInvalidAmount, name, amount)
	}
	if !whole {
		return nil
	}
	decimals := config.CgrConfig().GeneralCfg().RoundingDecimals
	if exact, err := strconv.ParseFloat(strconv.FormatFloat(amount, 'f', decimals, 64), 64); err != nil ||
		exact != amount {
		return fmt.Errorf("%w: %s %v has more than %d decimals", utils.ErrInvalidAmount, name, amount, decimals)
	}
	return nil
}

// amountContent is what a debit's money record hash covers: a repeat of the key with any of it other is refused.
func amountContent(accID string, d AmountDebit) []string {
	content := []string{accID, d.Category, strconv.FormatFloat(d.Amount, 'g', -1, 64)}
	for _, s := range d.Allowances {
		content = append(content, s.content()...)
	}
	return content
}

func debitAmountLocked(accID string, d AmountDebit, req moneyRequest, fltrS *FilterS,
	allowances []Resources) (*AmountDebited, error) {
	// a debit is written without reading its key first: the write refuses a key already recorded (utils.ErrExists)
	// before it changes anything, and the debit is then answered from its record. The account comes from the last
	// debit of it when one kept it (debitAccounts), so a debit is one round trip when nothing else wrote the account
	out, err := debitAmountFresh(accID, d, req, fltrS, allowances)
	if err == nil || err.Error() == utils.ErrAccountChanged.Error() || err.Error() == utils.ErrMoneyFenced.Error() {
		return out, err
	}
	// anything else may be a repeat: one recorded is answered from its record, whatever the account is now
	rec, rerr := dm.GetMoneyRecord(req.Key)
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
	if rec.CallCost == nil {
		return nil, utils.ErrIDReused
	}
	if err := triggersAgain(accID, rec.CallCost.AccountSummary, fltrS); err != nil {
		return nil, err
	}
	return &AmountDebited{Cost: rec.CallCost.Cost, AccountSummary: rec.CallCost.AccountSummary,
		Allowances: rec.Allowances}, nil
}

// debitAmountFresh debits an amount not recorded yet. It refuses one recorded with utils.ErrExists, before anything
// is written.
func debitAmountFresh(accID string, d AmountDebit, req moneyRequest, fltrS *FilterS,
	allowances []Resources) (*AmountDebited, error) {
	acc := takeDebitAccount(accID)
	if acc == nil {
		var err error
		if acc, err = dm.GetAccount(accID); err == utils.ErrNotFound {
			return nil, utils.ErrAccountNotFound
		} else if err != nil {
			return nil, err
		}
	}
	if acc.Disabled {
		return nil, utils.ErrAccountDisabled
	}
	initial := acc.AsAccountSummary()
	// what is taken, and told as the cost, is the amount at the engine's rounding: a finer amount never records a
	// cost that moved no money
	amount := utils.Round(d.Amount, globalRoundingDecimals, utils.MetaRoundingMiddle)
	cc := &CallCost{Category: d.Category, Tenant: d.Tenant, Account: d.Account, Subject: d.Account, Cost: amount}
	left := amount
	for _, b := range acc.getBalancesForPrefix(utils.MetaAny, d.Category, utils.MetaMonetary, "", d.At) {
		if len(b.SharedGroups) != 0 {
			return nil, utils.ErrSharedBalance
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
			return nil, utils.ErrInsufficientCreditBalanceBlocker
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
	rec := &MoneyRecord{Key: req.Key, Hash: req.Hash, CallCost: cc, CreatedAt: time.Now(), fence: req.fence,
		condition: d.Condition}
	undo := func() {}
	if len(d.Allowances) != 0 {
		// judged on the account as this debit leaves it: a credit claim and the debit it pays for see one state
		done, changed, undoSteps, err := applyAllowances(allowances, d.Allowances, d.Tenant,
			spendableSteps(acc, d.Category, d.At))
		if err != nil {
			return nil, err
		}
		rec.Allowances, rec.resources, undo = done, changed, undoSteps
	}
	if err := dm.setAccountsWithRecord([]*Account{acc}, rec.sealed()); err != nil {
		undo()          // memory never shows what was not stored
		return nil, err // the account taken out is not kept: changed for a debit that did not happen
	}
	for _, r := range rec.resources { // stored with the money
		r.Stored()
		if r.dirty != nil {
			*r.dirty = false
		}
	}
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
				utils.RALService, accID, err))
		}
	} else if acc.Version == version && len(acc.ActionTriggers) == 0 {
		keepDebitAccount(acc) // as stored: the next debit of it starts from it
	}
	// as a rated debit's balances do, once the debit is stored: to the thresholds and stats rals is connected to
	initBal := make(map[string]float64, len(initial.BalanceSummaries))
	for _, b := range initial.BalanceSummaries {
		initBal[b.UUID] = b.Value
	}
	acc.Publish(initBal)
	return &AmountDebited{Cost: cc.Cost, AccountSummary: summary, Fresh: true,
		ConditionWritten: d.Condition != nil, Allowances: rec.Allowances}, nil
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
