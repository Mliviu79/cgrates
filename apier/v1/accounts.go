// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package v1

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/guardian"
	"github.com/cgrates/cgrates/utils"
)

type AccountActionTiming struct {
	ActionPlanId string    // The id of the ActionPlanId profile attached to the account
	Uuid         string    // The id to reference this particular ActionTiming
	ActionsId    string    // The id of actions which will be executed
	NextExecTime time.Time // Next execution time
}

func (apierSv1 *APIerSv1) GetAccountActionPlan(ctx *context.Context, attrs *utils.TenantAccount, reply *[]*AccountActionTiming) error {
	if missing := utils.MissingStructFields(attrs, []string{utils.AccountField}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(strings.Join(missing, ","), "")
	}
	tnt := attrs.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	acntID := utils.ConcatenatedKey(tnt, attrs.Account)
	accountATs := make([]*AccountActionTiming, 0) // needs to be initialized if remains empty
	if err := guardian.Guardian.Guard(func() error {
		acntAPids, err := apierSv1.DataManager.GetAccountActionPlans(acntID, true, true, utils.NonTransactional)
		if err != nil && err != utils.ErrNotFound {
			return utils.NewErrServerError(err)
		}
		var acntAPs []*engine.ActionPlan
		for _, apID := range acntAPids {
			if ap, err := apierSv1.DataManager.GetActionPlan(apID, true, true, utils.NonTransactional); err != nil {
				return err
			} else if ap != nil {
				acntAPs = append(acntAPs, ap)
			}
		}

		for _, ap := range acntAPs {
			for _, at := range ap.ActionTimings {
				accountATs = append(accountATs, &AccountActionTiming{
					ActionPlanId: ap.Id,
					Uuid:         at.Uuid,
					ActionsId:    at.ActionsID,
					NextExecTime: at.GetNextStartTime(time.Now()),
				})
			}
		}
		return nil
	}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.ActionPlanPrefix); err != nil {
		return err
	}
	*reply = accountATs
	return nil
}

type AttrRemoveActionTiming struct {
	ActionPlanId    string // Id identifying the ActionTimings profile
	ActionTimingId  string // Internal CGR id identifying particular ActionTiming, *all for all user related ActionTimings to be canceled
	Tenant          string // Tenant the account belongs to
	Account         string // Account name
	ReloadScheduler bool   // If set it will reload the scheduler after adding
}

// Removes an ActionTimings or parts of it depending on filters being set
func (apierSv1 *APIerSv1) RemoveActionTiming(ctx *context.Context, attrs *AttrRemoveActionTiming, reply *string) (err error) {
	if missing := utils.MissingStructFields(attrs, []string{"ActionPlanId"}); len(missing) != 0 { // Only mandatory ActionPlanId
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	var accID string
	if len(attrs.Account) != 0 { // Presence of Account requires complete account details to be provided
		if missing := utils.MissingStructFields(attrs, []string{utils.AccountField}); len(missing) != 0 {
			return utils.NewErrMandatoryIeMissing(missing...)
		}
		tnt := attrs.Tenant
		if tnt == utils.EmptyString {
			tnt = apierSv1.Config.GeneralCfg().DefaultTenant
		}
		accID = utils.ConcatenatedKey(tnt, attrs.Account)
	}

	var remAcntAPids []string // list of accounts who's indexes need modification
	if err = guardian.Guardian.Guard(func() error {
		ap, err := apierSv1.DataManager.GetActionPlan(attrs.ActionPlanId, true, true, utils.NonTransactional)
		if err != nil {
			return err
		} else if ap == nil {
			return utils.ErrNotFound
		}
		if accID != "" {
			delete(ap.AccountIDs, accID)
			remAcntAPids = append(remAcntAPids, accID)
			err = apierSv1.DataManager.SetActionPlan(ap.Id, ap, true, utils.NonTransactional)
			goto UPDATE
		}
		if attrs.ActionTimingId != "" { // delete only a action timing from action plan
			for i, at := range ap.ActionTimings {
				if at.Uuid == attrs.ActionTimingId {
					ap.ActionTimings[i] = ap.ActionTimings[len(ap.ActionTimings)-1]
					ap.ActionTimings = ap.ActionTimings[:len(ap.ActionTimings)-1]
					break
				}
			}
			err = apierSv1.DataManager.SetActionPlan(ap.Id, ap, true, utils.NonTransactional)
			goto UPDATE
		}
		if attrs.ActionPlanId != "" { // delete the entire action plan
			ap.ActionTimings = nil              // will delete the action plan
			for acntID := range ap.AccountIDs { // Make sure we clear indexes for all accounts
				remAcntAPids = append(remAcntAPids, acntID)
			}
			err = apierSv1.DataManager.SetActionPlan(ap.Id, ap, true, utils.NonTransactional)
			goto UPDATE
		}

	UPDATE:
		if err != nil {
			return err
		}
		if err := apierSv1.ConnMgr.Call(context.TODO(), apierSv1.Config.ApierCfg().CachesConns,
			utils.CacheSv1ReloadCache, &utils.AttrReloadCacheWithAPIOpts{
				ActionPlanIDs: []string{attrs.ActionPlanId},
			}, reply); err != nil {
			return err
		}
		for _, acntID := range remAcntAPids {
			if err = apierSv1.DataManager.RemAccountActionPlans(acntID, []string{attrs.ActionPlanId}); err != nil {
				return nil
			}
		}
		if len(remAcntAPids) != 0 {
			if err := apierSv1.ConnMgr.Call(context.TODO(), apierSv1.Config.ApierCfg().CachesConns,
				utils.CacheSv1ReloadCache, &utils.AttrReloadCacheWithAPIOpts{
					AccountActionPlanIDs: remAcntAPids,
				}, reply); err != nil {
				return err
			}
		}
		return nil
	}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.ActionPlanPrefix); err != nil {
		*reply = err.Error()
		return utils.NewErrServerError(err)
	}
	if attrs.ReloadScheduler {
		sched := apierSv1.SchedulerService.GetScheduler()
		if sched == nil {
			return errors.New(utils.SchedulerNotRunningCaps)
		}
		sched.Reload()
	}
	*reply = utils.OK
	return nil
}

// SetAccount adds a new account into dataDb. If already defined, returns success.
func (apierSv1 *APIerSv1) SetAccount(ctx *context.Context, attr *utils.AttrSetAccount, reply *string) (err error) {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	accID := utils.ConcatenatedKey(tnt, attr.Account)
	dirtyActionPlans := make(map[string]*engine.ActionPlan)
	if err = guardian.Guardian.Guard(func() error {
		var ub *engine.Account
		if bal, _ := apierSv1.DataManager.GetAccount(accID); bal != nil {
			ub = bal
		} else { // Not found in db, create it here
			ub = &engine.Account{
				ID: accID,
			}
		}
		if attr.ActionPlanID != "" {
			if err := guardian.Guardian.Guard(func() error {
				acntAPids, err := apierSv1.DataManager.GetAccountActionPlans(accID, true, true, utils.NonTransactional)
				if err != nil && err != utils.ErrNotFound {
					return err
				}
				// clean previous action plans
				for i := 0; i < len(acntAPids); {
					apID := acntAPids[i]
					if apID == attr.ActionPlanID {
						i++ // increase index since we don't remove from slice
						continue
					}
					ap, err := apierSv1.DataManager.GetActionPlan(apID, true, true, utils.NonTransactional)
					if err != nil {
						return err
					}
					delete(ap.AccountIDs, accID)
					dirtyActionPlans[apID] = ap
					acntAPids = append(acntAPids[:i], acntAPids[i+1:]...) // remove the item from the list so we can overwrite the real list
				}
				if !slices.Contains(acntAPids, attr.ActionPlanID) { // Account not yet attached to action plan, do it here
					ap, err := apierSv1.DataManager.GetActionPlan(attr.ActionPlanID, true, true, utils.NonTransactional)
					if err != nil {
						return err
					}
					if ap.AccountIDs == nil {
						ap.AccountIDs = make(utils.StringMap)
					}
					ap.AccountIDs[accID] = true
					dirtyActionPlans[attr.ActionPlanID] = ap
					acntAPids = append(acntAPids, attr.ActionPlanID)
					// create tasks
					for _, at := range ap.ActionTimings {
						if at.IsASAP() {
							t := &engine.Task{
								Uuid:      utils.GenUUID(),
								AccountID: accID,
								ActionsID: at.ActionsID,
							}
							if err = apierSv1.DataManager.DataDB().PushTask(t); err != nil {
								return err
							}
						}
					}
				}
				apIDs := make([]string, len(dirtyActionPlans))
				i := 0
				for actionPlanID, ap := range dirtyActionPlans {
					if err := apierSv1.DataManager.SetActionPlan(actionPlanID, ap, true, utils.NonTransactional); err != nil {
						return err
					}
					apIDs[i] = actionPlanID
					i++
				}
				if err := apierSv1.DataManager.SetAccountActionPlans(accID, acntAPids, true); err != nil {
					return err
				}
				return apierSv1.ConnMgr.Call(context.TODO(), apierSv1.Config.ApierCfg().CachesConns,
					utils.CacheSv1ReloadCache, &utils.AttrReloadCacheWithAPIOpts{
						AccountActionPlanIDs: []string{accID},
						ActionPlanIDs:        apIDs,
					}, reply)
			}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.ActionPlanPrefix); err != nil {
				return err
			}
		}

		if attr.ActionTriggersID != "" {
			atrs, err := apierSv1.DataManager.GetActionTriggers(attr.ActionTriggersID, false, utils.NonTransactional)
			if err != nil {
				return err
			}
			ub.ActionTriggers = atrs
			ub.InitCounters()
		}

		if alNeg, has := attr.ExtraOptions[utils.AllowNegative]; has {
			ub.AllowNegative = alNeg
		}
		if dis, has := attr.ExtraOptions[utils.Disabled]; has {
			ub.Disabled = dis
		}
		// All prepared, save account
		return apierSv1.DataManager.SetAccount(ub)
	}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.AccountPrefix+accID); err != nil {
		return utils.NewErrServerError(err)
	}
	if attr.ReloadScheduler && len(dirtyActionPlans) != 0 {
		sched := apierSv1.SchedulerService.GetScheduler()
		if sched == nil {
			return errors.New(utils.SchedulerNotRunningCaps)
		}
		sched.Reload()
	}
	*reply = utils.OK // This will mark saving of the account, error still can show up in actionTimingsId
	return nil
}

func (apierSv1 *APIerSv1) RemoveAccount(ctx *context.Context, attr *utils.AttrRemoveAccount, reply *string) (err error) {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	dirtyActionPlans := make(map[string]*engine.ActionPlan)
	accID := utils.ConcatenatedKey(tnt, attr.Account)
	if err = guardian.Guardian.Guard(func() error {
		// remove it from all action plans
		if err := guardian.Guardian.Guard(func() error {
			actionPlansMap, err := apierSv1.DataManager.GetAllActionPlans()
			if err == utils.ErrNotFound {
				// no action plans
				return nil
			}
			if err != nil {
				return err
			}

			for actionPlanID, ap := range actionPlansMap {
				if _, exists := ap.AccountIDs[accID]; exists {
					delete(ap.AccountIDs, accID)
					dirtyActionPlans[actionPlanID] = ap
				}
			}

			for actionPlanID, ap := range dirtyActionPlans {
				if err := apierSv1.DataManager.SetActionPlan(actionPlanID, ap, true,
					utils.NonTransactional); err != nil {
					return err
				}
			}
			return nil
		}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.ActionPlanPrefix); err != nil {
			return err
		}
		return apierSv1.DataManager.RemoveAccount(accID)
	}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.AccountPrefix+accID); err != nil {
		return utils.NewErrServerError(err)
	}
	if err = apierSv1.DataManager.RemAccountActionPlans(accID, nil); err != nil &&
		err.Error() != utils.ErrNotFound.Error() {
		return err
	}
	if err = apierSv1.ConnMgr.Call(context.TODO(), apierSv1.Config.ApierCfg().CachesConns,
		utils.CacheSv1ReloadCache, &utils.AttrReloadCacheWithAPIOpts{
			AccountActionPlanIDs: []string{accID},
		}, reply); err != nil {
		return
	}
	*reply = utils.OK
	return nil
}

func (apierSv1 *APIerSv1) GetAccounts(ctx *context.Context, attr *utils.AttrGetAccounts, reply *[]any) error {
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	var accountKeys []string
	var err error
	if len(attr.AccountIDs) == 0 {
		if accountKeys, err = apierSv1.DataManager.DataDB().GetKeysForPrefix(utils.AccountPrefix+tnt, utils.EmptyString); err != nil {
			return err
		}
	} else {
		for _, acntID := range attr.AccountIDs {
			if len(acntID) == 0 { // Source of error returned from redis (key not found)
				continue
			}
			accountKeys = append(accountKeys, utils.AccountPrefix+utils.ConcatenatedKey(tnt, acntID))
		}
	}
	if len(accountKeys) == 0 {
		return nil
	}
	var limitedAccounts []string
	if attr.Limit != 0 {
		max := math.Min(float64(attr.Offset+attr.Limit), float64(len(accountKeys)))
		limitedAccounts = accountKeys[attr.Offset:int(max)]
	} else {
		limitedAccounts = accountKeys[attr.Offset:]
	}
	retAccounts := make([]any, 0)
	for _, acntKey := range limitedAccounts {
		if acnt, err := apierSv1.DataManager.GetAccount(acntKey[len(utils.AccountPrefix):]); err != nil && err != utils.ErrNotFound { // Not found is not an error here
			return err
		} else if acnt != nil {
			if alNeg, has := attr.Filter[utils.AllowNegative]; has && alNeg != acnt.AllowNegative {
				continue
			}
			if dis, has := attr.Filter[utils.Disabled]; has && dis != acnt.Disabled {
				continue
			}
			retAccounts = append(retAccounts, acnt.AsOldStructure())
		}
	}
	*reply = retAccounts
	return nil
}

// GetAccount returns the account
func (apierSv1 *APIerSv1) GetAccount(ctx *context.Context, attr *utils.AttrGetAccount, reply *any) error {
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	tag := utils.ConcatenatedKey(tnt, attr.Account)
	userBalance, err := apierSv1.DataManager.GetAccount(tag)
	if err != nil {
		return err
	}

	*reply = userBalance.AsOldStructure()
	return nil
}

type AttrAddBalance struct {
	Tenant          string
	Account         string
	BalanceType     string
	Value           float64
	Balance         map[string]any
	ActionExtraData *map[string]any
	Overwrite       bool // When true it will reset if the balance is already there
	Cdrlog          bool
}

func (apierSv1 *APIerSv1) AddBalance(ctx *context.Context, attr *AttrAddBalance, reply *string) error {
	return apierSv1.modifyBalance(utils.MetaTopUp, attr, reply)
}

// AttrTopUpOnce names a top-up that is applied once per Key, however often it is sent.
type AttrTopUpOnce struct {
	Tenant    string
	Account   string
	BalanceID string // the monetary balance to add to, created when missing
	Value     float64
	Key       string // the top-up's own id, e.g. the payment's
	// Weight and ExpiryTime are set on the balance when the top-up creates it: a higher weight is spent first, and
	// a balance past its expiry (zero: none) is not spent.
	Weight     float64
	ExpiryTime time.Time
	APIOpts    map[string]any // utils.OptsMoneyFenceKey and utils.OptsMoneyFence fence the write
}

// TopUpOnce adds Value to the account once per Key: first to its default balance while that is below zero, the
// rest to the monetary balance BalanceID. It replies what went to the default balance; it needs a DataDB that stores
// money records.
func (apierSv1 *APIerSv1) TopUpOnce(ctx *context.Context, attr *AttrTopUpOnce, reply *float64) error {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField, "BalanceID", "Key"}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	if attr.Value <= 0 {
		return utils.NewErrMandatoryIeMissing(utils.Value)
	}
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	filled, err := engine.TopUpOnce(tnt, attr.Account, attr.BalanceID, attr.Value, attr.Key,
		engine.NewBalance{Weight: attr.Weight, ExpiryTime: attr.ExpiryTime}, attr.APIOpts)
	if err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = filled
	return nil
}

// AttrDebitAmount is an exact amount to take from an account once per Key (engine.AmountDebit).
type AttrDebitAmount struct {
	// Condition, if any, is checked and written with the money, atomically (engine.MoneyCondition); an engine whose
	// DataDB takes none refuses it (utils.ErrNotImplemented).
	Condition *engine.MoneyCondition
	// Allowances, if any, are applied to allowances with the money, in order and atomically (engine.AllowanceStep).
	Allowances []*engine.AllowanceStep
	Tenant     string
	Account    string
	Key        string
	Category   string
	Amount     float64
	At         time.Time
	APIOpts    map[string]any // utils.OptsMoneyFenceKey and utils.OptsMoneyFence fence the write
	// Legs are further accounts of the tenant debited in the same write (engine.AmountLeg).
	Legs []*engine.AmountLeg
	// Priced are amounts priced from registered calculations (engine.PricedQuantity, APIerSv1.SetCalculation).
	Priced []*engine.PricedQuantity
	// Identity makes a repeat of the key the same request by the caller's content (engine.AmountDebit.Identity).
	Identity string
}

// DebitAmountIf is DebitAmount with a Condition, an Allowance step or a Leg it needs: a caller that must not have
// them ignored calls it, so an engine that predates them fails the call (no such method) instead of debiting without.
func (apierSv1 *APIerSv1) DebitAmountIf(ctx *context.Context, attr *AttrDebitAmount, reply *engine.AmountDebited) error {
	if attr.Condition == nil && len(attr.Allowances) == 0 && len(attr.Legs) == 0 && len(attr.Priced) == 0 {
		return fmt.Errorf("%w: DebitAmountIf needs a condition, an allowance step or a leg",
			utils.ErrMoneyConditionInvalid)
	}
	return apierSv1.DebitAmount(ctx, attr, reply)
}

// DebitAmount takes an amount the caller priced from the account's monetary balances, without rating it
// (engine.DebitAmount); it needs a DataDB that stores money records.
func (apierSv1 *APIerSv1) DebitAmount(ctx *context.Context, attr *AttrDebitAmount, reply *engine.AmountDebited) error {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField, "Key"}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	out, err := engine.DebitAmount(engine.AmountDebit{Condition: attr.Condition, Allowances: attr.Allowances, Tenant: tnt, Account: attr.Account, Key: attr.Key,
		Category: attr.Category, Amount: attr.Amount, At: attr.At, APIOpts: attr.APIOpts, Legs: attr.Legs,
		Priced: attr.Priced, Identity: attr.Identity},
		apierSv1.FilterS)
	if err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = *out
	return nil
}

// MoneyCheckpoint stores the money writes the engine keeps in memory (data_db.opts.redisMoneyDeferred) in one
// transaction with Position, the place in the caller's input they cover: after a crash the caller replays its input
// from the position MoneyCheckpointPosition answers. With Incarnation (as MoneyCheckpointPosition answered it) it is
// refused with MONEY_MEMORY_LOST when the engine restarted since: what the caller wrote to the earlier engine's
// memory is gone, and the caller replays from the stored position instead of storing a later one over the gap.
func (apierSv1 *APIerSv1) MoneyCheckpoint(ctx *context.Context, args *AttrMoneyCheckpoint,
	reply *MoneyCheckpointReply) error {
	if args.Position == utils.EmptyString {
		return utils.NewErrMandatoryIeMissing("Position")
	}
	done, err := apierSv1.DataManager.MoneyCheckpointDelta(args.Incarnation, args.Position, args.Release,
		args.Delta)
	if err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = MoneyCheckpointReply{Number: done.Number, Previous: done.Previous, State: done.State}
	return nil
}

// MoneyCut takes the money writes the engine keeps in memory for the next MoneyCheckpoint, which stores those and none
// made since: a caller that holds its own requests still while it asks has a checkpoint of exactly that moment. It
// only swaps memory. Refused with MONEY_MEMORY_LOST as MoneyCheckpoint is.
func (apierSv1 *APIerSv1) MoneyCut(ctx *context.Context, args *AttrMoneyCut, reply *string) error {
	if err := apierSv1.DataManager.MoneyCutIn(args.Incarnation); err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = utils.OK
	return nil
}

// AttrMoneyCut is a MoneyCut request.
type AttrMoneyCut struct {
	Incarnation string // empty: not checked
}

// MoneyState answers every value the money checkpoints stored, with the last one's position and number: a copy kept
// from the checkpoints' changes (Delta) that missed one starts again from it.
func (apierSv1 *APIerSv1) MoneyState(ctx *context.Context, _ *utils.TenantWithAPIOpts, reply *MoneyStateReply) error {
	position, number, state, err := apierSv1.DataManager.MoneyState()
	if err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = MoneyStateReply{Position: position, Number: number, State: state}
	return nil
}

// MoneyStateReply is the money state the checkpoints stored, as of the last one (Position, Number).
type MoneyStateReply struct {
	Position string
	Number   uint64
	State    []*engine.MoneyStateEntry
}

// MoneyRestore stores State, a copy of what the money checkpoints stored (each key's or field's latest value, kept
// elsewhere from the State each checkpoint answered with Delta), as the checkpoint at Position: after the store was
// lost, the engine is back as it was at Position and the caller replays its input from there. Refused (EXISTS) when
// the store holds a checkpoint or this engine wrote since it started.
func (apierSv1 *APIerSv1) MoneyRestore(ctx *context.Context, args *AttrMoneyRestore, reply *MoneyCheckpointReply) error {
	if args.Position == utils.EmptyString {
		return utils.NewErrMandatoryIeMissing("Position")
	}
	n, err := apierSv1.DataManager.MoneyRestore(args.Position, args.State)
	if err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = MoneyCheckpointReply{Number: n}
	return nil
}

// AttrMoneyRestore is a MoneyRestore request.
type AttrMoneyRestore struct {
	Position string
	State    []*engine.MoneyStateEntry
}

// AttrMoneyCheckpoint is a MoneyCheckpoint request.
type AttrMoneyCheckpoint struct {
	Position    string
	Incarnation string // empty: not checked
	// Release deletes, with this checkpoint, the money records of the checkpoints numbered up to it (0: none): the
	// caller kept its input up to where any of their writes came from, and asks for none of them again.
	Release uint64
	// Delta answers every change the checkpoint stored (State) but its money records, so a copy kept elsewhere can
	// restore the store as of the cut (MoneyCut).
	Delta bool
}

// MoneyCheckpointReply is the checkpoint's number: its records are released by a later checkpoint's Release.
// Previous is the number of the checkpoint stored before it (0: none), so a copy kept from their changes (State, every
// change it stored in order, when asked with Delta) knows whether it missed one.
type MoneyCheckpointReply struct {
	Number   uint64
	Previous uint64
	State    []*engine.MoneyStateEntry
}

// MoneyCheckpointState is the position the last money checkpoint stored (empty when none did) and the name of the
// memory this engine keeps money writes in until the next one (a new name each start).
type MoneyCheckpointState struct {
	Position    string
	Incarnation string
}

// MoneyCheckpointPosition answers the position the last money checkpoint stored and this engine's incarnation.
func (apierSv1 *APIerSv1) MoneyCheckpointPosition(ctx *context.Context, _ *utils.TenantWithAPIOpts,
	reply *MoneyCheckpointState) error {
	inc, err := apierSv1.DataManager.MoneyIncarnation()
	if err != nil {
		return utils.APIErrorHandler(err)
	}
	pos, err := apierSv1.DataManager.MoneyCheckpointPosition()
	if err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = MoneyCheckpointState{Position: pos, Incarnation: inc}
	return nil
}

// SetCalculation registers a calculation that debits price accumulated quantities with (engine.Calculation): a
// version once registered is never changed.
func (apierSv1 *APIerSv1) SetCalculation(ctx *context.Context, c *engine.Calculation, reply *string) error {
	if c.Tenant == utils.EmptyString {
		c.Tenant = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	if err := engine.SetCalculation(c); err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = utils.OK
	return nil
}

// AttrWithdrawOnce names a withdrawal that is applied once per Key, however often it is sent.
type AttrWithdrawOnce struct {
	Tenant    string
	Account   string
	BalanceID string
	Value     float64
	Key       string
	APIOpts   map[string]any // utils.OptsMoneyFenceKey and utils.OptsMoneyFence fence the write
}

// WithdrawOnce takes up to Value back from the account's monetary balance BalanceID once per Key, never below zero,
// and replies what it took; it needs a DataDB that stores money records.
func (apierSv1 *APIerSv1) WithdrawOnce(ctx *context.Context, attr *AttrWithdrawOnce, reply *float64) error {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField, "BalanceID", "Key"}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	if attr.Value <= 0 {
		return utils.NewErrMandatoryIeMissing(utils.Value)
	}
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	taken, err := engine.WithdrawOnce(tnt, attr.Account, attr.BalanceID, attr.Value, attr.Key, attr.APIOpts)
	if err != nil {
		return utils.APIErrorHandler(err)
	}
	*reply = taken
	return nil
}

func (apierSv1 *APIerSv1) DebitBalance(ctx *context.Context, attr *AttrAddBalance, reply *string) error {
	return apierSv1.modifyBalance(utils.MetaDebit, attr, reply)
}

func (apierSv1 *APIerSv1) modifyBalance(aType string, attr *AttrAddBalance, reply *string) (err error) {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField, utils.BalanceType, utils.Value}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	var balance *engine.BalanceFilter
	if balance, err = engine.NewBalanceFilter(attr.Balance, apierSv1.Config.GeneralCfg().DefaultTimezone); err != nil {
		return
	}
	balance.Type = utils.StringPointer(attr.BalanceType)
	if attr.Value != 0 {
		balance.Value = &utils.ValueFormula{Static: math.Abs(attr.Value)}
	}
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	accID := utils.ConcatenatedKey(tnt, attr.Account)
	if _, err = apierSv1.DataManager.GetAccount(accID); err != nil {
		// create account if does not exist
		account := &engine.Account{
			ID: accID,
		}
		if err = apierSv1.DataManager.SetAccount(account); err != nil {
			return
		}
	}
	at := &engine.ActionTiming{}
	//check if we have extra data
	if attr.ActionExtraData != nil && len(*attr.ActionExtraData) != 0 {
		at.ExtraData = *attr.ActionExtraData
	}
	at.SetAccountIDs(utils.StringMap{accID: true})

	if attr.Overwrite {
		aType += "_reset" // => *topup_reset/*debit_reset
	}
	if balance.TimingIDs != nil {
		for _, timingID := range balance.TimingIDs.Slice() {
			var tmg *utils.TPTiming
			if tmg, err = apierSv1.DataManager.GetTiming(timingID, false, utils.NonTransactional); err != nil {
				return
			}
			balance.Timings = append(balance.Timings, &engine.RITiming{
				ID:        tmg.ID,
				Years:     tmg.Years,
				Months:    tmg.Months,
				MonthDays: tmg.MonthDays,
				WeekDays:  tmg.WeekDays,
				StartTime: tmg.StartTime,
				EndTime:   tmg.EndTime,
			})
		}
	}

	a := &engine.Action{
		ActionType: aType,
		Balance:    balance,
	}
	acts := engine.Actions{a}
	if attr.Cdrlog {
		acts = engine.Actions{a, &engine.Action{
			ActionType: utils.CDRLog,
		}}
	}
	at.SetActions(acts)
	if err := at.Execute(apierSv1.FilterS, utils.ApierS); err != nil {
		return err
	}
	*reply = utils.OK
	return nil
}

// SetBalance sets the balance for the given account
// if the account is not already created it will create the account also
func (apierSv1 *APIerSv1) SetBalance(ctx *context.Context, attr *utils.AttrSetBalance, reply *string) (err error) {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField, utils.BalanceType}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	var balance *engine.BalanceFilter
	if balance, err = engine.NewBalanceFilter(attr.Balance, apierSv1.Config.GeneralCfg().DefaultTimezone); err != nil {
		return
	}
	balance.Type = utils.StringPointer(attr.BalanceType)
	if attr.Value != 0 {
		balance.Value = &utils.ValueFormula{Static: math.Abs(attr.Value)}
	}
	if (balance.ID == nil || *balance.ID == "") &&
		(balance.Uuid == nil || *balance.Uuid == "") {
		return utils.NewErrMandatoryIeMissing("BalanceID", "or", "BalanceUUID")
	}
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}

	accID := utils.ConcatenatedKey(tnt, attr.Account)
	if _, err = apierSv1.DataManager.GetAccount(accID); err != nil {
		// create account if not exists
		account := &engine.Account{
			ID: accID,
		}
		if err = apierSv1.DataManager.SetAccount(account); err != nil {
			return
		}
	}
	at := &engine.ActionTiming{}
	//check if we have extra data
	if attr.ActionExtraData != nil && len(*attr.ActionExtraData) != 0 {
		at.ExtraData = *attr.ActionExtraData
	}
	at.SetAccountIDs(utils.StringMap{accID: true})
	if balance.TimingIDs != nil {
		for _, timingID := range balance.TimingIDs.Slice() {
			var tmg *utils.TPTiming
			if tmg, err = apierSv1.DataManager.GetTiming(timingID, false, utils.NonTransactional); err != nil {
				return
			}
			balance.Timings = append(balance.Timings, &engine.RITiming{
				ID:        tmg.ID,
				Years:     tmg.Years,
				Months:    tmg.Months,
				MonthDays: tmg.MonthDays,
				WeekDays:  tmg.WeekDays,
				StartTime: tmg.StartTime,
				EndTime:   tmg.EndTime,
			})
		}
	}

	a := &engine.Action{
		ActionType: utils.MetaSetBalance,
		Balance:    balance,
	}
	acts := engine.Actions{a}
	if attr.Cdrlog {
		acts = engine.Actions{a, &engine.Action{
			ActionType: utils.CDRLog,
		}}
	}
	at.SetActions(acts)
	if err = at.Execute(apierSv1.FilterS, utils.ApierS); err != nil {
		return
	}
	*reply = utils.OK
	return
}

// SetBalances sets multiple balances for the given account
// if the account is not already created it will create the account also
func (apierSv1 *APIerSv1) SetBalances(ctx *context.Context, attr *utils.AttrSetBalances, reply *string) (err error) {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField, utils.BalancesFld}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}

	accID := utils.ConcatenatedKey(tnt, attr.Account)
	if _, err = apierSv1.DataManager.GetAccount(accID); err != nil {
		// create account if not exists
		account := &engine.Account{
			ID: accID,
		}
		if err = apierSv1.DataManager.SetAccount(account); err != nil {
			return
		}
	}
	for _, bal := range attr.Balances {
		at := &engine.ActionTiming{}

		var balFltr *engine.BalanceFilter
		if balFltr, err = engine.NewBalanceFilter(bal.Balance, apierSv1.Config.GeneralCfg().DefaultTimezone); err != nil {
			return
		}
		balFltr.Type = utils.StringPointer(bal.BalanceType)
		if bal.Value != 0 {
			balFltr.Value = &utils.ValueFormula{Static: math.Abs(bal.Value)}
		}
		if (balFltr.ID == nil || *balFltr.ID == "") &&
			(balFltr.Uuid == nil || *balFltr.Uuid == "") {
			return utils.NewErrMandatoryIeMissing("BalanceID", "or", "BalanceUUID")
		}

		//check if we have extra data
		if bal.ActionExtraData != nil && len(*bal.ActionExtraData) != 0 {
			at.ExtraData = *bal.ActionExtraData
		}

		at.SetAccountIDs(utils.StringMap{accID: true})
		if balFltr.TimingIDs != nil {
			for _, timingID := range balFltr.TimingIDs.Slice() {
				var tmg *utils.TPTiming
				if tmg, err = apierSv1.DataManager.GetTiming(timingID, false, utils.NonTransactional); err != nil {
					return
				}
				balFltr.Timings = append(balFltr.Timings, &engine.RITiming{
					ID:        tmg.ID,
					Years:     tmg.Years,
					Months:    tmg.Months,
					MonthDays: tmg.MonthDays,
					WeekDays:  tmg.WeekDays,
					StartTime: tmg.StartTime,
					EndTime:   tmg.EndTime,
				})
			}
		}

		a := &engine.Action{
			ActionType: utils.MetaSetBalance,
			Balance:    balFltr,
		}
		acts := engine.Actions{a}
		if bal.Cdrlog {
			acts = engine.Actions{a, &engine.Action{
				ActionType: utils.CDRLog,
			}}
		}
		at.SetActions(acts)
		if err = at.Execute(apierSv1.FilterS, utils.ApierS); err != nil {
			return
		}
	}

	*reply = utils.OK
	return
}

// RemoveBalances remove the matching balances for the account
func (apierSv1 *APIerSv1) RemoveBalances(ctx *context.Context, attr *utils.AttrSetBalance, reply *string) (err error) {
	if missing := utils.MissingStructFields(attr, []string{utils.AccountField, utils.BalanceType}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	var balance *engine.BalanceFilter
	if balance, err = engine.NewBalanceFilter(attr.Balance, apierSv1.Config.GeneralCfg().DefaultTimezone); err != nil {
		return
	}
	balance.Type = utils.StringPointer(attr.BalanceType)
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}

	accID := utils.ConcatenatedKey(tnt, attr.Account)
	if _, err := apierSv1.DataManager.GetAccount(accID); err != nil {
		return utils.ErrNotFound
	}

	at := &engine.ActionTiming{}
	//check if we have extra data
	if attr.ActionExtraData != nil && len(*attr.ActionExtraData) != 0 {
		at.ExtraData = *attr.ActionExtraData
	}
	at.SetAccountIDs(utils.StringMap{accID: true})
	a := &engine.Action{
		ActionType: utils.MetaRemoveBalance,
		Balance:    balance,
	}
	acts := engine.Actions{a}
	if attr.Cdrlog {
		acts = append(acts, &engine.Action{ActionType: utils.CDRLog})
	}
	at.SetActions(acts)
	if err := at.Execute(apierSv1.FilterS, utils.ApierS); err != nil {
		*reply = err.Error()
		return err
	}
	*reply = utils.OK
	return nil
}

// TransferBalance initiates a balance transfer between accounts, immediately executing the configured actions.
func (apierSv1 *APIerSv1) TransferBalance(ctx *context.Context, attr utils.AttrTransferBalance, reply *string) error {

	// Check for missing mandatory fields in the request attributes.
	if missing := utils.MissingStructFields(&attr, []string{
		utils.SourceAccountID, utils.SourceBalanceID,
		utils.DestinationAccountID, utils.DestinationBalanceID,
		utils.Units}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}

	// Use default tenant if not specified in the request attributes.
	if attr.Tenant == "" {
		attr.Tenant = apierSv1.Config.GeneralCfg().DefaultTenant
	}

	// Marshal extra parameters including the destination account, balance ID,
	// and optional reference value.
	tmp := struct {
		DestinationAccountID      string
		DestinationBalanceID      string
		DestinationReferenceValue *float64
	}{
		DestinationAccountID:      attr.Tenant + ":" + attr.DestinationAccountID,
		DestinationBalanceID:      attr.DestinationBalanceID,
		DestinationReferenceValue: attr.DestinationReferenceValue,
	}
	extraParams, err := json.Marshal(tmp)
	if err != nil {
		return utils.NewErrServerError(err)
	}

	// Prepare actions for the balance transfer and optional CDR logging.
	actions := make([]*engine.Action, 0, 2)
	actions = append(actions, &engine.Action{
		ActionType:      utils.MetaTransferBalance,
		ExtraParameters: string(extraParams),
		Balance: &engine.BalanceFilter{
			ID:    utils.StringPointer(attr.SourceBalanceID),
			Value: &utils.ValueFormula{Static: attr.Units},
		},
	})
	if attr.Cdrlog {
		actions = append(actions, &engine.Action{
			ActionType: utils.CDRLog,
		})
	}

	// Execute the prepared actions for the account specified.
	at := &engine.ActionTiming{}
	at.SetActions(actions)
	at.SetAccountIDs(utils.StringMap{utils.ConcatenatedKey(attr.Tenant, attr.SourceAccountID): true})
	if err = at.Execute(apierSv1.FilterS, utils.ApierS); err != nil {
		return utils.NewErrServerError(err)
	}
	return nil
}

func (apierSv1 *APIerSv1) GetAccountsCount(ctx *context.Context, attr *utils.TenantWithAPIOpts, reply *int) (err error) {
	tnt := attr.Tenant
	if tnt == utils.EmptyString {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	var accountKeys []string
	if accountKeys, err = apierSv1.DataManager.DataDB().GetKeysForPrefix(utils.AccountPrefix+tnt, utils.EmptyString); err != nil {
		return
	}
	*reply = len(accountKeys)
	return
}

// GetAccountIDs returns list of account IDs registered for a tenant.
func (apierSv1 *APIerSv1) GetAccountIDs(ctx *context.Context, args *utils.PaginatorWithTenant, accIDs *[]string) error {
	tnt := args.Tenant
	if tnt == "" {
		tnt = apierSv1.Config.GeneralCfg().DefaultTenant
	}
	prfx := utils.AccountPrefix + tnt + utils.ConcatenatedKeySep
	keys, err := apierSv1.DataManager.DataDB().GetKeysForPrefix(prfx, args.Search)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return utils.ErrNotFound
	}
	retIDs := make([]string, len(keys))
	for i, key := range keys {
		retIDs[i] = key[len(prfx):]
	}
	*accIDs = args.PaginateStringSlice(retIDs)
	return nil
}
