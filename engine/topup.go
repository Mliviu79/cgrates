// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"strconv"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/guardian"
	"github.com/cgrates/cgrates/utils"
)

// topUpKeyPrefix keeps top-up keys apart from the keys of debits and refunds.
const topUpKeyPrefix = "topup:"

// NewBalance is what a top-up sets on the balance it creates: a higher Weight is debited first, and a balance past
// a non-zero ExpiryTime is no longer debited. An existing balance keeps its own.
type NewBalance struct {
	Weight     float64
	ExpiryTime time.Time
}

// TopUpOnce adds value to the account, creating the account or the balance when missing, once per key: first to
// the account's default balance while it is below zero (what charges took past every other balance), up to zero, and
// the rest to the monetary balance with balanceID. It returns what went to the default balance. The account and the
// key's money record are stored in one write, and a repeat finds the record, changes nothing and returns what the
// first one filled; a repeat of the key with another account, balance, value or nb is refused (utils.ErrIDReused).
// nb applies only when the balance is created. A value the balances cannot keep exactly (not finite, below zero or
// finer than general rounding_decimals) is refused (utils.ErrInvalidAmount). opts may fence the write (utils.OptsMoneyFence). It needs a DataDB
// that stores money records.
func TopUpOnce(tenant, account, balanceID string, value float64, key string, nb NewBalance,
	opts map[string]any) (filled float64, err error) {
	if key == utils.EmptyString || balanceID == utils.EmptyString {
		return 0, utils.NewErrMandatoryIeMissing("Key", "BalanceID")
	}
	if err := checkAmount("Value", value, true); err != nil {
		return 0, err
	}
	fence, err := moneyFenceOf(opts)
	if err != nil {
		return 0, err
	}
	if _, ok := dm.moneyWriter(); !ok {
		return 0, utils.ErrNotImplemented
	}
	accID := utils.ConcatenatedKey(tenant, account)
	req := moneyRequest{Key: topUpKeyPrefix + key, Hash: contentHash(accID, balanceID,
		strconv.FormatFloat(value, 'g', -1, 64), strconv.FormatFloat(nb.Weight, 'g', -1, 64),
		strconv.FormatInt(nb.ExpiryTime.UnixNano(), 10)), fence: fence}
	for i := 0; ; i++ {
		err = guardian.Guardian.Guard(func() error {
			var errTop error
			filled, errTop = topUpOnceLocked(accID, balanceID, value, req, nb)
			return errTop
		}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.AccountPrefix+accID)
		if err == nil || err.Error() != utils.ErrAccountChanged.Error() || i == accountChangedRetries {
			return
		}
	}
}

func topUpOnceLocked(accID, balanceID string, value float64, req moneyRequest, nb NewBalance) (float64, error) {
	if rec, err := dm.recordOf(req); err != nil {
		return 0, err
	} else if rec != nil { // already applied
		return rec.Filled, nil
	}
	acc, err := dm.GetAccount(accID)
	if err == utils.ErrNotFound {
		acc, err = &Account{ID: accID}, nil
	}
	if err != nil {
		return 0, err
	}
	if acc.BalanceMap == nil {
		acc.BalanceMap = make(map[string]Balances)
	}
	var balance, below *Balance
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if b.ID == balanceID {
			balance = b
		}
		if b.IsDefault() && b.GetValue() < 0 {
			below = b
		}
	}
	filled := 0.0
	if below != nil && below != balance {
		filled = min(value, -below.GetValue())
		below.AddValue(filled)
	}
	if balance == nil {
		balance = &Balance{Uuid: utils.GenUUID(), ID: balanceID, Weight: nb.Weight, ExpirationDate: nb.ExpiryTime}
		acc.BalanceMap[utils.MetaMonetary] = append(acc.BalanceMap[utils.MetaMonetary], balance)
	}
	balance.AddValue(value - filled)
	if err = dm.setAccountsWithRecord([]*Account{acc},
		(&MoneyRecord{Key: req.Key, Hash: req.Hash, Filled: filled, CreatedAt: time.Now(),
			fence: req.fence}).sealed()); err != nil {
		return 0, err
	}
	return filled, nil
}

// withdrawKeyPrefix keeps withdrawal keys apart from top-up keys and the keys of debits and refunds.
const withdrawKeyPrefix = "withdraw:"

// WithdrawOnce takes value back from the account's monetary balance with balanceID, once per key: a disputed or
// refunded payment. It takes no more than the balance holds, never leaving it below zero, and returns what it took; a
// missing account or balance gives nothing back. The account and the key's money record are stored in one write, and
// a repeat finds the record and takes nothing again; a repeat of the key with another account, balance or value is
// refused (utils.ErrIDReused), and a value the balances cannot keep exactly (utils.ErrInvalidAmount). opts may fence
// the write (utils.OptsMoneyFence). It needs a DataDB that stores money records.
func WithdrawOnce(tenant, account, balanceID string, value float64, key string, opts map[string]any) (taken float64,
	err error) {
	if key == utils.EmptyString || balanceID == utils.EmptyString {
		return 0, utils.NewErrMandatoryIeMissing("Key", "BalanceID")
	}
	if err := checkAmount("Value", value, true); err != nil {
		return 0, err
	}
	fence, err := moneyFenceOf(opts)
	if err != nil {
		return 0, err
	}
	if _, ok := dm.moneyWriter(); !ok {
		return 0, utils.ErrNotImplemented
	}
	accID := utils.ConcatenatedKey(tenant, account)
	req := moneyRequest{Key: withdrawKeyPrefix + key, Hash: contentHash(accID, balanceID,
		strconv.FormatFloat(value, 'g', -1, 64)), fence: fence}
	for i := 0; ; i++ {
		err = guardian.Guardian.Guard(func() error {
			var errTake error
			taken, errTake = withdrawOnceLocked(accID, balanceID, value, req)
			return errTake
		}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.AccountPrefix+accID)
		if err == nil || err.Error() != utils.ErrAccountChanged.Error() || i == accountChangedRetries {
			return
		}
	}
}

func withdrawOnceLocked(accID, balanceID string, value float64, req moneyRequest) (float64, error) {
	if rec, err := dm.recordOf(req); err != nil {
		return 0, err
	} else if rec != nil { // already applied
		return 0, nil
	}
	acc, err := dm.GetAccount(accID)
	if err == utils.ErrNotFound {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var balance *Balance
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if b.ID == balanceID {
			balance = b
			break
		}
	}
	taken := 0.0
	if balance != nil && balance.GetValue() > 0 {
		taken = min(value, balance.GetValue())
		balance.SubtractValue(taken)
	}
	if err = dm.setAccountsForRequest([]*Account{acc}, req, nil); err != nil {
		return 0, err
	}
	return taken, nil
}
