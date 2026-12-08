// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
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

// TopUpOnce adds value to the account's monetary balance with balanceID, creating the account or the balance when
// missing, once per key: the account and the key's money record are stored in one write, and a repeat finds the
// record and changes nothing. nb applies only when the balance is created. It needs a DataDB that stores money records.
func TopUpOnce(tenant, account, balanceID string, value float64, key string, nb NewBalance) (acc *Account, err error) {
	if key == utils.EmptyString || balanceID == utils.EmptyString {
		return nil, utils.NewErrMandatoryIeMissing("Key", "BalanceID")
	}
	if _, ok := dm.moneyWriter(); !ok {
		return nil, utils.ErrNotImplemented
	}
	accID := utils.ConcatenatedKey(tenant, account)
	key = topUpKeyPrefix + key
	for i := 0; ; i++ {
		err = guardian.Guardian.Guard(func() error {
			var errTop error
			acc, errTop = topUpOnceLocked(accID, balanceID, value, key, nb)
			return errTop
		}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.AccountPrefix+accID)
		if err == nil || err.Error() != utils.ErrAccountChanged.Error() || i == accountChangedRetries {
			return
		}
	}
}

func topUpOnceLocked(accID, balanceID string, value float64, key string, nb NewBalance) (*Account, error) {
	if _, err := dm.GetMoneyRecord(key); err == nil { // already applied
		return dm.GetAccount(accID)
	} else if err != utils.ErrNotFound {
		return nil, err
	}
	acc, err := dm.GetAccount(accID)
	if err == utils.ErrNotFound {
		acc, err = &Account{ID: accID}, nil
	}
	if err != nil {
		return nil, err
	}
	if acc.BalanceMap == nil {
		acc.BalanceMap = make(map[string]Balances)
	}
	var balance *Balance
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if b.ID == balanceID {
			balance = b
			break
		}
	}
	if balance == nil {
		balance = &Balance{Uuid: utils.GenUUID(), ID: balanceID, Weight: nb.Weight, ExpirationDate: nb.ExpiryTime}
		acc.BalanceMap[utils.MetaMonetary] = append(acc.BalanceMap[utils.MetaMonetary], balance)
	}
	balance.AddValue(value)
	if err = dm.setAccountsForRequest([]*Account{acc}, key, nil); err != nil {
		return nil, err
	}
	return acc, nil
}

// withdrawKeyPrefix keeps withdrawal keys apart from top-up keys and the keys of debits and refunds.
const withdrawKeyPrefix = "withdraw:"

// WithdrawOnce takes value back from the account's monetary balance with balanceID, once per key: a disputed or
// refunded payment. It takes no more than the balance holds, never leaving it below zero, and returns what it took; a
// missing account or balance gives nothing back. The account and the key's money record are stored in one write, and
// a repeat finds the record and takes nothing again. It needs a DataDB that stores money records.
func WithdrawOnce(tenant, account, balanceID string, value float64, key string) (taken float64, err error) {
	if key == utils.EmptyString || balanceID == utils.EmptyString {
		return 0, utils.NewErrMandatoryIeMissing("Key", "BalanceID")
	}
	if _, ok := dm.moneyWriter(); !ok {
		return 0, utils.ErrNotImplemented
	}
	accID := utils.ConcatenatedKey(tenant, account)
	key = withdrawKeyPrefix + key
	for i := 0; ; i++ {
		err = guardian.Guardian.Guard(func() error {
			var errTake error
			taken, errTake = withdrawOnceLocked(accID, balanceID, value, key)
			return errTake
		}, config.CgrConfig().GeneralCfg().LockingTimeout, utils.AccountPrefix+accID)
		if err == nil || err.Error() != utils.ErrAccountChanged.Error() || i == accountChangedRetries {
			return
		}
	}
}

func withdrawOnceLocked(accID, balanceID string, value float64, key string) (float64, error) {
	if _, err := dm.GetMoneyRecord(key); err == nil { // already applied
		return 0, nil
	} else if err != utils.ErrNotFound {
		return 0, err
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
	if err = dm.setAccountsForRequest([]*Account{acc}, key, nil); err != nil {
		return 0, err
	}
	return taken, nil
}
