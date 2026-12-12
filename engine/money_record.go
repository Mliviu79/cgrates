// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// MoneyRecord records that one charging request changed money: a debit or a refund, keyed by the request.
// It is written in the same transaction as the accounts the request changed, so a request repeated after a
// crash finds its record and is answered from it instead of being charged again.
type MoneyRecord struct {
	Key      string    `bson:"_id"`
	CallCost *CallCost // the reply of a debit; nil for a refund
	// Filled is what a top-up put into the account's negative default balance before the balance it named.
	Filled    float64 `json:",omitempty"`
	CreatedAt time.Time
}

// moneyKey names one charging request for its money record: the account, the session run and the exact part of it.
// Without a CgrID the request cannot be told apart from another one, so it gets no key and no record.
func moneyKey(method string, cd *CallDescriptor) string {
	if cd.CgrID == utils.EmptyString {
		return utils.EmptyString
	}
	return utils.ConcatenatedKey(cd.Tenant, cd.Account, cd.Subject, cd.Category, cd.Destination,
		rpcCacheKey(method, cd))
}

// MoneyWriter is implemented by a DataDB that can store accounts and a money record atomically.
type MoneyWriter interface {
	// SetAccountsWithRecordDrv stores the accounts and the record, if any, in one transaction. It returns
	// utils.ErrExists when a record with the same key is already stored and utils.ErrAccountChanged
	// when an account was written since it was read (see Account.Version); in both cases nothing is stored.
	SetAccountsWithRecordDrv(accs []*Account, rec *MoneyRecord) error
	// GetMoneyRecordDrv returns the stored record with that key, or utils.ErrNotFound.
	GetMoneyRecordDrv(key string) (*MoneyRecord, error)
}

// moneyWriter returns the DataDB as a MoneyWriter, if it is one.
func (dm *DataManager) moneyWriter() (MoneyWriter, bool) {
	if dm == nil {
		return nil, false
	}
	mw, ok := dm.dataDB.(MoneyWriter)
	return mw, ok
}

// GetMoneyRecord returns the record of an earlier request with this key. Without a MoneyWriter DataDB
// nothing is recorded, so it always returns utils.ErrNotFound.
func (dm *DataManager) GetMoneyRecord(key string) (*MoneyRecord, error) {
	mw, ok := dm.moneyWriter()
	if !ok || key == utils.EmptyString {
		return nil, utils.ErrNotFound
	}
	return mw.GetMoneyRecordDrv(key)
}

// setAccountsForRequest stores the accounts one charging request changed. With a MoneyWriter DataDB they are
// stored together with the request's record, in one transaction; otherwise each account is stored on its own.
func (dm *DataManager) setAccountsForRequest(accs []*Account, key string, cc *CallCost) error {
	return dm.setAccountsWithRecord(accs, &MoneyRecord{Key: key, CallCost: cc, CreatedAt: time.Now()})
}

// setAccountsWithRecord stores accs together with rec, in one transaction, when the DataDB is a MoneyWriter and rec
// has a key; otherwise each account on its own.
func (dm *DataManager) setAccountsWithRecord(accs []*Account, rec *MoneyRecord) error {
	if mw, ok := dm.moneyWriter(); ok && rec.Key != utils.EmptyString {
		if err := mw.SetAccountsWithRecordDrv(accs, rec); err != nil {
			return err
		}
		itm := config.CgrConfig().DataDbCfg().Items[utils.MetaAccounts]
		for _, acc := range accs {
			dm.replicator.replicate(utils.AccountPrefix, acc.ID,
				utils.ReplicatorSv1SetAccount,
				&AccountWithAPIOpts{
					Account: acc,
					APIOpts: utils.GenerateDBItemOpts(itm.APIKey, itm.RouteID, "", ""),
				}, itm)
		}
		return nil
	}
	for _, acc := range accs {
		if err := dm.SetAccount(acc); err != nil {
			return err
		}
	}
	return nil
}
