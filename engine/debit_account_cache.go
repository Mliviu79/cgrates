// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import "sync"

// maxDebitAccounts bounds the accounts debitAccounts keeps: past it, a debited account is not kept.
const maxDebitAccounts = 100000

// debitAccounts keeps, by id, the accounts amount debits (DebitAmount) last stored, so the next debit of the same
// account starts from it rather than reading it again. It is a cache, never the account: the money write checks the
// version it was read at (Account.Version), so a kept account another write changed since is refused with
// utils.ErrAccountChanged, dropped and read again. A debit takes its account out while it works on it, under the
// account's lock, and puts it back only once stored; any other write of an account through the DataManager drops it.
var debitAccounts = struct {
	sync.Mutex
	byID map[string]*Account
}{byID: make(map[string]*Account)}

// accountVersionChecker is a DataDB whose money write refuses an account changed since it was read
// (utils.ErrAccountChanged), and which stores a copy of each account written: only such a DataDB lets a debit start
// from a kept account.
type accountVersionChecker interface {
	MoneyWriter
	checksAccountVersion()
}

func (*RedisStorage) checksAccountVersion() {}
func (*MongoStorage) checksAccountVersion() {}

// keepsDebitAccounts says whether the DataDB lets debits keep their accounts (accountVersionChecker).
func keepsDebitAccounts() bool {
	if dm == nil {
		return false
	}
	_, ok := dm.dataDB.(accountVersionChecker)
	return ok
}

// takeDebitAccount takes the kept account out; nil when none is kept.
func takeDebitAccount(id string) *Account {
	debitAccounts.Lock()
	defer debitAccounts.Unlock()
	acc := debitAccounts.byID[id]
	delete(debitAccounts.byID, id)
	return acc
}

// keepDebitAccount keeps an account as stored, where the DataDB checks versions.
func keepDebitAccount(acc *Account) {
	if !keepsDebitAccounts() {
		return
	}
	debitAccounts.Lock()
	defer debitAccounts.Unlock()
	if _, ok := debitAccounts.byID[acc.ID]; ok || len(debitAccounts.byID) < maxDebitAccounts {
		debitAccounts.byID[acc.ID] = acc
	}
}

// dropDebitAccount forgets a kept account: it was written another way.
func dropDebitAccount(id string) {
	debitAccounts.Lock()
	delete(debitAccounts.byID, id)
	debitAccounts.Unlock()
}

// dropDebitAccounts forgets every kept account.
func dropDebitAccounts() {
	debitAccounts.Lock()
	clear(debitAccounts.byID)
	debitAccounts.Unlock()
}
