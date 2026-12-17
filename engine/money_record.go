// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// MoneyRecord records that one charging request changed money: a debit or a refund, keyed by the request's id and
// holding the hash of its content. It is written in the same transaction as the accounts the request changed, so a
// request repeated after a crash finds its record and is answered from it instead of being charged again, while a
// request that reuses the id with other content is refused (utils.ErrIDReused), never charged and never answered as
// a duplicate.
type MoneyRecord struct {
	Key      string    `bson:"_id"`
	Hash     string    // the hash of the request's content (moneyRequest)
	CallCost *CallCost // the reply of a debit; nil for a refund
	// Filled is what a top-up put into the account's negative default balance before the balance it named.
	Filled    float64 `json:",omitempty"`
	CreatedAt time.Time
	// Version is the record format: 0 before results were hashed, moneyRecordVersion since.
	Version int `json:",omitempty"`
	// ResultHash is the hash of what the request did (resultHash): its cost, the balances it debited from what to
	// what, and what a top-up filled. Hash tells a request apart; ResultHash verifies the answer a repeat gets.
	ResultHash string `json:",omitempty"`

	fence moneyFence // the fence its write must pass; not stored
}

// moneyFence is a request's fence (utils.OptsMoneyFenceKey, utils.OptsMoneyFence): its money is written only while
// Key holds Value. The zero fence fences nothing.
type moneyFence struct{ Key, Value string }

func (f moneyFence) set() bool { return f.Key != utils.EmptyString }

// moneyFenceOf reads the fence from a request's options: both or neither.
func moneyFenceOf(opts map[string]any) (moneyFence, error) {
	key, hasKey := opts[utils.OptsMoneyFenceKey]
	value, hasValue := opts[utils.OptsMoneyFence]
	if !hasKey && !hasValue {
		return moneyFence{}, nil
	}
	f := moneyFence{Key: utils.IfaceAsString(key), Value: utils.IfaceAsString(value)}
	if f.Key == utils.EmptyString || f.Value == utils.EmptyString {
		return moneyFence{}, utils.NewErrMandatoryIeMissing(utils.OptsMoneyFenceKey, utils.OptsMoneyFence)
	}
	return f, nil
}

// moneyRecordVersion is the format of the records written now: a request hash and a result hash.
const moneyRecordVersion = 2

// resultHash hashes what a request did as its record keeps it: the cost, and per debited balance its id, type and
// value before and after, and what a top-up filled. Clock times are left out: a store may keep them at a coarser
// precision than they were written with.
func (rec *MoneyRecord) resultHash() string {
	f := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }
	fields := []string{strconv.Itoa(moneyRecordVersion), f(rec.Filled)}
	if cc := rec.CallCost; cc != nil {
		fields = append(fields, "cost", f(cc.Cost))
		if as := cc.AccountSummary; as != nil {
			fields = append(fields, "account", as.Tenant, as.AccountID)
			for _, b := range as.BalanceSummaries {
				fields = append(fields, b.UUID, b.ID, b.Type, f(b.Initial), f(b.Value))
			}
		}
	}
	return contentHash(fields...)
}

// sealed returns rec with its version and result hash set, ready to store.
func (rec *MoneyRecord) sealed() *MoneyRecord {
	rec.Version = moneyRecordVersion
	rec.ResultHash = rec.resultHash()
	return rec
}

// verified returns an error wrapping utils.ErrMoneyRecordAltered (the evidence was changed after it was written) when rec's result no longer matches its hash. Records
// written before results were hashed (Version 0) have nothing to verify.
func (rec *MoneyRecord) verified() error {
	if rec.Version >= moneyRecordVersion && rec.resultHash() != rec.ResultHash {
		return fmt.Errorf("%w: money record %s", utils.ErrMoneyRecordAltered, rec.Key)
	}
	return nil
}

// moneyRequest is one charging request as its money record knows it: Key is its id, Hash the hash of its content.
type moneyRequest struct {
	Key, Hash string
	fence     moneyFence
	// legacy are the ids (and hashes, "" when the id holds the content) the same request had under earlier record
	// formats: a record kept under one, before it expires, answers the request as its own does.
	legacy []moneyRequest
}

// moneyRequestOf names one charging request of cd for its money record. Its id is the account, the method, the
// session run (CgrID, RunID) and where in the run it starts, as an offset into the run (DurationIndex less the
// request's own length). Its content is what the request charges: the subject, category and destination that price
// it, its type, its length and usage, and the increments it gives back. No clock time is in either: when a request is
// processed is the engine's, not the request's, so the same request sent again in a later second is answered from its
// record, never charged again. extra is content the call descriptor does not carry, such as the cost of a monetary
// debit. Without a CgrID the request cannot be told apart from another one, so it gets no key and no record.
func moneyRequestOf(method string, cd *CallDescriptor, extra ...string) moneyRequest {
	if cd.CgrID == utils.EmptyString {
		return moneyRequest{fence: cd.fence}
	}
	var cost float64
	var usage time.Duration
	for _, incr := range cd.Increments {
		cost += incr.Cost * float64(max(incr.CompressFactor, 1))
		usage += incr.Duration * time.Duration(max(incr.CompressFactor, 1))
	}
	return moneyRequest{
		fence: cd.fence,
		Key: utils.ConcatenatedKey(cd.Tenant, cd.Account, method, cd.CgrID, cd.RunID,
			(cd.DurationIndex - cd.TimeEnd.Sub(cd.TimeStart)).String()),
		Hash: contentHash(append([]string{cd.Subject, cd.Category, cd.Destination, cd.ToR,
			cd.TimeEnd.Sub(cd.TimeStart).String(), cd.DurationIndex.String(), usage.String(),
			strconv.FormatFloat(cost, 'g', -1, 64)}, extra...)...),
		legacy: []moneyRequest{
			{ // id with the request's start time, hash with its end time (records of 2026-12-16 18:10-19:09)
				Key: utils.ConcatenatedKey(cd.Tenant, cd.Account, method, cd.CgrID, cd.RunID,
					strconv.FormatInt(cd.TimeStart.UnixNano(), 10)),
				Hash: contentHash(append([]string{cd.Subject, cd.Category, cd.Destination, cd.ToR,
					strconv.FormatInt(cd.TimeEnd.UnixNano(), 10), cd.DurationIndex.String(), usage.String(),
					strconv.FormatFloat(cost, 'g', -1, 64)}, extra...)...),
			},
			{ // id holding the whole content, no hash (records before 2026-12-16 18:10)
				Key: utils.ConcatenatedKey(cd.Tenant, cd.Account, cd.Subject, cd.Category, cd.Destination,
					rpcCacheKey(method, cd)),
			},
		},
	}
}

// contentHash is the SHA-256 of fields, each length-prefixed so no two lists of fields hash alike.
func contentHash(fields ...string) string {
	h := sha256.New()
	for _, f := range fields {
		fmt.Fprintf(h, "%d:%s;", len(f), f)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// sameRequest tells whether the record answers req: nil when it holds req's content, utils.ErrIDReused when the id
// was used for other content.
func (rec *MoneyRecord) sameRequest(req moneyRequest) error {
	if rec.Hash != req.Hash {
		return fmt.Errorf("%w: money record %s holds other content", utils.ErrIDReused, req.Key)
	}
	return nil
}

// recordOf returns the record of an earlier request with req's id when it holds req's content, nil when there is
// none, and an error wrapping utils.ErrIDReused when the id was used for other content.
func (dm *DataManager) recordOf(req moneyRequest) (*MoneyRecord, error) {
	rec, err := dm.GetMoneyRecord(req.Key)
	if err == utils.ErrNotFound {
		return dm.legacyRecordOf(req)
	}
	if err != nil {
		return nil, err
	}
	if err := rec.sameRequest(req); err != nil {
		return nil, err
	}
	if err := rec.verified(); err != nil {
		return nil, err
	}
	return rec, nil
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
func (dm *DataManager) setAccountsForRequest(accs []*Account, req moneyRequest, cc *CallCost) error {
	return dm.setAccountsWithRecord(accs, (&MoneyRecord{Key: req.Key, Hash: req.Hash, CallCost: cc,
		CreatedAt: time.Now(), fence: req.fence}).sealed())
}

// setAccountsWithRecord stores accs together with rec, in one transaction, when the DataDB is a MoneyWriter and rec
// has a key or a fence; otherwise each account on its own. A fenced write needs a MoneyWriter.
func (dm *DataManager) setAccountsWithRecord(accs []*Account, rec *MoneyRecord) error {
	mw, ok := dm.moneyWriter()
	if !ok && rec.fence.set() {
		return fmt.Errorf("%w: a fenced money write needs a DataDB that stores money records",
			utils.ErrNotImplemented)
	}
	if ok && (rec.Key != utils.EmptyString || rec.fence.set()) {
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

// legacyRecordOf finds req's record under an earlier record format (moneyRequest.legacy), nil when there is none. One
// whose hash is not the request's is another request's: utils.ErrIDReused, kept for an operator. Such records keep
// no account evidence, so the reply carries none (recordedDebit).
func (dm *DataManager) legacyRecordOf(req moneyRequest) (*MoneyRecord, error) {
	for _, old := range req.legacy {
		rec, err := dm.GetMoneyRecord(old.Key)
		if err == utils.ErrNotFound {
			continue
		}
		if err != nil {
			return nil, err
		}
		if old.Hash != "" && rec.Hash != old.Hash {
			return nil, fmt.Errorf("%w: money record %s (earlier format) holds other content", utils.ErrIDReused,
				old.Key)
		}
		utils.Logger.Warning(fmt.Sprintf("<Rater> request %s answered from its record of an earlier format, %s",
			req.Key, old.Key))
		return rec, nil
	}
	return nil, nil
}
