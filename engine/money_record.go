// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

// The money record types are encoded by generated code, not by reflection: each debit stores one record, and
// reflection took most of a checkpoint's time. TestGeneratedMoneyCodecWritesEveryField fails when the code is stale.
// codecgen: go install github.com/ugorji/go/codec/codecgen at the ugorji version in go.mod.
//go:generate codecgen -o money_codecgen.go -r "^(MoneyRecord|CallCost|AccountSummary|BalanceSummary|AllowanceDone|PricedDone|TimeSpan)$" money_record.go callcost.go account.go balances.go allowance_step.go calculation.go timespans.go

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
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
	// Allowances is what each of the request's AllowanceSteps did, stored with the money it was written with.
	Allowances []*AllowanceDone `json:",omitempty"`
	// Legs is what each further account of the request (AmountDebit.Legs) gave, in its order.
	Legs []*CallCost `json:",omitempty"`
	// Priced is what each of the request's priced quantities (AmountDebit.Priced) took.
	Priced []*PricedDone `json:",omitempty"`

	condition *MoneyCondition // checked and written with it (DebitAmount's Condition); not stored
	resources Resources       // the allowances an AllowanceStep changed, written with it; not stored
	fence     moneyFence      // the fence its write must pass; not stored
	at        time.Time       // its request's own time (moneyRequest.at); not stored
	// unchanged are the accounts the request read but did not change (a debit of nothing): their versions are
	// checked with the write, so a request judged on a stale account is still refused, but they are not rewritten;
	// not stored
	unchanged map[string]bool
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
	h := fieldHash{buf: make([]byte, 0, 512)} // a two-account debit's fit; grown for more
	h.int(moneyRecordVersion)
	h.float(rec.Filled)
	costFields := func(cc *CallCost) {
		h.str("cost")
		h.float(cc.Cost)
		if as := cc.AccountSummary; as != nil {
			h.str("account")
			h.str(as.Tenant)
			h.str(as.AccountID)
			for _, b := range as.BalanceSummaries {
				h.str(b.UUID)
				h.str(b.ID)
				h.str(b.Type)
				h.float(b.Initial)
				h.float(b.Value)
			}
		}
	}
	if rec.CallCost != nil {
		costFields(rec.CallCost)
	}
	for _, a := range rec.Allowances {
		h.str("allowance")
		h.str(a.Message)
		h.str(strconv.FormatBool(a.Refused))
		if a.Granted != 0 {
			h.str("granted")
			h.float(a.Granted)
		}
		for _, id := range slices.Sorted(maps.Keys(a.Excess)) {
			h.str(id)
			h.float(a.Excess[id])
		}
		for _, id := range slices.Sorted(maps.Keys(a.Posted)) { // none on records written before Posted
			h.str("posted")
			h.str(id)
			h.float(a.Posted[id])
		}
	}
	for _, cc := range rec.Legs {
		h.str("leg")
		costFields(cc)
	}
	for _, p := range rec.Priced {
		h.str("priced")
		h.uint(p.Before)
		h.uint(p.After)
		h.float(p.Charged)
		h.float(p.Owed)
	}
	return h.sum()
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
	// at is the request's own time, when it has one (AmountDebit.At): its record is stored no earlier, which tells a
	// store that keeps recent records in memory how far back it must look (deferredMoney). Zero: no time known.
	at time.Time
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
	}
}

// contentHash is the SHA-256 of fields, each length-prefixed so no two lists of fields hash alike.
func contentHash(fields ...string) string {
	n := 0
	for _, f := range fields {
		n += len(f) + 22 // its length in digits, ':' and ';'
	}
	h := fieldHash{buf: make([]byte, 0, n)}
	for _, f := range fields {
		h.str(f)
	}
	return h.sum()
}

// fieldHash is contentHash built field by field: each field written as "<length>:<field>;" into one buffer, numbers
// in their shortest form (strconv.FormatFloat 'g' -1, FormatInt, FormatUint), and the hex sha256 of it all.
type fieldHash struct {
	buf []byte
	num [32]byte
}

func (h *fieldHash) str(f string) {
	h.buf = strconv.AppendInt(h.buf, int64(len(f)), 10)
	h.buf = append(h.buf, ':')
	h.buf = append(h.buf, f...)
	h.buf = append(h.buf, ';')
}

func (h *fieldHash) bytes(f []byte) {
	h.buf = strconv.AppendInt(h.buf, int64(len(f)), 10)
	h.buf = append(h.buf, ':')
	h.buf = append(h.buf, f...)
	h.buf = append(h.buf, ';')
}

func (h *fieldHash) float(v float64) { h.bytes(strconv.AppendFloat(h.num[:0], v, 'g', -1, 64)) }
func (h *fieldHash) int(v int)       { h.bytes(strconv.AppendInt(h.num[:0], int64(v), 10)) }
func (h *fieldHash) uint(v uint64)   { h.bytes(strconv.AppendUint(h.num[:0], v, 10)) }

func (h *fieldHash) sum() string {
	sum := sha256.Sum256(h.buf)
	return hex.EncodeToString(sum[:])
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
	rec, err := dm.moneyRecord(req)
	if err == utils.ErrNotFound {
		return nil, nil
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
	return dm.moneyRecord(moneyRequest{Key: key})
}

// timedMoneyReader is a MoneyWriter that finds a record by its key and the time of its request: one that keeps the
// recent records in memory reads its store only for a request old enough to have left memory (deferredMoney).
type timedMoneyReader interface {
	GetMoneyRecordAtDrv(key string, at time.Time) (*MoneyRecord, error)
}

// moneyRecord returns the record of an earlier request with req's key, or utils.ErrNotFound.
func (dm *DataManager) moneyRecord(req moneyRequest) (*MoneyRecord, error) {
	mw, ok := dm.moneyWriter()
	if !ok || req.Key == utils.EmptyString {
		return nil, utils.ErrNotFound
	}
	if timed, ok := mw.(timedMoneyReader); ok {
		return timed.GetMoneyRecordAtDrv(req.Key, req.at)
	}
	return mw.GetMoneyRecordDrv(req.Key)
}

// setAccountsForRequest stores the accounts one charging request changed. With a MoneyWriter DataDB they are
// stored together with the request's record, in one transaction; otherwise each account is stored on its own.
func (dm *DataManager) setAccountsForRequest(accs []*Account, req moneyRequest, cc *CallCost) error {
	return dm.setAccountsWithRecord(accs, (&MoneyRecord{Key: req.Key, Hash: req.Hash, CallCost: cc,
		CreatedAt: time.Now(), fence: req.fence}).sealed())
}

// defersMoney is whether mw keeps money writes in memory until a checkpoint (deferredMoney).
func defersMoney(mw MoneyWriter) bool {
	rs, ok := mw.(*RedisStorage)
	return ok && rs.deferred != nil
}

// setAccountsWithRecord stores accs together with rec, in one transaction, when the DataDB is a MoneyWriter and rec
// has a key or a fence; otherwise each account on its own. A fenced write needs a MoneyWriter.
func (dm *DataManager) setAccountsWithRecord(accs []*Account, rec *MoneyRecord) error {
	for _, acc := range accs {
		dropDebitAccount(acc.ID)
	}
	mw, ok := dm.moneyWriter()
	if !ok && rec.fence.set() {
		return fmt.Errorf("%w: a fenced money write needs a DataDB that stores money records",
			utils.ErrNotImplemented)
	}
	if ok && (rec.Key != utils.EmptyString || rec.fence.set()) {
		if !defersMoney(mw) { // a deferred record is sealed when a checkpoint stores it, outside the accounts' locks
			rec.sealed()
		}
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

// moneyCheckpointer is a DataDB that keeps money writes in memory until a checkpoint (deferredMoney).
type moneyCheckpointer interface {
	MoneyCut() error
	MoneyCheckpoint(position string, release uint64, delta bool) (MoneyCheckpointDone, error)
	MoneyState() (position string, number uint64, state []*MoneyStateEntry, err error)
	MoneyCheckpointPosition() (string, error)
	MoneyIncarnation() string
	MoneyRestore(position string, state []*MoneyStateEntry) (uint64, error)
}

// MoneyRestore stores state, a copy of what the money checkpoints stored, as the checkpoint at position, on a store
// that lost its own (RedisStorage.MoneyRestore).
func (dm *DataManager) MoneyRestore(position string, state []*MoneyStateEntry) (uint64, error) {
	c, ok := dm.dataDB.(moneyCheckpointer)
	if !ok {
		return 0, fmt.Errorf("%w: the DataDB does not defer money writes", utils.ErrNotImplemented)
	}
	return c.MoneyRestore(position, state)
}

// MoneyCheckpoint stores the money writes kept in memory with position, the place in the caller's input they cover
// (data_db.opts.redisMoneyDeferred).
func (dm *DataManager) MoneyCheckpoint(position string) error {
	_, err := dm.MoneyCheckpointIn(utils.EmptyString, position, 0)
	return err
}

// MoneyCheckpointIn is MoneyCheckpoint asked of the memory named incarnation (MoneyIncarnation): refused with
// utils.ErrMoneyMemoryLost, storing nothing, when this process's memory is another (the engine restarted since the
// caller learnt its name, so what the caller wrote before is gone and the caller must replay from the stored
// position). An empty incarnation checks nothing. It returns the checkpoint's number, and deletes with it the
// records of the checkpoints numbered up to release (0: none), which the caller asks for no more.
func (dm *DataManager) MoneyCheckpointIn(incarnation, position string, release uint64) (uint64, error) {
	done, err := dm.MoneyCheckpointDelta(incarnation, position, release, false)
	return done.Number, err
}

// MoneyCheckpointDone is a stored checkpoint: its number, the number of the checkpoint stored before it (0: none),
// and, when asked, every change it stored.
type MoneyCheckpointDone struct {
	Number, Previous uint64
	State            []*MoneyStateEntry
}

// MoneyState is every value the money checkpoints stored, with the last one's position and number
// (RedisStorage.MoneyState).
func (dm *DataManager) MoneyState() (string, uint64, []*MoneyStateEntry, error) {
	c, ok := dm.dataDB.(moneyCheckpointer)
	if !ok {
		return "", 0, nil, fmt.Errorf("%w: the DataDB does not defer money writes", utils.ErrNotImplemented)
	}
	return c.MoneyState()
}

// MoneyCheckpointDelta is MoneyCheckpointIn that, with delta, also answers every change the checkpoint stored, in
// order (MoneyStateEntry): a copy of the store kept elsewhere stays the same as the store by applying them,
// less the money records, which a caller that cuts with its own state (MoneyCutIn) never asks of such a copy.
func (dm *DataManager) MoneyCheckpointDelta(incarnation, position string, release uint64,
	delta bool) (MoneyCheckpointDone, error) {
	c, ok := dm.dataDB.(moneyCheckpointer)
	if !ok {
		return MoneyCheckpointDone{}, fmt.Errorf("%w: the DataDB does not defer money writes", utils.ErrNotImplemented)
	}
	if incarnation != utils.EmptyString && incarnation != c.MoneyIncarnation() {
		return MoneyCheckpointDone{}, utils.ErrMoneyMemoryLost
	}
	return c.MoneyCheckpoint(position, release, delta)
}

// MoneyCutIn takes the money writes kept in memory for the next checkpoint (RedisStorage.MoneyCut), asked of the memory
// named incarnation as MoneyCheckpointIn is.
func (dm *DataManager) MoneyCutIn(incarnation string) error {
	c, ok := dm.dataDB.(moneyCheckpointer)
	if !ok {
		return fmt.Errorf("%w: the DataDB does not defer money writes", utils.ErrNotImplemented)
	}
	if incarnation != utils.EmptyString && incarnation != c.MoneyIncarnation() {
		return utils.ErrMoneyMemoryLost
	}
	return c.MoneyCut()
}

// MoneyStateEntry is one change a money checkpoint stored, in the store's own bytes: a key's value (Field empty) or a
// hash field set to Value, deleted (Delete: the field, or the whole key without Field), or the key's expiry set
// (ExpireAt, Unix ms, with no Value). Applied in order to a copy of the store, the entries of each checkpoint keep the
// copy equal to it, so the engine's state can be stored again from the copy (MoneyRestore). Only the engine reads
// the bytes.
type MoneyStateEntry struct {
	Key      string
	Field    string
	Value    []byte
	Delete   bool
	ExpireAt int64
}

// MoneyIncarnation names the memory money writes are kept in until a checkpoint: a new name each start.
func (dm *DataManager) MoneyIncarnation() (string, error) {
	c, ok := dm.dataDB.(moneyCheckpointer)
	if !ok {
		return utils.EmptyString, fmt.Errorf("%w: the DataDB does not defer money writes", utils.ErrNotImplemented)
	}
	return c.MoneyIncarnation(), nil
}

// MoneyCheckpointPosition is the position the last money checkpoint stored; empty when none did.
func (dm *DataManager) MoneyCheckpointPosition() (string, error) {
	c, ok := dm.dataDB.(moneyCheckpointer)
	if !ok {
		return utils.EmptyString, fmt.Errorf("%w: the DataDB does not defer money writes", utils.ErrNotImplemented)
	}
	return c.MoneyCheckpointPosition()
}
