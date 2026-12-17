// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"fmt"
	"time"

	"github.com/cgrates/cgrates/utils"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
)

// ColMny holds the money records (see MoneyRecord).
const ColMny = "money_records"

// writeAccount stores acc only if the stored account still has the version acc was read with, and returns the
// version it stored. An account that does not exist yet is inserted; the unique index on "id" refuses a second insert.
func (ms *MongoStorage) writeAccount(sctx mongo.SessionContext, acc *Account) (int64, error) {
	next := *acc
	next.Version = acc.Version + 1
	filter := bson.M{"id": acc.ID, "version": acc.Version}
	if acc.Version == 0 { // also matches an account stored before versions existed
		filter = bson.M{"id": acc.ID, "version": bson.M{"$in": bson.A{0, nil}}}
	}
	res, err := ms.getCol(ColAcc).UpdateOne(sctx, filter, bson.M{"$set": &next})
	if err != nil {
		return 0, err
	}
	if res.MatchedCount == 1 {
		return next.Version, nil
	}
	if acc.Version != 0 {
		return 0, utils.ErrAccountChanged
	}
	if _, err = ms.getCol(ColAcc).InsertOne(sctx, &next); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return 0, utils.ErrAccountChanged
		}
		return 0, err
	}
	return next.Version, nil
}

// SetAccountsWithRecordDrv implements MoneyWriter with one multi-document transaction (needs a replica set).
// A fenced write (utils.OptsMoneyFence) is not supported.
func (ms *MongoStorage) SetAccountsWithRecordDrv(accs []*Account, rec *MoneyRecord) error {
	if rec != nil && rec.fence.set() {
		return fmt.Errorf("%w: fenced money writes on MongoDB", utils.ErrNotImplemented)
	}
	if rec != nil && rec.Key == utils.EmptyString {
		rec = nil
	}
	versions := make([]int64, len(accs))
	now := time.Now()
	for _, acc := range accs {
		acc.UpdateTime = now
	}
	err := ms.query(func(sctx mongo.SessionContext) error {
		_, err := sctx.WithTransaction(sctx, func(tctx mongo.SessionContext) (any, error) {
			if rec != nil {
				if _, err := ms.getCol(ColMny).InsertOne(tctx, rec); err != nil {
					if mongo.IsDuplicateKeyError(err) {
						return nil, utils.ErrExists
					}
					return nil, err
				}
			}
			for i, acc := range accs {
				v, err := ms.writeAccount(tctx, acc)
				if err != nil {
					return nil, err
				}
				versions[i] = v
			}
			return nil, nil
		})
		return err
	})
	if err != nil {
		return err
	}
	for i, acc := range accs { // only once committed: a retried transaction must start from the read versions
		acc.Version = versions[i]
	}
	return nil
}

// GetMoneyRecordDrv implements MoneyWriter.
func (ms *MongoStorage) GetMoneyRecordDrv(key string) (*MoneyRecord, error) {
	rec := new(MoneyRecord)
	err := ms.query(func(sctx mongo.SessionContext) error {
		err := ms.getCol(ColMny).FindOne(sctx, bson.M{"_id": key}).Decode(rec)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return utils.ErrNotFound
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return rec, nil
}
