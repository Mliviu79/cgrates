//go:build integration
// +build integration

// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"testing"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// The money write needs MongoDB as a replica set (transactions), for example:
//
//	docker run -d -p 127.0.0.1:27017:27017 mongo:8 --replSet rs0
//	docker exec <id> mongosh --eval 'rs.initiate({_id:"rs0",members:[{_id:0,host:"127.0.0.1:27017"}]})'
func newMoneyMongoDM(t *testing.T) (*MongoStorage, *DataManager) {
	t.Helper()
	cfg := config.NewDefaultCGRConfig()
	ms, err := NewMongoStorage("mongodb", "127.0.0.1", "27017", "cgrates_money_it?directConnection=true", "", "",
		utils.MsgPack, utils.DataDB, nil, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err = ms.Flush(""); err != nil {
		t.Fatal(err)
	}
	if err = ms.EnsureIndexes(); err != nil {
		t.Fatal(err)
	}
	dmMoney := NewDataManager(ms, cfg.CacheCfg(), nil)
	prev := dm
	SetDataStorage(dmMoney)
	t.Cleanup(func() {
		SetDataStorage(prev)
		ms.Close()
	})
	return ms, dmMoney
}

func moneyAccount(t *testing.T, dmMoney *DataManager, value float64) {
	t.Helper()
	if err := dmMoney.SetRatingProfile(&RatingProfile{
		Id: "*out:cgrates.org:call:1001",
		RatingPlanActivations: RatingPlanActivations{{
			ActivationTime: time.Date(2015, 1, 1, 0, 0, 0, 0, time.UTC), RatingPlanId: "RP_1PERMIN",
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := dmMoney.SetRatingPlan(&RatingPlan{
		Id:      "RP_1PERMIN",
		Timings: map[string]*RITiming{"always": {StartTime: "00:00:00"}},
		Ratings: map[string]*RIRate{"one": {
			Rates:          []*RGRate{{Value: 1, RateIncrement: time.Minute, RateUnit: time.Minute}},
			RoundingMethod: utils.MetaRoundingMiddle, RoundingDecimals: 4,
		}},
		DestinationRates: map[string]RPRateList{"DEST": {{Timing: "always", Rating: "one", Weight: 10}}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := dmMoney.SetReverseDestination("DEST", []string{"1002"}, utils.NonTransactional); err != nil {
		t.Fatal(err)
	}
	acc := &Account{
		ID: "cgrates.org:1001",
		BalanceMap: map[string]Balances{utils.MetaMonetary: {
			&Balance{Uuid: "money", ID: "money", Value: value, Weight: 10},
		}},
	}
	if err := dmMoney.SetAccount(acc); err != nil {
		t.Fatal(err)
	}
}

func moneyBalance(t *testing.T, dmMoney *DataManager) float64 {
	t.Helper()
	acc, err := dmMoney.GetAccount("cgrates.org:1001")
	if err != nil {
		t.Fatal(err)
	}
	return acc.BalanceMap[utils.MetaMonetary].GetTotalValue()
}

func moneyCD() *CallDescriptor {
	start := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	return &CallDescriptor{
		CgrID: "call-1", RunID: utils.MetaDefault, Category: "call", Tenant: "cgrates.org",
		Subject: "1001", Account: "1001", Destination: "1002", ToR: utils.MetaVoice,
		TimeStart: start, TimeEnd: start.Add(time.Minute), DurationIndex: time.Minute,
	}
}

// A debit repeated after its reply was lost (the client never saw it) is answered from its record, not charged again.
func TestMoneyMongoRepeatedDebitChargesOnce(t *testing.T) {
	_, dmMoney := newMoneyMongoDM(t)
	moneyAccount(t, dmMoney, 10)
	for i := 0; i < 3; i++ {
		if _, err := moneyCD().DebitMonetary(nil, 2.5); err != nil {
			t.Fatalf("debit %d: %v", i, err)
		}
	}
	if got := moneyBalance(t, dmMoney); got != 7.5 {
		t.Errorf("balance: want 7.5 (one debit), got %v", got)
	}
	cd := moneyCD()
	cd.TimeStart, cd.TimeEnd, cd.DurationIndex = cd.TimeEnd, cd.TimeEnd.Add(time.Minute), 2*time.Minute
	if _, err := cd.DebitMonetary(nil, 2.5); err != nil { // the next debit of the call is a new request
		t.Fatal(err)
	}
	if got := moneyBalance(t, dmMoney); got != 5 {
		t.Errorf("balance: want 5 (two debits), got %v", got)
	}
}

// An engine that read the account before another engine wrote it cannot store its stale copy.
func TestMoneyMongoStaleAccountIsRefused(t *testing.T) {
	_, dmMoney := newMoneyMongoDM(t)
	moneyAccount(t, dmMoney, 10)
	stale, err := dmMoney.GetAccount("cgrates.org:1001") // the paused engine's read
	if err != nil {
		t.Fatal(err)
	}
	if _, err = moneyCD().DebitMonetary(nil, 4); err != nil { // the new engine charges
		t.Fatal(err)
	}
	stale.BalanceMap[utils.MetaMonetary][0].Value = 9 // the paused engine's own debit, on its old read
	if err = dmMoney.SetAccount(stale); err != utils.ErrAccountChanged {
		t.Fatalf("stale write: want %v, got %v", utils.ErrAccountChanged, err)
	}
	if got := moneyBalance(t, dmMoney); got != 6 {
		t.Errorf("balance: want 6, got %v", got)
	}
}

// When the record is already there the accounts are not written either: both or neither.
func TestMoneyMongoAccountsAndRecordAreOneWrite(t *testing.T) {
	ms, dmMoney := newMoneyMongoDM(t)
	moneyAccount(t, dmMoney, 10)
	acc, err := dmMoney.GetAccount("cgrates.org:1001")
	if err != nil {
		t.Fatal(err)
	}
	if err = ms.SetAccountsWithRecordDrv(nil, &MoneyRecord{Key: "k", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	acc.BalanceMap[utils.MetaMonetary][0].Value = 1
	if err = ms.SetAccountsWithRecordDrv([]*Account{acc}, &MoneyRecord{Key: "k", CreatedAt: time.Now()}); err != utils.ErrExists {
		t.Fatalf("want %v, got %v", utils.ErrExists, err)
	}
	if got := moneyBalance(t, dmMoney); got != 10 {
		t.Errorf("balance: want 10 (nothing written), got %v", got)
	}
}

// A refund repeated after a crash gives the money back once.
func TestMoneyMongoRepeatedRefundRefundsOnce(t *testing.T) {
	_, dmMoney := newMoneyMongoDM(t)
	moneyAccount(t, dmMoney, 10)
	for i := 0; i < 3; i++ {
		cd := moneyCD()
		cd.Increments = Increments{{
			Duration: time.Minute, Cost: 2, CompressFactor: 1,
			BalanceInfo: &DebitInfo{AccountID: "cgrates.org:1001", Monetary: &MonetaryInfo{UUID: "money"}},
		}}
		if _, err := cd.RefundIncrements(nil); err != nil {
			t.Fatalf("refund %d: %v", i, err)
		}
	}
	if got := moneyBalance(t, dmMoney); got != 12 {
		t.Errorf("balance: want 12 (one refund), got %v", got)
	}
}
