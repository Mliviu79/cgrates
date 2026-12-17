//go:build integration
// +build integration

// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// The money write needs MongoDB as a replica set (transactions) and Redis, for example:
//
//	docker run -d -p 127.0.0.1:27017:27017 mongo:8 --replSet rs0
//	docker exec <id> mongosh --eval 'rs.initiate({_id:"rs0",members:[{_id:0,host:"127.0.0.1:27017"}]})'
//	docker run -d -p 127.0.0.1:6379:6379 redis:7-alpine --appendonly yes --appendfsync always
func TestMoneyWrite(t *testing.T) {
	tests := map[string]func(*testing.T, string){
		"ChangedAccountIsDebitedAgain":  testMoneyChangedAccountIsDebitedAgain,
		"TopUpAppliesOncePerKey":        testMoneyTopUpAppliesOncePerKey,
		"TopUpFillsTheNegativeFirst":    testMoneyTopUpFillsTheNegativeFirst,
		"WithdrawalTakesOnceToZero":     testMoneyWithdrawalTakesOnceToZero,
		"RepeatedDebitChargesOnce":      testMoneyRepeatedDebitChargesOnce,
		"StaleAccountIsRefused":         testMoneyStaleAccountIsRefused,
		"AccountsAndRecordAreOneWrite":  testMoneyAccountsAndRecordAreOneWrite,
		"RepeatedRefundRefundsOnce":     testMoneyRepeatedRefundRefundsOnce,
		"DistinctRequestsAreAllCharged": testMoneyDistinctRequestsAreAllCharged,
		"ReusedIDIsRefused":             testMoneyReusedIDIsRefused,
		"FailedWriteIsAskedAgainWhole":  testMoneyFailedWriteIsAskedAgainWhole,
		"ReplayReturnsItsOwnEvidence":   testMoneyReplayReturnsItsOwnEvidence,
		"OldRecordRepeatHasNoEvidence":  testMoneyOldRecordRepeatHasNoEvidence,
		"AlteredRecordAnswersNothing":   testMoneyAlteredRecordAnswersNothing,
	}
	for _, backend := range []string{utils.MetaMongo, utils.MetaRedis} {
		for name, test := range tests {
			t.Run(backend+"/"+name, func(t *testing.T) { test(t, backend) })
		}
	}
}

func newMoneyDM(t *testing.T, backend string) (MoneyWriter, *DataManager) {
	t.Helper()
	cfg := config.NewDefaultCGRConfig()
	var db DataDB
	var mw MoneyWriter
	switch backend {
	case utils.MetaMongo:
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
		db, mw = ms, ms
	case utils.MetaRedis:
		rs, err := NewRedisStorage("127.0.0.1:6379", 10, "", "", utils.MsgPack, 10, 20, "", false,
			5*time.Second, 0, 5*time.Second, 0, 0, false, "", "", "")
		if err != nil {
			t.Fatal(err)
		}
		if err = rs.Flush(""); err != nil {
			t.Fatal(err)
		}
		db, mw = rs, rs
	}
	dmMoney := NewDataManager(db, cfg.CacheCfg(), nil)
	prev := dm
	SetDataStorage(dmMoney)
	t.Cleanup(func() {
		SetDataStorage(prev)
		db.Close()
	})
	return mw, dmMoney
}

func moneyAccount(t *testing.T, dmMoney *DataManager, value float64) {
	t.Helper()
	moneyAccountID(t, dmMoney, "1001", value)
}

func moneyAccountID(t *testing.T, dmMoney *DataManager, id string, value float64) {
	t.Helper()
	if err := dmMoney.SetRatingProfile(&RatingProfile{
		Id: "*out:cgrates.org:call:" + id,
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
		ID: "cgrates.org:" + id,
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
	return moneyBalanceID(t, dmMoney, "1001")
}

func moneyBalanceID(t *testing.T, dmMoney *DataManager, id string) float64 {
	t.Helper()
	acc, err := dmMoney.GetAccount("cgrates.org:" + id)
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
func testMoneyRepeatedDebitChargesOnce(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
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

// A repeated debit is answered with the evidence of the debit it repeats: the balances as they stood before and after
// it, not as they stand now, after later debits. Billing reads which balances paid from that evidence.
func testMoneyReplayReturnsItsOwnEvidence(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	debits := map[string]func(*CallDescriptor) (*CallCost, error){
		"Debit":         func(cd *CallDescriptor) (*CallCost, error) { return cd.Debit(nil) },
		"DebitMonetary": func(cd *CallDescriptor) (*CallCost, error) { return cd.DebitMonetary(nil, 2.5) },
		"MaxDebit":      func(cd *CallDescriptor) (*CallCost, error) { return cd.MaxDebit(nil) },
	}
	n := 0
	for name, debit := range debits {
		first, later := moneyCD(), moneyCD()
		first.CgrID, later.CgrID = fmt.Sprint("first-", n), fmt.Sprint("later-", n)
		n++
		cc, err := debit(first)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if _, err = debit(later); err != nil {
			t.Fatalf("%s: later debit: %v", name, err)
		}
		repeat := moneyCD()
		repeat.CgrID = first.CgrID
		again, err := debit(repeat)
		if err != nil {
			t.Fatalf("%s: repeat: %v", name, err)
		}
		if !again.FromRecord {
			t.Fatalf("%s: repeat was charged again", name)
		}
		if want, got := utils.ToJSON(cc.AccountSummary), utils.ToJSON(again.AccountSummary); got != want {
			t.Errorf("%s: repeat evidence:\nwant %s\ngot  %s", name, want, got)
		}
	}
}

// A record stored before replies kept their evidence answers a repeat without any: which balances paid cannot be
// rebuilt, and the account as it stands now is another debit's evidence.
func testMoneyOldRecordRepeatHasNoEvidence(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	cd := moneyCD()
	acc, err := dmMoney.GetAccount(cd.GetAccountKey())
	if err != nil {
		t.Fatal(err)
	}
	req := moneyRequestOf(utils.ResponderDebitMonetary, cd, "2.5")
	if err := dmMoney.setAccountsForRequest([]*Account{acc}, req, &CallCost{Cost: 2.5}); err != nil {
		t.Fatal(err)
	}
	again, err := moneyCD().DebitMonetary(nil, 2.5)
	if err != nil {
		t.Fatal(err)
	}
	if !again.FromRecord || again.AccountSummary != nil {
		t.Errorf("repeat of an old record: want FromRecord and no summary, got FromRecord %v summary %s",
			again.FromRecord, utils.ToJSON(again.AccountSummary))
	}
}

// A request whose record was kept under an earlier record format, before it expires, is answered from it and never
// charged again; a record under the earlier id with other content refuses it.
func testMoneyEarlierFormatRecordsAnswer(t *testing.T, backend string) {
	for i, format := range []string{"start time", "whole content"} {
		_, dmMoney := newMoneyDM(t, backend)
		moneyAccount(t, dmMoney, 10)
		cd := moneyCD()
		acc, err := dmMoney.GetAccount(cd.GetAccountKey())
		if err != nil {
			t.Fatal(err)
		}
		old := moneyRequestOf(utils.ResponderDebitMonetary, cd, "2.5").legacy[i]
		if err := dmMoney.setAccountsForRequest([]*Account{acc}, old, &CallCost{Cost: 2.5}); err != nil {
			t.Fatal(err)
		}
		again, err := moneyCD().DebitMonetary(nil, 2.5)
		if err != nil {
			t.Fatalf("%s: %v", format, err)
		}
		if !again.FromRecord || again.AccountSummary != nil {
			t.Errorf("%s: want answered from the record, without evidence; got %+v", format, again)
		}
		if got := moneyBalance(t, dmMoney); got != 10 {
			t.Errorf("%s: balance %v, want 10 (not charged again)", format, got)
		}
	}
	_, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	cd := moneyCD()
	acc, err := dmMoney.GetAccount(cd.GetAccountKey())
	if err != nil {
		t.Fatal(err)
	}
	other := moneyRequestOf(utils.ResponderDebitMonetary, cd, "3").legacy[0] // same start time, other cost
	if err := dmMoney.setAccountsForRequest([]*Account{acc}, other, &CallCost{Cost: 3}); err != nil {
		t.Fatal(err)
	}
	if _, err := moneyCD().DebitMonetary(nil, 2.5); err == nil || !strings.Contains(err.Error(), utils.ErrIDReused.Error()) {
		t.Errorf("other content under the earlier id: %v, want %v", err, utils.ErrIDReused)
	}
}

// An engine that read the account before another engine wrote it cannot store its stale copy.
func testMoneyStaleAccountIsRefused(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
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
func testMoneyAccountsAndRecordAreOneWrite(t *testing.T, backend string) {
	ms, dmMoney := newMoneyDM(t, backend)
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
func testMoneyRepeatedRefundRefundsOnce(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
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

// Requests that only share their time window are different requests: other accounts, other calls, or no call id.
func testMoneyDistinctRequestsAreAllCharged(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	for _, id := range []string{"1001", "1003"} {
		moneyAccountID(t, dmMoney, id, 10)
	}
	charge := func(account, cgrID string) {
		t.Helper()
		cd := moneyCD()
		cd.Account, cd.Subject, cd.CgrID = account, account, cgrID
		if _, err := cd.Debit(nil); err != nil {
			t.Fatalf("debit %s/%s: %v", account, cgrID, err)
		}
	}
	charge("1001", "call-1")
	charge("1003", "call-1") // same call id and window, other account
	charge("1001", "call-2") // same account and window, other call
	charge("1001", "")       // no call id: never answered from a record
	charge("1001", "")
	if got := moneyBalanceID(t, dmMoney, "1001"); got != 6 {
		t.Errorf("1001: want 6 (four debits of 1), got %v", got)
	}
	if got := moneyBalanceID(t, dmMoney, "1003"); got != 9 {
		t.Errorf("1003: want 9 (one debit of 1), got %v", got)
	}
}

// A request that reuses the id of an earlier one with other content is refused: neither charged again nor answered
// as the earlier one. Debits, refunds, top-ups and withdrawals alike.
func testMoneyReusedIDIsRefused(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	refused := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, utils.ErrIDReused) {
			t.Errorf("%s: want %v, got %v", what, utils.ErrIDReused, err)
		}
	}
	if _, err := moneyCD().DebitMonetary(nil, 2.5); err != nil {
		t.Fatal(err)
	}
	_, err := moneyCD().DebitMonetary(nil, 4)
	refused("debit of another amount", err)
	cd := moneyCD()
	cd.Destination = "1003"
	_, err = cd.DebitMonetary(nil, 2.5)
	refused("debit to another destination", err)
	cd = moneyCD() // the same debit sent again a second later is the same request: answered, not charged again
	cd.TimeStart, cd.TimeEnd = cd.TimeStart.Add(time.Second), cd.TimeEnd.Add(time.Second)
	if _, err = cd.DebitMonetary(nil, 2.5); err != nil {
		t.Fatalf("debit sent again a second later: %v", err)
	}
	if _, err = moneyCD().DebitMonetary(nil, 2.5); err != nil { // the same request is still answered
		t.Fatal(err)
	}
	refund := func(cost float64) error {
		cd := moneyCD()
		cd.Increments = Increments{{
			Duration: time.Minute, Cost: cost, CompressFactor: 1,
			BalanceInfo: &DebitInfo{AccountID: "cgrates.org:1001", Monetary: &MonetaryInfo{UUID: "money"}},
		}}
		_, err := cd.RefundIncrements(nil)
		return err
	}
	if err = refund(1); err != nil {
		t.Fatal(err)
	}
	refused("refund of another amount", refund(3))
	if _, err = TopUpOnce("cgrates.org", "1001", "money", 5, "payment-1", NewBalance{}, nil); err != nil {
		t.Fatal(err)
	}
	_, err = TopUpOnce("cgrates.org", "1001", "money", 6, "payment-1", NewBalance{}, nil)
	refused("top-up of another amount", err)
	if _, err = WithdrawOnce("cgrates.org", "1001", "money", 2, "dispute-1", nil); err != nil {
		t.Fatal(err)
	}
	_, err = WithdrawOnce("cgrates.org", "1001", "money", 3, "dispute-1", nil)
	refused("withdrawal of another amount", err)
	if got := moneyBalance(t, dmMoney); got != 11.5 {
		t.Errorf("balance: want 11.5 (10 - 2.5 + 1 + 5 - 2), got %v", got)
	}
}

// failingWriteDB fails the first money write, as a connection to the DataDB reset mid-write does.
type failingWriteDB struct {
	DataDB
	mw     MoneyWriter
	failed bool
}

func (db *failingWriteDB) SetAccountsWithRecordDrv(accs []*Account, rec *MoneyRecord) error {
	if !db.failed {
		db.failed = true
		return &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	}
	return db.mw.SetAccountsWithRecordDrv(accs, rec)
}

func (db *failingWriteDB) GetMoneyRecordDrv(key string) (*MoneyRecord, error) {
	return db.mw.GetMoneyRecordDrv(key)
}

// A debit whose write fails leaves the request as it came, so the same request sent again (the connection manager
// resends it on a network error) is charged in full, once.
func testMoneyFailedWriteIsAskedAgainWhole(t *testing.T, backend string) {
	mw, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	SetDataStorage(NewDataManager(&failingWriteDB{DataDB: dmMoney.DataDB(), mw: mw},
		config.CgrConfig().CacheCfg(), nil))
	cd := moneyCD()
	if _, err := cd.Debit(nil); err == nil {
		t.Fatal("the failed write did not fail the debit")
	}
	cc, err := cd.Debit(nil) // the same descriptor sent again
	if err != nil {
		t.Fatal(err)
	}
	if cc.Cost != 1 {
		t.Errorf("the debit sent again cost %v, want 1", cc.Cost)
	}
	if got := moneyBalance(t, dmMoney); got != 9 {
		t.Errorf("balance: want 9 (one debit of 1), got %v", got)
	}
}

// interferingDB writes the account once, as another engine would, between the debit's read and its write.
type interferingDB struct {
	DataDB
	mw   MoneyWriter
	done bool
}

func (db *interferingDB) SetAccountsWithRecordDrv(accs []*Account, rec *MoneyRecord) error {
	if !db.done && rec != nil {
		db.done = true
		other, err := db.DataDB.GetAccountDrv(accs[0].ID)
		if err != nil {
			return err
		}
		other.BalanceMap[utils.MetaMonetary][0].Value += 100 // a top-up by the other engine
		if err = db.mw.SetAccountsWithRecordDrv([]*Account{other}, nil); err != nil {
			return err
		}
	}
	return db.mw.SetAccountsWithRecordDrv(accs, rec)
}

func (db *interferingDB) GetMoneyRecordDrv(key string) (*MoneyRecord, error) {
	return db.mw.GetMoneyRecordDrv(key)
}

// A debit whose write finds the account changed is computed again on a fresh read: both changes count.
func testMoneyChangedAccountIsDebitedAgain(t *testing.T, backend string) {
	mw, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	SetDataStorage(NewDataManager(&interferingDB{DataDB: dmMoney.DataDB(), mw: mw},
		config.CgrConfig().CacheCfg(), nil))
	if _, err := moneyCD().Debit(nil); err != nil {
		t.Fatal(err)
	}
	if got := moneyBalance(t, dmMoney); got != 109 {
		t.Errorf("balance: want 109 (10 + 100 top-up - 1 debit), got %v", got)
	}
}

// A withdrawal sent again takes its money once, and never takes a balance below zero.
func testMoneyWithdrawalTakesOnceToZero(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	for i := 0; i < 3; i++ {
		taken, err := WithdrawOnce("cgrates.org", "1001", "money", 4, "dispute-1", nil)
		if err != nil {
			t.Fatalf("withdrawal %d: %v", i, err)
		}
		if want := map[bool]float64{true: 4, false: 0}[i == 0]; taken != want {
			t.Errorf("withdrawal %d took %v, want %v", i, taken, want)
		}
	}
	if taken, err := WithdrawOnce("cgrates.org", "1001", "money", 50, "dispute-2", nil); err != nil || taken != 6 {
		t.Fatalf("second withdrawal took %v (%v), want the 6 left", taken, err)
	}
	if got := moneyBalance(t, dmMoney); got != 0 {
		t.Errorf("balance: want 0, got %v", got)
	}
	if taken, err := WithdrawOnce("cgrates.org", "2002", "money", 5, "dispute-3", nil); err != nil || taken != 0 {
		t.Fatalf("an account never made gave %v (%v), want nothing", taken, err)
	}
}

// A top-up sent again (a redelivered payment) adds its money once; another payment adds again.
func testMoneyTopUpAppliesOncePerKey(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	for i := 0; i < 3; i++ {
		if _, err := TopUpOnce("cgrates.org", "1001", "money", 5, "payment-1", NewBalance{}, nil); err != nil {
			t.Fatalf("top-up %d: %v", i, err)
		}
	}
	if _, err := TopUpOnce("cgrates.org", "1001", "money", 5, "payment-2", NewBalance{}, nil); err != nil {
		t.Fatal(err)
	}
	if got := moneyBalance(t, dmMoney); got != 20 {
		t.Errorf("balance: want 20 (two payments of 5), got %v", got)
	}
	if _, err := TopUpOnce("cgrates.org", "2002", "money", 7, "payment-3", NewBalance{}, nil); err != nil { // a new account
		t.Fatal(err)
	}
	if got := moneyBalanceID(t, dmMoney, "2002"); got != 7 {
		t.Errorf("new account: want 7, got %v", got)
	}
}

// A top-up first fills the default balance while it is below zero, once, and a repeat answers what the first filled.
func testMoneyTopUpFillsTheNegativeFirst(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	if err := dmMoney.SetAccount(&Account{ID: "cgrates.org:1001", BalanceMap: map[string]Balances{
		utils.MetaMonetary: {&Balance{Uuid: "def", ID: utils.MetaDefault, Value: -3}}}}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		filled, err := TopUpOnce("cgrates.org", "1001", "credit_x", 5, "credit-1", NewBalance{Weight: 20}, nil)
		if err != nil || filled != 3 {
			t.Fatalf("top-up %d filled %v (%v), want 3", i, filled, err)
		}
	}
	acc, err := dmMoney.GetAccount("cgrates.org:1001")
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		if want := map[string]float64{utils.MetaDefault: 0, "credit_x": 2}[b.ID]; b.GetValue() != want {
			t.Errorf("balance %s = %v, want %v", b.ID, b.GetValue(), want)
		}
	}
	// nothing below zero: all goes to the balance named
	if filled, err := TopUpOnce("cgrates.org", "1001", "credit_x", 4, "credit-2", NewBalance{}, nil); err != nil ||
		filled != 0 {
		t.Fatalf("filled %v (%v), want 0", filled, err)
	}
	if got := moneyBalance(t, dmMoney); got != 6 {
		t.Errorf("total %v, want 6", got)
	}
}

// A money record is kept as long as the DataDB says, then dropped: its request can no longer come again.
func TestRedisMoneyRecordsExpire(t *testing.T) {
	rs, err := NewRedisStorage("127.0.0.1:6379", 12, "", "", utils.MsgPack, 10, 20, "", false,
		5*time.Second, 0, 5*time.Second, 0, 0, false, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	defer rs.Close()
	if err = rs.Flush(""); err != nil {
		t.Fatal(err)
	}
	ttl := func(key string) int64 {
		t.Helper()
		ms, err := rs.client.Do(context.Background(), rs.client.B().Pttl().Key(redisMoneyRecordPrefix+key).Build()).AsInt64()
		if err != nil {
			t.Fatal(err)
		}
		return ms
	}
	if err = rs.SetAccountsWithRecordDrv(nil, &MoneyRecord{Key: "kept", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if got := ttl("kept"); got != -1 {
		t.Errorf("record without a lifetime has PTTL %d, want -1 (kept)", got)
	}
	rs.moneyRecordTTL = time.Hour
	if err = rs.SetAccountsWithRecordDrv(nil, &MoneyRecord{Key: "expiring", CreatedAt: time.Now()}); err != nil {
		t.Fatal(err)
	}
	if got := ttl("expiring"); got <= 0 || got > time.Hour.Milliseconds() {
		t.Errorf("record PTTL %d, want up to an hour", got)
	}
}

// A record is written with the hash of its result, and a record whose result was changed since answers nothing: the
// repeat is refused with utils.ErrMoneyRecordAltered and charges nothing.
func testMoneyAlteredRecordAnswersNothing(t *testing.T, backend string) {
	_, dmMoney := newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	if _, err := moneyCD().DebitMonetary(nil, 2.5); err != nil {
		t.Fatal(err)
	}
	req := moneyRequestOf(utils.ResponderDebitMonetary, moneyCD(), "2.5")
	rec, err := dmMoney.GetMoneyRecord(req.Key)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Version != moneyRecordVersion || rec.ResultHash == "" || rec.verified() != nil {
		t.Fatalf("record version %d, result hash %q: want the current format, verified", rec.Version, rec.ResultHash)
	}

	_, dmMoney = newMoneyDM(t, backend)
	moneyAccount(t, dmMoney, 10)
	cd := moneyCD()
	acc, err := dmMoney.GetAccount(cd.GetAccountKey())
	if err != nil {
		t.Fatal(err)
	}
	altered := (&MoneyRecord{Key: req.Key, Hash: req.Hash, CallCost: &CallCost{Cost: 2.5}}).sealed()
	altered.CallCost.Cost = 0.5 // changed after it was hashed
	mw, _ := dmMoney.moneyWriter()
	if err := mw.SetAccountsWithRecordDrv([]*Account{acc}, altered); err != nil {
		t.Fatal(err)
	}
	if _, err := moneyCD().DebitMonetary(nil, 2.5); err == nil ||
		!strings.Contains(err.Error(), utils.ErrMoneyRecordAltered.Error()) {
		t.Errorf("repeat answered by an altered record: %v, want %v", err, utils.ErrMoneyRecordAltered)
	}
	if got := moneyBalance(t, dmMoney); got != 10 {
		t.Errorf("balance %v, want 10 (nothing charged)", got)
	}
}

// A money write passes its fence only while the fence key holds the request's value: a writer holding an older lease
// generation changes no balance and leaves no record, whether it debits, tops up or takes back.
func TestRedisMoneyWriteIsFenced(t *testing.T) {
	mw, dmMoney := newMoneyDM(t, utils.MetaRedis)
	rs := mw.(*RedisStorage)
	if err := rs.client.Do(context.Background(), rs.client.B().Set().Key("fence_holder").Value("7").Build()).
		Error(); err != nil {
		t.Fatal(err)
	}
	moneyAccount(t, dmMoney, 10)
	stale, current := moneyFence{Key: "fence_holder", Value: "6"}, moneyFence{Key: "fence_holder", Value: "7"}

	cd := moneyCD()
	cd.fence = stale
	if _, err := cd.DebitMonetary(nil, 2.5); err != utils.ErrMoneyFenced {
		t.Fatalf("stale debit: got %v, want %v", err, utils.ErrMoneyFenced)
	}
	if got := moneyBalance(t, dmMoney); got != 10 {
		t.Errorf("balance after a stale debit: want 10, got %v", got)
	}
	cd = moneyCD()
	cd.fence = current
	if _, err := cd.DebitMonetary(nil, 2.5); err != nil { // the stale try left no record in the way
		t.Fatal(err)
	}
	if got := moneyBalance(t, dmMoney); got != 7.5 {
		t.Errorf("balance after the current debit: want 7.5, got %v", got)
	}

	opts := func(f moneyFence) map[string]any {
		return map[string]any{utils.OptsMoneyFenceKey: f.Key, utils.OptsMoneyFence: f.Value}
	}
	if _, err := TopUpOnce("cgrates.org", "1001", "money", 5, "payment-1", NewBalance{}, opts(stale)); err != utils.ErrMoneyFenced {
		t.Fatalf("stale top-up: got %v, want %v", err, utils.ErrMoneyFenced)
	}
	if _, err := WithdrawOnce("cgrates.org", "1001", "money", 1, "dispute-1", opts(stale)); err != utils.ErrMoneyFenced {
		t.Fatalf("stale withdrawal: got %v, want %v", err, utils.ErrMoneyFenced)
	}
	if got := moneyBalance(t, dmMoney); got != 7.5 {
		t.Errorf("balance after a stale top-up and withdrawal: want 7.5, got %v", got)
	}
	if _, err := TopUpOnce("cgrates.org", "1001", "money", 5, "payment-1", NewBalance{}, opts(current)); err != nil {
		t.Fatal(err)
	}
	if got := moneyBalance(t, dmMoney); got != 12.5 {
		t.Errorf("balance after the current top-up: want 12.5, got %v", got)
	}
	if _, err := moneyFenceOf(map[string]any{utils.OptsMoneyFence: "7"}); err == nil {
		t.Error("a fence value without its key was taken")
	}
}
