package engine

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// failingMoneyDB is a DataDB with money records whose write of accounts with a record always fails, as a crash
// before it would leave the store; accounts stored alone are stored.
type failingMoneyDB struct{ *InternalDB }

func (db *failingMoneyDB) SetAccountsWithRecordDrv(accs []*Account, rec *MoneyRecord) error {
	if rec != nil && rec.Key != utils.EmptyString {
		return errors.New("write lost")
	}
	for _, acc := range accs {
		if err := db.InternalDB.SetAccountDrv(acc); err != nil {
			return err
		}
	}
	return nil
}
func (db *failingMoneyDB) GetMoneyRecordDrv(string) (*MoneyRecord, error) {
	return nil, utils.ErrNotFound
}

// TestAnAmountWhoseWriteFailsLeavesTheAccountAsItWas: an action trigger the debit fires stores the account itself;
// run before the account-and-record write, it would keep the debit without its money record, and a replay of the
// same charge would take it again.
func TestAnAmountWhoseWriteFailsLeavesTheAccountAsItWas(t *testing.T) {
	cfg := config.NewDefaultCGRConfig()
	idb, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	prev := dm
	t.Cleanup(func() { SetDataStorage(prev) })
	SetDataStorage(NewDataManager(&failingMoneyDB{idb}, cfg.CacheCfg(), nil))
	Cache.Clear(nil)
	if err := dm.SetActions("LOW", Actions{{Id: "LOW", ActionType: utils.MetaLog}}); err != nil {
		t.Fatal(err)
	}
	acc := &Account{ID: "cgrates.org:low",
		BalanceMap: map[string]Balances{utils.MetaMonetary: {{Uuid: "m", ID: "m", Value: 10}}},
		ActionTriggers: ActionTriggers{{ID: "low", UniqueID: "low", ThresholdType: utils.TriggerMinBalance,
			ThresholdValue: 5, Balance: &BalanceFilter{Type: utils.StringPointer(utils.MetaMonetary)},
			ActionsID: "LOW"}}}
	if err := dm.SetAccount(acc); err != nil {
		t.Fatal(err)
	}
	if _, err := DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: "low", Key: "k", Category: "call", At: time.Now(),
		Amount: 7}, nil); err == nil {
		t.Fatal("debit stored although its write failed")
	}
	stored, err := dm.GetAccount("cgrates.org:low")
	if err != nil {
		t.Fatal(err)
	}
	if v := stored.BalanceMap[utils.MetaMonetary][0].Value; v != 10 {
		t.Fatalf("stored balance %v after a failed write, want 10", v)
	}
}

// memMoneyDB is a DataDB keeping accounts and money records in memory, each write whole.
type memMoneyDB struct {
	*InternalDB
	recs map[string]*MoneyRecord
}

func (db *memMoneyDB) SetAccountsWithRecordDrv(accs []*Account, rec *MoneyRecord) error {
	if rec != nil && rec.Key != utils.EmptyString {
		if _, ok := db.recs[rec.Key]; ok {
			return utils.ErrExists
		}
		db.recs[rec.Key] = rec
	}
	for _, acc := range accs {
		if err := db.InternalDB.SetAccountDrv(acc); err != nil {
			return err
		}
	}
	return nil
}

func (db *memMoneyDB) GetMoneyRecordDrv(key string) (*MoneyRecord, error) {
	if rec, ok := db.recs[key]; ok {
		return rec, nil
	}
	return nil, utils.ErrNotFound
}

// TestAnAmountAskedAgainRunsTheTriggersItsCrashLeftUnrun: a debit stored before a crash that kept its triggers from
// running runs them when the same charge is asked again, once.
func TestAnAmountAskedAgainRunsTheTriggersItsCrashLeftUnrun(t *testing.T) {
	cfg := config.NewDefaultCGRConfig()
	idb, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	prev := dm
	t.Cleanup(func() { SetDataStorage(prev) })
	SetDataStorage(NewDataManager(&memMoneyDB{InternalDB: idb, recs: map[string]*MoneyRecord{}}, cfg.CacheCfg(), nil))
	Cache.Clear(nil)
	if err := dm.SetActions("REFILL", Actions{{Id: "REFILL", ActionType: utils.MetaTopUp,
		Balance: &BalanceFilter{Type: utils.StringPointer(utils.MetaMonetary), ID: utils.StringPointer("refill"),
			Value: &utils.ValueFormula{Static: 100}}}}); err != nil {
		t.Fatal(err)
	}
	if err := dm.SetAccount(&Account{ID: "cgrates.org:low",
		BalanceMap: map[string]Balances{utils.MetaMonetary: {{Uuid: "m", ID: "m", Value: 10}}}}); err != nil {
		t.Fatal(err)
	}
	d := AmountDebit{Tenant: "cgrates.org", Account: "low", Key: "k", Category: "call", Amount: 7, At: time.Now()}
	if _, err := DebitAmount(d, nil); err != nil {
		t.Fatal(err)
	}
	// the state a crash between the stored debit and its triggers leaves: debited, the trigger never run
	acc, err := dm.GetAccount("cgrates.org:low")
	if err != nil {
		t.Fatal(err)
	}
	acc.ActionTriggers = ActionTriggers{{ID: "low", UniqueID: "low", ThresholdType: utils.TriggerMinBalance,
		ThresholdValue: 5, Balance: &BalanceFilter{Type: utils.StringPointer(utils.MetaMonetary)},
		ActionsID: "REFILL"}}
	if err := dm.SetAccount(acc); err != nil {
		t.Fatal(err)
	}
	total := func() float64 {
		t.Helper()
		acc, err := dm.GetAccount("cgrates.org:low")
		if err != nil {
			t.Fatal(err)
		}
		return acc.GetBalanceWithID(utils.MetaMonetary, "m").GetValue() +
			acc.GetBalanceWithID(utils.MetaMonetary, "refill").GetValue()
	}
	for run := range 2 {
		got, err := DebitAmount(d, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got.Fresh {
			t.Fatalf("run %d: the charge was taken again", run)
		}
		if v := total(); v != 103 {
			t.Fatalf("run %d: balances add up to %v, want 3 left and the refill of 100 once", run, v)
		}
	}
}

// A debit up to the amount holds money ahead of use: it takes what the credits hold, never below zero, tells the cost
// it took, and a repeat of its key as an ordinary debit is refused rather than answered with what it took.
func TestAnAmountUpToTakesWhatThereIsAndNeverADebt(t *testing.T) {
	cfg := config.NewDefaultCGRConfig()
	idb, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	prev := dm
	t.Cleanup(func() { SetDataStorage(prev) })
	SetDataStorage(NewDataManager(&memMoneyDB{InternalDB: idb, recs: map[string]*MoneyRecord{}}, cfg.CacheCfg(), nil))
	Cache.Clear(nil)
	if err := dm.SetAccount(&Account{ID: "cgrates.org:hold",
		BalanceMap: map[string]Balances{utils.MetaMonetary: {{Uuid: "promo", ID: "promo", Value: 0.04, Weight: 20},
			{Uuid: "topup", ID: utils.MetaDefault, Value: 0.03}}}}); err != nil {
		t.Fatal(err)
	}
	d := AmountDebit{Tenant: "cgrates.org", Account: "hold", Key: "hold/c/1", Category: "hold", Amount: 0.1, UpTo: true, At: time.Now()}
	got, err := DebitAmount(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Cost != 0.07 || !got.Fresh {
		t.Fatalf("held %v (fresh %v), want 0.07: what the credits hold", got.Cost, got.Fresh)
	}
	acc, err := dm.GetAccount("cgrates.org:hold")
	if err != nil {
		t.Fatal(err)
	}
	if p, top := acc.GetBalanceWithID(utils.MetaMonetary, "promo").GetValue(),
		acc.GetBalanceWithID(utils.MetaMonetary, utils.MetaDefault).GetValue(); p != 0 || top != 0 {
		t.Fatalf("promo %v, top-up %v left, want both 0 and no debt", p, top)
	}
	again, err := DebitAmount(d, nil)
	if err != nil || again.Fresh || again.Cost != 0.07 {
		t.Fatalf("asked again: %+v (%v), want the same 0.07 from its record", again, err)
	}
	d.UpTo = false
	if _, err := DebitAmount(d, nil); !errors.Is(err, utils.ErrIDReused) {
		t.Fatalf("the key as an ordinary debit: %v, want %v", err, utils.ErrIDReused)
	}
}

// A blocker is the last balance an amount is taken from, also once it is empty: the debit is refused rather than
// taken from the balances after it.
func TestAnEmptyBlockerStopsAnAmount(t *testing.T) {
	cfg := config.NewDefaultCGRConfig()
	idb, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	prev := dm
	t.Cleanup(func() { SetDataStorage(prev) })
	SetDataStorage(NewDataManager(&memMoneyDB{InternalDB: idb, recs: map[string]*MoneyRecord{}}, cfg.CacheCfg(), nil))
	Cache.Clear(nil)
	if err := dm.SetAccount(&Account{ID: "cgrates.org:blocked",
		BalanceMap: map[string]Balances{utils.MetaMonetary: {{Uuid: "b", ID: "b", Value: 0, Weight: 20, Blocker: true},
			{Uuid: "topup", ID: utils.MetaDefault, Value: 5}}}}); err != nil {
		t.Fatal(err)
	}
	_, err = DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: "blocked", Key: "k", Category: "call", Amount: 1, At: time.Now()},
		nil)
	if !errors.Is(err, utils.ErrInsufficientCreditBalanceBlocker) {
		t.Fatalf("an empty blocker: %v, want %v", err, utils.ErrInsufficientCreditBalanceBlocker)
	}
}

// An amount the balances cannot keep exactly is refused, never rounded: not finite, below zero, or finer than the
// balances' smallest unit (general rounding_decimals).
func TestAnAmountTheBalancesCannotKeepIsRefused(t *testing.T) {
	decimals := config.CgrConfig().GeneralCfg().RoundingDecimals
	finer := 1 / math.Pow10(decimals+1)
	for _, amount := range []float64{math.NaN(), math.Inf(1), -0.5, finer} {
		if err := checkAmount("Amount", amount, true); !errors.Is(err, utils.ErrInvalidAmount) {
			t.Errorf("amount %v: %v, want %v", amount, err, utils.ErrInvalidAmount)
		}
	}
	for _, amount := range []float64{0, 0.5, 1 / math.Pow10(decimals), 1234 + 3/math.Pow10(decimals), 2e9} {
		if err := checkAmount("Amount", amount, true); err != nil {
			t.Errorf("amount %v: %v", amount, err)
		}
	}
	if _, err := DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: "low", Key: "nan", Amount: math.NaN(),
		At: time.Now()}, nil); !errors.Is(err, utils.ErrInvalidAmount) {
		t.Errorf("debit of NaN: %v, want %v", err, utils.ErrInvalidAmount)
	}
}
