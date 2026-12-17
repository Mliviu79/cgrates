package engine

import (
	"errors"
	"testing"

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
	if _, err := DebitAmount(AmountDebit{Tenant: "cgrates.org", Account: "low", Key: "k", Category: "call",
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
