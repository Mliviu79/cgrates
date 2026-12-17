package engine

import (
	"errors"
	"testing"
	"time"

	"github.com/cgrates/birpc"
	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// recordingDB is a DataDB that keeps money records; the records themselves are left to the rater.
type recordingDB struct{ *InternalDB }

func (db *recordingDB) SetAccountsWithRecordDrv([]*Account, *MoneyRecord) error { return nil }
func (db *recordingDB) GetMoneyRecordDrv(string) (*MoneyRecord, error)          { return nil, utils.ErrNotFound }

// storeFailing fails every store while fail is set; refuse makes the rater refuse debits (a fenced write).
type storeFailing struct {
	*InternalDB
	fail   bool
	refuse error
	// fromRecord makes the rater answer debits from a money record of an earlier request
	fromRecord bool
}

func (db *storeFailing) SetCDR(cdr *CDR, allowUpdate bool) error {
	if db.fail {
		return errors.New("store failed")
	}
	return db.InternalDB.SetCDR(cdr, allowUpdate)
}

// moneyRecordsCDRServer is a CDR server over a DataDB with money records whose rater debits every request
// afresh (cost 1 a request), as after a crash that lost the money record; refunds are counted.
func moneyRecordsCDRServer(t *testing.T, name string) (*CDRServer, *storeFailing, *int, *int) {
	t.Helper()
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	ralsConn := utils.ConcatenatedKey(utils.MetaInternal, name)
	cfg.CdrsCfg().RaterConns = []string{ralsConn}
	var debits, refunds int
	stor := &storeFailing{}
	clMock := &ccMock{
		calls: map[string]func(ctx *context.Context, args any, reply any) error{
			utils.ResponderDebit: func(ctx *context.Context, args, reply any) error {
				if stor.refuse != nil {
					return stor.refuse
				}
				debits++
				cd := args.(*CallDescriptorWithAPIOpts)
				*reply.(*CallCost) = CallCost{
					Tenant: cd.Tenant, Account: cd.Account, Subject: cd.Subject, ToR: utils.MetaVoice, Cost: 1,
					Timespans: TimeSpans{{
						TimeStart: cd.TimeStart, TimeEnd: cd.TimeStart.Add(time.Minute), Cost: 1, CompressFactor: 1,
						Increments: Increments{{Duration: time.Minute, Cost: 1, CompressFactor: 1,
							BalanceInfo: &DebitInfo{AccountID: "cgrates.org:1001",
								Monetary: &MonetaryInfo{UUID: "money", Value: 9}}}},
					}},
					AccountSummary: &AccountSummary{Tenant: "cgrates.org", AccountID: "1001",
						BalanceSummaries: BalanceSummaries{{UUID: "money", ID: "money", Type: utils.MetaMonetary, Value: 9}}},
					FromRecord: stor.fromRecord,
				}
				return nil
			},
			utils.ResponderRefundIncrements: func(ctx *context.Context, args, reply any) error {
				refunds++
				return nil
			},
		},
	}
	clientConn := make(chan birpc.ClientConnector, 1)
	clientConn <- clMock
	connMgr := NewConnManager(cfg, map[string]chan birpc.ClientConnector{ralsConn: clientConn})
	db, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	stor.InternalDB = db
	return &CDRServer{cgrCfg: cfg, cdrDb: stor, dm: NewDataManager(&recordingDB{db}, cfg.CacheCfg(), connMgr),
		connMgr: connMgr}, stor, &debits, &refunds
}

func moneyRecordsEvent() []*utils.CGREvent {
	answer := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	return []*utils.CGREvent{{Tenant: "cgrates.org", ID: "ev1", Event: map[string]any{
		utils.OriginID: "line-1", utils.OriginHost: "host", utils.RunID: utils.MetaDefault,
		utils.RequestType: utils.MetaPostpaid, utils.ToR: utils.MetaVoice,
		utils.Tenant: "cgrates.org", utils.AccountField: "1001", utils.Subject: "1001",
		utils.Destination: "1002", utils.SetupTime: answer, utils.AnswerTime: answer, utils.Usage: time.Minute,
	}}}
}

// A CDR stored before a crash that lost the debit in the DataDB: the replay charges the line again and keeps the
// charge, bringing the stored CDR up to date, instead of refunding it as a duplicate.
func TestCDRsAStoredCDRDoesNotUndoTheReplayOfALostDebit(t *testing.T) {
	cdrS, _, debits, refunds := moneyRecordsCDRServer(t, "replayLostDebit")
	args := &cdrProcessingArgs{ralS: true, store: true, reprocess: true}
	if _, err := cdrS.processEvents(moneyRecordsEvent(), args); err != nil {
		t.Fatal(err)
	}
	if _, err := cdrS.processEvents(moneyRecordsEvent(), args); err != nil {
		t.Fatalf("replay: %v", err)
	}
	if *debits != 2 || *refunds != 0 {
		t.Errorf("debits %d, refunds %d: want the replay's debit kept (2, 0)", *debits, *refunds)
	}
}

// A store that fails refunds nothing when the DataDB keeps money records: the retry is answered from the debit's
// record, so a refund would leave the line uncharged.
func TestCDRsAFailedStoreLeavesTheChargeToTheMoneyRecords(t *testing.T) {
	cdrS, stor, _, refunds := moneyRecordsCDRServer(t, "failedStore")
	stor.fail = true
	if _, err := cdrS.processEvents(moneyRecordsEvent(), &cdrProcessingArgs{ralS: true, store: true, reprocess: true}); err == nil {
		t.Fatal("expected the store failure")
	}
	if *refunds != 0 {
		t.Errorf("refunds %d, want 0", *refunds)
	}
}

// A request the rater refuses (a fenced write: another holder owns the money now) leaves the CDR already stored for
// the line as it was: its error record (cost -1) never replaces the rated one.
func TestCDRsARefusedRatingKeepsTheStoredCDR(t *testing.T) {
	cdrS, stor, _, _ := moneyRecordsCDRServer(t, "refusedRating")
	args := &cdrProcessingArgs{ralS: true, store: true, reprocess: true}
	if _, err := cdrS.processEvents(moneyRecordsEvent(), args); err != nil {
		t.Fatal(err)
	}
	stor.refuse = utils.ErrMoneyFenced
	_, _ = cdrS.processEvents(moneyRecordsEvent(), args)
	cdrs, _, err := stor.GetCDRs(&utils.CDRsFilter{}, false)
	if err != nil || len(cdrs) != 1 {
		t.Fatalf("cdrs %+v (%v)", cdrs, err)
	}
	if cdrs[0].Cost != 1 || cdrs[0].ExtraInfo != "" {
		t.Fatalf("stored CDR cost %v, extra info %q: want the rated one (cost 1) kept", cdrs[0].Cost, cdrs[0].ExtraInfo)
	}
}

// A debit made by the request marks its rated event as telling the account's balance now; a debit answered from an
// earlier request's money record carries the account as it was then, and is not marked.
func TestCDRsOnlyADebitMadeNowTellsTheBalance(t *testing.T) {
	for _, fromRecord := range []bool{false, true} {
		cdrS, stor, _, _ := moneyRecordsCDRServer(t, "freshBalance")
		stor.fromRecord = fromRecord
		evs, err := cdrS.processEvents(moneyRecordsEvent(), &cdrProcessingArgs{ralS: true, store: true, reprocess: true})
		if err != nil || len(evs) != 1 {
			t.Fatalf("events %v (%v)", evs, err)
		}
		fresh, _ := evs[0].Event[FreshBalance].(bool)
		if fresh == fromRecord {
			t.Errorf("answered from a record %v: marked fresh %v", fromRecord, fresh)
		}
	}
}
