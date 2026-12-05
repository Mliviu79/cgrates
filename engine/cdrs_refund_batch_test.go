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

// failingCDRStorDB fails to store the CDR of one origin.
type failingCDRStorDB struct {
	*InternalDB
	failOriginID string
}

func (db *failingCDRStorDB) SetCDR(cdr *CDR, allowUpdate bool) error {
	if cdr.OriginID == db.failOriginID {
		return errors.New("store failed")
	}
	return db.InternalDB.SetCDR(cdr, allowUpdate)
}

// Two events of one batch share the *default run. The first arrives already charged, the second
// is charged by this request. When storing the second fails, its charge is refunded even though
// another CDR of the same run was charged before.
func TestCDRsProcessEventsRefundsPerCDR(t *testing.T) {
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	ralsConn := utils.ConcatenatedKey(utils.MetaInternal, "refundsPerCDR")
	cfg.CdrsCfg().RaterConns = []string{ralsConn}
	var refunds int
	clMock := &ccMock{
		calls: map[string]func(ctx *context.Context, args any, reply any) error{
			utils.ResponderDebit: func(ctx *context.Context, args, reply any) error {
				cd := args.(*CallDescriptorWithAPIOpts)
				*reply.(*CallCost) = CallCost{
					Tenant: cd.Tenant, Account: cd.Account, Subject: cd.Subject, ToR: utils.MetaVoice,
					Cost: 1,
					Timespans: TimeSpans{{
						TimeStart: cd.TimeStart, TimeEnd: cd.TimeStart.Add(time.Minute),
						Cost: 1, CompressFactor: 1,
						Increments: Increments{{
							Duration: time.Minute, Cost: 1, CompressFactor: 1,
							BalanceInfo: &DebitInfo{
								AccountID: "cgrates.org:1001",
								Monetary:  &MonetaryInfo{UUID: "money", Value: 9},
							},
						}},
					}},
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
	cdrS := &CDRServer{
		cgrCfg:  cfg,
		cdrDb:   &failingCDRStorDB{InternalDB: db, failOriginID: "charged-now"},
		dm:      NewDataManager(db, cfg.CacheCfg(), connMgr),
		connMgr: connMgr,
	}
	answer := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	event := func(originID string) map[string]any {
		return map[string]any{
			utils.OriginID: originID, utils.OriginHost: "host", utils.RunID: utils.MetaDefault,
			utils.RequestType: utils.MetaPostpaid, utils.ToR: utils.MetaVoice,
			utils.Tenant: "cgrates.org", utils.AccountField: "1001", utils.Subject: "1001",
			utils.Destination: "1002", utils.SetupTime: answer, utils.AnswerTime: answer,
			utils.Usage: time.Minute,
		}
	}
	chargedBefore := event("charged-before")
	chargedBefore[utils.CostDetails] = &EventCost{
		CGRID: "before", RunID: utils.MetaDefault, StartTime: answer,
		Usage: utils.DurationPointer(time.Minute), Cost: utils.Float64Pointer(1),
	}
	evs := []*utils.CGREvent{
		{Tenant: "cgrates.org", ID: "ev1", Event: chargedBefore},
		{Tenant: "cgrates.org", ID: "ev2", Event: event("charged-now")},
	}
	if _, err := cdrS.processEvents(evs, &cdrProcessingArgs{ralS: true, store: true}); err == nil {
		t.Fatal("expected the store failure")
	}
	if refunds != 1 {
		t.Errorf("refunds: want 1 (the CDR charged by this request), got %d", refunds)
	}
}

// The debit for a CDR names its call and run, which keys its money record.
func TestCDRsGetCostFromRaterNamesTheRequest(t *testing.T) {
	cfg := config.NewDefaultCGRConfig()
	ralsConn := utils.ConcatenatedKey(utils.MetaInternal, "costFromRaterIdentity")
	cfg.CdrsCfg().RaterConns = []string{ralsConn}
	var got *CallDescriptor
	clientConn := make(chan birpc.ClientConnector, 1)
	clientConn <- &ccMock{calls: map[string]func(ctx *context.Context, args any, reply any) error{
		utils.ResponderDebit: func(ctx *context.Context, args, reply any) error {
			got = args.(*CallDescriptorWithAPIOpts).CallDescriptor
			return nil
		},
	}}
	cdrS := &CDRServer{cgrCfg: cfg,
		connMgr: NewConnManager(cfg, map[string]chan birpc.ClientConnector{ralsConn: clientConn})}
	cdr := &CDR{CGRID: "cgrid-1", RunID: utils.MetaDefault, RequestType: utils.MetaPostpaid,
		Tenant: "cgrates.org", Account: "1001", AnswerTime: time.Now(), Usage: time.Minute}
	if _, err := cdrS.getCostFromRater(&CDRWithAPIOpts{CDR: cdr}); err != nil {
		t.Fatal(err)
	}
	if got == nil || got.CgrID != "cgrid-1" || got.RunID != utils.MetaDefault {
		t.Errorf("debit request: want CgrID cgrid-1 and RunID %s, got %+v", utils.MetaDefault, got)
	}
}

// existsCDRStorDB reports every CDR as already stored, like a resend of an event that was charged and stored.
type existsCDRStorDB struct{ *InternalDB }

func (existsCDRStorDB) SetCDR(*CDR, bool) error { return utils.ErrExists }

// A resent event whose debit was answered from its money record charged nothing now, so finding its CDR already
// stored must not refund the earlier, real charge.
func TestCDRsProcessEventsKeepsRecordedDebit(t *testing.T) {
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	ralsConn := utils.ConcatenatedKey(utils.MetaInternal, "keepsRecordedDebit")
	cfg.CdrsCfg().RaterConns = []string{ralsConn}
	var refunds int
	clientConn := make(chan birpc.ClientConnector, 1)
	clientConn <- &ccMock{calls: map[string]func(ctx *context.Context, args any, reply any) error{
		utils.ResponderDebit: func(ctx *context.Context, args, reply any) error {
			cd := args.(*CallDescriptorWithAPIOpts)
			*reply.(*CallCost) = CallCost{Tenant: cd.Tenant, Account: cd.Account, ToR: utils.MetaVoice, Cost: 1,
				FromRecord: true,
				Timespans: TimeSpans{{TimeStart: cd.TimeStart, TimeEnd: cd.TimeStart.Add(time.Minute), Cost: 1,
					CompressFactor: 1,
					Increments: Increments{{Duration: time.Minute, Cost: 1, CompressFactor: 1,
						BalanceInfo: &DebitInfo{AccountID: "cgrates.org:1001",
							Monetary: &MonetaryInfo{UUID: "money", Value: 9}}}}}}}
			return nil
		},
		utils.ResponderRefundIncrements: func(ctx *context.Context, args, reply any) error {
			refunds++
			return nil
		},
	}}
	connMgr := NewConnManager(cfg, map[string]chan birpc.ClientConnector{ralsConn: clientConn})
	db, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	cdrS := &CDRServer{cgrCfg: cfg, cdrDb: existsCDRStorDB{db}, dm: NewDataManager(db, cfg.CacheCfg(), connMgr),
		connMgr: connMgr}
	answer := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	evs := []*utils.CGREvent{{Tenant: "cgrates.org", ID: "resent", Event: map[string]any{
		utils.OriginID: "resent", utils.OriginHost: "host", utils.RunID: utils.MetaDefault,
		utils.RequestType: utils.MetaPostpaid, utils.ToR: utils.MetaVoice, utils.Tenant: "cgrates.org",
		utils.AccountField: "1001", utils.Subject: "1001", utils.Destination: "1002",
		utils.SetupTime: answer, utils.AnswerTime: answer, utils.Usage: time.Minute,
	}}}
	if _, err := cdrS.processEvents(evs, &cdrProcessingArgs{ralS: true, store: true}); err != utils.ErrExists {
		t.Fatalf("want %v, got %v", utils.ErrExists, err)
	}
	if refunds != 0 {
		t.Errorf("refunds: want 0, got %d", refunds)
	}
}

// A debit refused because the account kept changing is not a rating error stored at cost -1: the request fails
// and nothing is stored, so the event is sent again.
func TestCDRsProcessEventsFailsOnAccountChanged(t *testing.T) {
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	ralsConn := utils.ConcatenatedKey(utils.MetaInternal, "failsOnAccountChanged")
	cfg.CdrsCfg().RaterConns = []string{ralsConn}
	clientConn := make(chan birpc.ClientConnector, 1)
	clientConn <- &ccMock{calls: map[string]func(ctx *context.Context, args any, reply any) error{
		utils.ResponderDebit: func(ctx *context.Context, args, reply any) error { return utils.ErrAccountChanged },
	}}
	connMgr := NewConnManager(cfg, map[string]chan birpc.ClientConnector{ralsConn: clientConn})
	db, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	cdrS := &CDRServer{cgrCfg: cfg, cdrDb: db, dm: NewDataManager(db, cfg.CacheCfg(), connMgr), connMgr: connMgr}
	answer := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	evs := []*utils.CGREvent{{Tenant: "cgrates.org", ID: "changed", Event: map[string]any{
		utils.OriginID: "changed", utils.OriginHost: "host", utils.RunID: utils.MetaDefault,
		utils.RequestType: utils.MetaPostpaid, utils.ToR: utils.MetaVoice, utils.Tenant: "cgrates.org",
		utils.AccountField: "1001", utils.Subject: "1001", utils.Destination: "1002",
		utils.SetupTime: answer, utils.AnswerTime: answer, utils.Usage: time.Minute,
	}}}
	if _, err := cdrS.processEvents(evs, &cdrProcessingArgs{ralS: true, store: true}); err != utils.ErrAccountChanged {
		t.Fatalf("want %v, got %v", utils.ErrAccountChanged, err)
	}
	if cdrs, _, err := db.GetCDRs(&utils.CDRsFilter{}, false); err != utils.ErrNotFound {
		t.Errorf("want no stored CDR, got %d (%v)", len(cdrs), err)
	}
}
