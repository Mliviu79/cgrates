//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// TestRatedWriterKeepsEachRecordOnce needs NATS with JetStream at BILLING_NATS (default 127.0.0.1:4222) and a Postgres
// at BILLING_RATED_PG (default postgres://postgres:pg@127.0.0.1:5433/postgres) where it may make a database.
//
// A record is written once whatever how often it comes; one whose CGRID and run come again with other billing fields
// is kept in rated_conflicts once, the first left as it was; one that is no rated event, and one Postgres refuses (here a
// tenant longer than its column), are kept in rated_rejected while the records beside them are written.
func TestRatedWriterKeepsEachRecordOnce(t *testing.T) {
	ctx := t.Context()
	run := strconv.FormatInt(time.Now().UnixNano(), 36)
	admin, err := pgx.Connect(ctx, envOr("BILLING_RATED_PG", "postgres://postgres:pg@127.0.0.1:5433/postgres"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(context.Background())
	db := "rated_it_" + run
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Exec(context.Background(), "DROP DATABASE "+db+" WITH (FORCE)") })
	cfg, err := pgxpool.ParseConfig(envOr("BILLING_RATED_PG", "postgres://postgres:pg@127.0.0.1:5433/postgres"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = db
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	schema, err := os.ReadFile("../../data/storage/postgres/create_cdrs_tables.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(schema), pgx.QueryExecModeSimpleProtocol); err != nil {
		t.Fatal(err)
	}
	if err := PrepareRated(ctx, pool); err != nil {
		t.Fatal(err)
	}

	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}
	// The holder's output stream, as the holder tests make it; the writer reads its outcomes.
	if err := js.DeleteStream(ctx, "BILLING_OUT_IT"); err != nil && !errors.Is(err, jetstream.ErrStreamNotFound) {
		t.Fatal(err)
	}
	stream, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BILLING_OUT_IT", Subjects: []string{"billing.out.>"}})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteStream(context.Background(), "BILLING_OUT_IT")
	record := func(id, tenant string, cost float64) map[string]any {
		return map[string]any{utils.CGRID: utils.Sha1(run + id), utils.RunID: utils.MetaDefault,
			utils.OriginID: id, utils.OriginHost: "billing", utils.ToR: utils.MetaGeneric,
			utils.RequestType: utils.MetaPostpaid, utils.Tenant: tenant, utils.AccountField: "acc-1",
			utils.Subject: "sheet", utils.Category: "text_in", utils.Destination: utils.MetaAny,
			utils.SetupTime: "2026-12-16T20:00:00Z", utils.AnswerTime: "2026-12-16T20:00:00Z",
			utils.Usage: int64(1000), utils.Cost: cost}
	}
	rated := func(id string, ev any) contract.RatedRecord {
		t.Helper()
		data, err := json.Marshal(ev)
		if err != nil {
			t.Fatal(err)
		}
		return contract.RatedRecord{ID: id, Data: data}
	}
	var seq uint64
	publish := func(rs ...contract.RatedRecord) {
		t.Helper()
		seq++
		data, err := json.Marshal(contract.Outcomes{V: 1, Outcomes: []contract.Outcome{{V: 1, Seq: seq, Rated: rs}}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := js.PublishMsg(ctx, &nats.Msg{Subject: contract.SubjectOutcomes, Data: data,
			Header: nats.Header{jetstream.MsgIDHeader: []string{fmt.Sprintf("outcomes/%d", seq)}}}); err != nil {
			t.Fatal(err)
		}
	}
	publish(rated("a-1", record("a", "r-acme", 0.5)), rated("a-2", record("a", "r-acme", 0.5))) // the same record twice
	publish(rated("b-1", record("b", "r-acme", 0.25)))
	publish(rated("a-3", record("a", "r-acme", 0.7)))                                      // the same CGRID and run, another cost
	publish(rated("a-4", record("a", "r-acme", 0.7)))                                      // that conflict come again
	publish(rated("bad", map[string]any{utils.CGRID: "x", utils.Usage: "not a duration"}), // one bad record of an outcome
		rated("long", record("c", strings.Repeat("t", 100), 0.1)), // longer than cdrs.tenant
		rated("d-1", record("d", "r-acme", 0.1)))
	// a record with what its debit took from each balance: applied again after Redis lost its last writes, the balances
	// read with it may be others (debits of later lines kept), and that is no conflict; another split is
	spent := func(balances ...[3]any) map[string]any {
		r := record("e", "r-acme", 0.5)
		var bs []map[string]any
		for _, b := range balances {
			bs = append(bs, map[string]any{"ID": b[0], "Type": utils.MetaMonetary, "Initial": b[1], "Value": b[2]})
		}
		r[utils.CostDetails] = map[string]any{"Cost": 0.5, "AccountSummary": map[string]any{"Tenant": "r-acme",
			"AccountID": "acc-1", "BalanceSummaries": bs}}
		return r
	}
	publish(rated("e-1", spent([3]any{"main", 10.0, 9.5})))
	publish(rated("e-2", spent([3]any{"main", 8.25, 7.75})))                                 // the same debit, later balances
	publish(rated("e-4", spent([3]any{"main", 8.25, 7.75}, [3]any{"credit:new", 5.0, 5.0}))) // a credit added since
	publish(rated("e-3", spent([3]any{"main", 10.0, 9.8}, [3]any{"credit:x", 1.0, 0.7})))    // another split: a conflict
	publish(rated("e-5", spent([3]any{"credit:y", 3.0, 2.5})))                               // as much from another balance: too
	// an outcome that is not one: refused whole under its message id
	if _, err := js.PublishMsg(ctx, &nats.Msg{Subject: contract.SubjectOutcomes, Data: []byte("{"),
		Header: nats.Header{jetstream.MsgIDHeader: []string{"outcomes/broken"}}}); err != nil {
		t.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- (&RatedWriter{Pool: pool, Stream: stream, Consumer: "rated-it-" + run, Batch: 200,
			Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Run(runCtx)
	}()
	count := func(q string) int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			t.Fatalf("the writer stopped: %v", err)
		default:
		}
		if c, err := stream.Consumer(ctx, "rated-it-"+run); err == nil {
			if info, err := c.Info(ctx); err == nil && info.NumPending == 0 && info.NumAckPending == 0 &&
				count(`SELECT count(*) FROM cdrs`) > 0 {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	<-done
	if n := count(`SELECT count(*) FROM cdrs`); n != 4 {
		t.Errorf("%d records written, want 4 (a, b, d, e)", n)
	}
	if n := count(`SELECT count(*) FROM cdrs WHERE origin_id = 'a' AND cost = 0.5`); n != 1 {
		t.Errorf("record a: %d as first sent, want 1", n)
	}
	if n := count(`SELECT count(*) FROM rated_conflicts`); n != 3 {
		t.Errorf("%d conflicts, want 3 (a with another cost, kept once however often it comes; e split otherwise, e "+
			"from another balance)", n)
	}
	if n := count(`SELECT count(*) FROM rated_rejected WHERE id IN ('bad', 'long', 'outcomes/broken')`); n != 3 {
		t.Errorf("%d rejected, want 3 (not an event, too long a tenant, not an outcome)", n)
	}
}
