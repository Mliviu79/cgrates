//go:build integration
// +build integration

// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"path"
	"testing"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// A CDR whose transaction fails at commit is not stored, and SetCDR says so: a constraint checked at commit (here a
// deferred trigger on a cost of 100 or more) refuses it after the INSERT or UPDATE itself went through.
func TestSetCDRReturnsTheCommitError(t *testing.T) {
	if *utils.DBType != utils.MetaPostgres {
		t.Skip("needs -dbtype *postgres: the failure is a deferred Postgres trigger")
	}
	cfg, err := config.NewCGRConfigFromPath(path.Join(*utils.DataDir, "conf", "samples", "storage", "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataFolderPath = *utils.DataDir
	if err := InitStorDb(cfg); err != nil {
		t.Fatal(err)
	}
	st, err := NewStorDBConn(cfg.StorDbCfg().Type, cfg.StorDbCfg().Host, cfg.StorDbCfg().Port,
		cfg.StorDbCfg().Name, cfg.StorDbCfg().User, cfg.StorDbCfg().Password, cfg.GeneralCfg().DBDataEncoding,
		cfg.StorDbCfg().StringIndexedFields, cfg.StorDbCfg().PrefixIndexedFields, cfg.StorDbCfg().Opts,
		cfg.StorDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	pg := st.(*SQLStorage)
	for _, q := range []string{
		`CREATE OR REPLACE FUNCTION refuse_cdr() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN IF NEW.cost >= 100 THEN RAISE EXCEPTION 'refused at commit'; END IF; RETURN NULL; END $$`,
		`DROP TRIGGER IF EXISTS refuse_cdr ON cdrs`,
		`CREATE CONSTRAINT TRIGGER refuse_cdr AFTER INSERT OR UPDATE ON cdrs DEFERRABLE INITIALLY DEFERRED
		 FOR EACH ROW EXECUTE FUNCTION refuse_cdr()`,
	} {
		if err := pg.db.Exec(q).Error; err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { pg.db.Exec(`DROP TRIGGER IF EXISTS refuse_cdr ON cdrs`) })
	cdr := func(originID string) *CDR {
		return &CDR{CGRID: utils.Sha1(originID), RunID: utils.MetaDefault, OriginID: originID, OriginHost: "127.0.0.1",
			ToR: utils.MetaVoice, Tenant: "cgrates.org", Account: "1001", AnswerTime: time.Now(), Usage: time.Second,
			Cost: 1, ExtraFields: map[string]string{}}
	}
	refused := cdr("refused-insert")
	refused.Cost = 100
	if err := st.SetCDR(refused, false); err == nil {
		t.Error("insert: a CDR refused at commit was reported stored")
	}
	if got, _, err := st.GetCDRs(&utils.CDRsFilter{CGRIDs: []string{refused.CGRID}}, false); err != utils.ErrNotFound {
		t.Errorf("insert: want no stored CDR, got %d (%v)", len(got), err)
	}

	newRefused := cdr("refused-new")
	newRefused.Cost = 100
	if err := st.SetCDR(newRefused, true); err == nil {
		t.Error("insert allowing update: a new CDR refused at commit was reported stored (updated nothing)")
	}

	stored := cdr("stored")
	if err := st.SetCDR(stored, false); err != nil {
		t.Fatal(err)
	}
	if err := st.SetCDR(stored, false); err != utils.ErrExists {
		t.Errorf("duplicate: want %v, got %v", utils.ErrExists, err)
	}
	changed := cdr("stored")
	changed.Cost = 100
	if err := st.SetCDR(changed, true); err == nil {
		t.Error("update: a change refused at commit was reported stored")
	}
}

// A tariff plan write whose transaction fails at commit says so: the rates are not stored.
func TestSetTPRatesReturnsTheCommitError(t *testing.T) {
	if *utils.DBType != utils.MetaPostgres {
		t.Skip("needs -dbtype *postgres: the failure is a deferred Postgres trigger")
	}
	cfg, err := config.NewCGRConfigFromPath(path.Join(*utils.DataDir, "conf", "samples", "storage", "postgres"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.DataFolderPath = *utils.DataDir
	if err := InitStorDb(cfg); err != nil {
		t.Fatal(err)
	}
	st, err := NewStorDBConn(cfg.StorDbCfg().Type, cfg.StorDbCfg().Host, cfg.StorDbCfg().Port,
		cfg.StorDbCfg().Name, cfg.StorDbCfg().User, cfg.StorDbCfg().Password, cfg.GeneralCfg().DBDataEncoding,
		cfg.StorDbCfg().StringIndexedFields, cfg.StorDbCfg().PrefixIndexedFields, cfg.StorDbCfg().Opts,
		cfg.StorDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	pg := st.(*SQLStorage)
	for _, q := range []string{
		`CREATE OR REPLACE FUNCTION refuse_rate() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN IF NEW.tag = 'REFUSED' THEN RAISE EXCEPTION 'refused at commit'; END IF; RETURN NULL; END $$`,
		`DROP TRIGGER IF EXISTS refuse_rate ON tp_rates`,
		`CREATE CONSTRAINT TRIGGER refuse_rate AFTER INSERT ON tp_rates DEFERRABLE INITIALLY DEFERRED
		 FOR EACH ROW EXECUTE FUNCTION refuse_rate()`,
	} {
		if err := pg.db.Exec(q).Error; err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { pg.db.Exec(`DROP TRIGGER IF EXISTS refuse_rate ON tp_rates`) })
	rate := func(id string) []*utils.TPRateRALs {
		return []*utils.TPRateRALs{{TPid: "commit_it", ID: id, RateSlots: []*utils.RateSlot{{Rate: 1,
			RateUnit: "1s", RateIncrement: "1s", GroupIntervalStart: "0s"}}}}
	}
	if err := st.SetTPRates(rate("REFUSED")); err == nil {
		t.Error("rates refused at commit were reported stored")
	}
	if got, err := st.GetTPRates("commit_it", "REFUSED"); err != utils.ErrNotFound {
		t.Errorf("want no stored rate, got %v (%v)", got, err)
	}
	if err := st.SetTPRates(rate("STORED")); err != nil {
		t.Fatalf("a rate the trigger accepts: %v", err)
	}
}
