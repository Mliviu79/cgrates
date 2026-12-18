//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nats.go"
	"github.com/redis/rueidis"
)

// serveFakeSheets answers the holder's price requests, one model (SubjectSheet) or several (SubjectSheets), from
// fake until the returned func is called.
func serveFakeSheets(t *testing.T, ctx context.Context, nc *nats.Conn, fake *fakeSheets) func() {
	t.Helper()
	one, err := nc.Subscribe(contract.SubjectSheet, func(m *nats.Msg) {
		req, err := contract.DecodeSheetRequest(m.Data)
		if err != nil {
			t.Errorf("sheet request: %v", err)
			return
		}
		sheet, _ := fake.Sheet(ctx, *req)
		data, _ := json.Marshal(sheet)
		if err := m.Respond(data); err != nil {
			t.Errorf("answer sheet request: %v", err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	many, err := nc.Subscribe(contract.SubjectSheets, func(m *nats.Msg) {
		data, err := contract.AnswerSheets(m.Data, func(req contract.SheetRequest) (contract.Sheet, error) {
			s, err := fake.Sheet(ctx, req)
			if err != nil {
				return contract.Sheet{}, err
			}
			return *s, nil
		})
		if err != nil {
			t.Errorf("sheets request: %v", err)
			return
		}
		if err := m.Respond(data); err != nil {
			t.Errorf("answer sheets request: %v", err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	return func() {
		_ = one.Unsubscribe()
		_ = many.Unsubscribe()
	}
}

// A call's models are asked in one request as it is priced and kept in one write: its lines after find each
// model's sheet as if asked model by model, and nothing is asked again, in this process or another reading Redis.
func TestACallsSheetsAreAskedTogether(t *testing.T) {
	ctx := t.Context()
	rc, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")},
		SelectDB: 11, DisableCache: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()
	prefix := "sheets_it_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	sheets := &manyFakeSheets{fakeSheets: newFakeSheets()}
	st := state{Cards: &RedisCards{Client: rc, Prefix: prefix}, Sheets: sheets}
	at := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	models := []string{"gpt-4.1", "gpt-4o-mini", ownModel}
	rate, err := estimate(ctx, nil, st, "c1", at, "r-acme", "card-7", models, false)
	if err != nil {
		t.Fatal(err)
	}
	if sheets.many != 1 || len(sheets.asked) != len(models) {
		t.Fatalf("asked %d times together, %d sheets, want once for %d", sheets.many, len(sheets.asked), len(models))
	}
	// the call's later lines, here and in a holder reading Redis afresh, find the sheets kept
	for _, cards := range []*RedisCards{st.Cards.(*RedisCards), {Client: rc, Prefix: prefix}} {
		st.Cards = cards
		for _, m := range models {
			if _, err := sheetFor(ctx, nil, st, "c1", at, "r-acme", "card-7", "", m); err != nil {
				t.Fatal(err)
			}
		}
		again, err := estimate(ctx, nil, st, "c1", at, "r-acme", "card-7", models, false)
		if err != nil || again != rate {
			t.Fatalf("priced again %s (%v), want %s", again, err, rate)
		}
	}
	if sheets.many != 1 || len(sheets.asked) != len(models) {
		t.Fatalf("asked again: %d together, %d sheets", sheets.many, len(sheets.asked))
	}
}

// Sheets answered in another order than asked are refused: each would price its model at another's prices.
func TestSheetsAnsweredOutOfPlaceAreRefused(t *testing.T) {
	nc, err := nats.Connect(envOr("BILLING_NATS", "127.0.0.1:4222"))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	sub, err := nc.Subscribe(contract.SubjectSheets, func(m *nats.Msg) {
		_ = m.Respond([]byte(`{"v":1,"sheets":[` +
			`{"v":1,"tenant":"t","card_version":"c","model":"b","at":"2026-12-18T00:00:00Z","prices":[],"costs":[]},` +
			`{"v":1,"tenant":"t","card_version":"c","model":"a","at":"2026-12-18T00:00:00Z","prices":[],"costs":[]}]}`))
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Unsubscribe()
	_, err = (&NATSSheets{Conn: nc}).SheetsOf(t.Context(), contract.SheetsRequest{V: 1, Tenant: "t", CardVersion: "c",
		At: time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC), Models: []contract.SheetModel{{Model: "a"}, {Model: "b"}}})
	if err == nil {
		t.Fatal("sheets out of place taken")
	}
}
