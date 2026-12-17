//go:build integration

// SPDX-License-Identifier: AGPL-3.0-or-later
package holder

import (
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/redis/rueidis"
)

func TestRedisHotPath(t *testing.T) {
	ctx := t.Context()
	rc, e := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")}, SelectDB: 11, DisableCache: true})
	if e != nil {
		t.Fatal(e)
	}
	defer rc.Close()
	prefix := "hot_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	lines := &RedisCallLines{Client: rc, Prefix: prefix}
	cards := &RedisCards{Client: rc, Prefix: prefix}
	model := contract.Usage{V: 1, CallID: "c", LineID: "a", Role: "llm", Provider: "p", Model: "m", Dimension: "text_in", Count: "5"}
	for _, id := range []string{"a", "b"} {
		model.LineID = id
		if d, e := lines.Model(ctx, model); e != nil || d != nil {
			t.Fatal(d, e)
		}
	}
	if ms, e := lines.Models(ctx, "c"); e != nil || len(ms) != 1 || ms[0].LineID != "a" {
		t.Fatal(ms, e)
	}
	duration := contract.Usage{CallID: "c", LineID: "elapsed", Count: "60"}
	if _, e := lines.Duration(ctx, duration); e != nil {
		t.Fatal(e)
	}
	for range 2 {
		if d, e := lines.Model(ctx, model); e != nil || d == nil || d.LineID != "elapsed" {
			t.Fatal(d, e)
		}
		lines.Forget()
	}
	st, e := cards.Stamp(ctx, "c", Stamp{Card: "card", Parent: &contract.AccountRef{Tenant: "t", Account: "parent"}})
	if e != nil {
		t.Fatal(e)
	}
	st.Parent.Account = "bad"
	for range 2 {
		s, e := cards.Stamped(ctx, "c")
		if e != nil || s.Parent.Account != "parent" {
			t.Fatal(s, e)
		}
		s.Parent.Account = "bad"
	}
	at := time.Now().UTC().Truncate(time.Second)
	p := payer{tenant: "t", account: "a", card: "card", method: contract.MethodUsage}
	cards.callSheets.put("c|t/card/p/m", "sheet")
	row := contract.SheetRow{Dimension: model.Dimension, Unit: "1", UnitPrice: "1"}
	cards.sheets.put("sheet", &contract.Sheet{Prices: []contract.SheetRow{row}})
	total := Accrued{Count: rat(t, "5"), Amount: rat(t, "5")}
	locks := &keyLocks{}
	for i := range 2 {
		pr := pricing{callID: "c", st: state{Cards: cards, Accumulations: locks}}
		if e := pr.recordApplication(ctx, &model, []payer{p}, at.Add(time.Duration(i)*time.Hour)); e != nil {
			t.Fatal(e)
		}
		if pr.read == nil || pr.first != (i == 0) || !pr.applied.Equal(at) {
			t.Fatal("application time or pipeline", pr)
		}
		tier := callTotal(row)
		prev, e := chargedBefore(ctx, pr, &model, p, model.LineID, false, &tier)
		if e != nil {
			t.Fatal(e)
		}
		if i == 0 {
			if prev.done != nil || prev.accrued.Count.Sign() != 0 {
				t.Fatal("unexpected receipt")
			}
			if e = cards.Accrue(ctx, prev.accruedKey, model.LineID, "c", total, Accrual{Hash: prev.hash, Amount: "5"}, 0); e != nil {
				t.Fatal(e)
			}
		} else if prev.done == nil || prev.done.Amount != "5" || prev.accrued.Count.Cmp(total.Count) != 0 {
			t.Fatal("replay lost total")
		}
		prev.unlock()
		pr.read.release()
	}
}

// A cold lookup can race another pin. The winner must be used, including after
// cache reset when fetching the price externally would give a different answer.
func TestRedisColdSheetRespectsFirstPin(t *testing.T) {
	ctx := t.Context()
	rc, e := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{envOr("BILLING_REDIS", "127.0.0.1:6379")}, SelectDB: 11, DisableCache: true})
	if e != nil {
		t.Fatal(e)
	}
	defer rc.Close()
	cards := &RedisCards{Client: rc, Prefix: "cold_" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"}
	other := &RedisCards{Client: rc, Prefix: cards.Prefix}
	at := time.Now().UTC().Truncate(time.Second)
	p := payer{tenant: "t", account: "a", card: "card", method: contract.MethodUsage}
	m := &contract.Usage{CallID: "call", LineID: "line", Provider: "openai", Model: "gpt-4o-mini", Dimension: "text_in"}
	prices := newFakeSheets()
	for i := range 2 {
		cards.Forget()
		pr := pricing{callID: m.CallID, at: at, st: state{Cards: cards, Sheets: prices, Accumulations: &keyLocks{}}}
		if err := pr.recordApplication(ctx, m, []payer{p}, at); err != nil {
			t.Fatal(err)
		}
		if pr.read == nil || pr.read.absent != (i == 0) {
			t.Fatal("unexpected lookup", pr.read)
		}
		if i == 0 {
			s := &contract.Sheet{V: 1, Tenant: p.tenant, CardVersion: p.card, At: at, Provider: m.Provider, Model: m.Model, Prices: []contract.SheetRow{row("text_in", "1", "9")}}
			if err := other.PutSheet(ctx, "winner", s); err != nil {
				t.Fatal(err)
			}
			if _, err := other.SetCallSheet(ctx, m.CallID, "t/card/openai/gpt-4o-mini", "winner"); err != nil {
				t.Fatal(err)
			}
		}
		ans, err := pr.sheet(ctx, p, m)
		pr.read.release()
		if err != nil || ans.id != "winner" || ans.sheet.Prices[0].UnitPrice != "9" || len(prices.asked) != 1 {
			t.Fatal(ans, err, len(prices.asked))
		}
	}
}
