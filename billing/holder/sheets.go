// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/telemetry"
	"github.com/nats-io/nats.go"
	"github.com/redis/rueidis"
)

// Sheets asks the system of record what a card charges for one model: the holder never holds whole cards, only the
// few models each call uses.
type Sheets interface {
	Sheet(ctx context.Context, req contract.SheetRequest) (*contract.Sheet, error)
}

// NATSSheets asks over NATS request/reply on contract.SubjectSheet.
type NATSSheets struct {
	Conn *nats.Conn
}

// Sheet implements Sheets. No answer is an error to retry; an answer naming an error refuses the line.
func (n *NATSSheets) Sheet(ctx context.Context, req contract.SheetRequest) (*contract.Sheet, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	msg := nats.NewMsg(contract.SubjectSheet)
	msg.Data = data
	telemetry.Inject(ctx, msg.Header)
	reply, err := n.Conn.RequestMsgWithContext(ctx, msg)
	if err != nil {
		return nil, fmt.Errorf("ask the prices of %s %s/%s at card %s: %w", req.Tenant, req.Provider, req.Model,
			req.CardVersion, err)
	}
	return contract.DecodeSheet(reply.Data)
}

// SheetsOf implements manySheets: several models' sheets in one request, in the order asked.
func (n *NATSSheets) SheetsOf(ctx context.Context, req contract.SheetsRequest) ([]contract.Sheet, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	msg := nats.NewMsg(contract.SubjectSheets)
	msg.Data = data
	telemetry.Inject(ctx, msg.Header)
	reply, err := n.Conn.RequestMsgWithContext(ctx, msg)
	if err != nil {
		return nil, fmt.Errorf("ask the prices of %d models at card %s of %s: %w", len(req.Models), req.CardVersion,
			req.Tenant, err)
	}
	out, err := contract.DecodeSheets(reply.Data)
	if err != nil {
		return nil, err
	}
	if len(out.Sheets) != len(req.Models) {
		return nil, fmt.Errorf("asked the prices of %d models, answered %d", len(req.Models), len(out.Sheets))
	}
	for i, s := range out.Sheets { // a sheet in another place would price a model at another's prices for good
		if s.Error == "" && (s.Model != req.Models[i].Model || s.Provider != req.Models[i].Provider) {
			return nil, fmt.Errorf("asked the prices of %s/%s, answered %s/%s in its place", req.Models[i].Provider,
				req.Models[i].Model, s.Provider, s.Model)
		}
	}
	return out.Sheets, nil
}

// manySheets is a Sheets that answers several models' sheets in one request.
type manySheets interface {
	SheetsOf(ctx context.Context, req contract.SheetsRequest) ([]contract.Sheet, error)
}

// callSheetsKeeper keeps a call's sheets together: what sheetFor does model by model, in one write.
type callSheetsKeeper interface {
	// KnownCallSheet tells whether the call's sheet under key is known in the process (no read).
	KnownCallSheet(callID, key string) bool
	// KeepCallSheets keeps sheets (by id) and records them as the call's (by key) unless the call has one under a
	// key already; it returns the call's sheet ids by key as kept.
	KeepCallSheets(ctx context.Context, callID string, ids map[string]string, sheets map[string]*contract.Sheet) (
		map[string]string, error)
}

// callSheets asks a call's sheets of models at a card in one request and keeps them in one write, as the call
// starts: the lines after find them as sheetFor would have kept them, model by model. Sheets the call holds already
// are not asked again. Without a store and system of record that can, each model is asked by sheetFor.
func callSheets(ctx context.Context, st state, callID string, at time.Time, tenant, card string, models []string) error {
	ms, ok := st.Sheets.(manySheets)
	kc, ok2 := st.Cards.(callSheetsKeeper)
	if callID == "" || !ok || !ok2 {
		return nil
	}
	req := contract.SheetsRequest{V: contract.Version, Tenant: tenant, CardVersion: card, At: at.UTC()}
	var keys []string
	for _, m := range models {
		key := tenant + "/" + card + "//" + m // sheetFor's key, provider "" (the card's own rows)
		if !kc.KnownCallSheet(callID, key) {
			req.Models = append(req.Models, contract.SheetModel{Model: m})
			keys = append(keys, key)
		}
	}
	if len(req.Models) == 0 {
		return nil
	}
	got, err := ms.SheetsOf(ctx, req)
	if err != nil {
		return err
	}
	ids := make(map[string]string, len(got))
	sheets := make(map[string]*contract.Sheet, len(got))
	for i := range got {
		s := &got[i]
		if s.Error != "" {
			return fmt.Errorf("%w: prices of %s at card %s of %s: %s", errRefused, req.Models[i].Model, card, tenant,
				s.Error)
		}
		id := sheetID(tenant, s)
		ids[keys[i]], sheets[id] = id, s
	}
	_, err = kc.KeepCallSheets(ctx, callID, ids, sheets)
	return err
}

// sheetSubjectPrefix starts the engine rating subject of a loaded sheet.
const sheetSubjectPrefix = "sheet/"

// sheetSubject is the engine rating subject a sheet's prices are loaded under. A sheet's id is made from its prices,
// so a subject never changes what it charges and the engine's cached rating plans never go stale.
func sheetSubject(id string) string { return sheetSubjectPrefix + id }

// sheetID names a tenant's sheet by everything it holds: two calls share an id only when they share their prices and
// their costs.
func sheetID(tenant string, s *contract.Sheet) string {
	parts := []string{tenant}
	for _, rows := range [][]contract.SheetRow{s.Prices, s.Costs} {
		sorted := slices.Clone(rows)
		slices.SortFunc(sorted, func(a, b contract.SheetRow) int { return strings.Compare(a.Dimension, b.Dimension) })
		for _, r := range sorted {
			from := ""
			if r.From != nil {
				from = r.From.UTC().Format(time.RFC3339Nano)
			}
			parts = append(parts, r.Dimension, string(r.Unit), string(r.UnitPrice), from, r.ChargeModel, r.Accumulate)
			for _, t := range r.Tiers {
				parts = append(parts, string(t.UpTo), string(t.UnitPrice))
			}
			parts = append(parts, ";")
		}
		parts = append(parts, "|")
	}
	return idOf(parts...)
}

// priced is a call's sheet of one model at one card, by the id its prices are loaded under in the engine.
type priced struct {
	id    string
	sheet *contract.Sheet
}

// sheetFor returns the call's sheet of a model at a card. The first time a call needs it, it is asked of the system
// of record as the prices stood at at (the call's answer) and kept for the call's later lines. An empty callID is an
// estimate (a grant before the answer): the sheet is kept for no call.
func sheetFor(ctx context.Context, eng Engine, st state, callID string, at time.Time, tenant, card, provider,
	model string) (priced, error) {
	return lookupSheet(ctx, eng, st, callID, at, tenant, card, provider, model, nil)
}

// A pipelined miss applies only to this line's first matching lookup. SetCallSheet
// still arbitrates the winning id if another writer pinned it in the meantime.
func lookupSheet(ctx context.Context, eng Engine, st state, callID string, at time.Time, tenant, card, provider, model string, first *firstRead) (priced, error) {
	key := tenant + "/" + card + "/" + provider + "/" + model
	var id string
	if first != nil && first.absent && first.sheetKey == key {
		first.absent = false
	} else if callID != "" {
		var err error
		if id, err = st.Cards.CallSheet(ctx, callID, key); err != nil {
			return priced{}, fmt.Errorf("read the sheets of call %s: %w", callID, err)
		}
	}
	if id != "" {
		s, err := st.Cards.Sheet(ctx, id)
		if err != nil {
			return priced{}, fmt.Errorf("read sheet %s: %w", id, err)
		}
		if s != nil {
			return priced{id, s}, nil
		}
	}
	s, err := st.Sheets.Sheet(ctx, contract.SheetRequest{V: contract.Version, Tenant: tenant, CardVersion: card,
		Provider: provider, Model: model, At: at.UTC()})
	if err != nil {
		return priced{}, err
	}
	if s.Error != "" {
		return priced{}, fmt.Errorf("%w: prices of %s/%s at card %s of %s: %s", errRefused, provider, model, card,
			tenant, s.Error)
	}
	if callID == "" { // an estimate: the call's price is fixed by its stamp, not here, and no line reads this sheet
		return priced{sheet: s}, nil
	}
	if id == "" {
		id = sheetID(tenant, s)
	}
	if err := keepSheet(ctx, st, id, s); err != nil {
		return priced{}, err
	}
	var kept string
	if r, ok := st.Cards.(*RedisCards); ok && first != nil && first.cold != nil && first.sheetKey == key && first.unlock == nil {
		kept, err = r.pinWithInputs(ctx, st, callID, key, id, s, first)
	} else {
		kept, err = st.Cards.SetCallSheet(ctx, callID, key, id)
	}
	if err != nil {
		return priced{}, fmt.Errorf("record the sheet of call %s: %w", callID, err)
	}
	if kept != id { // another line of the call priced the model first
		return sheetFor(ctx, eng, st, callID, at, tenant, card, provider, model)
	}
	return priced{id, s}, nil
}

// keepSheet keeps a sheet unless it is kept. The engine prices nothing: the holder prices each line and the engine
// takes the amount (APIerSv1.DebitAmount).
func keepSheet(ctx context.Context, st state, id string, s *contract.Sheet) error {
	if kept, err := st.Cards.Sheet(ctx, id); err != nil || kept != nil {
		return err
	}
	return st.Cards.PutSheet(ctx, id, s)
}

// perSecond is what one second of a call costs at a sheet: its call_seconds price; 0 when it has none.
func perSecond(s *contract.Sheet) (*big.Rat, error) {
	return perSecondOf(s, contract.DimensionCallSeconds)
}

// perSecondOf is the sheet's price per second of a seconds dimension, 0 when it has none.
func perSecondOf(s *contract.Sheet, dimension string) (*big.Rat, error) {
	for _, r := range s.Prices {
		if r.Dimension != dimension {
			continue
		}
		unit, ok1 := new(big.Rat).SetString(string(r.Unit))
		price, ok2 := new(big.Rat).SetString(string(r.UnitPrice))
		if !ok1 || !ok2 || unit.Sign() <= 0 {
			return nil, fmt.Errorf("%s price %s per %s", dimension, r.UnitPrice, r.Unit)
		}
		return price.Quo(price, unit), nil
	}
	return new(big.Rat), nil
}

// providerCost is what the provider bills the seller for the line at the sheet's cost row of its dimension, and from
// when that cost applies; empty for a dimension the sheet has no cost for. It is counted like a price (charge): the
// change the line makes to the call's rounded cost total of the row, so a call's costs add up however its usage is
// split into lines.
func providerCost(ctx context.Context, pr pricing, p payer, s *contract.Sheet, m *contract.Usage,
	chargeKey string) (contract.Decimal, *time.Time, error) {
	for _, r := range s.Costs {
		if r.Dimension != m.Dimension {
			continue
		}
		cost := *m
		cost.Dimension = m.Dimension + "/cost" // its own running total, beside the price's
		row := costTotal(r)
		earlier, err := chargedBefore(ctx, pr, &cost, p, chargeKey+"/cost", false, &row)
		if err != nil {
			return "", nil, err
		}
		defer earlier.unlock()
		amount, _, count, err := accrue(ctx, pr, p, &cost, row, chargeKey+"/cost", false, earlier)
		if err != nil {
			return "", nil, err
		}
		if err := count(ctx); err != nil { // the line's charges are made: its cost counts
			return "", nil, err
		}
		return contract.Decimal(fixedString(amount, RoundingDecimals)), r.From, nil
	}
	return "", nil, nil
}

// sheetKey is the key of a kept sheet.
func (r *RedisCards) sheetKey(id string) string { return r.Prefix + "sheet:" + id }

func (r *RedisCards) callSheetsKey(callID string) string { return r.Prefix + "sheets:" + callID }

// CallSheet implements Cards.
func (r *RedisCards) CallSheet(ctx context.Context, callID, key string) (string, error) {
	if id, ok := r.callSheets.get(callID + "|" + key); ok {
		return id, nil
	}
	id, err := r.Client.Do(ctx, r.Client.B().Hget().Key(r.callSheetsKey(callID)).Field(key).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	r.callSheets.put(callID+"|"+key, id)
	return id, nil
}

// SetCallSheet implements Cards; the call's sheets are kept for good, as its lines are.
func (r *RedisCards) SetCallSheet(ctx context.Context, callID, key, id string) (string, error) {
	k := r.callSheetsKey(callID)
	res := r.Client.DoMulti(ctx,
		r.Client.B().Hsetnx().Key(k).Field(key).Value(id).Build(),
		r.Client.B().Hget().Key(k).Field(key).Build())
	if err := res[0].Error(); err != nil {
		return "", err
	}
	got, err := res[1].ToString()
	if err != nil {
		return "", err
	}
	r.callSheets.put(callID+"|"+key, got)
	return got, nil
}

// KnownCallSheet implements callSheetsKeeper.
func (r *RedisCards) KnownCallSheet(callID, key string) bool {
	_, ok := r.callSheets.get(callID + "|" + key)
	return ok
}

// KeepCallSheets implements callSheetsKeeper: the sheets are written (SET, each named by what it holds), the call's
// keys set unless set (HSETNX) and the call's sheet ids read back, in one pipeline.
func (r *RedisCards) KeepCallSheets(ctx context.Context, callID string, ids map[string]string,
	sheets map[string]*contract.Sheet) (map[string]string, error) {
	cmds := make(rueidis.Commands, 0, len(sheets)+len(ids)+1)
	for id, s := range sheets {
		b, err := json.Marshal(s)
		if err != nil {
			return nil, err
		}
		cmds = append(cmds, r.Client.B().Set().Key(r.sheetKey(id)).Value(string(b)).Build())
	}
	k := r.callSheetsKey(callID)
	for key, id := range ids {
		cmds = append(cmds, r.Client.B().Hsetnx().Key(k).Field(key).Value(id).Build())
	}
	cmds = append(cmds, r.Client.B().Hgetall().Key(k).Build())
	res := r.Client.DoMulti(ctx, cmds...)
	for _, out := range res[:len(res)-1] {
		if err := out.Error(); err != nil {
			return nil, err
		}
	}
	kept, err := res[len(res)-1].AsStrMap()
	if err != nil {
		return nil, err
	}
	for id, s := range sheets {
		r.sheets.put(id, s)
	}
	for key, id := range kept {
		r.callSheets.put(callID+"|"+key, id)
	}
	return kept, nil
}

// Forget implements forgetter.
func (r *RedisCards) Forget() {
	r.hints.clear()
	r.stamps.clear()
	r.callSheets.clear()
	r.sheets.clear()
}

func (r *RedisCards) appliedKey(callID string) string { return r.Prefix + "applied:" + callID }

// Applied implements Cards; the times are kept for good, as the call's lines are.
func (r *RedisCards) Applied(ctx context.Context, callID, lineID string, at time.Time) (time.Time, bool, error) {
	return r.appliedWithCharge(ctx, callID, lineID, at, nil)
}
func (r *RedisCards) appliedWithCharge(ctx context.Context, callID, lineID string, at time.Time, f *firstRead) (time.Time, bool, error) {
	k := r.appliedKey(callID)
	cmds := make(rueidis.Commands, 0, 4)
	cmds = append(cmds, r.Client.B().Hsetnx().Key(k).Field(lineID).Value(at.UTC().Format(time.RFC3339Nano)).Build(), r.Client.B().Hget().Key(k).Field(lineID).Build())
	if f != nil && f.sheetKey != "" {
		cmds = append(cmds, r.Client.B().Hget().Key(r.callSheetsKey(callID)).Field(f.sheetKey).Build())
	} else if f != nil {
		cmds = append(cmds, r.Client.B().Get().Key(r.accrualKey(f.key)).Build(), r.Client.B().Hgetall().Key(r.accruedKey(f.acc)).Build())
	}
	res := r.Client.DoMulti(ctx, cmds...)
	set, err := res[0].AsBool()
	if err != nil {
		return time.Time{}, false, err
	}
	s, err := res[1].ToString()
	if err != nil {
		return time.Time{}, false, err
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err == nil && f != nil && f.sheetKey != "" {
		id, e := res[2].ToString()
		if rueidis.IsRedisNil(e) {
			f.absent = true
		} else if e != nil {
			return time.Time{}, false, e
		} else {
			r.callSheets.put(callID+"|"+f.sheetKey, id)
		}
	} else if err == nil && f != nil {
		f.done, err = accrualOf(res[2])
		if err == nil {
			f.total, err = accruedOf(f.acc, res[3])
		}
	}
	return t, set, err
}

// PutSheet implements Cards. A sheet is named by what it holds, so it is kept for good: writing it again writes the
// same sheet.
func (r *RedisCards) PutSheet(ctx context.Context, id string, s *contract.Sheet) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return r.Client.Do(ctx, r.Client.B().Set().Key(r.sheetKey(id)).Value(string(b)).Build()).Error()
}

// Sheets read from Redis are kept in the process (sheets): an id names its content. One only put is not: it is
// kept once read back, so a sheet Redis lost is never taken as kept.

// Sheet implements Cards.
func (r *RedisCards) Sheet(ctx context.Context, id string) (*contract.Sheet, error) {
	if s, ok := r.sheets.get(id); ok {
		return s, nil
	}
	s, err := r.Client.Do(ctx, r.Client.B().Get().Key(r.sheetKey(id)).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out contract.Sheet
	if err := json.Unmarshal([]byte(s), &out); err != nil {
		return nil, err
	}
	r.sheets.put(id, &out)
	return &out, nil
}

// The line already has an applied time. Pin the sheet and get the two fields
// used for pricing and the receipt in the same trip. If another pin wins,
// discard the speculative inputs before looking up the winning row.
func (r *RedisCards) pinWithInputs(ctx context.Context, st state, call, key, id string, s *contract.Sheet, f *firstRead) (string, error) {
	m, p := f.cold, f.payer
	f.cold = nil
	ir, ok := getRow(r, priced{id, s}, m.Dimension)
	row := callTotal(ir.row)
	if !ok || row.Accumulate != contract.AccumulateCall {
		return r.SetCallSheet(ctx, call, key, id)
	}
	billed := (m.Role == contract.RoleBase || p.method == contract.MethodUsage || m.Dimension == contract.DimensionCallSeconds) && m.KeyOwner == contract.KeyOwnerSeller
	acc, _, err := accrualKey(ctx, pricing{st: st}, p, m, row, billed, time.Time{})
	if err != nil {
		return r.SetCallSheet(ctx, call, key, id)
	}
	f.key, f.acc = m.LineID+p.keySuffix, acc
	f.unlock = st.Accumulations.lock(acc)
	k := r.callSheetsKey(call)
	res := r.Client.DoMulti(ctx, r.Client.B().Hsetnx().Key(k).Field(key).Value(id).Build(), r.Client.B().Hget().Key(k).Field(key).Build(), r.Client.B().Get().Key(r.accrualKey(f.key)).Build(), r.Client.B().Hmget().Key(r.accruedKey(acc)).Field("count", "amount").Build())
	if e := res[0].Error(); e != nil {
		return "", e
	}
	got, e := res[1].ToString()
	if e != nil {
		return "", e
	}
	r.callSheets.put(call+"|"+key, got)
	if got != id {
		f.release()
		return got, nil
	}
	f.done, e = accrualOf(res[2])
	if e != nil {
		return "", e
	}
	v, e := res[3].ToMessage()
	if e != nil {
		return "", e
	}
	f.total, e = joinTotal(acc, &v)
	return got, e
}
