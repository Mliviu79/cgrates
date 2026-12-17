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
	key := tenant + "/" + card + "/" + provider + "/" + model
	var id string
	if callID != "" {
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
	if id == "" {
		id = sheetID(tenant, s)
	}
	if err := keepSheet(ctx, st, id, s); err != nil {
		return priced{}, err
	}
	if callID == "" { // an estimate: the call's price is fixed by its stamp, not here
		return priced{id, s}, nil
	}
	kept, err := st.Cards.SetCallSheet(ctx, callID, key, id)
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
		return contract.Decimal(amount.FloatString(RoundingDecimals)), r.From, nil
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

// Forget implements forgetter.
func (r *RedisCards) Forget() {
	r.stamps.clear()
	r.callSheets.clear()
	r.sheets.clear()
}

func (r *RedisCards) appliedKey(callID string) string { return r.Prefix + "applied:" + callID }

// Applied implements Cards; the times are kept for good, as the call's lines are.
func (r *RedisCards) Applied(ctx context.Context, callID, lineID string, at time.Time) (time.Time, bool, error) {
	k := r.appliedKey(callID)
	res := r.Client.DoMulti(ctx,
		r.Client.B().Hsetnx().Key(k).Field(lineID).Value(at.UTC().Format(time.RFC3339Nano)).Build(),
		r.Client.B().Hget().Key(k).Field(lineID).Build())
	set, err := res[0].AsBool()
	if err != nil {
		return time.Time{}, false, err
	}
	s, err := res[1].ToString()
	if err != nil {
		return time.Time{}, false, err
	}
	t, err := time.Parse(time.RFC3339Nano, s)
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
