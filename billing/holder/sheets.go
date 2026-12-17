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

	v1 "github.com/cgrates/cgrates/apier/v1"
	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/telemetry"
	"github.com/cgrates/cgrates/utils"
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
	parts := []string{sheetLayout, tenant}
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
// of record as the prices stood at at (the call's answer), loaded into the engine and kept for the call's later lines.
// An empty callID is an estimate (a grant before the answer): the sheet is loaded but kept for no call.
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
	if err := keepSheet(ctx, eng, st, tenant, id, s); err != nil {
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

// keepSheet loads a sheet's prices into the engine unless they are, then keeps the sheet: a kept sheet is loaded. A
// sheet that several messages need at once is loaded by one of them; the others find it kept.
func keepSheet(ctx context.Context, eng Engine, st state, tenant, id string, s *contract.Sheet) error {
	if kept, err := st.Cards.Sheet(ctx, id); err != nil || kept != nil {
		return err
	}
	if st.Loading != nil {
		unlock := st.Loading.lock(id)
		defer unlock()
		if kept, err := st.Cards.Sheet(ctx, id); err != nil || kept != nil {
			return err
		}
	}
	if err := loadSheet(ctx, eng, tenant, id, s); err != nil {
		return err
	}
	return st.Cards.PutSheet(ctx, id, s)
}

// loadSheet loads each price of a sheet as its own rating plan, bound to the sheet's subject under its dimension.
func loadSheet(ctx context.Context, eng Engine, tenant, id string, s *contract.Sheet) error {
	tpID := "sheet_" + id
	for _, row := range s.Prices {
		if err := loadRow(ctx, eng, tpID, tenant, id, row); err != nil {
			return fmt.Errorf("sheet %s %s: %w", id, row.Dimension, err)
		}
	}
	return nil
}

// sheetLayout names how a sheet's rows are loaded into the engine, so a sheet loaded another way gets another id and
// is loaded again: every row is its amount plans (loadRow).
const sheetLayout = "amounts"

// loadRow loads a row as its amount plans, one per place of an amount (amountPlaces): one engine usage unit is one
// step of the place, so the engine takes the amount the holder rates (tiers.go), never a price of its own per line.
func loadRow(ctx context.Context, eng Engine, tpID, tenant, id string, row contract.SheetRow) error {
	for _, place := range amountPlaces {
		rowID := idOf(tenant, id, row.Dimension, place.name)
		planID := "RP_" + rowID
		var reply string
		calls := []struct {
			method string
			args   any
		}{
			{utils.APIerSv1SetTPRate, &utils.TPRateRALs{TPid: tpID, ID: "RT_" + rowID, RateSlots: []*utils.RateSlot{{
				Rate:               float64(place.step) / amountScale,
				RateUnit:           "1",
				RateIncrement:      "1",
				GroupIntervalStart: "0",
			}}}},
			{utils.APIerSv1SetTPDestinationRate, &utils.TPDestinationRate{TPid: tpID, ID: "DR_" + rowID,
				DestinationRates: []*utils.DestinationRate{{
					DestinationId: utils.MetaAny, RateId: "RT_" + rowID,
					RoundingMethod: utils.MetaRoundingMiddle, RoundingDecimals: 12,
				}}}},
			{utils.APIerSv1SetTPRatingPlan, &utils.TPRatingPlan{TPid: tpID, ID: planID,
				RatingPlanBindings: []*utils.TPRatingPlanBinding{{
					DestinationRatesId: "DR_" + rowID, TimingId: utils.MetaAny, Weight: 10,
				}}}},
			{utils.APIerSv1LoadRatingPlan, &v1.AttrLoadRatingPlan{TPid: tpID, RatingPlanId: planID}},
			{utils.APIerSv1SetRatingProfile, &utils.AttrSetRatingProfile{
				Tenant: tenant, Category: placeCategory(row.Dimension, place.name), Subject: sheetSubject(id),
				Overwrite: true, RatingPlanActivations: []*utils.TPRatingActivation{{ActivationTime: ratingActivation,
					RatingPlanId: planID}},
			}},
		}
		for _, c := range calls {
			if err := eng.Call(ctx, c.method, c.args, &reply); err != nil {
				return fmt.Errorf("%s: %w", c.method, err)
			}
		}
	}
	return nil
}

// placeCategory is the engine category a dimension's amounts are debited at in one place.
func placeCategory(dimension, place string) string { return escape(dimension) + "#" + place }

// perSecond is what one second of a call costs at a sheet: its call_seconds price; 0 when it has none.
func perSecond(s *contract.Sheet) (*big.Rat, error) {
	for _, r := range s.Prices {
		if r.Dimension != contract.DimensionCallSeconds {
			continue
		}
		unit, ok1 := new(big.Rat).SetString(string(r.Unit))
		price, ok2 := new(big.Rat).SetString(string(r.UnitPrice))
		if !ok1 || !ok2 || unit.Sign() <= 0 {
			return nil, fmt.Errorf("call_seconds price %s per %s", r.UnitPrice, r.Unit)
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
		amount, _, count, err := accrue(ctx, pr, p, &cost, row, chargeKey+"/cost", false, earlier)
		if err != nil {
			return "", nil, err
		}
		if err := count(ctx); err != nil { // the line's charges are made: its cost counts
			return "", nil, err
		}
		return contract.Decimal(amount.FloatString(MinRoundingDecimals)), r.From, nil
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
func (r *RedisCards) Applied(ctx context.Context, callID, lineID string, at time.Time) (time.Time, error) {
	k := r.appliedKey(callID)
	res := r.Client.DoMulti(ctx,
		r.Client.B().Hsetnx().Key(k).Field(lineID).Value(at.UTC().Format(time.RFC3339Nano)).Build(),
		r.Client.B().Hget().Key(k).Field(lineID).Build())
	if err := res[0].Error(); err != nil {
		return time.Time{}, err
	}
	s, err := res[1].ToString()
	if err != nil {
		return time.Time{}, err
	}
	return time.Parse(time.RFC3339Nano, s)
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
