// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// A tiered row (package, graduated or volume) prices a line by what its accumulation counted before it. The holder
// keeps, per payer, accumulation and row, the count and the amount charged so far, and charges each line the amount
// it adds: the engine debits that amount (APIerSv1.DebitAmount).
//
//   - package: each started block of the row's unit, so a line pays the blocks it starts.
//   - graduated: each range of the count at its tier's price, so a line pays the ranges it fills.
//   - volume: a line pays its units at the tier the count reached. When that moves the tier to a lower price, the
//     earlier lines of the accumulation are owed the difference: the charge's Adjustment, which the system of record
//     posts as a credit. A higher price has the line pay the earlier lines' difference in its own amount. Earlier
//     lines are never charged again.
//
// What a charge accrued is kept by its key, so a replay charges the same amount whatever was counted since.

// amountScale is the billionths in one money unit: amounts are counted in billionths and keep RoundingDecimals.
const amountScale = 1_000_000_000

// accrualKeepAfterCycle keeps a cycle's accumulation past the cycle's end for the lines that come late.
const accrualKeepAfterCycle = 30 * 24 * time.Hour

// Accrual is what one charge accrued at a tiered row: the amount it was charged and the adjustment it made, with the
// hash of the line it charged (chargeHash), so a replay of the charge's key is answered only for the same line.
type Accrual struct {
	Amount     string `json:"amount"`
	Adjustment string `json:"adjustment,omitempty"`
	Hash       string `json:"hash,omitempty"`
	// Refused is why the charge was refused after its line took money for another charge (partially applied): the
	// outcome is for good, so the same line sent again, at any position, is refused again and never charged.
	Refused string `json:"refused,omitempty"`
	// Taken is the charge of the places taken before the refusal, if any: the same line sent again reports it again.
	Taken *contract.Charge `json:"taken,omitempty"`
	// Rated is the engine's rated records of the places Taken took: sent again with it, as the engine is not asked
	// again.
	Rated []keptRated `json:"rated,omitempty"`
}

// keptRated is a rated record as an Accrual keeps it in Redis, its record base64-encoded.
type keptRated struct {
	ID   string `json:"id"`
	Data []byte `json:"data"`
}

func keepRated(records []contract.RatedRecord) []keptRated {
	out := make([]keptRated, len(records))
	for i, r := range records {
		out[i] = keptRated{ID: r.ID, Data: r.Data}
	}
	return out
}

func keptRecords(kept []keptRated) []contract.RatedRecord {
	out := make([]contract.RatedRecord, len(kept))
	for i, r := range kept {
		out[i] = contract.RatedRecord{ID: r.ID, Data: r.Data}
	}
	return out
}

// chargeHash is the SHA-256 of what a charge is of: the line as sent and the payer it is charged to. Every field is
// written straight into the hash, each string behind its length, so no two different lines write the same bytes.
func chargeHash(m *contract.Usage, p payer, billed bool) string {
	var b [512]byte
	w := b[:0]
	str := func(s string) {
		w = binary.AppendUvarint(w, uint64(len(s)))
		w = append(w, s...)
	}
	w = binary.AppendVarint(w, int64(m.V))
	str(m.LineID)
	str(m.CallID)
	str(m.Tenant)
	str(m.Account)
	w = binary.AppendUvarint(w, uint64(len(m.Resources)))
	for _, r := range m.Resources {
		str(r.Kind)
		str(r.ID)
	}
	var at [40]byte
	occurred := m.OccurredAt.AppendFormat(at[:0], time.RFC3339Nano)
	w = binary.AppendUvarint(w, uint64(len(occurred)))
	w = append(w, occurred...)
	str(m.Role)
	str(m.Provider)
	str(m.Model)
	str(m.Dimension)
	str(string(m.Count))
	str(string(m.KeyOwner))
	str(m.CardVersion)
	str(m.WholesaleCardVersion)
	str(m.Reservation)
	str(p.tenant)
	str(p.account)
	str(p.card)
	if billed {
		w = append(w, 1)
	} else {
		w = append(w, 0)
	}
	sum := sha256.Sum256(w)
	return hex.EncodeToString(sum[:])
}

// Accrued is what an accumulation of a tiered row counted and was charged so far.
type Accrued struct {
	Count, Amount *big.Rat
}

// Accruals keeps the accumulations of tiered rows.
type Accruals interface {
	// Accrual returns what a charge accrued, nil when it has not yet.
	Accrual(ctx context.Context, chargeKey string) (*Accrual, error)
	// Accrued returns what an accumulation counted and was charged so far; zero when nothing yet.
	Accrued(ctx context.Context, key string) (Accrued, error)
	// AccrualAndAccrued returns Accrual(chargeKey) and Accrued(key) read together, in one round trip.
	AccrualAndAccrued(ctx context.Context, chargeKey, key string) (*Accrual, Accrued, error)
	// Accrue sets an accumulation to total and keeps what the charge accrued, once per charge; keep 0 keeps the
	// accumulation for good.
	Accrue(ctx context.Context, key, chargeKey, call string, total Accrued, a Accrual, keep time.Duration) error
	// RefuseCharge keeps, once, that a charge was refused for good (a.Refused); kept like an accrual.
	RefuseCharge(ctx context.Context, chargeKey, call string, a Accrual) error
}

// rowOf returns the sheet's price row of a dimension.
func (p priced) rowOf(dimension string) (contract.SheetRow, bool) {
	for _, r := range p.sheet.Prices {
		if r.Dimension == dimension {
			return r, true
		}
	}
	return contract.SheetRow{}, false
}

// accrualKey names the accumulation a line of a tiered row counts in, and how long it is kept: per payer, row
// (provider, model, dimension) and whether its lines take money, over the row's scope. A call's accumulation and an
// account's are kept for good (a call's last line may come any time later); a cycle's, until a while after the
// payer's cycle at now ends (lines count in the cycle they are applied in).
func accrualKey(ctx context.Context, pr pricing, p payer, m *contract.Usage, row contract.SheetRow, billed bool,
	now time.Time) (string, time.Duration, error) {
	base := p.tenant + "/" + p.account + "/" + m.Provider + "/" + m.Model + "/" + m.Dimension + "/" +
		strconv.FormatBool(billed) + "/"
	switch row.Accumulate {
	case contract.AccumulateCall: // a line of no call is a call of its own
		return base + "call/" + stampKey(m), 0, nil
	case contract.AccumulateCycle:
		s, err := pricingSettings(ctx, pr.st.Settings, contract.AccountRef{Tenant: p.tenant, Account: p.account})
		if err != nil {
			return "", 0, fmt.Errorf("read settings of %s/%s: %w", p.tenant, p.account, err)
		}
		if s == nil {
			s = &Settings{}
		}
		start, end, err := budgetWindow(contract.PeriodCycle, s.TimeZone, s.Anchor, s.Cycle, now)
		if err != nil {
			return "", 0, fmt.Errorf("cycle of %s/%s: %w", p.tenant, p.account, err)
		}
		return base + "cycle/" + strconv.FormatInt(start.Unix(), 10), end.Sub(now) + accrualKeepAfterCycle, nil
	case contract.AccumulateAccount:
		return base + "account", 0, nil
	}
	return "", 0, fmt.Errorf("%w: row %s accumulates over %q", errRefused, row.Dimension, row.Accumulate)
}

// accrue returns what a line of a tiered row is charged and the adjustment it makes, and count, which counts the line
// in its accumulation. The caller counts it only once the line's money is taken: a refused line never moves a later
// line's tier. A replay returns what the charge accrued the first time, and nothing to count. A line taken but not
// yet counted (the holder stopped in between) is priced again on the same accumulation, so the same: lines of one
// accumulation are applied one at a time, in the stream's order.
func accrue(ctx context.Context, pr pricing, p payer, m *contract.Usage, row contract.SheetRow, key string,
	billed bool, earlier earlierCharge) (amount, adjustment *big.Rat, count func(context.Context) error, err error) {
	if earlier.done != nil {
		amount, adjustment, err = parseAccrual(*earlier.done)
		return amount, adjustment, func(context.Context) error { return nil }, err
	}
	// chargedBefore worked out the accumulation's key (and its keep) for the same line, payer and apply time, and read
	// it with the charge's record; its key depends on the row only through Accumulate.
	acc, keep, before := earlier.accruedKey, earlier.keep, earlier.accrued
	if acc == "" || earlier.accumulate != row.Accumulate {
		if acc, keep, err = accrualKey(ctx, pr, p, m, row, billed, pr.applied); err != nil {
			return nil, nil, nil, err
		}
		if before, err = pr.st.Cards.Accrued(ctx, acc); err != nil {
			return nil, nil, nil, fmt.Errorf("read accumulation %s: %w", acc, err)
		}
	}
	amount, adjustment, after, a, err := priceDelta(m, row, key, earlier.hash, before, earlier.plan)
	if err != nil {
		return nil, nil, nil, err
	}
	if r, ok := pr.st.Cards.(*RedisCards); ok && earlier.tier != nil && keep == 0 {
		earlier.tier.propose(r, acc, key, stampKey(m), before, after, a, nil)
	}
	count = func(ctx context.Context) error {
		if earlier.tier != nil && earlier.tier.stored {
			if r, ok := pr.st.Cards.(*RedisCards); ok {
				r.hints.put(acc, hintOf(after))
			}
			return nil
		}
		if err := pr.st.Cards.Accrue(ctx, acc, key, stampKey(m), after, a, keep); err != nil {
			return fmt.Errorf("count %s in %s: %w", key, acc, err)
		}
		return nil
	}
	return amount, adjustment, count, nil
}

// earlierCharge is what a charge's key was charged before, if anything, and the hash of the line it is now asked for;
// with what its accumulation accruedKey had accrued, when that was read in the same round trip.
type earlierCharge struct {
	plan readyPlan
	tier *optionalTier
	// unlock lets other lines of the accumulation go (chargedBefore holds it); always set, also on an error.
	unlock     func()
	hash       string
	done       *Accrual
	accruedKey string
	keep       time.Duration
	accumulate string
	accrued    Accrued
}

// chargedBefore reads what the charge key was charged before. The same line (chargeHash) is answered with it; another
// line under the key is refused (utils.ErrIDReused) before anything is priced, charged or counted. An accrual kept
// before charges had hashes answers its key. With row, the charge's tiered row when its sheet is known, the
// accumulation the line would count in is read in the same round trip, for accrue.
func chargedBefore(ctx context.Context, pr pricing, m *contract.Usage, p payer, key string,
	billed bool, row *contract.SheetRow) (earlierCharge, error) {
	hash := chargeHash(m, p, billed)
	var err error
	var acc, accumulate string
	var keep time.Duration
	if row != nil {
		accumulate = row.Accumulate
		if acc, keep, err = accrualKey(ctx, pr, p, m, *row, billed, pr.applied); err != nil {
			acc = "" // accrue reports it
		}
	}
	var done *Accrual
	var accrued Accrued
	unlock := func() {}
	if f := pr.read; f != nil && f.unlock != nil && f.key == key && f.acc == acc {
		done, accrued, unlock = f.done, f.total, f.unlock
		f.unlock = nil // transfer the lock to the charge
	} else if acc != "" {
		pr.read.release()
		// the accumulation is read, priced on, taken and counted by one line at a time (the caller unlocks once the
		// line is counted or refused), so workers applying lines of one payer side by side never price two lines on
		// the same total
		unlock = pr.st.Accumulations.lock(acc)
		done, accrued, err = pr.st.Cards.AccrualAndAccrued(ctx, key, acc)
	} else {
		done, err = pr.st.Cards.Accrual(ctx, key)
	}
	if err != nil {
		unlock()
		return earlierCharge{unlock: func() {}}, fmt.Errorf("read what %s accrued: %w", key, err)
	}
	if done != nil && done.Hash != "" && done.Hash != hash {
		unlock()
		return earlierCharge{unlock: func() {}}, fmt.Errorf("%w: %s: %s: the charge was made for another line",
			errRefused, key, utils.ErrIDReused)
	}
	return earlierCharge{hash: hash, done: done, accruedKey: acc, keep: keep, accumulate: accumulate, accrued: accrued, unlock: unlock}, nil
}

func parseAccrual(a Accrual) (*big.Rat, *big.Rat, error) {
	amount, ok := new(big.Rat).SetString(a.Amount)
	if !ok {
		return nil, nil, fmt.Errorf("accrued amount %q", a.Amount)
	}
	adjustment := new(big.Rat)
	if a.Adjustment != "" {
		if _, ok := adjustment.SetString(a.Adjustment); !ok {
			return nil, nil, fmt.Errorf("accrued adjustment %q", a.Adjustment)
		}
	}
	return amount, adjustment, nil
}

// tieredCharge is what count more units of a row cost after before, and for a volume row the adjustment owed
// back to the accumulation's earlier lines. Totals are rounded to RoundingDecimals decimals and a
// line pays the difference of totals, so lines add up to the total of their count.
func tieredCharge(row contract.SheetRow, before Accrued, count *big.Rat) (*big.Rat, *big.Rat, error) {
	return chargeAtTotal(row, before, addTotal(before.Count, count))
}

// chargeAtTotal is tieredCharge with the accumulation's count after the line, q1, already added up.
func chargeAtTotal(row contract.SheetRow, before Accrued, q1 *big.Rat) (*big.Rat, *big.Rat, error) {
	if delta, ok := unitDelta(row, before.Count, q1); ok {
		return delta, new(big.Rat), nil
	}
	return rationalCharge(row, before, q1)
}

func rationalCharge(row contract.SheetRow, before Accrued, q1 *big.Rat) (*big.Rat, *big.Rat, error) {
	unit, ok := new(big.Rat).SetString(string(row.Unit))
	if !ok || unit.Sign() <= 0 {
		return nil, nil, fmt.Errorf("unit %q", row.Unit)
	}
	q0 := before.Count
	switch row.ChargeModel {
	case "", contract.ChargeUnit:
		// each counted unit the call started, at the price per unit units
		price, ok := new(big.Rat).SetString(string(row.UnitPrice))
		if !ok {
			return nil, nil, fmt.Errorf("unit_price %q", row.UnitPrice)
		}
		one := new(big.Rat).SetInt64(1)
		total := func(q *big.Rat) *big.Rat {
			return rounded(new(big.Rat).Quo(new(big.Rat).Mul(blocks(q, one), price), unit))
		}
		return new(big.Rat).Sub(total(q1), total(q0)), new(big.Rat), nil
	case contract.ChargePackage:
		price, ok := new(big.Rat).SetString(string(row.UnitPrice))
		if !ok {
			return nil, nil, fmt.Errorf("unit_price %q", row.UnitPrice)
		}
		total := func(q *big.Rat) *big.Rat { return rounded(new(big.Rat).Mul(blocks(q, unit), price)) }
		return new(big.Rat).Sub(total(q1), total(q0)), new(big.Rat), nil
	case contract.ChargeGraduated:
		t0, err := graduated(row.Tiers, unit, q0)
		if err != nil {
			return nil, nil, err
		}
		t1, err := graduated(row.Tiers, unit, q1)
		if err != nil {
			return nil, nil, err
		}
		return new(big.Rat).Sub(t1, t0), new(big.Rat), nil
	case contract.ChargeVolume:
		price, err := volumePrice(row.Tiers, q1)
		if err != nil {
			return nil, nil, err
		}
		at := func(q *big.Rat) *big.Rat { return rounded(new(big.Rat).Quo(new(big.Rat).Mul(q, price), unit)) }
		amount := new(big.Rat).Sub(at(q1), at(q0))
		// the earlier lines were charged before.Amount; at this tier they come to at(q0): what they paid above it is
		// owed back, what they paid below it this line pays
		owed := new(big.Rat).Sub(before.Amount, at(q0))
		if owed.Sign() < 0 {
			return amount.Sub(amount, owed), new(big.Rat), nil
		}
		return amount, owed, nil
	}
	return nil, nil, fmt.Errorf("charge_model %q", row.ChargeModel)
}

// callTotal is the row a line is counted at: a tiered row as it is; a unit row over the call, so each line is charged
// the change it makes to the call's total of the row, rounded once to nine decimals, and the lines add up to the
// price of their count (tieredCharge).
func callTotal(row contract.SheetRow) contract.SheetRow {
	if row.Tiered() {
		return row
	}
	row.Accumulate = contract.AccumulateCall
	return row
}

// costTotal is a cost row counted over the call like a price (callTotal), at the exact count: a provider's cost
// starts no unit.
func costTotal(row contract.SheetRow) contract.SheetRow {
	return contract.SheetRow{Dimension: row.Dimension, Unit: row.Unit, UnitPrice: row.UnitPrice, From: row.From,
		ChargeModel: contract.ChargeGraduated, Accumulate: contract.AccumulateCall,
		Tiers: []contract.Tier{{UnitPrice: row.UnitPrice}}}
}

// blocks is how many blocks of unit q starts.
func blocks(q, unit *big.Rat) *big.Rat {
	n := new(big.Rat).Quo(q, unit)
	i := new(big.Int).Quo(n.Num(), n.Denom())
	if !n.IsInt() {
		i.Add(i, big.NewInt(1))
	}
	return new(big.Rat).SetInt(i)
}

// graduated is the total of q units, each range at its tier's price per unit units, rounded to RoundingDecimals decimals.
func graduated(tiers []contract.Tier, unit, q *big.Rat) (*big.Rat, error) {
	total, lo := new(big.Rat), new(big.Rat)
	for i, t := range tiers {
		price, ok := new(big.Rat).SetString(string(t.UnitPrice))
		if !ok {
			return nil, fmt.Errorf("tiers[%d].unit_price %q", i, t.UnitPrice)
		}
		hi := q
		if t.UpTo != "" {
			upTo, ok := new(big.Rat).SetString(string(t.UpTo))
			if !ok {
				return nil, fmt.Errorf("tiers[%d].up_to %q", i, t.UpTo)
			}
			if upTo.Cmp(q) < 0 {
				hi = upTo
			}
		}
		if hi.Cmp(lo) > 0 {
			span := new(big.Rat).Sub(hi, lo)
			total.Add(total, span.Mul(span, price).Quo(span, unit))
		}
		if t.UpTo == "" || hi == q {
			break
		}
		lo = hi
	}
	return rounded(total), nil
}

// volumePrice is the price per unit units of the tier q reached: a tier holds counts below its up_to.
func volumePrice(tiers []contract.Tier, q *big.Rat) (*big.Rat, error) {
	for i, t := range tiers {
		if t.UpTo != "" {
			upTo, ok := new(big.Rat).SetString(string(t.UpTo))
			if !ok {
				return nil, fmt.Errorf("tiers[%d].up_to %q", i, t.UpTo)
			}
			if q.Cmp(upTo) >= 0 {
				continue
			}
		}
		price, ok := new(big.Rat).SetString(string(t.UnitPrice))
		if !ok {
			return nil, fmt.Errorf("tiers[%d].unit_price %q", i, t.UnitPrice)
		}
		return price, nil
	}
	return nil, fmt.Errorf("no tier holds %s", q.FloatString(6))
}

// rounded is r to RoundingDecimals decimals, half away from zero.
func rounded(r *big.Rat) *big.Rat {
	if r.IsInt() {
		return new(big.Rat).Set(r)
	}
	n := new(big.Int).Mul(r.Num(), roundingScale)
	q, m := n.QuoRem(n, r.Denom(), new(big.Int))
	if m.Abs(m).Lsh(m, 1).Cmp(r.Denom()) >= 0 {
		q.Add(q, big.NewInt(int64(r.Sign())))
	}
	return new(big.Rat).SetFrac(q, roundingScale)
}

// roundingScale is 10^RoundingDecimals: rounded keeps amounts as whole counts of it. Set with RoundingDecimals
// (useDecimals); read only once the holder runs.
var roundingScale = new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(RoundingDecimals)), nil)

// amountBillionths is an amount of at most nine decimals in billionths of a money unit.
func amountBillionths(amount *big.Rat) (int64, error) {
	if amount.Sign() >= 0 && amount.Num().IsInt64() && amount.Denom().IsInt64() {
		if d := amount.Denom().Int64(); amountScale%d == 0 && amount.Num().Int64() <= math.MaxInt64/(amountScale/d) {
			return amount.Num().Int64() * (amountScale / d), nil
		}
	}
	r := new(big.Rat).Mul(amount, new(big.Rat).SetInt64(amountScale))
	if r.Sign() < 0 || !r.IsInt() || !r.Num().IsInt64() {
		return 0, fmt.Errorf("amount %s does not fit the engine", amount.FloatString(12))
	}
	return r.Num().Int64(), nil
}

func (r *RedisCards) accruedKey(key string) string { return r.Prefix + "accrued:" + key }

func (r *RedisCards) accrualKey(chargeKey string) string { return r.Prefix + "accrual:" + chargeKey }

// Accrual implements Accruals.
func (r *RedisCards) Accrual(ctx context.Context, chargeKey string) (*Accrual, error) {
	return accrualOf(r.Client.Do(ctx, r.Client.B().Get().Key(r.accrualKey(chargeKey)).Build()))
}

// Accrued implements Accruals.
func (r *RedisCards) Accrued(ctx context.Context, key string) (Accrued, error) {
	return accruedOf(key, r.Client.Do(ctx, r.Client.B().Hgetall().Key(r.accruedKey(key)).Build()))
}

// AccrualAndAccrued implements Accruals.
func (r *RedisCards) AccrualAndAccrued(ctx context.Context, chargeKey, key string) (*Accrual, Accrued, error) {
	res := r.Client.DoMulti(ctx, r.Client.B().Get().Key(r.accrualKey(chargeKey)).Build(),
		r.Client.B().Hgetall().Key(r.accruedKey(key)).Build())
	a, err := accrualOf(res[0])
	if err != nil {
		return nil, Accrued{}, err
	}
	total, err := accruedOf(key, res[1])
	if err != nil {
		return nil, Accrued{}, err
	}
	return a, total, nil
}

func accrualOf(res interface{ ToString() (string, error) }) (*Accrual, error) {
	s, err := res.ToString()
	if rueidis.IsRedisNil(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var a Accrual
	if err := json.Unmarshal([]byte(s), &a); err != nil {
		return nil, err
	}
	return &a, nil
}

func accruedOf(key string, res rueidis.RedisResult) (Accrued, error) {
	m, err := res.AsStrMap()
	if err != nil {
		return Accrued{}, err
	}
	out := Accrued{Count: new(big.Rat), Amount: new(big.Rat)}
	for field, v := range map[string]*big.Rat{"count": out.Count, "amount": out.Amount} {
		if s, ok := m[field]; ok {
			if n, exact := fixedPositive(s, amountScale); exact {
				v.SetFrac64(n, amountScale)
			} else if _, ok := v.SetString(s); !ok {
				return Accrued{}, fmt.Errorf("accumulation %s %s %q", key, field, s)
			}
		}
	}
	return out, nil
}

// accrueScript keeps what the charge KEYS[2] accrued (ARGV[1]) and, the first time only, sets the accumulation
// KEYS[1] to count ARGV[2] and amount ARGV[3], kept ARGV[4] seconds (0: for good). What the charge accrued is part of
// its call's evidence: listed among the call's keys, KEYS[3], it is kept while the call is in Redis and moves to the
// archive with it, so a replay however late finds it. A per-call accumulation (ARGV[5] = 1) is listed there too.
const writeAccrual = `
if redis.call('SET', KEYS[2], ARGV[1], 'NX') then
  redis.call('HSET', KEYS[1], 'count', ARGV[2], 'amount', ARGV[3])
  if tonumber(ARGV[4]) > 0 then redis.call('EXPIRE', KEYS[1], ARGV[4]) else redis.call('PERSIST', KEYS[1]) end
  redis.call('SADD', KEYS[3], KEYS[2])
  if ARGV[5] == '1' then redis.call('SADD', KEYS[3], KEYS[1]) end
end
return 1`

var accrueScript = rueidis.NewLuaScript(writeAccrual)

// refuseScript keeps ARGV[1] under KEYS[1] unless the charge has a record, and lists it among the call's keys KEYS[2].
var refuseScript = rueidis.NewLuaScript(`
if redis.call('SET', KEYS[1], ARGV[1], 'NX') then redis.call('SADD', KEYS[2], KEYS[1]) end
return 1`)

// RefuseCharge implements Accruals.
func (r *RedisCards) RefuseCharge(ctx context.Context, chargeKey, call string, a Accrual) error {
	b, err := json.Marshal(a)
	if err != nil {
		return err
	}
	return refuseScript.Exec(ctx, r.Client, []string{r.accrualKey(chargeKey), callKeysKey(r.Prefix, call)},
		[]string{string(b)}).Error()
}

// Accrue implements Accruals.
func (r *RedisCards) Accrue(ctx context.Context, key, chargeKey, call string, total Accrued, a Accrual,
	keep time.Duration) error {
	b, err := json.Marshal(a)
	if err != nil {
		return err
	}
	perCall := "0"
	if _, ok := callOfAccrued(key); ok {
		perCall = "1"
	}
	h := hintOf(total)
	err = accrueScript.Exec(ctx, r.Client, []string{r.accruedKey(key), r.accrualKey(chargeKey), callKeysKey(r.Prefix, call)},
		[]string{string(b), h.count, h.amount, strconv.Itoa(int(keep.Seconds())), perCall}).Error()
	if err == nil && perCall == "1" {
		r.hints.put(key, h)
	}
	return err
}

// priceDelta is shared by ordinary post-debit commits and conditional price-only commits.
func priceDelta(m *contract.Usage, row contract.SheetRow, key, hash string, before Accrued, plan readyPlan) (amount, adjustment *big.Rat, after Accrued, a Accrual, err error) {
	scaledCount, ok := fixedPositive(string(m.Count), unitScale)
	if !ok {
		v, err := scaled(m.Count)
		if err != nil {
			return nil, nil, Accrued{}, Accrual{}, fmt.Errorf("count: %w", err)
		}
		scaledCount = int64(v)
	}
	quantity := big.NewRat(scaledCount, unitScale)
	next := addTotal(before.Count, quantity)
	if len(plan) > 0 && before.Count.Sign() >= 0 && next.Sign() >= 0 {
		amount, adjustment = plan.delta(row.ChargeModel, before, next, plan.find(before.Count, 0))
	} else {
		amount, adjustment, err = chargeAtTotal(row, before, next)
	}
	if err != nil {
		return nil, nil, Accrued{}, Accrual{}, fmt.Errorf("%w: %s: %v", errRefused, key, err)
	}
	after = Accrued{Count: next, Amount: addTotal(before.Amount, amount)}
	if adjustment.Sign() != 0 {
		after.Amount.Sub(after.Amount, adjustment)
	}
	a = Accrual{Amount: fixedString(amount, RoundingDecimals), Hash: hash}
	if adjustment.Sign() != 0 {
		a.Adjustment = fixedString(adjustment, RoundingDecimals)
	}
	return amount, adjustment, after, a, nil
}

func joinTotal(key string, res *rueidis.RedisMessage) (Accrued, error) {
	vals, err := res.ToArray()
	if err != nil {
		return Accrued{}, err
	}
	if len(vals) != 2 {
		return Accrued{}, fmt.Errorf("accumulation %s: incomplete reply", key)
	}
	out := Accrued{Count: new(big.Rat), Amount: new(big.Rat)}
	for i, v := range [...]*big.Rat{out.Count, out.Amount} {
		if vals[i].IsNil() {
			continue
		}
		s, e := vals[i].ToString()
		if e != nil {
			return Accrued{}, e
		}
		if n, exact := fixedPositive(s, amountScale); exact {
			v.SetFrac64(n, amountScale)
		} else if _, ok := v.SetString(s); !ok {
			return Accrued{}, fmt.Errorf("accumulation %s %s %q", key, [...]string{"count", "amount"}[i], s)
		}
	}
	return out, nil
}
