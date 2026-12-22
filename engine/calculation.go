// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
	"strconv"
	"sync"

	"github.com/cgrates/cgrates/utils"
)

// Calculation is a piecewise price of an accumulated quantity, registered once by tenant, ID and Version and
// immutable after (a changed price is a new version): F(x) is what the first x units cost together, in credits at
// the engine's rounding (half away from zero, on the total). A debit that posts q units on an accumulator holding p
// takes F(p+q) - F(p) (PricedQuantity), so the units of one accumulator pay the difference of totals however they are
// split, and nobody outside the engine needs p.
//
// Every band prices its units at Num/Den credits each. Graduated (Volume false): each band prices the units that fall
// in it. Volume: every unit is priced at the band the total reaches, so F may fall when the total crosses into a
// cheaper band; a debit is never negative and what F fell by is told as owed (PricedDone.Owed), for an explicit
// credit of its own.
type Calculation struct {
	Tenant  string
	ID      string
	Version uint32
	Volume  bool
	Den     uint64
	// Block, when above 1, prices started blocks of Block units rather than units: x units are ceil(x/Block)
	// blocks, and the bands count blocks (a package of 1000 calls).
	Block uint64 `json:",omitempty"`
	// Bands in ascending UpTo; the last has UpTo 0: without end.
	Bands []CalculationBand
}

// CalculationBand prices the units up to UpTo (0: all the rest) at Num/Den credits each.
type CalculationBand struct {
	UpTo uint64
	Num  uint64
}

// errQuantityTooLarge refuses a total the engine cannot price exactly: past 2^53 rounding steps a float64 is no
// longer whole.
var errQuantityTooLarge = fmt.Errorf("%w: priced total past what a balance keeps exactly", utils.ErrInvalidAmount)

// check refuses a calculation that does not price every quantity once.
func (c *Calculation) check() error {
	if c.Tenant == utils.EmptyString || c.ID == utils.EmptyString || c.Den == 0 || len(c.Bands) == 0 {
		return utils.NewErrMandatoryIeMissing(utils.Tenant, utils.ID, "Den", "Bands")
	}
	last := len(c.Bands) - 1
	for i, b := range c.Bands {
		switch {
		case i == last && b.UpTo != 0:
			return fmt.Errorf("%w: the last band of calculation %s has an end", utils.ErrInvalidAmount, c.ID)
		case i < last && (b.UpTo == 0 || (i > 0 && b.UpTo <= c.Bands[i-1].UpTo)):
			return fmt.Errorf("%w: band %d of calculation %s does not follow the one before", utils.ErrInvalidAmount,
				i, c.ID)
		}
	}
	return nil
}

// same is whether c and o price alike.
func (c *Calculation) same(o *Calculation) bool {
	return c.Volume == o.Volume && c.Den == o.Den && max(c.Block, 1) == max(o.Block, 1) &&
		slices.Equal(c.Bands, o.Bands)
}

// total is F(x) in rounding steps (general rounding_decimals: a credit is 10^decimals steps).
func (c *Calculation) total(x uint64) (uint64, error) {
	if c.Block > 1 {
		started := x / c.Block
		if x%c.Block != 0 {
			started++
		}
		x = started
	}
	var hi, lo uint64 // the sum of Num x units, 128 bits
	add := func(num, units uint64) error {
		h, l := bits.Mul64(num, units)
		var carry uint64
		lo, carry = bits.Add64(lo, l, 0)
		var over uint64
		hi, over = bits.Add64(hi, h, carry)
		if over != 0 {
			return errQuantityTooLarge
		}
		return nil
	}
	if c.Volume {
		for _, b := range c.Bands {
			if b.UpTo == 0 || x <= b.UpTo {
				if err := add(b.Num, x); err != nil {
					return 0, err
				}
				break
			}
		}
	} else {
		var from uint64
		for _, b := range c.Bands {
			if x <= from {
				break
			}
			to := x
			if b.UpTo != 0 && b.UpTo < x {
				to = b.UpTo
			}
			if err := add(b.Num, to-from); err != nil {
				return 0, err
			}
			from = to
		}
	}
	// x 10^decimals, then / Den, half away from zero (everything here is zero or more)
	scale := uint64(math.Pow10(globalRoundingDecimals))
	h1, l1 := bits.Mul64(lo, scale)
	h2, l2 := bits.Mul64(hi, scale)
	if h2 != 0 {
		return 0, errQuantityTooLarge
	}
	var carry uint64
	if hi, carry = bits.Add64(h1, l2, 0); carry != 0 {
		return 0, errQuantityTooLarge
	}
	lo = l1
	qHi, r := hi/c.Den, hi%c.Den
	q, rem := bits.Div64(r, lo, c.Den)
	if qHi != 0 {
		return 0, errQuantityTooLarge
	}
	if rem >= c.Den-rem {
		q++
	}
	if q > 1<<53 {
		return 0, errQuantityTooLarge
	}
	return q, nil
}

// calculationKey names one registered calculation.
type calculationKey struct {
	tenant, id string
	version    uint32
}

// calculations are the registered calculations, kept in memory once registered or read. A calculation is registered
// by whoever prices with it, before the debits that name it; an engine that knows none refuses the debit
// (ErrCalculationNotFound).
var calculations = struct {
	sync.RWMutex
	m map[calculationKey]*Calculation
}{m: make(map[calculationKey]*Calculation)}

// ErrCalculationNotFound refuses a debit naming a calculation this engine has not registered.
var ErrCalculationNotFound = errors.New("CALCULATION_NOT_FOUND")

// SetCalculation registers c and stores it when the DataDB keeps calculations (calculationStore), so an engine
// started again knows it. A version once registered is never changed: registering it again alike does nothing,
// otherwise is refused (utils.ErrIDReused).
func SetCalculation(c *Calculation) error {
	if err := c.check(); err != nil {
		return err
	}
	k := calculationKey{c.Tenant, c.ID, c.Version}
	calculations.Lock()
	defer calculations.Unlock()
	had := calculations.m[k]
	if had != nil && !had.same(c) {
		return fmt.Errorf("%w: calculation %s version %d", utils.ErrIDReused, c.ID, c.Version)
	}
	// stored on every registration (registrations are rare): a store that lost it, restored from an older copy,
	// has it again
	if store, ok := calculationStoreOf(); ok {
		stored, err := store.addCalculation(c)
		if err != nil {
			return err
		}
		if had == nil {
			had = stored
		}
	}
	if had != nil && !had.same(c) {
		return fmt.Errorf("%w: calculation %s version %d", utils.ErrIDReused, c.ID, c.Version)
	}
	if had == nil || had == c {
		kept := *c
		kept.Bands = slices.Clone(c.Bands)
		had = &kept
	}
	calculations.m[k] = had
	return nil
}

func calculationStoreOf() (calculationStore, bool) {
	if dm == nil {
		return nil, false
	}
	store, ok := dm.dataDB.(calculationStore)
	return store, ok
}

// calculationOf is a registered calculation: from memory, or read once from the store (registered before the engine
// started).
func calculationOf(tnt, id string, version uint32) (*Calculation, error) {
	k := calculationKey{tnt, id, version}
	calculations.RLock()
	c := calculations.m[k]
	calculations.RUnlock()
	if c != nil {
		return c, nil
	}
	if store, ok := calculationStoreOf(); ok {
		stored, err := store.calculation(tnt, id, version)
		if err == nil {
			calculations.Lock()
			if c = calculations.m[k]; c == nil {
				calculations.m[k], c = stored, stored
			}
			calculations.Unlock()
			return c, nil
		}
		if err != utils.ErrNotFound {
			return nil, err
		}
	}
	return nil, fmt.Errorf("%w: %s version %d", ErrCalculationNotFound, id, version)
}

// PricedQuantity is an amount a debit adds from a registered calculation: the quantity its AllowanceStep Step (a
// capture or a final) posts on the accumulator ProfileID, priced as F(p+q) - F(p), p being what the accumulator had
// posted. It is added to the debit's own amount (Leg 0) or to Legs[Leg-1]'s.
type PricedQuantity struct {
	Calculation string
	Version     uint32
	Step        int
	ProfileID   string
	Leg         int
	// Quote prices and tells the quantity (PricedDone) and debits nothing: what the units would have cost.
	Quote bool
	// Posts are captures of the same debit that post the credits charged too, in rounding steps (a credit is
	// 10^rounding_decimals of them), on top of their UnitsOf: the caller cannot know the amount beforehand, and its
	// budgets and the claim the credits were held on are to count it.
	Posts []PricedPost
}

// PricedPost names the profiles of the capture or final Step that post a priced quantity's credits.
type PricedPost struct {
	Step       int
	ProfileIDs []string
}

// PricedDone is what a PricedQuantity took: the accumulator's posted total before and after, the credits debited,
// (or, of a Quote, that it would have been), and, F having fallen (a volume calculation), the credits owed back, which
// the debit does not give.
type PricedDone struct {
	Before, After uint64
	Charged, Owed float64 `json:",omitempty"`
}

// checkPriced refuses priced quantities that name no capture of an accumulator, before anything is locked.
func checkPriced(d AmountDebit) error {
	seen := make(map[[2]any]bool, len(d.Priced))
	for i, p := range d.Priced {
		if p == nil || p.Calculation == utils.EmptyString || p.ProfileID == utils.EmptyString {
			return utils.NewErrMandatoryIeMissing(fmt.Sprintf("Priced[%d]", i))
		}
		if p.Step < 0 || p.Step >= len(d.Allowances) || p.Leg < 0 || p.Leg > len(d.Legs) {
			return fmt.Errorf("%w: priced quantity %d names no step or leg", utils.ErrInvalidAmount, i)
		}
		s := d.Allowances[p.Step]
		if (s.Op != AllowanceCapture && s.Op != AllowanceFinal) || !slices.Contains(s.ProfileIDs, p.ProfileID) {
			return fmt.Errorf("%w: priced quantity %d: step %d posts nothing on %s", utils.ErrInvalidAmount, i,
				p.Step, p.ProfileID)
		}
		k := [2]any{p.Step, p.ProfileID}
		if seen[k] {
			return fmt.Errorf("%w: priced quantity %d prices %s twice", utils.ErrInvalidAmount, i, p.ProfileID)
		}
		seen[k] = true
		if p.Quote && len(p.Posts) != 0 {
			return fmt.Errorf("%w: priced quantity %d takes no credits to post", utils.ErrInvalidAmount, i)
		}
		for _, post := range p.Posts {
			if post.Step < 0 || post.Step >= len(d.Allowances) || len(post.ProfileIDs) == 0 {
				return fmt.Errorf("%w: priced quantity %d posts on no step", utils.ErrInvalidAmount, i)
			}
			to := d.Allowances[post.Step]
			if to.Op != AllowanceCapture && to.Op != AllowanceFinal {
				return fmt.Errorf("%w: priced quantity %d posts on a %s", utils.ErrInvalidAmount, i, to.Op)
			}
			for _, id := range post.ProfileIDs {
				// a step posting on an accumulator that is priced would change the price it posts
				if !slices.Contains(to.ProfileIDs, id) || slices.ContainsFunc(d.Priced, func(o *PricedQuantity) bool {
					return o != nil && o.ProfileID == id
				}) {
					return fmt.Errorf("%w: priced quantity %d: step %d cannot post its credits on %s",
						utils.ErrInvalidAmount, i, post.Step, id)
				}
			}
		}
	}
	return nil
}

// content is the priced quantity as its debit's money record hash covers it.
func (p *PricedQuantity) content() []string {
	out := []string{"priced", p.Calculation, strconv.FormatUint(uint64(p.Version), 10), strconv.Itoa(p.Step),
		p.ProfileID, strconv.Itoa(p.Leg)}
	if p.Quote {
		out = append(out, "quote")
	}
	for _, post := range p.Posts {
		out = append(out, "posts", strconv.Itoa(post.Step))
		out = append(out, slices.Sorted(slices.Values(post.ProfileIDs))...)
	}
	return out
}

// priceQuantities adds each priced quantity to its amount, reading each accumulator under the lock its step holds
// (per: each step's locked resources), and returns the amounts, what each took, and the debit's steps with the credits
// posted on them (Posts), the caller's own left as they came: a debit tried again prices from its own steps. Quantities
// of one accumulator are priced in order, each after the ones before it.
func priceQuantities(d AmountDebit, per []Resources, amounts []float64) ([]float64, []*PricedDone, []*AllowanceStep,
	error) {
	done := make([]*PricedDone, len(d.Priced))
	steps := d.Allowances
	post := func(i int, ids []string, credits float64) {
		if &steps[0] == &d.Allowances[0] {
			steps = slices.Clone(steps)
		}
		if steps[i] == d.Allowances[i] {
			own := *steps[i]
			own.UnitsOf = maps.Clone(own.UnitsOf)
			steps[i] = &own
		}
		for _, id := range ids {
			steps[i].UnitsOf[id] += credits
		}
	}
	earlier := make(map[*Resource]float64) // what this debit's quantities before posted on each accumulator
	scale := math.Pow10(globalRoundingDecimals)
	for i, p := range d.Priced {
		c, err := calculationOf(d.Tenant, p.Calculation, p.Version)
		if err != nil {
			return nil, nil, nil, err
		}
		var acc *Resource
		for _, r := range per[p.Step] {
			if r.rPrf != nil && r.rPrf.ID == p.ProfileID {
				acc = r
				break
			}
		}
		if acc == nil || acc.rPrf.Ledger {
			return nil, nil, nil, fmt.Errorf("%w: priced quantity %d: no accumulator %s", utils.ErrInvalidAmount, i,
				p.ProfileID)
		}
		q, posted := d.Allowances[p.Step].UnitsOf[p.ProfileID], acc.Posted+earlier[acc]
		earlier[acc] += d.Allowances[p.Step].UnitsOf[p.ProfileID]
		if posted < 0 || posted != math.Trunc(posted) || posted+q >= 1<<53 {
			return nil, nil, nil, fmt.Errorf("%w: accumulator %s posted %v", utils.ErrInvalidAmount, p.ProfileID, posted)
		}
		before, after := uint64(posted), uint64(posted+q)
		fb, err := c.total(before)
		if err != nil {
			return nil, nil, nil, err
		}
		fa, err := c.total(after)
		if err != nil {
			return nil, nil, nil, err
		}
		pd := &PricedDone{Before: before, After: after}
		if fa >= fb {
			pd.Charged = float64(fa-fb) / scale
			if !p.Quote {
				amounts[p.Leg] = utils.Round(amounts[p.Leg]+pd.Charged, globalRoundingDecimals,
					utils.MetaRoundingMiddle)
				for _, to := range p.Posts {
					post(to.Step, to.ProfileIDs, float64(fa-fb))
				}
			}
		} else {
			pd.Owed = float64(fb-fa) / scale
		}
		done[i] = pd
	}
	return amounts, done, steps, nil
}

// errPostedChanged refuses a step whose Expect no longer holds, telling what the accumulator holds (an optimistic
// caller prices again from it).
type errPostedChanged struct {
	id     string
	posted float64
}

// ErrPostedChanged is what errPostedChanged unwraps to.
var ErrPostedChanged = errors.New("POSTED_CHANGED")

func (e *errPostedChanged) Error() string {
	return ErrPostedChanged.Error() + ": " + e.id + "=" + strconv.FormatFloat(e.posted, 'f', -1, 64)
}
func (e *errPostedChanged) Unwrap() error { return ErrPostedChanged }
