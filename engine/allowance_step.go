// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/guardian"
	"github.com/cgrates/cgrates/utils"
)

// The operations of an AllowanceStep (doc: a claim is an authorization; captures settle against it).
const (
	AllowanceClaim   = "claim"   // hold UnitsOf on every resource, all or none
	AllowanceCapture = "capture" // post what was used against the claim, which stays open
	AllowanceFinal   = "final"   // post what was used and let the claim go
	AllowanceRelease = "release" // let the claim go, posting nothing
)

// AllowanceStep is one thing a DebitAmount also does to allowances (ResourceS resources) in the same atomic write as
// the money: the steps are applied in memory, in order, under the resources' locks and the account's, stored in the
// money's one script with the account and the money record, and undone when that write is refused. The money record
// keeps what they did, so a repeat answers the same without doing them again. A renewal is two steps: the capture of
// what the call used, then the claim of its next units, Optional so a refused claim leaves the capture committed
// (RFC 8506: used units are deducted whether or not new units are granted).
type AllowanceStep struct {
	Op         string
	UsageID    string             // the claim's id
	ProfileIDs []string           // the resource profiles it takes, all of them (no index matching)
	UnitsOf    map[string]float64 // whole units per profile ID (claim, capture, final)
	Labels     []string           // profiles that only tell when past their limit (claim)
	Time       time.Time          // picks each recurring resource's window; zero is now
	TTL        *time.Duration     // the claim's lifetime; nil is each profile's UsageTTL
	Event      map[string]any     // what the profiles' filters see
	// Optional makes a claim refused for room a refused step (AllowanceDone.Refused) instead of a refused request.
	Optional bool
	// UpTo makes a claim take the largest whole quantity q, at most UpTo, that every resource has room for, each
	// taking ceil(q x UnitsOf[id]) (UnitsOf are then units per quantity, of zero or more); refused only when q is 0
	// (RFC 8506 Granted-Service-Unit up to the Requested-Service-Unit). Labels never limit q.
	UpTo float64
	// Blocks counts an UpTo claim's quantity on a named profile in whole blocks (a session billed a first minute, then
	// every six seconds): the profile holds the blocks the quantity starts, and limits it to the end of a block it has
	// room for, so a session is never granted a part of a block it cannot pay whole. Not part of the step's content: how
	// far the session is changes until it is applied, and a repeat is answered from the record.
	Blocks map[string]AllowanceBlocks
	// Expect is the total each named profile's resource must have posted before a capture or a final, or the step
	// is refused (ErrPostedChanged, telling what it holds): an optimistic caller that priced from a total it read.
	Expect map[string]float64
	// Admitted replays a claim the caller was answered for before, whose money record is gone with the memory of an
	// engine that restarted: it holds what it held then whatever the room now (the decision is made; usage is never
	// refused either), an UpTo claim taking Granted, the quantity it granted. Neither is part of the step's content:
	// while the record is there the repeat is answered from it, as any repeat.
	Admitted bool
	Granted  float64
	// Shortfall makes an Admitted UpTo claim of a usage held already a cut: it gives back only what its profiles are
	// short now (holds and posts past their limit), at most down to Granted, so a cut asked from a shortfall that no
	// longer stands (others gave the room back since) takes nothing. Granted then tells what the claim kept.
	Shortfall bool
	// Covered is what the claim's holder reported used so far, whole units by profile ID (cumulative: lower than the
	// claim's changes nothing), on a claim, a capture or a final of a claim held already. What it covers that no
	// capture posted yet is the claim's liability: a claim again keeps it and replaces only the authorization, a
	// capture posts against it first, a final keeps it until it is posted (Settling); a final's is what was used in
	// all, set as told, lower too. Not part of the step's content: a running total the caller may tell higher when it asks again; a repeat is answered from the record.
	Covered map[string]float64
}

// AllowanceBlocks is how a session's quantity is billed, as by two rates of a rating plan: one from 0 whose RateIncrement is
// First, one whose GroupIntervalStart is First and whose RateIncrement is Every (0 and 1: each one).
// Done is the session's quantity before the claim, held as its liability.
type AllowanceBlocks struct{ First, Every, Done float64 }

// counted is what q more of the session's quantity is billed as, past Done.
func (b AllowanceBlocks) counted(q float64) float64 {
	total := b.Done + q
	if past := total - b.First; total > 0 && past <= 0 {
		total = b.First
	} else if b.Every > 1 {
		total = b.First + math.Ceil(past/b.Every)*b.Every
	}
	return total - b.Done
}

// within is the most of the session's quantity past Done that is billed as no more than room.
func (b AllowanceBlocks) within(room float64) float64 {
	past := b.Done + room - b.First
	if past < 0 {
		return 0
	}
	if b.Every > 1 {
		past = math.Floor(past/b.Every) * b.Every
	}
	return math.Max(b.First+past-b.Done, 0)
}

// AllowanceDone is what an AllowanceStep did: a claim's allocation message (the labels past their limit, joined by
// commas) or its refusal (an Optional claim without room), what captures posted past what the claim held, and what
// each profile holds posted once they posted, each by profile ID.
type AllowanceDone struct {
	Message string             `json:",omitempty"`
	Refused bool               `json:",omitempty"`
	Excess  map[string]float64 `json:",omitempty"`
	// Posted is what each profile a capture posted on holds posted in its window once it posted, by profile ID:
	// usage is never refused, so the caller tells from it (less what it posted) which of its marks the capture
	// crossed and how much went past the profile's limit. A ledger's (its use is the debit) is not told.
	Posted map[string]float64 `json:",omitempty"`
	// Granted is the quantity an UpTo claim took: its authorization, the liability it keeps apart.
	Granted float64 `json:",omitempty"`
	// Given is the quantity a cut (Shortfall) gave back of the authorization it held: the time the call loses,
	// whatever liability and captures the claim carries.
	Given float64 `json:",omitempty"`
	// Held is what the claim holds on each profile once a capture or a final posted, and Liability how much of it is
	// liability (AllowanceStep.Covered): Held less Liability is what still covers the authorization.
	Held      map[string]float64 `json:",omitempty"`
	Liability map[string]float64 `json:",omitempty"`
	// Free is the room each profile of the step has left for anyone once it applied, by profile ID (a ledger's: its
	// account's spendable less what is held): with Held less Liability, what a claim's authorization can still draw
	// on. A profile without a limit is not told; an Optional claim refused tells nothing.
	Free map[string]float64 `json:",omitempty"`
	// Short is how far each profile of the step holds and posts past its limit once it applied, by profile ID, only
	// where it does: usage is never refused, so a capture past its claim can leave other claims' authorizations
	// uncovered, and the caller wins Short back by cutting grants; a claim cutting one tells what is still short, on
	// every profile it touched, so a cut meeting several shortfalls is counted against each.
	Short map[string]float64 `json:",omitempty"`
	// Ends is when the window a claim counts in ends, for each recurring profile it claimed on, by profile ID: use
	// reported after it occurred partly in the next window, so the caller posts the part that occurred after Ends
	// there and the rest in this one (RFC 4006 Tariff-Change-Usage: units before and after a change are told apart).
	Ends map[string]time.Time `json:",omitempty"`
	// Seq orders what commits did on a resource: a commit applied after another on any of the same resources has a
	// higher Seq, also across a restart, so a caller holding results that came back out of order keeps the latest
	// (every step of one commit has the same). A repeat answered from its record tells the Seq it had.
	Seq uint64 `json:",omitempty"`
}

// check refuses a step that cannot be applied, before anything is locked.
func (s *AllowanceStep) check() error {
	switch s.Op {
	case AllowanceClaim, AllowanceCapture, AllowanceFinal:
		if len(s.UnitsOf) == 0 {
			return utils.NewErrMandatoryIeMissing("UnitsOf")
		}
	case AllowanceRelease:
	default:
		return fmt.Errorf("%w: allowance step %q", utils.ErrInvalidAmount, s.Op)
	}
	if len(s.Expect) != 0 && s.Op != AllowanceCapture && s.Op != AllowanceFinal {
		return fmt.Errorf("%w: only a capture expects a posted total, not a %s", utils.ErrInvalidAmount, s.Op)
	}
	if s.Optional && s.Op != AllowanceClaim {
		return fmt.Errorf("%w: only a claim is optional, not a %s", utils.ErrInvalidAmount, s.Op)
	}
	if s.Admitted && s.Op != AllowanceClaim {
		return fmt.Errorf("%w: only a claim is admitted, not a %s", utils.ErrInvalidAmount, s.Op)
	}
	if s.Granted != 0 && (!s.Admitted || s.UpTo == 0 || s.Granted < 0 || s.Granted > s.UpTo ||
		wholeUnits(map[string]float64{"Granted": s.Granted}) != nil) {
		return fmt.Errorf("%w: Granted %v is the whole quantity, at most UpTo, an admitted UpTo claim granted",
			utils.ErrInvalidAmount, s.Granted)
	}
	if len(s.Covered) != 0 {
		if s.Op == AllowanceRelease {
			return fmt.Errorf("%w: a release covers nothing", utils.ErrInvalidAmount)
		}
		if err := wholeUnits(s.Covered); err != nil {
			return err
		}
		for id, units := range s.Covered {
			if units < 0 {
				return fmt.Errorf("%w: covered units %v for resource %s", utils.ErrInvalidAmount, units, id)
			}
		}
	}
	if len(s.Blocks) != 0 && (s.Op != AllowanceClaim || s.UpTo == 0) {
		return fmt.Errorf("%w: only an UpTo claim counts in blocks", utils.ErrInvalidAmount)
	}
	for id, b := range s.Blocks {
		if err := wholeUnits(map[string]float64{"First": b.First, "Every": b.Every, "Done": b.Done}); err != nil ||
			b.First < 0 || b.Every < 0 || b.Done < 0 {
			return fmt.Errorf("%w: blocks %+v for resource %s", utils.ErrInvalidAmount, b, id)
		}
	}
	if s.UsageID == utils.EmptyString || len(s.ProfileIDs) == 0 {
		return utils.NewErrMandatoryIeMissing("UsageID", "ProfileIDs")
	}
	if s.UpTo != 0 {
		if s.Op != AllowanceClaim {
			return fmt.Errorf("%w: only a claim takes up to a quantity, not a %s", utils.ErrInvalidAmount, s.Op)
		}
		if err := wholeUnits(map[string]float64{"UpTo": s.UpTo}); err != nil || s.UpTo < 0 {
			return fmt.Errorf("%w: UpTo %v is not a whole quantity above zero", utils.ErrInvalidAmount, s.UpTo)
		}
		for id, f := range s.UnitsOf {
			if math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
				return fmt.Errorf("%w: units per quantity %v for resource %s", utils.ErrInvalidAmount, f, id)
			}
		}
		return nil
	}
	return wholeUnits(s.UnitsOf)
}

// content is the step as its debit's money record hash covers it: a repeat of the key with another step is refused.
func (s *AllowanceStep) content() []string {
	ids := slices.Sorted(slices.Values(s.ProfileIDs))
	out := []string{"allowance", s.Op, s.UsageID, strconv.FormatBool(s.Optional)}
	if s.UpTo != 0 {
		out = append(out, "upto", strconv.FormatFloat(s.UpTo, 'g', -1, 64))
	}
	if s.Shortfall {
		out = append(out, "shortfall")
	}
	if !s.Time.IsZero() {
		out = append(out, s.Time.UTC().Format(time.RFC3339Nano))
	}
	for _, id := range ids {
		out = append(out, id, strconv.FormatFloat(s.UnitsOf[id], 'g', -1, 64))
	}
	out = append(out, "labels")
	out = append(out, slices.Sorted(slices.Values(s.Labels))...)
	for _, id := range slices.Sorted(maps.Keys(s.Expect)) {
		out = append(out, "expect", id, strconv.FormatFloat(s.Expect[id], 'g', -1, 64))
	}
	return out
}

// allowanceS is the ResourceS allowance steps run on, set when ResourceS starts.
var (
	allowanceS   *ResourceService
	allowanceSMu sync.RWMutex
)

// SetAllowanceService makes rS the ResourceS DebitAmount's allowance steps run on (nil: none, steps are refused).
func SetAllowanceService(rS *ResourceService) {
	allowanceSMu.Lock()
	allowanceS = rS
	allowanceSMu.Unlock()
}

func allowanceService() *ResourceService {
	allowanceSMu.RLock()
	defer allowanceSMu.RUnlock()
	return allowanceS
}

// lockAllowances locks what the steps take and returns each step's resources and what unlocks them all
// (lockAllowanceSets for one set of steps).
func lockAllowances(tnt string, steps []*AllowanceStep) ([]Resources, func(), error) {
	per, errs, unlock, err := lockAllowanceSets([]allowanceSet{{tnt: tnt, steps: steps}})
	if err == nil {
		err = errs[0]
	}
	if err != nil {
		if unlock != nil {
			unlock()
		}
		return nil, nil, err
	}
	return per[0], unlock, nil
}

// allowanceSet is the allowance steps of one debit, in its tenant.
type allowanceSet struct {
	tnt   string
	steps []*AllowanceStep
}

// lockAllowanceSets locks what the steps of every set take, once for all of them, and returns each set's resources
// per step, each set's own refusal (a set refused takes nothing and fails alone) and what unlocks them all. Profiles
// are locked first, in sorted order, then the resources, distinct, in sorted order: a capture in a past window and a
// claim in the current one take one profile twice, and every resource is locked only under its profile's lock, as
// ResourceS's own matching does, so no two requests wait on each other. The debits of one batch (runDebitBatch) take
// their allowances together: a debit holding its tree's shared allowances while it waits for its batch would let no
// other debit of the tree into the batch. err is a failure of the whole, nothing then held.
func lockAllowanceSets(sets []allowanceSet) (per [][]Resources, errs []error, unlock func(), err error) {
	rS := allowanceService()
	if rS == nil {
		return nil, nil, nil, fmt.Errorf("%w: no ResourceS for an allowance step", utils.ErrNotImplemented)
	}
	var keys []string
	for _, set := range sets {
		for _, s := range set.steps {
			for _, id := range s.ProfileIDs {
				keys = append(keys, resourceProfileLockKey(set.tnt, id))
			}
		}
	}
	keys = slices.Compact(slices.Sorted(slices.Values(keys)))
	profiles := make(map[string]*ResourceProfile, len(keys)) // by lock key
	var held Resources
	// one lock reference for all the profiles and one for all the resources (each in sorted order): a reference per
	// item cost a UUID, a timer and a map entry each, a debit taking about twenty
	timeout := config.CgrConfig().GeneralCfg().LockingTimeout
	profilesLk := guardian.Guardian.GuardIDs("", timeout, keys...)
	var resourcesLk string
	unlock = func() {
		// the references are released once, after the items stop naming them (each item is unlocked while its lock
		// is still ours: once released, another request may set its own)
		for _, r := range held {
			r.lkID = utils.EmptyString
		}
		if resourcesLk != utils.EmptyString {
			guardian.Guardian.UnguardIDs(resourcesLk)
		}
		for _, p := range profiles {
			p.lkID = utils.EmptyString
		}
		guardian.Guardian.UnguardIDs(profilesLk)
	}
	type want struct {
		p  *ResourceProfile
		at *time.Time
	}
	errs = make([]error, len(sets))
	ats := make([][]*time.Time, len(sets))  // each step's time
	rIDsOf := make([][][]string, len(sets)) // each step's resource lock keys, by profile
	wants := make(map[string]want)          // by resource lock key
	for i, set := range sets {
		ats[i] = make([]*time.Time, len(set.steps))
		rIDsOf[i] = make([][]string, len(set.steps))
		setWants := make(map[string]want)
		for j, s := range set.steps {
			at := stepTime(s)
			ats[i][j] = at
			evNm := utils.MapStorage{utils.MetaReq: s.Event}
			for _, id := range s.ProfileIDs {
				key := resourceProfileLockKey(set.tnt, id)
				p, ok := profiles[key]
				if !ok {
					if p, err = rS.dm.GetResourceProfile(set.tnt, id, true, true, utils.NonTransactional); err != nil {
						errs[i] = fmt.Errorf("resource profile %s of %s: %w", id, set.tnt, err)
						break
					}
					p.lock(profilesLk)
					profiles[key] = p
				}
				if p.ActivationInterval != nil && !p.ActivationInterval.IsActiveAtTime(*at) {
					errs[i] = fmt.Errorf("resource profile %s of %s is not active then: %w", id, set.tnt,
						utils.ErrNotFound)
					break
				}
				if pass, err := rS.filterS.Pass(set.tnt, p.FilterIDs, evNm); err != nil {
					errs[i] = err
					break
				} else if !pass {
					errs[i] = fmt.Errorf("resource profile %s of %s does not match the step: %w", id, set.tnt,
						utils.ErrNotFound)
					break
				}
				rID, err := resourceIDAt(p, *at)
				if err != nil {
					errs[i] = err
					break
				}
				rKey := resourceLockKey(set.tnt, rID)
				rIDsOf[i][j] = append(rIDsOf[i][j], rKey)
				setWants[rKey] = want{p: p, at: at}
			}
			if errs[i] != nil {
				break
			}
		}
		if errs[i] == nil {
			for k, w := range setWants {
				if _, has := wants[k]; !has {
					wants[k] = w
				}
			}
		}
	}
	err = nil
	resKeys := slices.Sorted(maps.Keys(wants)) // its own: the guardian keeps the slice a reference locked
	resourcesLk = guardian.Guardian.GuardIDs("", timeout, resKeys...)
	byKey := make(map[string]*Resource, len(wants))
	for _, k := range resKeys {
		r, err := rS.takeResource(wants[k].p, wants[k].at, nil, resourcesLk)
		if err != nil {
			unlock()
			return nil, nil, nil, err
		}
		held = append(held, r)
		byKey[k] = r
	}
	per = make([][]Resources, len(sets))
	for i, set := range sets {
		if errs[i] != nil {
			continue
		}
		per[i] = make([]Resources, len(set.steps))
		for j := range set.steps {
			for _, k := range rIDsOf[i][j] {
				per[i][j] = append(per[i][j], byKey[k])
			}
			per[i][j].Sort()
		}
	}
	return per, errs, unlock, nil
}

// stepTime is when a step happens: its Time, or now.
func stepTime(s *AllowanceStep) *time.Time {
	if s.Time.IsZero() {
		now := time.Now()
		return &now
	}
	at := s.Time
	return &at
}

// windowEnds is when the window holding at ends for each recurring profile of rs, by profile ID; nil for none.
func (rs Resources) windowEnds(at time.Time) (map[string]time.Time, error) {
	var ends map[string]time.Time
	for _, r := range rs {
		if r.rPrf.Recurrence == nil {
			continue
		}
		per, err := r.rPrf.Recurrence.period()
		if err != nil {
			return nil, fmt.Errorf("resource profile %s: %w", r.rPrf.TenantID(), err)
		}
		if ends == nil {
			ends = make(map[string]time.Time, len(rs))
		}
		_, ends[r.rPrf.ID] = per.at(at)
	}
	return ends, nil
}

// resourceIDAt is the ID of the resource profile p counts in at at: its own, or its window's.
func resourceIDAt(p *ResourceProfile, at time.Time) (string, error) {
	if p.Recurrence == nil {
		return p.ID, nil
	}
	per, err := p.Recurrence.period()
	if err != nil {
		return "", fmt.Errorf("resource profile %s: %w", p.TenantID(), err)
	}
	start, _ := per.at(at)
	return windowID(p.ID, start), nil
}

// allowanceSeq numbers the commits that applied allowance steps, while their resources are locked. It starts at the
// wall clock in nanoseconds, so a restarted engine numbers after every commit of the one before it (no engine
// commits once a nanosecond).
var allowanceSeq = func() *atomic.Uint64 {
	var n atomic.Uint64
	n.Store(uint64(time.Now().UnixNano()))
	return &n
}()

// applyAllowances applies the steps in order to their locked resources, a ledger resource's limit being the
// spendable credit of its account (spendable, by tenant:account; own is the debit's own account), and returns what each did, the resources they changed, and what undoes them all. An Optional claim without room is
// told as refused and changes nothing; any other failure undoes the steps applied before it.
func applyAllowances(per []Resources, steps []*AllowanceStep, tnt, own string,
	spendable map[string]float64) ([]*AllowanceDone, Resources, func(), error) {
	var undos []func()
	undo := func() {
		for i := len(undos) - 1; i >= 0; i-- {
			undos[i]()
		}
	}
	var changed Resources
	done := make([]*AllowanceDone, len(steps))
	for i, s := range steps {
		d, u, err := applyStep(per[i], s, tnt, own, spendable)
		if errors.Is(err, utils.ErrResourceUnavailable) && s.Optional {
			var full *unavailable
			errors.As(err, &full)
			done[i] = &AllowanceDone{Refused: true, Message: full.profileID()}
			continue
		}
		if err != nil {
			undo()
			return nil, nil, nil, err
		}
		done[i], undos = d, append(undos, u)
	}
	seq := allowanceSeq.Add(1)
	for _, d := range done {
		d.Seq = seq
	}
	// only what the steps left unstored is written with the money (Resource.Changed): a step that took a
	// resource without changing it (a capture of 0 units) writes nothing of it
	for _, rs := range per {
		for _, r := range rs {
			if r.unstored() && !slices.Contains(changed, r) {
				changed = append(changed, r)
			}
		}
	}
	return done, changed, undo, nil
}

// unavailable refuses a claim for room, naming the resource profile without it (A1: one refusal refuses the claim
// and names the allowance). It is utils.ErrResourceUnavailable.
type unavailable struct{ id string }

func (u *unavailable) Error() string { return utils.ErrResourceUnavailable.Error() + ": " + u.id }
func (u *unavailable) Unwrap() error { return utils.ErrResourceUnavailable }

func (u *unavailable) profileID() string {
	if u == nil {
		return utils.EmptyString
	}
	return u.id
}

// applyStep applies one step to its locked resources rs, a ledger resource's limit being its account's spendable.
func applyStep(rs Resources, s *AllowanceStep, tnt, own string, spendable map[string]float64) (*AllowanceDone,
	func(), error) {
	for _, r := range rs {
		if r.rPrf.Ledger {
			acc := own
			if r.rPrf.LedgerAccount != utils.EmptyString {
				acc = utils.ConcatenatedKey(tnt, r.rPrf.LedgerAccount)
			}
			limit, debited := spendable[acc]
			if !debited {
				for _, r := range rs {
					r.ledgerLimit = nil
				}
				return nil, nil, fmt.Errorf("%w: ledger resource %s holds account %s, which the debit does not debit",
					utils.ErrInvalidAmount, r.rPrf.TenantID(), acc)
			}
			r.ledgerLimit = &limit
		}
		if (s.Op == AllowanceClaim || s.Op == AllowanceFinal) && s.TTL != nil && *s.TTL != 0 {
			r.ttl = s.TTL
		}
	}
	defer func() {
		for _, r := range rs {
			r.ledgerLimit = nil
		}
	}()
	switch s.Op {
	case AllowanceClaim:
		restore := rs.keepUsage(s.UsageID)
		var uncover []func()   // a refused claim leaves the usages as they were, Covered too
		for _, r := range rs { // what was reported used stays held: the claim replaces only the authorization
			if ru := r.Usages[s.UsageID]; ru != nil && s.Covered[r.rPrf.ID] > ru.Covered {
				raised := *ru
				raised.Covered = s.Covered[r.rPrf.ID]
				r.Usages[s.UsageID] = &raised
				uncover = append(uncover, func() { r.Usages[s.UsageID] = ru })
			}
		}
		refused := func(err error) (*AllowanceDone, func(), error) {
			for _, u := range uncover {
				u()
			}
			return nil, nil, err
		}
		var labels utils.StringSet
		if s.Labels != nil {
			labels = utils.NewStringSet(s.Labels)
		}
		unitsOf, granted, given := s.UnitsOf, 0.0, 0.0
		if s.UpTo != 0 {
			var err error
			if s.Admitted {
				granted = s.Granted
				if s.Shortfall {
					granted, given = rs.shrunk(s.UsageID, s.UnitsOf, s.Blocks, s.Granted)
				}
			} else if granted, err = rs.largestFit(s.UsageID, s.UnitsOf, s.Blocks, s.UpTo, labels); err != nil {
				return refused(err)
			}
			unitsOf = make(map[string]float64, len(s.UnitsOf))
			for id, f := range s.UnitsOf {
				unitsOf[id] = math.Ceil(s.Blocks[id].counted(granted) * f)
			}
		}
		allowed := labels
		if s.Admitted { // past its limit, a resource only tells (when labelled)
			allowed = utils.NewStringSet(s.ProfileIDs)
		}
		ends, err := rs.windowEnds(*stepTime(s))
		if err != nil {
			return refused(err)
		}
		msg, err := rs.allocateEach(&ResourceUsage{Tenant: tnt, ID: s.UsageID}, unitsOf, false, allowed)
		if err == utils.ErrResourceUnavailable {
			return refused(&unavailable{id: rs.firstFull(s.UsageID, unitsOf, labels)})
		}
		if err != nil {
			return refused(err)
		}
		switch {
		case labels == nil:
			msg = utils.EmptyString // without labels the message is the first resource's, which tells nothing
		case s.Admitted: // only the labelled resources tell
			past := strings.Split(msg, utils.FieldsSep)
			msg = strings.Join(slices.DeleteFunc(past, func(id string) bool { return !labels.Has(id) }),
				utils.FieldsSep)
		}
		free, short := rs.free() // a claim that gives room back (a cut) tells what is still short
		return &AllowanceDone{Message: msg, Granted: granted, Given: given, Free: free, Short: short, Ends: ends},
			restore, nil
	case AllowanceCapture, AllowanceFinal:
		for _, r := range rs {
			if want, has := s.Expect[r.rPrf.ID]; has && r.Posted != want {
				return nil, nil, &errPostedChanged{id: r.rPrf.ID, posted: r.Posted}
			}
		}
		excess, undo, err := rs.captureCovered(s.UsageID, s.UnitsOf, s.Covered, s.Op == AllowanceFinal)
		if err != nil {
			return nil, nil, err
		}
		held, liability := rs.held(s.UsageID)
		free, short := rs.free()
		return &AllowanceDone{Excess: excess, Posted: rs.posted(s.UnitsOf), Held: held, Liability: liability,
			Free: free, Short: short}, undo, nil
	default: // AllowanceRelease
		restore := rs.keepUsage(s.UsageID)
		for _, r := range rs {
			if _, has := r.Usages[s.UsageID]; has {
				r.clearUsage(s.UsageID) // errors only when the ID is not there
			}
		}
		free, _ := rs.free()
		return &AllowanceDone{Free: free}, restore, nil
	}
}

// spendableSteps is what the account can spend at at for category, in whole steps of the engine's rounding (general
// rounding_decimals: a credit is 10^decimals steps), the unit a Ledger resource counts in: its monetary balances
// usable then, the default one below zero counted as owed.
func spendableSteps(acc *Account, category string, at time.Time) float64 {
	var sum float64
	for _, b := range acc.getBalancesForPrefix(utils.MetaAny, category, utils.MetaMonetary, "", at) {
		sum += b.GetValue()
	}
	return math.Round(sum * math.Pow10(globalRoundingDecimals))
}
