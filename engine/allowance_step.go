// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// The operations of an AllowanceStep (doc: a claim is an authorization; captures settle against it).
const (
	AllowanceClaim   = "claim"   // hold UnitsOf on every resource, all or none
	AllowanceCapture = "capture" // post what was used against the claim, which stays open
	AllowanceFinal   = "final"   // post what was used and let the claim go
	AllowanceRelease = "release" // let the claim go, posting nothing
)

// AllowanceStep is what a DebitAmount also does to allowances (ResourceS resources) in the same atomic write as the
// money: it is applied in memory under the resources' locks and the account's, stored in the money's one script with
// the account and the money record, and undone when that write is refused. The money record keeps what it did, so a
// repeat answers the same without doing it again.
type AllowanceStep struct {
	Op         string
	UsageID    string             // the claim's id
	ProfileIDs []string           // the resource profiles it takes, all of them (no index matching)
	UnitsOf    map[string]float64 // whole units per profile ID (claim, capture, final)
	Labels     []string           // profiles that only tell when past their limit (claim)
	Time       time.Time          // picks each recurring resource's window; zero is now
	TTL        *time.Duration     // the claim's lifetime; nil is each profile's UsageTTL
	Event      map[string]any     // what the profiles' filters see
}

// AllowanceDone is what an AllowanceStep did: a claim's allocation message (the labels past their limit, joined by
// commas), and what captures posted past what the claim held, by profile ID.
type AllowanceDone struct {
	Message string             `json:",omitempty"`
	Excess  map[string]float64 `json:",omitempty"`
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
	if s.UsageID == utils.EmptyString || len(s.ProfileIDs) == 0 {
		return utils.NewErrMandatoryIeMissing("UsageID", "ProfileIDs")
	}
	return wholeUnits(s.UnitsOf)
}

// content is the step as its debit's money record hash covers it: a repeat of the key with another step is refused.
func (s *AllowanceStep) content() []string {
	ids := slices.Sorted(slices.Values(s.ProfileIDs))
	out := []string{"allowance", s.Op, s.UsageID}
	for _, id := range ids {
		out = append(out, id, strconv.FormatFloat(s.UnitsOf[id], 'g', -1, 64))
	}
	out = append(out, "labels")
	out = append(out, slices.Sorted(slices.Values(s.Labels))...)
	return out
}

// allowanceS is the ResourceS an AllowanceStep runs on, set when ResourceS starts.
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

// lockAllowances takes the step's resources, locked, as ResourceS takes them for an event naming its profiles.
func lockAllowances(tnt, key string, s *AllowanceStep) (Resources, error) {
	rS := allowanceService()
	if rS == nil {
		return nil, fmt.Errorf("%w: no ResourceS for an allowance step", utils.ErrNotImplemented)
	}
	ev := &utils.CGREvent{Tenant: tnt, ID: key, Event: s.Event,
		APIOpts: map[string]any{utils.OptsResourcesProfileIDs: s.ProfileIDs}}
	if !s.Time.IsZero() {
		at := s.Time
		ev.Time = &at
	}
	return rS.matchingResourcesForEvent(tnt, ev, s.UsageID, s.TTL)
}

// applyAllowances applies the step to its locked resources rs, a ledger resource's limit being spendable, and
// returns what it did and what undoes it.
func applyAllowances(rs Resources, s *AllowanceStep, tnt string, spendable float64) (*AllowanceDone, func(),
	error) {
	for _, r := range rs {
		if r.rPrf.Ledger {
			r.ledgerLimit = &spendable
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
		var labels utils.StringSet
		if s.Labels != nil {
			labels = utils.NewStringSet(s.Labels)
		}
		msg, err := rs.allocateEach(&ResourceUsage{Tenant: tnt, ID: s.UsageID}, s.UnitsOf, false, labels)
		if err != nil {
			return nil, nil, err
		}
		if labels == nil {
			msg = utils.EmptyString // without labels the message is the first resource's, which tells nothing
		}
		return &AllowanceDone{Message: msg}, restore, nil
	case AllowanceCapture, AllowanceFinal:
		excess, undo, err := rs.capture(s.UsageID, s.UnitsOf, s.Op == AllowanceFinal)
		if err != nil {
			return nil, nil, err
		}
		return &AllowanceDone{Excess: excess}, undo, nil
	default: // AllowanceRelease
		restore := rs.keepUsage(s.UsageID)
		for _, r := range rs {
			if _, has := r.Usages[s.UsageID]; has {
				r.clearUsage(s.UsageID) // errors only when the ID is not there
			}
		}
		return &AllowanceDone{}, restore, nil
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
