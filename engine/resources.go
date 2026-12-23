// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"fmt"
	"maps"
	"math"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/guardian"
	"github.com/cgrates/cgrates/utils"
)

// ResourceProfile represents the user configuration for the resource
type ResourceProfile struct {
	Tenant             string
	ID                 string // identifier of this resource
	FilterIDs          []string
	ActivationInterval *utils.ActivationInterval // time when this resource becomes active and expires
	UsageTTL           time.Duration             // auto-expire the usage after this duration
	Limit              float64                   // limit value
	AllocationMessage  string                    // message returned by the winning resource on allocation
	Blocker            bool                      // blocker flag to stop processing on filters matched
	Stored             bool
	Weight             float64  // Weight to sort the resources
	ThresholdIDs       []string // Thresholds to check after changing Limit
	// Recurrence, when set, counts the resource per window: an event takes the window its Time falls in (now when
	// it has none), each window a resource of its own, ID windowID(ID, start); a usage held lapses at its window's
	// end at the latest, so no claim spans two windows (RFC 8506 Validity-Time).
	Recurrence *Recurrence
	// WindowRetention is how long a window's record is kept past its end, for usage reported late; 0 keeps it.
	WindowRetention time.Duration
	// Ledger makes the resource hold claims on an account's credit: its limit is the spendable monetary balance of
	// the account a DebitAmount with an AllowanceStep debits, after that debit, in steps of the engine's rounding
	// (10^rounding_decimals a credit), and captures post nothing (the debit itself took the credit). It is claimed
	// only through such a debit (available = spendable - pending).
	Ledger bool
	// LedgerAccount is the account a Ledger resource holds claims on, one of the accounts its debit debits (the
	// debit's own or one of its Legs); empty is the debit's own account.
	LedgerAccount string
	// ByID makes the profile matched only by its ID (an allowance step, or an event naming it in
	// utils.OptsResourcesProfileIDs), never by an event's fields: it is kept in no filter index. Without it a profile
	// with no filters is in the one index entry of every unfiltered profile of its tenant, which each such profile's
	// write rewrites whole, and it is taken by every event.
	ByID bool

	lkID string // holds the reference towards guardian lock key
}

// Clone clones *ResourceProfile (lkID excluded)
func (rp *ResourceProfile) Clone() *ResourceProfile {
	if rp == nil {
		return nil
	}
	clone := &ResourceProfile{
		Tenant:            rp.Tenant,
		ID:                rp.ID,
		UsageTTL:          rp.UsageTTL,
		Limit:             rp.Limit,
		AllocationMessage: rp.AllocationMessage,
		Blocker:           rp.Blocker,
		Stored:            rp.Stored,
		Weight:            rp.Weight,
		Recurrence:        rp.Recurrence.Clone(),
		WindowRetention:   rp.WindowRetention,
		Ledger:            rp.Ledger,
		LedgerAccount:     rp.LedgerAccount,
		ByID:              rp.ByID,
	}
	if rp.FilterIDs != nil {
		clone.FilterIDs = make([]string, len(rp.FilterIDs))
		copy(clone.FilterIDs, rp.FilterIDs)
	}
	if rp.ThresholdIDs != nil {
		clone.ThresholdIDs = make([]string, len(rp.ThresholdIDs))
		copy(clone.ThresholdIDs, rp.ThresholdIDs)
	}
	if rp.ActivationInterval != nil {
		clone.ActivationInterval = rp.ActivationInterval.Clone()
	}
	return clone
}

// CacheClone returns a clone of ResourceProfile used by ltcache CacheCloner
func (rp *ResourceProfile) CacheClone() any {
	return rp.Clone()
}

// ResourceProfileWithAPIOpts is used in replicatorV1 for dispatcher
type ResourceProfileWithAPIOpts struct {
	*ResourceProfile
	APIOpts map[string]any
}

// TenantID returns unique identifier of the ResourceProfile in a multi-tenant environment
func (rp *ResourceProfile) TenantID() string {
	return utils.ConcatenatedKey(rp.Tenant, rp.ID)
}

// resourceProfileLockKey returns the ID used to lock a resourceProfile with guardian
func resourceProfileLockKey(tnt, id string) string {
	return utils.ConcatenatedKey(utils.CacheResourceProfiles, tnt, id)
}

// lock will lock the resourceProfile using guardian and store the lock within r.lkID
// if lkID is passed as argument, the lock is considered as executed
func (rp *ResourceProfile) lock(lkID string) {
	if lkID == utils.EmptyString {
		lkID = guardian.Guardian.GuardIDs("",
			config.CgrConfig().GeneralCfg().LockingTimeout,
			resourceProfileLockKey(rp.Tenant, rp.ID))
	}
	rp.lkID = lkID
}

// unlock will unlock the resourceProfile and clear rp.lkID
func (rp *ResourceProfile) unlock() {
	if rp.lkID == utils.EmptyString {
		return
	}
	tmp := rp.lkID
	rp.lkID = utils.EmptyString
	guardian.Guardian.UnguardIDs(tmp)

}

// isLocked returns the locks status of this resourceProfile
func (rp *ResourceProfile) isLocked() bool {
	return rp.lkID != utils.EmptyString
}

// ResourceUsage represents an usage counted
type ResourceUsage struct {
	Tenant     string
	ID         string // Unique identifier of this ResourceUsage, Eg: FreeSWITCH UUID
	ExpiryTime time.Time
	Units      float64 // Number of units used
	// Covered is what the claim's holder reported used so far, in units (cumulative: a lower one changes nothing),
	// and Captured what captures posted against the claim: Covered past Captured is the claim's liability, used and
	// not posted yet, which a claim again keeps (RFC 8506 update: the used part is settled, never freed); the rest
	// of Units is authorization, what is permitted and not used. Settling is a claim its final let go of all but
	// its liability: it goes once that is posted.
	Covered  float64 `json:",omitempty"`
	Captured float64 `json:",omitempty"`
	Settling bool    `json:",omitempty"`
}

// liability is what the claim holds for use reported and not posted yet. Use reported past what the claim was
// authorized is liability too: consumption is never refused, so it is held whole (a capture raises Units to it) and
// leaves the room that much smaller for the next claim.
func (ru *ResourceUsage) liability() float64 {
	if ru == nil {
		return 0
	}
	return math.Max(ru.Covered-ru.Captured, 0)
}

// TenantID returns the concatenated key between tenant and ID
func (ru *ResourceUsage) TenantID() string {
	return utils.ConcatenatedKey(ru.Tenant, ru.ID)
}

// isActive checks ExpiryTime at some time
func (ru *ResourceUsage) isActive(atTime time.Time) bool {
	return ru.ExpiryTime.IsZero() || ru.ExpiryTime.Sub(atTime) > 0
}

// Clone duplicates ru
func (ru *ResourceUsage) Clone() (cln *ResourceUsage) {
	if ru == nil {
		return nil
	}
	cln = new(ResourceUsage)
	*cln = *ru
	return
}

// Resource represents a resource in the system
// not thread safe, needs locking at process level
type Resource struct {
	Tenant string
	ID     string
	Usages map[string]*ResourceUsage
	// Posted is what captures consumed for good, apart from what the usages still hold: a usage is pending, a
	// capture moves what was used from it to Posted (TigerBeetle debits_pending / debits_posted). Leases (lines)
	// are only ever released, so theirs stays 0.
	Posted float64
	TTLIdx []string         // holds ordered list of ResourceIDs based on their TTL, empty if feature is disableda
	lkID   string           // ID of the lock used when matching the resource
	ttl    *time.Duration   // time to leave for this resource, picked up on each Resource initialization out of config
	tUsage *float64         // sum of all usages
	dirty  *bool            // the usages were modified, needs save, *bool so we only save if enabled in config
	rPrf   *ResourceProfile // for ordering purposes
	// changed holds the IDs of the usages recorded or cleared since the resource was last loaded or stored, so a
	// store that keeps each usage on its own writes only those; nil when that is not known: everything is written
	changed map[string]bool
	// headChanged is whether Posted changed since the resource was loaded or stored: its head is written only then.
	// expiresAt is the expiry the store's copy has (zero: none known), so an unchanged one is not set again.
	headChanged bool
	expiresAt   time.Time
	// windowEnd is when the window this resource counts ends (ResourceProfile.Recurrence), zero for no window: a
	// usage recorded lapses then at the latest. keepUntil is when its record may go (WindowRetention), zero: kept.
	windowEnd, keepUntil time.Time
	// ledgerLimit is a Ledger resource's limit for the debit that holds it locked; nil outside one.
	ledgerLimit *float64
}

// touch records that the usage with id was recorded or cleared. Past twice the usages held (a resource not stored
// for long), writing them all costs less than keeping track: the changes become unknown.
func (r *Resource) touch(id string) {
	if r.changed == nil {
		return
	}
	r.changed[id] = true
	if len(r.changed) > 2*len(r.Usages)+16 {
		r.changed = nil
	}
}

// Changed is what changed since the resource was loaded or stored: the IDs of the usages recorded or cleared, and
// whether only those changed (false: everything is to be written).
func (r *Resource) Changed() (ids []string, known bool) {
	if r.changed == nil {
		return nil, false
	}
	for id := range r.changed {
		ids = append(ids, id)
	}
	return ids, true
}

// Stored marks the resource as written as it is: what changes next is all a store needs to write.
func (r *Resource) Stored() {
	r.changed, r.headChanged, r.expiresAt = map[string]bool{}, false, r.keepUntil
}

// unstored is whether the resource holds anything its store's copy does not: a usage recorded or cleared, its
// Posted, its expiry, or changes not known.
func (r *Resource) unstored() bool {
	return r.changed == nil || len(r.changed) != 0 || r.headChanged || r.expiryUnstored()
}

// expiryUnstored is whether the store's copy lacks the resource's expiry.
func (r *Resource) expiryUnstored() bool {
	return !r.keepUntil.IsZero() && !r.keepUntil.Equal(r.expiresAt)
}

// Clone clones *Resource (lkID excluded)
func (r *Resource) Clone() *Resource {
	if r == nil {
		return nil
	}
	clone := &Resource{
		Tenant:    r.Tenant,
		ID:        r.ID,
		Posted:    r.Posted,
		windowEnd: r.windowEnd,
		keepUntil: r.keepUntil,
	}
	if r.Usages != nil {
		clone.Usages = make(map[string]*ResourceUsage, len(r.Usages))
		for key, usage := range r.Usages {
			clone.Usages[key] = usage.Clone()
		}
	}
	if r.TTLIdx != nil {
		clone.TTLIdx = make([]string, len(r.TTLIdx))
		copy(clone.TTLIdx, r.TTLIdx)
	}
	if r.ttl != nil {
		ttlCopy := *r.ttl
		clone.ttl = &ttlCopy
	}
	if r.tUsage != nil {
		tUsageCopy := *r.tUsage
		clone.tUsage = &tUsageCopy
	}
	if r.dirty != nil {
		dirtyCopy := *r.dirty
		clone.dirty = &dirtyCopy
	}
	if r.rPrf != nil {
		clone.rPrf = r.rPrf.Clone()
	}
	if r.changed != nil {
		clone.changed = maps.Clone(r.changed)
	}
	clone.headChanged, clone.expiresAt = r.headChanged, r.expiresAt
	return clone
}

// CacheClone returns a clone of ActionPlan used by ltcache CacheCloner
func (apl *Resource) CacheClone() any {
	return apl.Clone()
}

// resourceLockKey returns the ID used to lock a resource with guardian
func resourceLockKey(tnt, id string) string {
	return utils.ConcatenatedKey(utils.CacheResources, tnt, id)
}

// lock will lock the resource using guardian and store the lock within r.lkID
// if lkID is passed as argument, the lock is considered as executed
func (r *Resource) lock(lkID string) {
	if lkID == utils.EmptyString {
		lkID = guardian.Guardian.GuardIDs("",
			config.CgrConfig().GeneralCfg().LockingTimeout,
			resourceLockKey(r.Tenant, r.ID))
	}
	r.lkID = lkID
}

// unlock will unlock the resource and clear r.lkID
func (r *Resource) unlock() {
	if r.lkID == utils.EmptyString {
		return
	}
	tmp := r.lkID
	r.lkID = utils.EmptyString
	guardian.Guardian.UnguardIDs(tmp)
}

// isLocked returns the locks status of this resource
func (r *Resource) isLocked() bool {
	return r.lkID != utils.EmptyString
}

// ResourceWithAPIOpts is used in replicatorV1 for dispatcher
type ResourceWithAPIOpts struct {
	*Resource
	APIOpts map[string]any
}

// TenantID returns the unique ID in a multi-tenant environment
func (r *Resource) TenantID() string {
	return utils.ConcatenatedKey(r.Tenant, r.ID)
}

// removeExpiredUnits removes units which are expired from the resource
func (r *Resource) removeExpiredUnits() {
	var firstActive int
	for _, rID := range r.TTLIdx {
		if r, has := r.Usages[rID]; has && r.isActive(time.Now()) {
			break
		}
		firstActive++
	}
	if firstActive == 0 {
		return
	}
	for _, rID := range r.TTLIdx[:firstActive] {
		ru, has := r.Usages[rID]
		if !has {
			continue
		}
		delete(r.Usages, rID)
		r.touch(rID)
		if r.tUsage != nil { //  total usage was not yet calculated so we do not need to update it
			*r.tUsage -= ru.Units
			if *r.tUsage < 0 { // something went wrong
				utils.Logger.Warning(
					fmt.Sprintf("resetting total usage for resourceID: %s, usage smaller than 0: %f", r.ID, *r.tUsage))
				r.tUsage = nil
			}
		}
	}
	r.TTLIdx = r.TTLIdx[firstActive:]
	r.tUsage = nil
}

// TotalUsage returns what the resource has taken: the units its usages hold and what was posted.
// Exported to be used in FilterS
func (r *Resource) TotalUsage() float64 {
	if r.tUsage == nil {
		var tu float64
		for _, ru := range r.Usages {
			tu += ru.Units
		}
		r.tUsage = &tu
	}
	return *r.tUsage + r.Posted
}

// Available returns the available number of units
// Exported method to be used by filterS
func (r *ResourceWithConfig) Available() float64 {
	return r.Config.Limit - r.TotalUsage()
}

// recordUsage records a new usage
func (r *Resource) recordUsage(ru *ResourceUsage) (err error) {
	if _, hasID := r.Usages[ru.ID]; hasID {
		return fmt.Errorf("duplicate resource usage with id: %s", ru.TenantID())
	}
	if r.ttl != nil && *r.ttl != -1 {
		if *r.ttl == 0 {
			return // no recording for ttl of 0
		}
		ru = ru.Clone() // don't influence the initial ru
		ru.ExpiryTime = time.Now().Add(*r.ttl)
	}
	if !r.windowEnd.IsZero() && (ru.ExpiryTime.IsZero() || ru.ExpiryTime.After(r.windowEnd)) {
		ru = ru.Clone()
		ru.ExpiryTime = r.windowEnd
	}
	r.putUsage(ru)
	return
}

// putUsage holds ru as it is, its expiry included.
func (r *Resource) putUsage(ru *ResourceUsage) {
	r.Usages[ru.ID] = ru
	r.touch(ru.ID)
	if r.tUsage != nil {
		*r.tUsage += ru.Units
	}
	if !ru.ExpiryTime.IsZero() {
		// kept in expiry order: usages may carry their own ttl (OptsResourcesUsageTTL), so one recorded later can
		// lapse sooner, and removeExpiredUnits stops at the first one still active
		at := sort.Search(len(r.TTLIdx), func(i int) bool {
			u, has := r.Usages[r.TTLIdx[i]]
			return has && u.ExpiryTime.After(ru.ExpiryTime)
		})
		r.TTLIdx = slices.Insert(r.TTLIdx, at, ru.ID)
	}
}

// clearUsage clears the usage for an ID
func (r *Resource) clearUsage(ruID string) (err error) {
	ru, hasIt := r.Usages[ruID]
	if !hasIt {
		return fmt.Errorf("cannot find usage record with id: %s", ruID)
	}
	if !ru.ExpiryTime.IsZero() {
		for i, ruIDIdx := range r.TTLIdx {
			if ruIDIdx == ruID {
				r.TTLIdx = append(r.TTLIdx[:i], r.TTLIdx[i+1:]...)
				break
			}
		}
	}
	if r.tUsage != nil {
		*r.tUsage -= ru.Units
	}
	delete(r.Usages, ruID)
	r.touch(ruID)
	return
}

// Resources is an orderable list of Resources based on Weight
type Resources []*Resource

// Sort sorts based on Weight
func (rs Resources) Sort() {
	sort.Slice(rs, func(i, j int) bool { return rs[i].rPrf.Weight > rs[j].rPrf.Weight })
}

// unlock will unlock resources part of this slice
func (rs Resources) unlock() {
	for _, r := range rs {
		r.unlock()
		if r.rPrf != nil {
			r.rPrf.unlock()
		}
	}
}

// recordUsage will record the usage in all the resource limits, failing back on errors
func (rs Resources) recordUsage(ru *ResourceUsage) (err error) {
	var nonReservedIdx int // index of first resource not reserved
	for _, r := range rs {
		if err = r.recordUsage(ru); err != nil {
			utils.Logger.Warning(fmt.Sprintf("<%s>cannot record usage, err: %s", utils.ResourceS, err.Error()))
			break
		}
		nonReservedIdx++
	}
	if err != nil {
		for _, r := range rs[:nonReservedIdx] {
			if errClear := r.clearUsage(ru.ID); errClear != nil {
				utils.Logger.Warning(fmt.Sprintf("<%s> cannot clear usage, err: %s", utils.ResourceS, errClear.Error()))
			} // best effort
		}
	}
	return
}

// clearUsage gives back the units to the pool
func (rs Resources) clearUsage(ruTntID string) (err error) {
	for _, r := range rs {
		if errClear := r.clearUsage(ruTntID); errClear != nil &&
			r.ttl != nil && *r.ttl != 0 { // we only consider not found error in case of ttl different than 0
			utils.Logger.Warning(fmt.Sprintf("<%s>, clear ruID: %s, err: %s", utils.ResourceS, ruTntID, errClear.Error()))
			err = errClear
		}
	}
	return
}

// allocateResource attempts allocating resources for a *ResourceUsage
// simulates on dryRun
// returns utils.ErrResourceUnavailable if allocation is not possible
func (rs Resources) allocateResource(ru *ResourceUsage, dryRun bool) (alcMessage string, err error) {
	if len(rs) == 0 {
		return "", utils.ErrResourceUnavailable
	}
	// Simulate resource usage
	for _, r := range rs {
		r.removeExpiredUnits()
		if _, hasID := r.Usages[ru.ID]; hasID && !dryRun { // update
			r.clearUsage(ru.ID) // clearUsage returns error only when ru.ID does not exist in the Usages map
		}
		if r.rPrf == nil {
			err = fmt.Errorf("empty configuration for resourceID: %s", r.TenantID())
			return
		}
		if alcMessage == utils.EmptyString &&
			(r.rPrf.Limit >= r.TotalUsage()+ru.Units || r.rPrf.Limit == -1) {
			alcMessage = utils.FirstNonEmpty(r.rPrf.AllocationMessage, r.rPrf.ID)
		}
	}
	if alcMessage == "" {
		err = utils.ErrResourceUnavailable
		return
	}
	if dryRun {
		return
	}
	rs.recordUsage(ru) // recordUsage returns error only when ru.ID already exists in the Usages map
	return
}

// allocateAll allocates as allocateResource does, but only when every matching resource has room for the units
// (OptsResourcesAllMatched): a resource nested in another, such as an account's lines within its parent's, is
// refused when either is full. A usage the resources hold already under the same ID is counted out first, so asking
// again for the same allocation is not refused for its own units. Resources named in labels (OptsResourcesLabels)
// need no room: with labels, the answer is the IDs of those past their limit with the units, joined by commas.
func (rs Resources) allocateAll(ru *ResourceUsage, dryRun bool, labels utils.StringSet) (string, error) {
	var past []string
	for _, r := range rs {
		r.removeExpiredUnits()
		if r.rPrf == nil {
			return "", fmt.Errorf("empty configuration for resourceID: %s", r.TenantID())
		}
		used := r.TotalUsage()
		if own, has := r.Usages[ru.ID]; has {
			used -= own.Units
		}
		if r.rPrf.Limit != -1 && r.rPrf.Limit < used+ru.Units {
			if !labels.Has(r.rPrf.ID) {
				return "", utils.ErrResourceUnavailable
			}
			past = append(past, r.rPrf.ID)
		}
	}
	msg, err := rs.allocateResource(ru, dryRun)
	if err != nil || labels == nil {
		return msg, err
	}
	slices.Sort(past)
	return strings.Join(past, utils.FieldsSep), nil
}

// allocator is how the event's options allocate: on the first resource with room, or on all of them
// (OptsResourcesAllMatched) with the labels the options name (OptsResourcesLabels).
func (rs Resources) allocator(args *utils.CGREvent, allMatched bool) (func(*ResourceUsage, bool) (string, error),
	error) {
	all, err := utils.GetBoolOpts(args, allMatched, utils.OptsResourcesAllMatched)
	if err != nil {
		return nil, err
	}
	labels, err := utils.GetStringSliceOpts(args, nil, utils.OptsResourcesLabels)
	if err != nil {
		return nil, err
	}
	unitsOf, err := utils.GetFloat64MapOpts(args, utils.OptsResourcesUnitsOf)
	if err != nil {
		return nil, err
	}
	if err = wholeUnits(unitsOf); err != nil {
		return nil, err
	}
	for _, r := range rs {
		if r.rPrf != nil && r.rPrf.Ledger && (unitsOf == nil || r.ledgerLimit == nil) {
			return nil, fmt.Errorf("resource %s holds credit: it is claimed with its account's debit", r.rPrf.ID)
		}
	}
	if !all {
		if len(labels) != 0 {
			return nil, fmt.Errorf("%s needs %s", utils.OptsResourcesLabels, utils.OptsResourcesAllMatched)
		}
		if unitsOf != nil {
			return nil, fmt.Errorf("%s needs %s", utils.OptsResourcesUnitsOf, utils.OptsResourcesAllMatched)
		}
		return rs.allocateResource, nil
	}
	var set utils.StringSet
	if labels != nil {
		set = utils.NewStringSet(labels)
	}
	if unitsOf != nil {
		return func(ru *ResourceUsage, dryRun bool) (string, error) {
			return rs.allocateEach(ru, unitsOf, dryRun, set)
		}, nil
	}
	return func(ru *ResourceUsage, dryRun bool) (string, error) { return rs.allocateAll(ru, dryRun, set) }, nil
}

// allocateEach allocates as allocateAll does, each resource taking its own units (unitsOf, by profile ID) under the
// usage's ID: every resource is checked before any is written, and a resource unitsOf does not name refuses the
// allocation. A usage a resource holds already under the same ID is counted out and replaced.
func (rs Resources) allocateEach(ru *ResourceUsage, unitsOf map[string]float64, dryRun bool,
	labels utils.StringSet) (string, error) {
	if len(rs) == 0 {
		return "", utils.ErrResourceUnavailable
	}
	var past []string
	for _, r := range rs {
		r.removeExpiredUnits()
		if r.rPrf == nil {
			return "", fmt.Errorf("empty configuration for resourceID: %s", r.TenantID())
		}
		units, ok := unitsOf[r.rPrf.ID]
		if !ok {
			return "", fmt.Errorf("%s names no units for resource %s", utils.OptsResourcesUnitsOf, r.rPrf.ID)
		}
		if units < 0 {
			return "", fmt.Errorf("%s: negative units %v for resource %s", utils.OptsResourcesUnitsOf, units,
				r.rPrf.ID)
		}
		used := r.TotalUsage()
		if own, has := r.Usages[ru.ID]; has {
			used -= own.Units - own.liability() // the liability stays held: only the authorization is replaced
		}
		limit := r.rPrf.Limit
		if r.rPrf.Ledger {
			if r.ledgerLimit == nil {
				return "", fmt.Errorf("resource %s holds credit: it is claimed with its account's debit", r.rPrf.ID)
			}
			limit = *r.ledgerLimit
		}
		if limit != -1 && limit < used+units {
			if !labels.Has(r.rPrf.ID) {
				return "", utils.ErrResourceUnavailable
			}
			past = append(past, r.rPrf.ID)
		}
	}
	msg := utils.FirstNonEmpty(rs[0].rPrf.AllocationMessage, rs[0].rPrf.ID)
	if labels != nil {
		slices.Sort(past)
		msg = strings.Join(past, utils.FieldsSep)
	}
	if dryRun {
		return msg, nil
	}
	for i, r := range rs {
		own := ru.Clone()
		own.Units = unitsOf[r.rPrf.ID]
		if was, has := r.Usages[ru.ID]; has {
			own.Units += was.liability()
			own.Covered, own.Captured = was.Covered, was.Captured
			r.clearUsage(ru.ID) // errors only when the ID is not there
		}
		if err := r.recordUsage(own); err != nil {
			for _, done := range rs[:i] {
				done.clearUsage(ru.ID) // best effort, as Resources.recordUsage
			}
			return "", err
		}
	}
	return msg, nil
}

// largestFit is the largest whole quantity q, at most upTo, for which every resource not in labels has room for
// ceil(q x perUnit[id]) more units, the usage id's own units counted as free (a claim again replaces them); it
// refuses with utils.ErrResourceUnavailable when q is 0. A resource with blocks takes q as the blocks it starts.
func (rs Resources) largestFit(id string, perUnit map[string]float64, blocks map[string]AllowanceBlocks, upTo float64,
	labels utils.StringSet) (float64, error) {
	q, full := upTo, utils.EmptyString
	for _, r := range rs {
		r.removeExpiredUnits()
		if r.rPrf == nil {
			return 0, fmt.Errorf("empty configuration for resourceID: %s", r.TenantID())
		}
		f, ok := perUnit[r.rPrf.ID]
		if !ok {
			return 0, fmt.Errorf("%s names no units for resource %s", utils.OptsResourcesUnitsOf, r.rPrf.ID)
		}
		if f == 0 || labels.Has(r.rPrf.ID) {
			continue
		}
		limit := r.rPrf.Limit
		if r.rPrf.Ledger {
			if r.ledgerLimit == nil {
				return 0, fmt.Errorf("resource %s holds credit: it is claimed with its account's debit", r.rPrf.ID)
			}
			limit = *r.ledgerLimit
		}
		if limit == -1 {
			continue
		}
		used := r.TotalUsage()
		if own, has := r.Usages[id]; has {
			used -= own.Units - own.liability() // the liability stays held: only the authorization is replaced
		}
		room := math.Max(limit-used, 0)
		fit := math.Floor(room / f)
		for fit > 0 && math.Ceil(fit*f) > room { // float rounding: never past the room
			fit--
		}
		if fit = blocks[r.rPrf.ID].within(fit); fit < q {
			q, full = fit, r.rPrf.ID
		}
	}
	if q <= 0 {
		return 0, &unavailable{id: full}
	}
	return q, nil
}

// firstFull is the profile ID of the first resource, in rs's order, without room for unitsOf more units (the usage
// id's own counted as free), labels aside: what refused a claim.
func (rs Resources) firstFull(id string, unitsOf map[string]float64, labels utils.StringSet) string {
	for _, r := range rs {
		if r.rPrf == nil || labels.Has(r.rPrf.ID) {
			continue
		}
		limit := r.rPrf.Limit
		if r.rPrf.Ledger && r.ledgerLimit != nil {
			limit = *r.ledgerLimit
		}
		used := r.TotalUsage()
		if own, has := r.Usages[id]; has {
			used -= own.Units - own.liability()
		}
		if limit != -1 && limit < used+unitsOf[r.rPrf.ID] {
			return r.rPrf.ID
		}
	}
	return utils.EmptyString
}

// keepUsage keeps what each resource holds under the usage id, and returns what puts it back: for an allocation or
// a release whose store failed, so memory never shows what was not stored.
func (rs Resources) keepUsage(id string) (restore func()) {
	held := make([]*ResourceUsage, len(rs))
	for i, r := range rs {
		if ru := r.Usages[id]; ru != nil {
			held[i] = ru.Clone()
		}
	}
	return func() {
		for i, r := range rs {
			if _, has := r.Usages[id]; has {
				r.clearUsage(id) // errors only when the ID is not there
			}
			if held[i] != nil {
				r.putUsage(held[i])
			}
		}
	}
}

// maxWholeUnits is the largest count float64 holds exactly (2^53).
const maxWholeUnits = 1 << 53

// wholeUnits refuses units (*rsUnitsOf) that are not whole counts of the allowance's smallest step, up to
// maxWholeUnits: amounts are integers (TigerBeetle), so what claims and captures add up to never drifts. Which step a
// count stands for (a credit's millionth, a second) is the caller's to know.
func wholeUnits(unitsOf map[string]float64) error {
	for id, units := range unitsOf {
		if units != math.Trunc(units) || math.Abs(units) > maxWholeUnits {
			return fmt.Errorf("%s: units %v for resource %s are not a whole count up to 2^53",
				utils.OptsResourcesUnitsOf, units, id)
		}
	}
	return nil
}

// capture posts the units each resource used (unitsOf, by profile ID; a resource it does not name posts nothing)
// against the usage ruID: Posted grows by all of it and the usage shrinks by as much as it holds, at most. Usage is
// never refused: what the usage did not hold (or all of it, the usage gone) is posted too and returned as excess, by
// profile ID. final lets the usage go on every resource, what it still held returning (Stripe multicapture with
// final_capture; RFC 8506 per rating group). Every unit is checked before anything changes; undo puts every
// resource back as it was, for a capture whose store failed.
func (rs Resources) capture(ruID string, unitsOf map[string]float64, final bool) (excess map[string]float64,
	undo func(), err error) {
	return rs.captureCovered(ruID, unitsOf, nil, final)
}

// captureCovered is capture, the claim's Covered first raised to covered (by profile ID; a lower one changes
// nothing, except a final's, which is what was used in all: a claim may have covered more by estimate): the capture posts against the claim's liability first, then its authorization. A final keeps the
// liability left (Settling, its expiry the resource's TTL) and lets the authorization go; a settling claim goes
// once nothing of it is held.
func (rs Resources) captureCovered(ruID string, unitsOf, covered map[string]float64, final bool) (
	excess map[string]float64, undo func(), err error) {
	for _, r := range rs {
		if r.rPrf == nil {
			return nil, nil, fmt.Errorf("empty configuration for resourceID: %s", r.TenantID())
		}
		if units := unitsOf[r.rPrf.ID]; units < 0 {
			return nil, nil, fmt.Errorf("%s: negative units %v for resource %s", utils.OptsResourcesUnitsOf, units,
				r.rPrf.ID)
		}
	}
	type was struct {
		r      *Resource
		posted float64
		ru     *ResourceUsage // as it was; nil: the resource did not hold the usage
	}
	before := make([]was, 0, len(rs))
	now := time.Now()
	for _, r := range rs {
		r.removeExpiredUnits()
		used := unitsOf[r.rPrf.ID]
		ru := r.Usages[ruID]
		before = append(before, was{r: r, posted: r.Posted, ru: ru.Clone()})
		if !r.rPrf.Ledger && used != 0 { // a ledger's use is the debit, already in the balance its limit is
			r.Posted += used
			r.headChanged = true
		}
		taken := used
		if ru == nil {
			taken = 0
		} else if taken > ru.Units {
			taken = ru.Units
		}
		if over := used - taken; over > 0 {
			if excess == nil {
				excess = make(map[string]float64)
			}
			excess[r.rPrf.ID] = over
		}
		if ru == nil {
			continue
		}
		left := *ru
		left.Units -= taken
		left.Captured += used
		if c, told := covered[r.rPrf.ID]; told && final { // the last word on what was used
			left.Covered = c
		} else {
			left.Covered = math.Max(left.Covered, c)
		}
		if owed := left.liability(); owed > left.Units { // used past what it was authorized: held whole
			left.Units = owed
		}
		if final {
			left.Units, left.Settling = left.liability(), true
			if r.ttl != nil && *r.ttl > 0 {
				left.ExpiryTime = now.Add(*r.ttl)
			}
		}
		if left == *ru {
			continue
		}
		r.clearUsage(ruID) // errors only when the ID is not there
		if left.Units > 0 || !left.Settling {
			r.putUsage(&left)
		}
	}
	return excess, func() {
		for _, w := range before {
			w.r.Posted = w.posted
			if _, has := w.r.Usages[ruID]; has { // what holds the ID now, whatever changed it since
				w.r.clearUsage(ruID) // errors only when the ID is not there
			}
			if w.ru != nil {
				w.r.putUsage(w.ru)
			}
		}
	}, nil
}

// free is the room each resource with a limit has left for anyone, by profile ID: its limit (a ledger's, its
// account's spendable) less what it holds and posted, never below 0.
func (rs Resources) free() (free, short map[string]float64) {
	for _, r := range rs {
		limit := r.rPrf.Limit
		if r.rPrf.Ledger && r.ledgerLimit != nil {
			limit = *r.ledgerLimit
		}
		if limit == -1 {
			continue
		}
		if free == nil {
			free = make(map[string]float64)
		}
		left := limit - r.TotalUsage()
		free[r.rPrf.ID] = math.Max(left, 0)
		if left < 0 {
			if short == nil {
				short = make(map[string]float64)
			}
			short[r.rPrf.ID] = -left
		}
	}
	return free, short
}

// shrunk is the whole quantity a claim (usage id, perUnit units per quantity) keeps when it gives back what its
// resources are short now: its authorization (what it holds past its liability) less the most quantity any short
// resource needs (whole blocks of it), never below floor; its authorization when nothing is short. given is what it gives back.
func (rs Resources) shrunk(id string, perUnit map[string]float64, blocks map[string]AllowanceBlocks, floor float64) (
	granted, given float64) {
	auth := math.Inf(1)
	type short struct {
		id   string
		need float64
	}
	var shorts []short
	for _, r := range rs {
		f := perUnit[r.rPrf.ID]
		if f <= 0 {
			continue
		}
		var held float64
		if own := r.Usages[id]; own != nil {
			held = own.Units - own.liability()
		}
		auth = math.Min(auth, math.Floor(held/f))
		limit := r.rPrf.Limit
		if r.rPrf.Ledger && r.ledgerLimit != nil {
			limit = *r.ledgerLimit
		}
		if past := r.TotalUsage() - limit; limit != -1 && past > 0 {
			shorts = append(shorts, short{id: r.rPrf.ID, need: math.Ceil(past / f)})
		}
	}
	if math.IsInf(auth, 1) {
		return floor, 0
	}
	granted = auth
	for _, s := range shorts {
		granted = math.Min(granted, blocks[s.id].within(auth-s.need))
	}
	granted = math.Max(floor, granted)
	return granted, math.Max(auth-granted, 0)
}

// held is what each resource holds under the usage ruID now, and how much of it is liability, by profile ID.
func (rs Resources) held(ruID string) (held, liability map[string]float64) {
	for _, r := range rs {
		ru := r.Usages[ruID]
		if ru == nil {
			continue
		}
		if held == nil {
			held, liability = make(map[string]float64), make(map[string]float64)
		}
		held[r.rPrf.ID], liability[r.rPrf.ID] = ru.Units, ru.liability()
	}
	return held, liability
}

// posted is what each resource a capture posted on (unitsOf) holds posted now; a ledger's use is the debit, so it
// has none.
func (rs Resources) posted(unitsOf map[string]float64) map[string]float64 {
	var out map[string]float64
	for _, r := range rs {
		if unitsOf[r.rPrf.ID] <= 0 || r.rPrf.Ledger {
			continue
		}
		if out == nil {
			out = make(map[string]float64)
		}
		out[r.rPrf.ID] = r.Posted
	}
	return out
}

// NewResourceService  returns a new ResourceService
func NewResourceService(dm *DataManager, cgrcfg *config.CGRConfig,
	filterS *FilterS, connMgr *ConnManager) *ResourceService {
	return &ResourceService{dm: dm,
		storedResources: make(utils.StringSet),
		cgrcfg:          cgrcfg,
		filterS:         filterS,
		stopBackup:      make(chan struct{}),
		connMgr:         connMgr,
	}

}

// ResourceService is the service handling resources
type ResourceService struct {
	cgrcfg  *config.CGRConfig
	dm      *DataManager
	filterS *FilterS
	connMgr *ConnManager

	storedMu        sync.Mutex
	storedResources utils.StringSet // resources that need saving

	stateMu    sync.Mutex // guards stopBackup
	stopBackup chan struct{}
	backupLoop sync.WaitGroup
}

// Reload restarts the backup loop. No-op after Shutdown.
func (rS *ResourceService) Reload() {
	rS.stateMu.Lock()
	defer rS.stateMu.Unlock()
	if rS.stopBackup == nil {
		return
	}
	close(rS.stopBackup)
	rS.backupLoop.Wait()
	rS.stopBackup = make(chan struct{})
	rS.StartLoop()
}

// StartLoop starts the goroutine with the backup loop
func (rS *ResourceService) StartLoop() {
	rS.backupLoop.Add(1)
	go rS.runBackup()
}

// Shutdown is called to shutdown the service
func (rS *ResourceService) Shutdown() {
	rS.stateMu.Lock()
	defer rS.stateMu.Unlock()
	if rS.stopBackup == nil {
		return
	}
	utils.Logger.Info("<ResourceS> service shutdown initialized")
	close(rS.stopBackup)
	rS.backupLoop.Wait()
	rS.stopBackup = nil
	rS.storeResources()
	utils.Logger.Info("<ResourceS> service shutdown complete")
}

// backup will regularly store resources changed to dataDB
func (rS *ResourceService) runBackup() {
	defer rS.backupLoop.Done()
	storeInterval := rS.cgrcfg.ResourceSCfg().StoreInterval
	if storeInterval <= 0 {
		return
	}
	for {
		rS.storeResources()
		select {
		case <-rS.stopBackup:
			return
		case <-time.After(storeInterval):
		}
	}
}

// storeResources represents one task of complete backup
func (rS *ResourceService) storeResources() {
	var failedRIDs []string
	for { // don't stop until we store all dirty resources
		rS.storedMu.Lock()
		rID := rS.storedResources.GetOne()
		if rID != "" {
			rS.storedResources.Remove(rID)
		}
		rS.storedMu.Unlock()
		if rID == "" {
			break // no more keys, backup completed
		}
		rIf, ok := Cache.Get(utils.CacheResources, rID)
		if !ok || rIf == nil {
			utils.Logger.Warning(fmt.Sprintf("<%s> failed retrieving from cache resource with ID: %s", utils.ResourceS, rID))
			continue
		}
		r := rIf.(*Resource)
		r.lock(utils.EmptyString)
		if err := rS.storeResource(r); err != nil {
			failedRIDs = append(failedRIDs, rID) // record failure so we can schedule it for next backup
		}
		r.unlock()
		// randomize the CPU load and give up thread control
		runtime.Gosched()
	}
	if len(failedRIDs) != 0 { // there were errors on save, schedule the keys for next backup
		rS.storedMu.Lock()
		rS.storedResources.AddSlice(failedRIDs)
		rS.storedMu.Unlock()
	}
}

// StoreResource stores the resource in DB and corrects dirty flag
func (rS *ResourceService) storeResource(r *Resource) (err error) {
	if r.dirty == nil || !*r.dirty {
		return
	}
	if err = rS.dm.SetResource(r); err != nil {
		utils.Logger.Warning(
			fmt.Sprintf("<ResourceS> failed saving Resource with ID: %s, error: %s",
				r.ID, err.Error()))
		return
	}
	r.Stored()
	//since we no longer handle cache in DataManager do here a manual caching
	if tntID := r.TenantID(); Cache.HasItem(utils.CacheResources, tntID) { // only cache if previously there
		if err = Cache.Set(utils.CacheResources, tntID, r, nil,
			true, utils.NonTransactional); err != nil {
			utils.Logger.Warning(
				fmt.Sprintf("<ResourceS> failed caching Resource with ID: %s, error: %s",
					tntID, err.Error()))
			return
		}
	}
	*r.dirty = false
	return
}

// storeMatchedResources will store the list of resources based on the StoreInterval
func (rS *ResourceService) storeMatchedResources(mtcRLs Resources) (err error) {
	storeInterval := rS.cgrcfg.ResourceSCfg().StoreInterval
	if storeInterval == 0 {
		return
	}
	if storeInterval > 0 {
		rS.storedMu.Lock()
		defer rS.storedMu.Unlock()
	}
	var now []*Resource
	for _, r := range mtcRLs {
		if r.dirty != nil {
			*r.dirty = true // mark it to be saved
			if storeInterval > 0 {
				rS.storedResources.Add(r.TenantID())
				continue
			}
			now = append(now, r)
		}
	}
	return rS.storeResourcesNow(now)
}

// storeResourcesNow stores the dirty resources of one allocation in one write, as storeResource stores one.
func (rS *ResourceService) storeResourcesNow(rs []*Resource) (err error) {
	rs = slices.DeleteFunc(rs, func(r *Resource) bool { return r.dirty == nil || !*r.dirty })
	if len(rs) == 0 {
		return
	}
	if err = rS.dm.SetResources(rs); err != nil {
		utils.Logger.Warning(
			fmt.Sprintf("<ResourceS> failed saving %d resources, error: %s", len(rs), err.Error()))
		return
	}
	for _, r := range rs {
		r.Stored()
		if tntID := r.TenantID(); Cache.HasItem(utils.CacheResources, tntID) { // only cache if previously there
			if err = Cache.Set(utils.CacheResources, tntID, r, nil,
				true, utils.NonTransactional); err != nil {
				utils.Logger.Warning(
					fmt.Sprintf("<ResourceS> failed caching Resource with ID: %s, error: %s",
						tntID, err.Error()))
				return
			}
		}
		*r.dirty = false
	}
	return
}

// processThresholds will pass the event for resource to ThresholdS
func (rS *ResourceService) processThresholds(rs Resources, opts map[string]any) (err error) {
	if len(rS.cgrcfg.ResourceSCfg().ThresholdSConns) == 0 {
		return
	}
	if opts == nil {
		opts = make(map[string]any)
	}
	opts[utils.MetaEventType] = utils.ResourceUpdate

	var withErrs bool
	for _, r := range rs {
		var thIDs []string
		if len(r.rPrf.ThresholdIDs) != 0 {
			if len(r.rPrf.ThresholdIDs) == 1 &&
				r.rPrf.ThresholdIDs[0] == utils.MetaNone {
				continue
			}
			thIDs = r.rPrf.ThresholdIDs
		}
		opts[utils.OptsThresholdsProfileIDs] = thIDs
		thEv := &utils.CGREvent{
			Tenant: r.Tenant,
			ID:     utils.GenUUID(),
			Event: map[string]any{
				utils.EventType:  utils.ResourceUpdate,
				utils.ResourceID: r.ID,
				utils.Usage:      r.TotalUsage(),
			},
			APIOpts: opts,
		}
		var tIDs []string
		if err := rS.connMgr.Call(context.TODO(), rS.cgrcfg.ResourceSCfg().ThresholdSConns,
			utils.ThresholdSv1ProcessEvent, thEv, &tIDs); err != nil &&
			(len(thIDs) != 0 || err.Error() != utils.ErrNotFound.Error()) {
			utils.Logger.Warning(
				fmt.Sprintf("<%s> error: %s processing event %+v with %s.",
					utils.ResourceS, err.Error(), thEv, utils.ThresholdS))
			withErrs = true
		}
	}
	if withErrs {
		err = utils.ErrPartiallyExecuted
	}
	return
}

// matchingResourcesForEvent returns ordered list of matching resources which are active by the time of the call
func (rS *ResourceService) matchingResourcesForEvent(tnt string, ev *utils.CGREvent,
	evUUID string, usageTTL *time.Duration) (rs Resources, err error) {
	evNm := utils.MapStorage{
		utils.MetaReq:  ev.Event,
		utils.MetaOpts: ev.APIOpts,
	}
	var itemIDs []string
	var named bool // the event names its profiles: nothing is matched by index nor cached for it
	if itemIDs, err = utils.GetStringSliceOpts(ev, nil, utils.OptsResourcesProfileIDs); err != nil {
		return nil, err
	}
	if named = len(itemIDs) != 0; named {
		itemIDs = slices.Sorted(slices.Values(itemIDs)) // locked in sorted order, as matched ones are
		itemIDs = slices.Compact(itemIDs)
	} else if x, ok := Cache.Get(utils.CacheEventResources, evUUID); ok { // The ResourceIDs were cached as utils.StringSet{"resID":bool}
		if x == nil {
			return nil, utils.ErrNotFound
		}
		itemIDs = x.([]string)
		defer func() { // make sure we uncache if we find errors
			if err != nil {
				if errCh := Cache.Remove(utils.CacheEventResources, evUUID,
					cacheCommit(utils.NonTransactional), utils.NonTransactional); errCh != nil {
					err = errCh
				}
			}
		}()

	} else { // select the resourceIDs out of dataDB
		rIDs, err := MatchingItemIDsForEvent(evNm,
			rS.cgrcfg.ResourceSCfg().StringIndexedFields,
			rS.cgrcfg.ResourceSCfg().PrefixIndexedFields,
			rS.cgrcfg.ResourceSCfg().SuffixIndexedFields,
			rS.cgrcfg.ResourceSCfg().ExistsIndexedFields,
			rS.dm, utils.CacheResourceFilterIndexes, tnt,
			rS.cgrcfg.ResourceSCfg().IndexedSelects,
			rS.cgrcfg.ResourceSCfg().NestedFields,
		)
		if err != nil {
			if err == utils.ErrNotFound {
				if errCh := Cache.Set(utils.CacheEventResources, evUUID, nil, nil, true, ""); errCh != nil { // cache negative match
					return nil, errCh
				}
			}
			return nil, err
		}
		// Lock items in sorted order to prevent AB-BA deadlock.
		itemIDs = slices.Sorted(maps.Keys(rIDs))
	}
	rs = make(Resources, 0, len(itemIDs))
	for _, id := range itemIDs {
		lkPrflID := guardian.Guardian.GuardIDs("",
			config.CgrConfig().GeneralCfg().LockingTimeout,
			resourceProfileLockKey(tnt, id))
		var rPrf *ResourceProfile
		if rPrf, err = rS.dm.GetResourceProfile(tnt, id,
			true, true, utils.NonTransactional); err != nil {
			guardian.Guardian.UnguardIDs(lkPrflID)
			if err == utils.ErrNotFound && !named {
				err = nil // matched by a stale index: no such resource
				continue
			}
			rs.unlock()
			if err == utils.ErrNotFound { // a claim taken without a resource it names would skip its limit
				return nil, fmt.Errorf("resource profile %s of %s: %w", id, tnt, utils.ErrNotFound)
			}
			return
		}
		rPrf.lock(lkPrflID)
		if rPrf.ActivationInterval != nil && ev.Time != nil &&
			!rPrf.ActivationInterval.IsActiveAtTime(*ev.Time) { // not active
			rPrf.unlock()
			continue
		}
		var pass bool
		if pass, err = rS.filterS.Pass(tnt, rPrf.FilterIDs,
			evNm); err != nil {
			rPrf.unlock()
			rs.unlock()
			return nil, err
		} else if !pass {
			rPrf.unlock()
			if named { // as missing: a resource it names whose filters it does not pass is not taken past
				rs.unlock()
				return nil, fmt.Errorf("resource profile %s of %s does not match the event: %w", id, tnt,
					utils.ErrNotFound)
			}
			continue
		}
		var r *Resource
		if r, err = rS.takeResource(rPrf, ev.Time, usageTTL, utils.EmptyString); err != nil {
			rPrf.unlock()
			rs.unlock()
			return nil, err
		}
		rs = append(rs, r)
	}

	if len(rs) == 0 {
		return nil, utils.ErrNotFound
	}
	rs.Sort()
	for i, r := range rs {
		if r.rPrf.Blocker && i != len(rs)-1 { // blocker will stop processing and we are not at last index
			Resources(rs[i+1:]).unlock()
			rs = rs[:i+1]
			break
		}
	}
	if named {
		return
	}
	if err = Cache.Set(utils.CacheEventResources, evUUID, itemIDs, nil, true, ""); err != nil {
		rs.unlock()
	}
	return
}

// takeResource locks and returns the resource of the locked profile rPrf an event at at takes (now when nil): the
// profile's own, or with a Recurrence the window at falls in, which starts empty when no event took it yet. held, when
// not empty, is a lock reference the caller already holds on it (and releases).
func (rS *ResourceService) takeResource(rPrf *ResourceProfile, at *time.Time, usageTTL *time.Duration,
	held string) (*Resource, error) {
	rID := rPrf.ID
	var windowEnd, keepUntil time.Time
	if rPrf.Recurrence != nil {
		p, err := rPrf.Recurrence.period()
		if err != nil {
			return nil, fmt.Errorf("resource profile %s: %w", rPrf.TenantID(), err)
		}
		when := time.Now()
		if at != nil {
			when = *at
		}
		var start time.Time
		start, windowEnd = p.at(when)
		rID = windowID(rPrf.ID, start)
		if rPrf.WindowRetention > 0 {
			keepUntil = windowEnd.Add(rPrf.WindowRetention)
		}
	}
	lkID := held
	if held == utils.EmptyString {
		lkID = guardian.Guardian.GuardIDs(utils.EmptyString,
			config.CgrConfig().GeneralCfg().LockingTimeout,
			resourceLockKey(rPrf.Tenant, rID))
	}
	r, err := rS.dm.GetResource(rPrf.Tenant, rID, true, true, "")
	if err == utils.ErrNotFound && rPrf.Recurrence != nil { // a window no event took yet starts empty
		r = &Resource{Tenant: rPrf.Tenant, ID: rID, Usages: make(map[string]*ResourceUsage)}
		err = Cache.Set(utils.CacheResources, r.TenantID(), r, nil, true, utils.NonTransactional)
	}
	if err != nil {
		if held == utils.EmptyString {
			guardian.Guardian.UnguardIDs(lkID)
		}
		return nil, err
	}
	r.windowEnd, r.keepUntil = windowEnd, keepUntil
	r.lock(lkID) // pass the lock into resource so we have it as reference
	if rPrf.Stored && r.dirty == nil {
		r.dirty = utils.BoolPointer(false)
	}
	if usageTTL != nil {
		if *usageTTL != 0 {
			r.ttl = usageTTL
		}
	} else if rPrf.UsageTTL >= 0 {
		r.ttl = utils.DurationPointer(rPrf.UsageTTL)
	}
	r.rPrf = rPrf
	return r, nil
}

// V1GetResourcesForEvent returns active resource configs matching the event
func (rS *ResourceService) V1GetResourcesForEvent(ctx *context.Context, args *utils.CGREvent, reply *Resources) (err error) {
	if args == nil {
		return utils.NewErrMandatoryIeMissing(utils.Event)
	}
	if missing := utils.MissingStructFields(args, []string{utils.ID, utils.Event}); len(missing) != 0 { //Params missing
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	usageID := utils.GetStringOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageID, utils.OptsResourcesUsageID)
	if usageID == utils.EmptyString {
		return utils.NewErrMandatoryIeMissing(utils.UsageID)
	}
	tnt := args.Tenant
	if tnt == utils.EmptyString {
		tnt = rS.cgrcfg.GeneralCfg().DefaultTenant
	}

	// RPC caching
	if config.CgrConfig().CacheCfg().Partitions[utils.CacheRPCResponses].Limit != 0 {
		cacheKey := utils.ConcatenatedKey(utils.ResourceSv1GetResourcesForEvent, utils.ConcatenatedKey(tnt, args.ID))
		refID := guardian.Guardian.GuardIDs("",
			config.CgrConfig().GeneralCfg().LockingTimeout, cacheKey) // RPC caching needs to be atomic
		defer guardian.Guardian.UnguardIDs(refID)
		if itm, has := Cache.Get(utils.CacheRPCResponses, cacheKey); has {
			cachedResp := itm.(*utils.CachedRPCResponse)
			if cachedResp.Error == nil {
				*reply = *cachedResp.Result.(*Resources)
			}
			return cachedResp.Error
		}
		defer func() {
			Cache.Set(utils.CacheRPCResponses, cacheKey,
				&utils.CachedRPCResponse{Result: reply, Error: err},
				nil, true, utils.NonTransactional)
		}()
	}
	// end of RPC caching

	var usageTTL *time.Duration
	if usageTTL, err = utils.GetDurationPointerOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageTTL,
		utils.OptsResourcesUsageTTL); err != nil {
		return
	}
	var mtcRLs Resources
	if mtcRLs, err = rS.matchingResourcesForEvent(tnt, args, usageID, usageTTL); err != nil {
		return err
	}
	*reply = mtcRLs
	mtcRLs.unlock()
	return
}

// V1AuthorizeResources queries service to find if an Usage is allowed
func (rS *ResourceService) V1AuthorizeResources(ctx *context.Context, args *utils.CGREvent, reply *string) (err error) {
	if args == nil {
		return utils.NewErrMandatoryIeMissing(utils.Event)
	}
	if missing := utils.MissingStructFields(args, []string{utils.ID, utils.Event}); len(missing) != 0 { //Params missing
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	usageID := utils.GetStringOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageID, utils.OptsResourcesUsageID)
	if usageID == utils.EmptyString {
		return utils.NewErrMandatoryIeMissing(utils.UsageID)
	}
	tnt := args.Tenant
	if tnt == utils.EmptyString {
		tnt = rS.cgrcfg.GeneralCfg().DefaultTenant
	}

	// RPC caching
	if config.CgrConfig().CacheCfg().Partitions[utils.CacheRPCResponses].Limit != 0 {
		cacheKey := utils.ConcatenatedKey(utils.ResourceSv1AuthorizeResources, utils.ConcatenatedKey(tnt, args.ID))
		refID := guardian.Guardian.GuardIDs("",
			config.CgrConfig().GeneralCfg().LockingTimeout, cacheKey) // RPC caching needs to be atomic
		defer guardian.Guardian.UnguardIDs(refID)
		if itm, has := Cache.Get(utils.CacheRPCResponses, cacheKey); has {
			cachedResp := itm.(*utils.CachedRPCResponse)
			if cachedResp.Error == nil {
				*reply = *cachedResp.Result.(*string)
			}
			return cachedResp.Error
		}
		defer func() {
			Cache.Set(utils.CacheRPCResponses, cacheKey,
				&utils.CachedRPCResponse{Result: reply, Error: err},
				nil, true, utils.NonTransactional)
		}()
	}
	// end of RPC caching

	var usageTTL *time.Duration
	if usageTTL, err = utils.GetDurationPointerOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageTTL,
		utils.OptsResourcesUsageTTL); err != nil {
		return
	}
	var mtcRLs Resources
	if mtcRLs, err = rS.matchingResourcesForEvent(tnt, args, usageID, usageTTL); err != nil {
		return err
	}
	defer mtcRLs.unlock()

	var units float64
	if units, err = utils.GetFloat64Opts(args, rS.cgrcfg.ResourceSCfg().Opts.Units,
		utils.OptsResourcesUnits); err != nil {
		return
	}
	allocate, err := mtcRLs.allocator(args, rS.cgrcfg.ResourceSCfg().Opts.AllMatched)
	if err != nil {
		return err
	}
	var alcMessage string
	if alcMessage, err = allocate(
		&ResourceUsage{
			Tenant: tnt,
			ID:     usageID,
			Units:  units}, true); err != nil {
		if err == utils.ErrResourceUnavailable {
			err = utils.ErrResourceUnauthorized
		}
		return
	}
	*reply = alcMessage
	return
}

// V1AllocateResources is called when a resource requires allocation
func (rS *ResourceService) V1AllocateResources(ctx *context.Context, args *utils.CGREvent, reply *string) (err error) {
	if args == nil {
		return utils.NewErrMandatoryIeMissing(utils.Event)
	}
	if missing := utils.MissingStructFields(args, []string{utils.ID, utils.Event}); len(missing) != 0 { //Params missing
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	usageID := utils.GetStringOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageID, utils.OptsResourcesUsageID)
	if usageID == utils.EmptyString {
		return utils.NewErrMandatoryIeMissing(utils.UsageID)
	}
	tnt := args.Tenant
	if tnt == utils.EmptyString {
		tnt = rS.cgrcfg.GeneralCfg().DefaultTenant
	}

	// RPC caching
	if config.CgrConfig().CacheCfg().Partitions[utils.CacheRPCResponses].Limit != 0 {
		cacheKey := utils.ConcatenatedKey(utils.ResourceSv1AllocateResources, utils.ConcatenatedKey(tnt, args.ID))
		refID := guardian.Guardian.GuardIDs("",
			config.CgrConfig().GeneralCfg().LockingTimeout, cacheKey) // RPC caching needs to be atomic
		defer guardian.Guardian.UnguardIDs(refID)
		if itm, has := Cache.Get(utils.CacheRPCResponses, cacheKey); has {
			cachedResp := itm.(*utils.CachedRPCResponse)
			if cachedResp.Error == nil {
				*reply = *cachedResp.Result.(*string)
			}
			return cachedResp.Error
		}
		defer func() {
			Cache.Set(utils.CacheRPCResponses, cacheKey,
				&utils.CachedRPCResponse{Result: reply, Error: err},
				nil, true, utils.NonTransactional)
		}()
	}
	// end of RPC caching

	var usageTTL *time.Duration
	if usageTTL, err = utils.GetDurationPointerOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageTTL,
		utils.OptsResourcesUsageTTL); err != nil {
		return
	}
	var mtcRLs Resources
	if mtcRLs, err = rS.matchingResourcesForEvent(tnt, args, usageID,
		usageTTL); err != nil {
		return err
	}
	defer mtcRLs.unlock()

	var units float64
	if units, err = utils.GetFloat64Opts(args, rS.cgrcfg.ResourceSCfg().Opts.Units,
		utils.OptsResourcesUnits); err != nil {
		return
	}
	var allocate func(*ResourceUsage, bool) (string, error)
	if allocate, err = mtcRLs.allocator(args, rS.cgrcfg.ResourceSCfg().Opts.AllMatched); err != nil {
		return
	}
	restore := mtcRLs.keepUsage(usageID)
	var alcMsg string
	if alcMsg, err = allocate(
		&ResourceUsage{Tenant: tnt, ID: usageID,
			Units: units}, false); err != nil {
		return
	}

	// index it for storing
	if err = rS.storeMatchedResources(mtcRLs); err != nil {
		restore()
		return
	}
	if err = rS.processThresholds(mtcRLs, args.APIOpts); err != nil {
		return
	}
	*reply = alcMsg
	return
}

// V1ReleaseResources is called when we need to clear an allocation
func (rS *ResourceService) V1ReleaseResources(ctx *context.Context, args *utils.CGREvent, reply *string) (err error) {
	if args == nil {
		return utils.NewErrMandatoryIeMissing(utils.Event)
	}
	if missing := utils.MissingStructFields(args, []string{utils.ID, utils.Event}); len(missing) != 0 { //Params missing
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	usageID := utils.GetStringOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageID, utils.OptsResourcesUsageID)
	if usageID == utils.EmptyString {
		return utils.NewErrMandatoryIeMissing(utils.UsageID)
	}
	tnt := args.Tenant
	if tnt == utils.EmptyString {
		tnt = rS.cgrcfg.GeneralCfg().DefaultTenant
	}

	// RPC caching
	if config.CgrConfig().CacheCfg().Partitions[utils.CacheRPCResponses].Limit != 0 {
		cacheKey := utils.ConcatenatedKey(utils.ResourceSv1ReleaseResources, utils.ConcatenatedKey(tnt, args.ID))
		refID := guardian.Guardian.GuardIDs("",
			config.CgrConfig().GeneralCfg().LockingTimeout, cacheKey) // RPC caching needs to be atomic
		defer guardian.Guardian.UnguardIDs(refID)
		if itm, has := Cache.Get(utils.CacheRPCResponses, cacheKey); has {
			cachedResp := itm.(*utils.CachedRPCResponse)
			if cachedResp.Error == nil {
				*reply = *cachedResp.Result.(*string)
			}
			return cachedResp.Error
		}
		defer func() {
			Cache.Set(utils.CacheRPCResponses, cacheKey,
				&utils.CachedRPCResponse{Result: reply, Error: err},
				nil, true, utils.NonTransactional)
		}()
	}
	// end of RPC caching

	var usageTTL *time.Duration
	if usageTTL, err = utils.GetDurationPointerOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageTTL,
		utils.OptsResourcesUsageTTL); err != nil {
		return
	}
	var mtcRLs Resources
	if mtcRLs, err = rS.matchingResourcesForEvent(tnt, args, usageID,
		usageTTL); err != nil {
		return
	}
	defer mtcRLs.unlock()

	restore := mtcRLs.keepUsage(usageID)
	if err = mtcRLs.clearUsage(usageID); err != nil {
		return
	}

	// Handle storing
	if err = rS.storeMatchedResources(mtcRLs); err != nil {
		restore()
		return
	}
	if err = rS.processThresholds(mtcRLs, args.APIOpts); err != nil {
		return
	}

	*reply = utils.OK
	return
}

// V1CaptureResources posts what the usage *rsUsageID used on each matched resource, *rsUnitsOf giving the units
// by profile ID, and with *rsFinal lets the usage go: see Resources.capture. Usage is never refused; the reply is
// what was posted past what the usage held, by profile ID (empty when none was). A capture whose store fails is
// undone: memory never shows what was not stored.
func (rS *ResourceService) V1CaptureResources(ctx *context.Context, args *utils.CGREvent,
	reply *map[string]float64) (err error) {
	if args == nil {
		return utils.NewErrMandatoryIeMissing(utils.Event)
	}
	if missing := utils.MissingStructFields(args, []string{utils.ID, utils.Event}); len(missing) != 0 {
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	usageID := utils.GetStringOpts(args, rS.cgrcfg.ResourceSCfg().Opts.UsageID, utils.OptsResourcesUsageID)
	if usageID == utils.EmptyString {
		return utils.NewErrMandatoryIeMissing(utils.UsageID)
	}
	unitsOf, err := utils.GetFloat64MapOpts(args, utils.OptsResourcesUnitsOf)
	if err != nil {
		return err
	}
	if unitsOf == nil {
		return utils.NewErrMandatoryIeMissing(utils.OptsResourcesUnitsOf)
	}
	if err = wholeUnits(unitsOf); err != nil {
		return err
	}
	final, err := utils.GetBoolOpts(args, false, utils.OptsResourcesFinal)
	if err != nil {
		return err
	}
	tnt := utils.FirstNonEmpty(args.Tenant, rS.cgrcfg.GeneralCfg().DefaultTenant)

	// RPC caching
	if config.CgrConfig().CacheCfg().Partitions[utils.CacheRPCResponses].Limit != 0 {
		cacheKey := utils.ConcatenatedKey(utils.ResourceSv1CaptureResources, utils.ConcatenatedKey(tnt, args.ID))
		refID := guardian.Guardian.GuardIDs("",
			config.CgrConfig().GeneralCfg().LockingTimeout, cacheKey) // RPC caching needs to be atomic
		defer guardian.Guardian.UnguardIDs(refID)
		if itm, has := Cache.Get(utils.CacheRPCResponses, cacheKey); has {
			cachedResp := itm.(*utils.CachedRPCResponse)
			if cachedResp.Error == nil {
				*reply = *cachedResp.Result.(*map[string]float64)
			}
			return cachedResp.Error
		}
		defer func() {
			Cache.Set(utils.CacheRPCResponses, cacheKey,
				&utils.CachedRPCResponse{Result: reply, Error: err},
				nil, true, utils.NonTransactional)
		}()
	}
	// end of RPC caching

	mtcRLs, err := rS.matchingResourcesForEvent(tnt, args, usageID, nil)
	if err != nil {
		return err
	}
	defer mtcRLs.unlock()
	excess, undo, err := mtcRLs.capture(usageID, unitsOf, final)
	if err != nil {
		return err
	}
	if err = rS.storeMatchedResources(mtcRLs); err != nil {
		undo()
		return err
	}
	if err = rS.processThresholds(mtcRLs, args.APIOpts); err != nil {
		return err
	}
	*reply = excess
	return nil
}

// V1GetResource returns a resource configuration
func (rS *ResourceService) V1GetResource(ctx *context.Context, arg *utils.TenantIDWithAPIOpts, reply *Resource) error {
	if missing := utils.MissingStructFields(arg, []string{utils.ID}); len(missing) != 0 { //Params missing
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	tnt := arg.Tenant
	if tnt == utils.EmptyString {
		tnt = rS.cgrcfg.GeneralCfg().DefaultTenant
	}

	// make sure resource is locked at process level
	lkID := guardian.Guardian.GuardIDs(utils.EmptyString,
		config.CgrConfig().GeneralCfg().LockingTimeout,
		resourceLockKey(tnt, arg.ID))
	defer guardian.Guardian.UnguardIDs(lkID)

	res, err := rS.dm.GetResource(tnt, arg.ID, true, true, utils.NonTransactional)
	if err != nil {
		return err
	}
	*reply = *res
	return nil
}

type ResourceWithConfig struct {
	*Resource
	Config *ResourceProfile
}

func (rS *ResourceService) V1GetResourceWithConfig(ctx *context.Context, arg *utils.TenantIDWithAPIOpts, reply *ResourceWithConfig) (err error) {
	if missing := utils.MissingStructFields(arg, []string{utils.ID}); len(missing) != 0 { //Params missing
		return utils.NewErrMandatoryIeMissing(missing...)
	}
	tnt := arg.Tenant
	if tnt == utils.EmptyString {
		tnt = rS.cgrcfg.GeneralCfg().DefaultTenant
	}

	// make sure resourceProfile is locked at process level, before its resource as everything else locking both does
	// (lockAllowanceSets, matching): two requests taking them in opposite orders wait on each other
	lkPrflID := guardian.Guardian.GuardIDs(utils.EmptyString,
		config.CgrConfig().GeneralCfg().LockingTimeout,
		resourceProfileLockKey(tnt, arg.ID))
	defer guardian.Guardian.UnguardIDs(lkPrflID)

	// make sure resource is locked at process level
	lkID := guardian.Guardian.GuardIDs(utils.EmptyString,
		config.CgrConfig().GeneralCfg().LockingTimeout,
		resourceLockKey(tnt, arg.ID))
	defer guardian.Guardian.UnguardIDs(lkID)

	var res *Resource
	res, err = rS.dm.GetResource(tnt, arg.ID, true, true, utils.NonTransactional)
	if err != nil {
		return
	}

	if res.rPrf == nil {
		var cfg *ResourceProfile
		cfg, err = rS.dm.GetResourceProfile(tnt, arg.ID, true, true, utils.NonTransactional)
		if err != nil {
			return
		}
		res.rPrf = cfg
	}

	*reply = ResourceWithConfig{
		Resource: res,
		Config:   res.rPrf,
	}

	return
}
