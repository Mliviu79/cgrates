// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// nestedResources is an account's lines within its parent's: the account has room, the parent is full.
func nestedResources() Resources {
	usages := func(prefix string, n int) map[string]*ResourceUsage {
		m := make(map[string]*ResourceUsage, n)
		for i := range n {
			id := prefix + string(rune('a'+i%26)) + string(rune('a'+i/26))
			m[id] = &ResourceUsage{Tenant: "t", ID: id, Units: 1}
		}
		return m
	}
	account := &Resource{Tenant: "t", ID: "account", Usages: usages("acc", 5),
		rPrf: &ResourceProfile{Tenant: "t", ID: "account", Limit: 10, Weight: 20}}
	parent := &Resource{Tenant: "t", ID: "parent", Usages: usages("par", 100),
		rPrf: &ResourceProfile{Tenant: "t", ID: "parent", Limit: 100, Weight: 10}}
	rs := Resources{account, parent}
	rs.Sort()
	return rs
}

// Native allocation takes a usage when one matching resource has room, so a full parent does not stop its account;
// allocating with every matched resource refuses it, and takes it once the parent has room again.
func TestAllocationWithEveryMatchedResourceRespectsAFullParent(t *testing.T) {
	ru := &ResourceUsage{Tenant: "t", ID: "call-1", Units: 1}
	if _, err := nestedResources().allocateResource(ru, false); err != nil {
		t.Fatalf("native allocation: %v, want it taken (the account has room)", err)
	}
	rs := nestedResources()
	if _, err := rs.allocateAll(ru, false, nil); err != utils.ErrResourceUnavailable {
		t.Fatalf("allocation with every matched resource: %v, want %v", err, utils.ErrResourceUnavailable)
	}
	if _, has := rs[0].Usages[ru.ID]; has {
		t.Fatal("a refused allocation was recorded")
	}
	rs.clearUsage("parba") // one of the parent's usages ends
	if _, err := rs.allocateAll(ru, false, nil); err != nil {
		t.Fatalf("allocation once the parent has room: %v", err)
	}
	// the same allocation asked again is not refused for its own unit
	if _, err := rs.allocateAll(ru, false, nil); err != nil {
		t.Fatalf("the same allocation asked again: %v", err)
	}
	if got := rs[1].TotalUsage(); got != 100 {
		t.Fatalf("parent usage %v, want 100: the allocation is held once", got)
	}
}

// linesService serves a parent with 10 lines, 9 of them in use, and ten accounts within it, each with 10 lines of
// its own.
func linesService(t *testing.T) *ResourceService {
	t.Helper()
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	data, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	dm := NewDataManager(data, cfg.CacheCfg(), nil)
	profiles := []*ResourceProfile{{Tenant: "t", ID: "parent", FilterIDs: []string{"*string:~*req.Parent:p1"},
		ThresholdIDs: []string{utils.MetaNone}, Limit: 10, Weight: 10, UsageTTL: time.Hour}}
	for i := range 10 {
		profiles = append(profiles, &ResourceProfile{Tenant: "t", ID: fmt.Sprintf("acc%d", i),
			FilterIDs:    []string{fmt.Sprintf("*string:~*req.Account:acc%d", i)},
			ThresholdIDs: []string{utils.MetaNone}, Limit: 10, Weight: 20, UsageTTL: time.Hour})
	}
	for _, p := range profiles {
		if err := dm.SetResourceProfile(p, true); err != nil {
			t.Fatal(err)
		}
	}
	rS := NewResourceService(dm, cfg, NewFilterS(cfg, nil, dm), nil)
	for i := range 9 { // lines of the parent's own calls
		var reply string
		if err := rS.V1AllocateResources(context.Background(), lineClaim("p1", "own", fmt.Sprintf("own-%d", i), false),
			&reply); err != nil {
			t.Fatal(err)
		}
	}
	return rS
}

func lineClaim(parent, account, call string, all bool) *utils.CGREvent {
	return &utils.CGREvent{Tenant: "t", ID: call, Event: map[string]any{"Parent": parent, utils.AccountField: account},
		APIOpts: map[string]any{utils.OptsResourcesUsageID: call, utils.OptsResourcesUnits: 1,
			utils.OptsResourcesAllMatched: all}}
}

// claimAll asks for a line for each of the ten accounts at once and returns the calls that got one.
func claimAll(rS *ResourceService, all bool) []string {
	var mu sync.Mutex
	var won []string
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			call := fmt.Sprintf("call-%d", i)
			var reply string
			if rS.V1AllocateResources(context.Background(), lineClaim("p1", fmt.Sprintf("acc%d", i), call, all),
				&reply) == nil {
				mu.Lock()
				won = append(won, call)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return won
}

// A parent with one line left and ten accounts claiming one at once: natively each account's own room lets every
// claim through; with every matched resource, exactly one gets the line, and asking again for it holds it once.
func TestTenClaimsForAParentsLastLineGetOne(t *testing.T) {
	if won := claimAll(linesService(t), false); len(won) != 10 {
		t.Fatalf("native: %d claims got a line, want all 10 (the parent's limit is not checked)", len(won))
	}
	rS := linesService(t)
	won := claimAll(rS, true)
	if len(won) != 1 {
		t.Fatalf("with every matched resource: %d claims got a line (%v), want exactly 1", len(won), won)
	}
	var reply string
	winner := won[0]
	account := "acc" + winner[len("call-"):]
	if err := rS.V1AllocateResources(context.Background(), lineClaim("p1", account, winner, true), &reply); err != nil {
		t.Fatalf("the winner asking again: %v", err)
	}
	var parent Resource
	if err := rS.V1GetResource(context.Background(), &utils.TenantIDWithAPIOpts{TenantID: &utils.TenantID{Tenant: "t",
		ID: "parent"}}, &parent); err != nil {
		t.Fatal(err)
	}
	if got := parent.TotalUsage(); got != 10 {
		t.Fatalf("parent lines in use %v, want 10: the winner's line held once", got)
	}
}

// An account given more lines keeps the lines it holds: a changed limit keeps the usages stored, where the native
// profile update reset the resource and forgot them.
func TestAChangedLimitKeepsTheLinesHeld(t *testing.T) {
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	data, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	dm := NewDataManager(data, cfg.CacheCfg(), nil)
	profile := &ResourceProfile{Tenant: "t", ID: "acc", FilterIDs: []string{"*string:~*req.Account:acc"},
		ThresholdIDs: []string{utils.MetaNone}, Limit: 2, Weight: 10, UsageTTL: time.Hour, Stored: true}
	if err := dm.SetResourceProfile(profile, true); err != nil {
		t.Fatal(err)
	}
	held := &Resource{Tenant: "t", ID: "acc", Usages: map[string]*ResourceUsage{
		"call-1": {Tenant: "t", ID: "call-1", Units: 1}, "call-2": {Tenant: "t", ID: "call-2", Units: 1}}}
	if err := dm.SetResource(held); err != nil {
		t.Fatal(err)
	}
	more := profile.Clone()
	more.Limit = 5
	if err := dm.SetResourceProfile(more, true); err != nil {
		t.Fatal(err)
	}
	r, err := dm.GetResource("t", "acc", false, false, utils.NonTransactional)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Usages) != 2 {
		t.Fatalf("%d lines held after the limit changed, want the 2 held before", len(r.Usages))
	}
}

// A profile set again over the resource a restored store holds keeps the lines that resource holds: the copy a lost
// store is restored from holds resources, not their profiles, and their owner sets the profiles again after it.
func TestANewProfileKeepsTheResourceStoredUnderItsID(t *testing.T) {
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	data, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	dm := NewDataManager(data, cfg.CacheCfg(), nil)
	held := &Resource{Tenant: "t", ID: "acc", Usages: map[string]*ResourceUsage{
		"call-1": {Tenant: "t", ID: "call-1", Units: 1}}}
	if err := dm.SetResource(held); err != nil {
		t.Fatal(err)
	}
	profile := &ResourceProfile{Tenant: "t", ID: "acc", ThresholdIDs: []string{utils.MetaNone}, Limit: 2,
		UsageTTL: time.Hour, Stored: true, ByID: true}
	if err := dm.SetResourceProfile(profile, true); err != nil {
		t.Fatal(err)
	}
	r, err := dm.GetResource("t", "acc", false, false, utils.NonTransactional)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Usages) != 1 {
		t.Fatalf("%d lines held after the profile was set again, want the 1 the store held", len(r.Usages))
	}
}

// A removal sent again after it stopped between the profile and its resource removes the resource: a profile set
// later under the same id starts with no lines held.
func TestARemovalSentAgainRemovesTheResourceLeft(t *testing.T) {
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	data, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	dm := NewDataManager(data, cfg.CacheCfg(), nil)
	left := &Resource{Tenant: "t", ID: "acc", Usages: map[string]*ResourceUsage{
		"call-1": {Tenant: "t", ID: "call-1", Units: 1}}}
	if err := dm.SetResource(left); err != nil { // the profile went, the removal stopped before its resource
		t.Fatal(err)
	}
	if err := dm.RemoveResourceProfile("t", "acc", true); err != utils.ErrNotFound {
		t.Fatalf("removal of a gone profile: %v, want %v", err, utils.ErrNotFound)
	}
	if _, err := dm.GetResource("t", "acc", false, false, utils.NonTransactional); err != utils.ErrNotFound {
		t.Fatalf("the resource left behind: %v, want it removed", err)
	}
}

// TestAShorterUsageLapsesBehindALongerOne: usages with their own ttl, a short one recorded after a long one, lapse
// each on its own time: the index stays in expiry order.
func TestAShorterUsageLapsesBehindALongerOne(t *testing.T) {
	r := &Resource{Tenant: "t", ID: "lines", Usages: map[string]*ResourceUsage{}}
	record := func(id string, ttl time.Duration) {
		t.Helper()
		r.ttl = &ttl
		if err := r.recordUsage(&ResourceUsage{Tenant: "t", ID: id, Units: 1}); err != nil {
			t.Fatal(err)
		}
	}
	record("long", time.Hour)
	record("short", time.Millisecond)
	record("mid", time.Minute)
	time.Sleep(2 * time.Millisecond)
	r.removeExpiredUnits()
	if _, has := r.Usages["short"]; has || r.TotalUsage() != 2 {
		t.Fatalf("usages %v (total %v), want the short one gone and 2 left", r.TTLIdx, r.TotalUsage())
	}
	if want := []string{"mid", "long"}; fmt.Sprint(r.TTLIdx) != fmt.Sprint(want) {
		t.Fatalf("index %v, want %v", r.TTLIdx, want)
	}
}

// A resource named a label counts the units like the others but needs no room: an account's calls past its plan's
// lines (the label) are taken up to its lines plus burst lines (the cap), and the allocation answers the labels past
// their limit, so the call is told to be a burst call. A full cap still refuses.
func TestALabelCountsButNeedsNoRoom(t *testing.T) {
	plan := &Resource{Tenant: "t", ID: "plan", Usages: map[string]*ResourceUsage{},
		rPrf: &ResourceProfile{Tenant: "t", ID: "plan", Limit: 2, Weight: 20}}
	capped := &Resource{Tenant: "t", ID: "cap", Usages: map[string]*ResourceUsage{},
		rPrf: &ResourceProfile{Tenant: "t", ID: "cap", Limit: 3, Weight: 10}}
	rs := Resources{plan, capped}
	rs.Sort()
	labels := utils.NewStringSet([]string{"plan"})
	for i, want := range []string{"", "", "plan"} {
		got, err := rs.allocateAll(&ResourceUsage{Tenant: "t", ID: fmt.Sprint("c", i), Units: 1}, false, labels)
		if err != nil || got != want {
			t.Fatalf("call %d: %q (%v), want %q", i, got, err, want)
		}
	}
	if _, err := rs.allocateAll(&ResourceUsage{Tenant: "t", ID: "c3", Units: 1}, false, labels); err !=
		utils.ErrResourceUnavailable {
		t.Fatalf("past the cap: %v, want %v", err, utils.ErrResourceUnavailable)
	}
	if plan.TotalUsage() != 3 || capped.TotalUsage() != 3 {
		t.Fatalf("plan %v cap %v, want both 3", plan.TotalUsage(), capped.TotalUsage())
	}
}

// Claims naming their resources (OptsResourcesProfileIDs) take the same lines as matched ones, still pass the
// profiles' filters, and leave nothing cached per session: no event's match, no index looked up for its usage id.
func TestClaimsNamingTheirResourcesTakeTheSameLines(t *testing.T) {
	rS := linesService(t)
	var mu sync.Mutex
	var won []string
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			call := fmt.Sprintf("named-%d", i)
			ev := lineClaim("p1", fmt.Sprintf("acc%d", i), call, true)
			ev.APIOpts[utils.OptsResourcesProfileIDs] = []string{fmt.Sprintf("acc%d", i), "parent"}
			var reply string
			if rS.V1AllocateResources(context.Background(), ev, &reply) == nil {
				mu.Lock()
				won = append(won, call)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(won) != 1 {
		t.Fatalf("%d named claims got the parent's last line (%v), want exactly 1", len(won), won)
	}
	for i := range 10 {
		if _, has := Cache.Get(utils.CacheEventResources, fmt.Sprintf("named-%d", i)); has {
			t.Fatalf("named-%d left its match cached", i)
		}
	}
	for _, key := range Cache.GetItemIDs(utils.CacheResourceFilterIndexes, "") {
		if strings.Contains(key, "named-") {
			t.Fatalf("index %s looked up for a named claim", key)
		}
	}
	// a named resource whose filters the event does not pass is not taken
	ev := lineClaim("p2", "acc0", "named-x", true)
	ev.APIOpts[utils.OptsResourcesProfileIDs] = []string{"parent"}
	var reply string
	if err := rS.V1AllocateResources(context.Background(), ev, &reply); !errors.Is(err, utils.ErrNotFound) {
		t.Fatalf("claim of a resource its filters refuse: %v, want %v", err, utils.ErrNotFound)
	}
	// a claim naming a resource that is not there is refused, and leaves none it found locked: the parent's next
	// claim is answered (with no locking timeout it would wait for good)
	ev = lineClaim("p1", "acc1", "named-missing", true)
	ev.APIOpts[utils.OptsResourcesProfileIDs] = []string{"parent", "zz-gone"}
	if err := rS.V1AllocateResources(context.Background(), ev, &reply); !errors.Is(err, utils.ErrNotFound) {
		t.Fatalf("claim naming a missing resource: %v, want %v", err, utils.ErrNotFound)
	}
	answered := make(chan error, 1)
	go func() {
		ev := lineClaim("p1", "acc2", "named-after", true)
		ev.APIOpts[utils.OptsResourcesProfileIDs] = []string{"acc2", "parent"}
		var reply string
		answered <- rS.V1AllocateResources(context.Background(), ev, &reply)
	}()
	select {
	case <-answered:
	case <-time.After(5 * time.Second):
		t.Fatal("the parent stayed locked after a claim naming a missing resource")
	}
}
