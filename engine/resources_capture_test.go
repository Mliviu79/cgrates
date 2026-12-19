// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// claimed is allowances() with claim c1 holding a line and 60 s.
func claimed(t *testing.T) Resources {
	t.Helper()
	rs := allowances()
	if _, err := rs.allocateEach(&ResourceUsage{Tenant: "t", ID: "c1"}, map[string]float64{"lines": 1, "seconds": 60},
		false, nil); err != nil {
		t.Fatal(err)
	}
	return rs
}

// held is what a resource holds: [pending, posted].
func held(r *Resource) [2]float64 { return [2]float64{r.TotalUsage() - r.Posted, r.Posted} }

// A capture posts what was used against the claim: posted grows, what the claim holds shrinks by as much, the claim
// stays open, a resource the capture does not name is left alone, and the next claim sees what was posted.
func TestACaptureConsumesWhatItsClaimHeld(t *testing.T) {
	rs := claimed(t)
	excess, _, err := rs.capture("c1", map[string]float64{"seconds": 20}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(excess) != 0 {
		t.Fatalf("excess %v, want none", excess)
	}
	if got := held(rs[1]); got != [2]float64{40, 20} {
		t.Fatalf("seconds pending, posted %v, want [40 20]", got)
	}
	if got := held(rs[0]); got != [2]float64{1, 0} {
		t.Fatalf("lines pending, posted %v, want [1 0]: the capture did not name them", got)
	}
	if _, err := rs.allocateEach(&ResourceUsage{Tenant: "t", ID: "c2"}, map[string]float64{"lines": 1, "seconds": 41},
		false, nil); err != utils.ErrResourceUnavailable {
		t.Fatalf("41 s on 100 with 40 held and 20 posted: %v, want %v", err, utils.ErrResourceUnavailable)
	}
	if _, err := rs.allocateEach(&ResourceUsage{Tenant: "t", ID: "c2"}, map[string]float64{"lines": 1, "seconds": 40},
		false, nil); err != nil {
		t.Fatalf("40 s on 100 with 40 held and 20 posted: %v", err)
	}
}

// Usage past what the claim holds is never refused: all of it is posted, even past the limit, and the part past the
// claim comes back as excess.
func TestUsagePastTheClaimIsPostedAndReported(t *testing.T) {
	rs := claimed(t)
	excess, _, err := rs.capture("c1", map[string]float64{"seconds": 80}, false)
	if err != nil {
		t.Fatal(err)
	}
	if excess["seconds"] != 20 || len(excess) != 1 {
		t.Fatalf("excess %v, want seconds 20", excess)
	}
	if excess, _, err = rs.capture("c1", map[string]float64{"seconds": 50}, false); err != nil {
		t.Fatalf("a capture past the limit: %v, want it posted", err)
	}
	if excess["seconds"] != 50 {
		t.Fatalf("excess %v, want seconds 50", excess)
	}
	if got := held(rs[1]); got != [2]float64{0, 130} {
		t.Fatalf("seconds pending, posted %v, want [0 130]", got)
	}
}

// A final capture posts what it names and lets the claim go on every resource: what it held and did not use returns.
func TestAFinalCaptureReturnsTheRest(t *testing.T) {
	rs := claimed(t)
	if _, _, err := rs.capture("c1", map[string]float64{"seconds": 20}, true); err != nil {
		t.Fatal(err)
	}
	if got := [2][2]float64{held(rs[0]), held(rs[1])}; got != [2][2]float64{{0, 0}, {0, 20}} {
		t.Fatalf("lines, seconds pending and posted %v, want [[0 0] [0 20]]", got)
	}
	for _, r := range rs {
		if _, has := r.Usages["c1"]; has {
			t.Fatalf("%s still holds c1 after its final capture", r.ID)
		}
	}
}

// A claim gone (lapsed or let go) ends future authorization only: usage reported after is still posted, all excess.
func TestACaptureWithoutItsClaimStillPosts(t *testing.T) {
	rs := allowances()
	excess, _, err := rs.capture("gone", map[string]float64{"seconds": 30}, false)
	if err != nil {
		t.Fatal(err)
	}
	if excess["seconds"] != 30 {
		t.Fatalf("excess %v, want seconds 30", excess)
	}
	if got := held(rs[1]); got != [2]float64{0, 30} {
		t.Fatalf("seconds pending, posted %v, want [0 30]", got)
	}
}

// A capture undone (its store failed) leaves every resource as it was, its claims, expiry order and totals.
func TestAnUndoneCaptureLeavesNothing(t *testing.T) {
	rs := claimed(t)
	ttl := time.Hour
	rs[1].ttl = &ttl
	if err := rs[1].recordUsage(&ResourceUsage{Tenant: "t", ID: "c0", Units: 10}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := rs.capture("c1", map[string]float64{"seconds": 5}, false); err != nil {
		t.Fatal(err)
	}
	before := [2][2]float64{held(rs[0]), held(rs[1])}
	beforeIdx := append([]string(nil), rs[1].TTLIdx...)
	for _, final := range []bool{false, true} {
		_, undo, err := rs.capture("c0", map[string]float64{"lines": 1, "seconds": 25}, final)
		if err != nil {
			t.Fatal(err)
		}
		undo()
		if got := [2][2]float64{held(rs[0]), held(rs[1])}; got != before {
			t.Fatalf("final %v undone: pending and posted %v, want %v", final, got, before)
		}
		if rs[1].Usages["c0"] == nil || rs[1].Usages["c0"].Units != 10 {
			t.Fatalf("final %v undone: c0 holds %v, want 10", final, rs[1].Usages["c0"])
		}
		if fmt.Sprint(rs[1].TTLIdx) != fmt.Sprint(beforeIdx) {
			t.Fatalf("final %v undone: expiry order %v, want %v", final, rs[1].TTLIdx, beforeIdx)
		}
		rs[1].tUsage = nil // recounted from the usages: the kept total matched them
		if got := held(rs[1]); got != before[1] {
			t.Fatalf("final %v undone: recounted %v, want %v", final, got, before[1])
		}
	}
}

// Negative units are refused before anything changes.
func TestACaptureOfNegativeUnitsChangesNothing(t *testing.T) {
	rs := claimed(t)
	if _, _, err := rs.capture("c1", map[string]float64{"lines": 0, "seconds": -1}, true); err == nil {
		t.Fatal("a capture of -1 s was taken")
	}
	if got := [2][2]float64{held(rs[0]), held(rs[1])}; got != [2][2]float64{{1, 0}, {60, 0}} {
		t.Fatalf("pending and posted %v after a refused capture, want unchanged", got)
	}
}

// failingStore is an internal DataDB whose resource writes fail while fail is set.
type failingStore struct {
	*InternalDB
	fail bool
}

func (f *failingStore) SetResourceDrv(r *Resource) error {
	if f.fail {
		return errors.New("store down")
	}
	return f.InternalDB.SetResourceDrv(r)
}

// captureService is a ResourceS storing each change at once, over lines (10) and seconds (100) an event of account
// a matches, and the store it writes to.
func captureService(t *testing.T) (*ResourceService, *failingStore) {
	t.Helper()
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	cfg.ResourceSCfg().StoreInterval = -1 // stored as each change is made
	data, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	store := &failingStore{InternalDB: data}
	dm := NewDataManager(store, cfg.CacheCfg(), nil)
	for _, p := range []*ResourceProfile{
		{Tenant: "t", ID: "lines", ThresholdIDs: []string{utils.MetaNone}, Limit: 10, Weight: 20, UsageTTL: time.Hour,
			Stored: true},
		{Tenant: "t", ID: "seconds", ThresholdIDs: []string{utils.MetaNone}, Limit: 100, Weight: 10,
			UsageTTL: time.Hour, Stored: true},
	} {
		if err := dm.SetResourceProfile(p, true); err != nil {
			t.Fatal(err)
		}
	}
	return NewResourceService(dm, cfg, NewFilterS(cfg, nil, dm), nil), store
}

// claimEvent is usage id's claim, capture or final capture of units on lines and seconds.
func claimEvent(id, usage string, units map[string]any, final bool) *utils.CGREvent {
	opts := map[string]any{utils.OptsResourcesUsageID: usage, utils.OptsResourcesAllMatched: true,
		utils.OptsResourcesProfileIDs: []string{"lines", "seconds"}, utils.OptsResourcesUnitsOf: units}
	if final {
		opts[utils.OptsResourcesFinal] = true
	}
	return &utils.CGREvent{Tenant: "t", ID: id, Event: map[string]any{"Account": "a"}, APIOpts: opts}
}

// heldIn is what the service's resource id holds: [pending, posted].
func heldIn(t *testing.T, rS *ResourceService, id string) [2]float64 {
	t.Helper()
	var r Resource
	if err := rS.V1GetResource(context.Background(), &utils.TenantIDWithAPIOpts{TenantID: &utils.TenantID{
		Tenant: "t", ID: id}}, &r); err != nil {
		t.Fatal(err)
	}
	return held(&r)
}

// Through the API: a claim, a capture and a final capture leave what was posted stored, and the next claim sees it.
func TestCapturesThroughTheService(t *testing.T) {
	rS, store := captureService(t)
	var reply string
	if err := rS.V1AllocateResources(context.Background(), claimEvent("claim", "c1",
		map[string]any{"lines": 1, "seconds": 60}, false), &reply); err != nil {
		t.Fatal(err)
	}
	var excess map[string]float64
	if err := rS.V1CaptureResources(context.Background(), claimEvent("used-1", "c1", map[string]any{"seconds": 70},
		false), &excess); err != nil {
		t.Fatal(err)
	}
	if excess["seconds"] != 10 {
		t.Fatalf("excess %v, want seconds 10", excess)
	}
	if err := rS.V1CaptureResources(context.Background(), claimEvent("used-2", "c1", map[string]any{"seconds": 5},
		true), &excess); err != nil {
		t.Fatal(err)
	}
	stored, err := store.GetResourceDrv("t", "seconds")
	if err != nil {
		t.Fatal(err)
	}
	if stored.Posted != 75 || len(stored.Usages) != 0 {
		t.Fatalf("seconds stored posted %v with %d claims, want 75 and none", stored.Posted, len(stored.Usages))
	}
	if err := rS.V1AllocateResources(context.Background(), claimEvent("claim-2", "c2",
		map[string]any{"lines": 1, "seconds": 26}, false), &reply); err == nil {
		t.Fatal("26 s on 100 with 75 posted was taken")
	}
}

// A capture whose store fails is answered with the error and leaves memory as it was: asked again once the store is
// back, it posts once.
func TestACaptureNotStoredIsNotKept(t *testing.T) {
	rS, store := captureService(t)
	var reply string
	if err := rS.V1AllocateResources(context.Background(), claimEvent("claim", "c1",
		map[string]any{"lines": 1, "seconds": 60}, false), &reply); err != nil {
		t.Fatal(err)
	}
	var excess map[string]float64
	store.fail = true
	if err := rS.V1CaptureResources(context.Background(), claimEvent("used", "c1", map[string]any{"seconds": 20},
		true), &excess); err == nil {
		t.Fatal("a capture whose store failed was answered as done")
	}
	if got := [2][2]float64{heldIn(t, rS, "lines"), heldIn(t, rS, "seconds")}; got != [2][2]float64{{1, 0}, {60, 0}} {
		t.Fatalf("pending and posted %v after a failed store, want [[1 0] [60 0]]", got)
	}
	store.fail = false
	if err := rS.V1CaptureResources(context.Background(), claimEvent("used", "c1", map[string]any{"seconds": 20},
		true), &excess); err != nil {
		t.Fatal(err)
	}
	if got := [2][2]float64{heldIn(t, rS, "lines"), heldIn(t, rS, "seconds")}; got != [2][2]float64{{0, 0}, {0, 20}} {
		t.Fatalf("pending and posted %v, want [[0 0] [0 20]]", got)
	}
}

// Units are whole counts of an allowance's smallest step (TigerBeetle's integer amounts): a claim or capture of a
// fraction, or of more than float64 counts exactly, is refused before anything changes, so totals never drift.
func TestUnitsAreWholeCounts(t *testing.T) {
	rS, _ := captureService(t)
	ctx := context.Background()
	var reply string
	for _, units := range []map[string]any{{"lines": 1, "seconds": 1.5}, {"lines": 1, "seconds": "0.1"},
		{"lines": float64(1<<53) + 2, "seconds": 1}} {
		if err := rS.V1AllocateResources(ctx, claimEvent("claim", "c1", units, false), &reply); err == nil {
			t.Errorf("claim of %v taken", units)
		}
	}
	if got := [2][2]float64{heldIn(t, rS, "lines"), heldIn(t, rS, "seconds")}; got != [2][2]float64{} {
		t.Fatalf("pending and posted %v after refused claims, want nothing", got)
	}
	if err := rS.V1AllocateResources(ctx, claimEvent("claim", "c1", map[string]any{"lines": 1, "seconds": 60}, false),
		&reply); err != nil {
		t.Fatal(err)
	}
	var excess map[string]float64
	if err := rS.V1CaptureResources(ctx, claimEvent("used", "c1", map[string]any{"seconds": 0.1}, false),
		&excess); err == nil {
		t.Fatal("a capture of 0.1 s taken")
	}
	if got := heldIn(t, rS, "seconds"); got != [2]float64{60, 0} {
		t.Fatalf("seconds pending, posted %v after a refused capture, want [60 0]", got)
	}
}

// A claim or a release whose store fails is answered with the error and leaves memory as it was, as a capture does.
func TestAClaimOrReleaseNotStoredIsNotKept(t *testing.T) {
	rS, store := captureService(t)
	ctx := context.Background()
	var reply string
	if err := rS.V1AllocateResources(ctx, claimEvent("claim", "c1", map[string]any{"lines": 1, "seconds": 60}, false),
		&reply); err != nil {
		t.Fatal(err)
	}
	store.fail = true
	if err := rS.V1AllocateResources(ctx, claimEvent("claim-2", "c2", map[string]any{"lines": 1, "seconds": 30},
		false), &reply); err == nil {
		t.Fatal("a claim whose store failed was answered as taken")
	}
	if err := rS.V1AllocateResources(ctx, claimEvent("claim-again", "c1", map[string]any{"lines": 1, "seconds": 90},
		false), &reply); err == nil {
		t.Fatal("a claim's change whose store failed was answered as taken")
	}
	if err := rS.V1ReleaseResources(ctx, claimEvent("release", "c1", map[string]any{"lines": 1, "seconds": 60},
		false), &reply); err == nil {
		t.Fatal("a release whose store failed was answered as done")
	}
	if got := [2][2]float64{heldIn(t, rS, "lines"), heldIn(t, rS, "seconds")}; got != [2][2]float64{{1, 0}, {60, 0}} {
		t.Fatalf("pending and posted %v after failed stores, want [[1 0] [60 0]]: only c1 as first claimed", got)
	}
}

// A capture tells what each resource it posted on holds posted once it posted, past the limit too; a resource it
// posted nothing on is not told.
func TestACaptureTellsWhatItsResourcesHoldPosted(t *testing.T) {
	rs := allowances() // seconds: 100
	for i, c := range []struct {
		units  map[string]float64
		posted map[string]float64
	}{
		{map[string]float64{"seconds": 70}, map[string]float64{"seconds": 70}},
		{map[string]float64{"seconds": 50, "lines": 0}, map[string]float64{"seconds": 120}},
		{map[string]float64{"seconds": 10, "lines": 2}, map[string]float64{"lines": 2, "seconds": 130}},
	} {
		if _, _, err := rs.capture(fmt.Sprintf("l%d", i), c.units, false); err != nil {
			t.Fatal(err)
		}
		if got := rs.posted(c.units); fmt.Sprint(got) != fmt.Sprint(c.posted) {
			t.Fatalf("capture %d of %v: posted %v, want %v", i, c.units, got, c.posted)
		}
	}
}
