// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"sync"
	"testing"
	"time"

	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// allowances is an account's lines (10) and its seconds of a day (100), as one claim holds against both.
func allowances() Resources {
	lines := &Resource{Tenant: "t", ID: "lines", Usages: map[string]*ResourceUsage{},
		rPrf: &ResourceProfile{Tenant: "t", ID: "lines", Limit: 10, Weight: 20}}
	seconds := &Resource{Tenant: "t", ID: "seconds", Usages: map[string]*ResourceUsage{},
		rPrf: &ResourceProfile{Tenant: "t", ID: "seconds", Limit: 100, Weight: 10}}
	rs := Resources{lines, seconds}
	rs.Sort()
	return rs
}

// One claim takes its own quantity from each resource, all or none: a line and 60 s, then a second claim refused for
// the seconds takes no line either; asked again, a claim replaces what it held.
func TestAClaimTakesItsOwnUnitsFromEachResourceAllOrNone(t *testing.T) {
	rs := allowances()
	units := map[string]float64{"lines": 1, "seconds": 60}
	if _, err := rs.allocateEach(&ResourceUsage{Tenant: "t", ID: "c1"}, units, false, nil); err != nil {
		t.Fatal(err)
	}
	if got := [2]float64{rs[0].TotalUsage(), rs[1].TotalUsage()}; got != [2]float64{1, 60} {
		t.Fatalf("lines, seconds held %v, want [1 60]", got)
	}
	if _, err := rs.allocateEach(&ResourceUsage{Tenant: "t", ID: "c2"}, units, false, nil); err !=
		utils.ErrResourceUnavailable {
		t.Fatalf("second claim of 60 s on 100: %v, want %v", err, utils.ErrResourceUnavailable)
	}
	if got := rs[0].TotalUsage(); got != 1 {
		t.Fatalf("lines held %v after a refused claim, want 1: it took nothing", got)
	}
	if _, err := rs.allocateEach(&ResourceUsage{Tenant: "t", ID: "c1"},
		map[string]float64{"lines": 1, "seconds": 90}, false, nil); err != nil {
		t.Fatalf("the same claim asking for 90 s instead of its 60: %v", err)
	}
	if got := [2]float64{rs[0].TotalUsage(), rs[1].TotalUsage()}; got != [2]float64{1, 90} {
		t.Fatalf("lines, seconds held %v, want [1 90]: the claim replaced", got)
	}
	if _, err := rs.allocateEach(&ResourceUsage{Tenant: "t", ID: "c3"}, map[string]float64{"lines": 1}, false,
		nil); err == nil {
		t.Fatal("a claim naming no units for a matched resource was taken")
	}
}

// Ten claims at once, each a line and 30 s, on 10 lines and 100 s: exactly three get through, each holding both.
func TestClaimsAtOnceNeverPassAnyResource(t *testing.T) {
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	data, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	dm := NewDataManager(data, cfg.CacheCfg(), nil)
	for _, p := range []*ResourceProfile{
		{Tenant: "t", ID: "lines", ThresholdIDs: []string{utils.MetaNone}, Limit: 10, Weight: 20, UsageTTL: time.Hour},
		{Tenant: "t", ID: "seconds", ThresholdIDs: []string{utils.MetaNone}, Limit: 100, Weight: 10,
			UsageTTL: time.Hour},
	} {
		if err := dm.SetResourceProfile(p, true); err != nil {
			t.Fatal(err)
		}
	}
	rS := NewResourceService(dm, cfg, NewFilterS(cfg, nil, dm), nil)
	var mu sync.Mutex
	won := 0
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			id := "call-" + string(rune('a'+i))
			var reply string
			if err := rS.V1AllocateResources(context.Background(), &utils.CGREvent{Tenant: "t", ID: id,
				Event: map[string]any{"Account": "a"}, APIOpts: map[string]any{utils.OptsResourcesUsageID: id,
					utils.OptsResourcesAllMatched: true, utils.OptsResourcesProfileIDs: []string{"lines", "seconds"},
					utils.OptsResourcesUnitsOf: map[string]any{"lines": 1, "seconds": "30"}}}, &reply); err == nil {
				mu.Lock()
				won++
				mu.Unlock()
			} else {
				t.Log(err)
			}
		})
	}
	wg.Wait()
	if won != 3 {
		t.Fatalf("%d claims of 30 s got through on 100 s, want 3", won)
	}
	for id, want := range map[string]float64{"lines": 3, "seconds": 90} {
		var r Resource
		if err := rS.V1GetResource(context.Background(), &utils.TenantIDWithAPIOpts{TenantID: &utils.TenantID{
			Tenant: "t", ID: id}}, &r); err != nil {
			t.Fatal(err)
		}
		if got := r.TotalUsage(); got != want {
			t.Fatalf("%s held %v, want %v", id, got, want)
		}
	}
}
