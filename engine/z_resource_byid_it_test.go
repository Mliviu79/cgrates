//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// noneKey is the index entry of every profile without filters.
var noneKey = utils.ConcatenatedKey(utils.MetaNone, utils.MetaAny, utils.MetaAny)

// inputBytes is what Redis has received so far.
func inputBytes(t *testing.T, rs *RedisStorage) int64 {
	t.Helper()
	info, err := rs.client.Do(context.Background(), rs.client.B().Info().Section("stats").Build()).ToString()
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(info, "\r\n") {
		if v, ok := strings.CutPrefix(l, "total_net_input_bytes:"); ok {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
	}
	t.Fatal("no total_net_input_bytes")
	return 0
}

func byIDProfile(i int) *ResourceProfile {
	return &ResourceProfile{Tenant: "cgrates.org", ID: fmt.Sprintf("acct%05d/seconds", i), Limit: 100, Stored: true,
		UsageTTL: time.Hour, ThresholdIDs: []string{utils.MetaNone}, ByID: true}
}

// noneIndexed is whether id is in the index entry of profiles without filters.
func noneIndexed(t *testing.T, id string) bool {
	t.Helper()
	Cache.Clear(nil)
	idx, err := dm.GetIndexes(utils.CacheResourceFilterIndexes, "cgrates.org", false, false, noneKey)
	if err == utils.ErrNotFound {
		return false
	}
	if err != nil {
		t.Fatal(err)
	}
	return idx[noneKey].Has(id)
}

// A profile matched by ID costs one write of its own however many profiles the tenant has: writing 50 more after
// 2,000 sends Redis what writing 50 after 50 did (D16: each unfiltered profile's write rewrote the index entry of all
// of them).
func TestProfilesMatchedByIDCostTheSameAtAnyCount(t *testing.T) {
	mw, _ := newMoneyDM(t, utils.MetaRedis)
	rs := mw.(*RedisStorage)
	Cache.Clear(nil)
	write := func(from, to int) int64 {
		before := inputBytes(t, rs)
		for i := from; i < to; i++ {
			if err := dm.SetResourceProfile(byIDProfile(i), true); err != nil {
				t.Fatal(err)
			}
		}
		return inputBytes(t, rs) - before
	}
	// profiles matched by their fields, all in the index entry of unfiltered profiles: about 30 KB of it
	for i := range 1000 {
		p := byIDProfile(i)
		p.ID, p.ByID = fmt.Sprintf("native%05d", i), false
		if err := dm.SetResourceProfile(p, true); err != nil {
			t.Fatal(err)
		}
	}
	write(0, 50)
	early := write(50, 100)
	write(100, 2000)
	late := write(2000, 2050)
	if late > early*13/10 {
		t.Fatalf("50 profile writes sent %d bytes after 2,000 profiles, %d after 50", late, early)
	}
	if again := write(2000, 2050); again > early*13/10 {
		t.Fatalf("50 profiles written again sent %d bytes, written first after 50 %d", again, early)
	}
	if noneIndexed(t, byIDProfile(7).ID) {
		t.Fatal("a profile matched by ID is in the index of unfiltered profiles")
	}
	before := inputBytes(t, rs)
	if err := dm.RemoveResourceProfile("cgrates.org", byIDProfile(7).ID, true); err != nil {
		t.Fatal(err)
	}
	if sent := inputBytes(t, rs) - before; sent > early/50*4 {
		t.Fatalf("removing one profile sent %d bytes, writing one about %d", sent, early/50)
	}
	if !noneIndexed(t, "native00999") {
		t.Fatal("the profiles matched by their fields left the index")
	}
}

// A profile set again as matched by ID leaves the index it was in; set again without, it is indexed again.
func TestAProfileSetByIDLeavesTheIndex(t *testing.T) {
	_, _ = newMoneyDM(t, utils.MetaRedis)
	Cache.Clear(nil)
	p := byIDProfile(1)
	p.ByID = false
	if err := dm.SetResourceProfile(p, true); err != nil {
		t.Fatal(err)
	}
	if !noneIndexed(t, p.ID) {
		t.Fatal("an unfiltered profile not matched by ID is not indexed")
	}
	p.ByID = true
	if err := dm.SetResourceProfile(p, true); err != nil {
		t.Fatal(err)
	}
	if noneIndexed(t, p.ID) {
		t.Fatal("set again as matched by ID, the profile is still indexed")
	}
	p.ByID = false
	if err := dm.SetResourceProfile(p, true); err != nil {
		t.Fatal(err)
	}
	if !noneIndexed(t, p.ID) {
		t.Fatal("set again without ByID, the profile is not indexed")
	}
}
