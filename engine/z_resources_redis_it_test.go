//go:build integration
// +build integration

// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

func newResourcesRedis(t testing.TB) *RedisStorage {
	t.Helper()
	rs, err := NewRedisStorage("127.0.0.1:6379", 12, "", "", utils.MsgPack, 10, 20, "", false, 5*time.Second, 0, 0,
		0, 0, false, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rs.Close)
	return rs
}

// TestRedisKeepsEachUsageOnItsOwn: a resource stored, then a usage recorded, one cleared, one lapsed and stored
// again reads back as it is in memory, its index in expiry order; a store with changes unknown rewrites it whole.
func TestRedisKeepsEachUsageOnItsOwn(t *testing.T) {
	rs := newResourcesRedis(t)
	id := "lines-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	r := &Resource{Tenant: "t", ID: id, Usages: map[string]*ResourceUsage{}}
	record := func(uID string, ttl time.Duration) {
		t.Helper()
		r.ttl = &ttl
		if err := r.recordUsage(&ResourceUsage{Tenant: "t", ID: uID, Units: 1}); err != nil {
			t.Fatal(err)
		}
	}
	record("a", time.Hour)
	record("b", time.Hour)
	if err := rs.SetResourceDrv(r); err != nil {
		t.Fatal(err)
	}
	r.Stored()
	record("c", time.Minute)
	record("short", time.Millisecond)
	if err := r.clearUsage("a"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Millisecond)
	r.removeExpiredUnits()
	if ids, known := r.Changed(); !known || len(ids) != 3 {
		t.Fatalf("changed %v (%v), want c, short and a", ids, known)
	}
	if err := rs.SetResourceDrv(r); err != nil {
		t.Fatal(err)
	}
	r.Stored()
	got, err := rs.GetResourceDrv("t", id)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(got.TTLIdx) != "[c b]" || len(got.Usages) != 2 || got.Usages["b"] == nil || got.Usages["c"] == nil {
		t.Fatalf("read back %v %v, want c then b", got.TTLIdx, got.Usages)
	}
	if ids, known := got.Changed(); !known || len(ids) != 0 {
		t.Fatalf("read back with changes %v (%v), want none known", ids, known)
	}
	whole := &Resource{Tenant: "t", ID: id, Usages: map[string]*ResourceUsage{"z": {Tenant: "t", ID: "z", Units: 1}}}
	if err := rs.SetResourceDrv(whole); err != nil {
		t.Fatal(err)
	}
	if got, err = rs.GetResourceDrv("t", id); err != nil || len(got.Usages) != 1 || got.Usages["z"] == nil {
		t.Fatalf("rewritten whole: %v (%v), want z only", got, err)
	}
	if err := rs.RemoveResourceDrv("t", id); err != nil {
		t.Fatal(err)
	}
	if _, err := rs.GetResourceDrv("t", id); err != utils.ErrNotFound {
		t.Fatalf("removed: %v, want %v", err, utils.ErrNotFound)
	}
}

// TestRedisStoresTheResourcesOfAnAllocationTogether: the resources one allocation matched (an account's and its
// plan's, a parent's) are stored in one write, each with its own changes.
func TestRedisStoresTheResourcesOfAnAllocationTogether(t *testing.T) {
	rs := newResourcesRedis(t)
	stamp := strconv.FormatInt(time.Now().UnixNano(), 36)
	ttl := time.Hour
	var all []*Resource
	for _, id := range []string{"acc-" + stamp, "acc-" + stamp + "/plan", "parent-" + stamp} {
		r := &Resource{Tenant: "t", ID: id, Usages: map[string]*ResourceUsage{}, ttl: &ttl}
		if err := r.recordUsage(&ResourceUsage{Tenant: "t", ID: "old", Units: 1}); err != nil {
			t.Fatal(err)
		}
		all = append(all, r)
	}
	if err := rs.SetResourcesDrv(all); err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		r.Stored()
		if err := r.recordUsage(&ResourceUsage{Tenant: "t", ID: "s1", Units: 1}); err != nil {
			t.Fatal(err)
		}
		if err := r.clearUsage("old"); err != nil {
			t.Fatal(err)
		}
	}
	if err := rs.SetResourcesDrv(all); err != nil {
		t.Fatal(err)
	}
	for _, r := range all {
		got, err := rs.GetResourceDrv("t", r.ID)
		if err != nil || len(got.Usages) != 1 || got.Usages["s1"] == nil {
			t.Fatalf("%s read back %v (%v), want s1 only", r.ID, got, err)
		}
		if err := rs.RemoveResourceDrv("t", r.ID); err != nil {
			t.Fatal(err)
		}
	}
}

// BenchmarkRedisStoresOneUsage is one usage recorded and stored in a resource holding 5,000.
func BenchmarkRedisStoresOneUsage(b *testing.B) {
	rs := newResourcesRedis(b)
	ctx := context.Background()
	id := "bench-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	b.Cleanup(func() { _ = rs.client.Do(ctx, rs.client.B().Del().Key(utils.ResourcesPrefix+"t:"+id).Build()) })
	r := &Resource{Tenant: "t", ID: id, Usages: map[string]*ResourceUsage{}}
	ttl := time.Hour
	r.ttl = &ttl
	for i := range 5000 {
		_ = r.recordUsage(&ResourceUsage{Tenant: "t", ID: "held-" + strconv.Itoa(i), Units: 1})
	}
	if err := rs.SetResourceDrv(r); err != nil {
		b.Fatal(err)
	}
	r.Stored()
	for i := 0; b.Loop(); i++ {
		_ = r.recordUsage(&ResourceUsage{Tenant: "t", ID: "s-" + strconv.Itoa(i), Units: 1})
		if err := rs.SetResourceDrv(r); err != nil {
			b.Fatal(err)
		}
		r.Stored()
	}
}

// TestRedisKeepsWhatWasPosted: what captures posted is stored with the resource and reads back, a later store of
// one usage keeping it.
func TestRedisKeepsWhatWasPosted(t *testing.T) {
	rs := newResourcesRedis(t)
	id := "seconds-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	r := &Resource{Tenant: "t", ID: id, Usages: map[string]*ResourceUsage{}, Posted: 75}
	if err := rs.SetResourceDrv(r); err != nil {
		t.Fatal(err)
	}
	r.Stored()
	if err := r.recordUsage(&ResourceUsage{Tenant: "t", ID: "c1", Units: 10}); err != nil {
		t.Fatal(err)
	}
	r.Posted += 5
	if err := rs.SetResourceDrv(r); err != nil {
		t.Fatal(err)
	}
	got, err := rs.GetResourceDrv("t", id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Posted != 80 || got.TotalUsage() != 90 {
		t.Fatalf("read back posted %v total %v, want 80 and 90", got.Posted, got.TotalUsage())
	}
	if err := rs.RemoveResourceDrv("t", id); err != nil {
		t.Fatal(err)
	}
}

// TestRedisLetsAWindowGoAfterItsRetention: a window's record carries its keep-until as the key's expiry.
func TestRedisLetsAWindowGoAfterItsRetention(t *testing.T) {
	rs := newResourcesRedis(t)
	id := "seconds@" + strconv.FormatInt(time.Now().UnixNano(), 36)
	keep := time.Now().Add(48 * time.Hour).Truncate(time.Millisecond)
	r := &Resource{Tenant: "t", ID: id, Usages: map[string]*ResourceUsage{}, Posted: 1, keepUntil: keep}
	if err := rs.SetResourceDrv(r); err != nil {
		t.Fatal(err)
	}
	at, err := rs.client.Do(context.Background(), rs.client.B().Pexpiretime().Key(utils.ResourcesPrefix+
		r.TenantID()).Build()).AsInt64()
	if err != nil {
		t.Fatal(err)
	}
	if at != keep.UnixMilli() {
		t.Fatalf("expires at %d, want %d", at, keep.UnixMilli())
	}
	if err := rs.RemoveResourceDrv("t", id); err != nil {
		t.Fatal(err)
	}
}
