// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"slices"
	"testing"
	"time"
)

// What a store writes of a resource is what changed since it was stored: its head (Posted) only when Posted moved, a
// usage only when it was recorded or cleared, its expiry only when the store does not have it (D17).
func TestAStoreWritesOnlyWhatChanged(t *testing.T) {
	rs := &RedisStorage{ms: NewCodecMsgpackMarshaler()}
	r := &Resource{Tenant: "t", ID: "r", Usages: map[string]*ResourceUsage{},
		rPrf: &ResourceProfile{ID: "r", Limit: -1}, keepUntil: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)}
	r.Stored()
	if r.unstored() {
		t.Fatal("a resource just stored holds something unstored")
	}
	r.putUsage(&ResourceUsage{Tenant: "t", ID: "c1", Units: 5})
	_, set, _, err := rs.resourceChanges(r)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(set[:1], []string{redisUsageField + "c1"}) || len(set) != 2 {
		t.Fatalf("a claim writes %q, want only its usage", set)
	}
	r.Stored()
	if _, _, err := Resources([]*Resource{r}).capture("c1", map[string]float64{"r": 0}, false); err != nil {
		t.Fatal(err)
	}
	if r.unstored() {
		t.Fatal("a capture of nothing left the resource to be written")
	}
	if _, _, err := Resources([]*Resource{r}).capture("c1", map[string]float64{"r": 2}, false); err != nil {
		t.Fatal(err)
	}
	if _, set, _, err = rs.resourceChanges(r); err != nil {
		t.Fatal(err)
	}
	if len(set) != 4 || set[0] != redisResourceField {
		t.Fatalf("a capture of 2 writes %q, want its head and its usage", set)
	}
	if args, _ := rs.redisResourceArgs(nil, r); args[1] != "0" {
		t.Fatalf("an expiry the store has is set again: %q", args[:2])
	}
	r.keepUntil = r.keepUntil.Add(time.Hour)
	if args, _ := rs.redisResourceArgs(nil, r); args[1] == "0" {
		t.Fatal("a changed expiry is not set")
	}
}
