// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"testing"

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
	if _, err := rs.allocateAll(ru, false); err != utils.ErrResourceUnavailable {
		t.Fatalf("allocation with every matched resource: %v, want %v", err, utils.ErrResourceUnavailable)
	}
	if _, has := rs[0].Usages[ru.ID]; has {
		t.Fatal("a refused allocation was recorded")
	}
	rs.clearUsage("parba") // one of the parent's usages ends
	if _, err := rs.allocateAll(ru, false); err != nil {
		t.Fatalf("allocation once the parent has room: %v", err)
	}
	// the same allocation asked again is not refused for its own unit
	if _, err := rs.allocateAll(ru, false); err != nil {
		t.Fatalf("the same allocation asked again: %v", err)
	}
	if got := rs[1].TotalUsage(); got != 100 {
		t.Fatalf("parent usage %v, want 100: the allocation is held once", got)
	}
}
