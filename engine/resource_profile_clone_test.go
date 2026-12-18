// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"reflect"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// A clone has every field of the profile: a field left out changes what the cached copy does (ByID, Ledger).
func TestAResourceProfileCloneKeepsEveryField(t *testing.T) {
	rp := &ResourceProfile{Tenant: "cgrates.org", ID: "p", FilterIDs: []string{"f"}, UsageTTL: time.Hour, Limit: 3,
		AllocationMessage: "m", Blocker: true, Stored: true, Weight: 2, ThresholdIDs: []string{"t"},
		Recurrence:      &Recurrence{Interval: "P1D", Anchor: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)},
		WindowRetention: time.Minute, Ledger: true, LedgerAccount: "a", ByID: true,
		ActivationInterval: &utils.ActivationInterval{ActivationTime: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}}
	v := reflect.ValueOf(*rp)
	for i := range v.NumField() {
		if f := v.Type().Field(i); f.IsExported() && v.Field(i).IsZero() {
			t.Fatalf("the test leaves field %s unset", f.Name)
		}
	}
	if got := rp.Clone(); !reflect.DeepEqual(got, rp) {
		t.Fatalf("clone %+v, want %+v", got, rp)
	}
}
