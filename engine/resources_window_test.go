// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"testing"
	"time"

	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/guardian"
	"github.com/cgrates/cgrates/utils"
)

func mustTime(t *testing.T, zone, at string) time.Time {
	t.Helper()
	loc, err := time.LoadLocation(zone)
	if err != nil {
		t.Fatal(err)
	}
	tm, err := time.ParseInLocation("2006-01-02 15:04", at, loc)
	if err != nil {
		t.Fatal(err)
	}
	return tm
}

// Windows follow their interval from the anchor, both ways, in the recurrence's zone: a day across a clock change is
// 23 hours, a month anchored on the 31st ends on a shorter month's last day without drifting, and a time on a
// window's start belongs to that window.
func TestWindowsFollowTheirRecurrence(t *testing.T) {
	const ro = "Europe/Bucharest"
	for _, c := range []struct {
		name, interval, zone, anchor, at, start, end string
	}{
		{"a day", "P1D", ro, "2026-12-01 00:00", "2026-12-18 10:00", "2026-12-18 00:00", "2026-12-19 00:00"},
		{"a day before the anchor", "P1D", ro, "2026-12-01 00:00", "2026-11-03 23:59", "2026-11-03 00:00",
			"2026-11-04 00:00"},
		{"the day clocks go forward", "P1D", ro, "2026-01-01 00:00", "2026-03-29 12:00", "2026-03-29 00:00",
			"2026-03-30 00:00"},
		{"a week", "P1W", ro, "2026-12-07 00:00", "2026-12-20 23:00", "2026-12-14 00:00", "2026-12-21 00:00"},
		{"February from the 31st", "P1M", ro, "2026-01-31 00:00", "2026-03-01 00:00", "2026-02-28 00:00",
			"2026-03-31 00:00"},
		{"March from the 31st", "P1M", ro, "2026-01-31 00:00", "2026-03-31 00:00", "2026-03-31 00:00",
			"2026-04-30 00:00"},
		{"a month before the anchor", "P1M", ro, "2026-01-31 00:00", "2025-12-31 08:00", "2025-12-31 00:00",
			"2026-01-31 00:00"},
		{"a quarter", "P3M", ro, "2026-01-15 09:00", "2026-07-15 08:59", "2026-04-15 09:00", "2026-07-15 09:00"},
		{"a year", "P1Y", ro, "2024-02-29 00:00", "2025-03-01 00:00", "2025-02-28 00:00", "2026-02-28 00:00"},
		{"utc", "P1D", "UTC", "2026-12-01 00:00", "2026-12-18 23:59", "2026-12-18 00:00", "2026-12-19 00:00"},
	} {
		t.Run(c.name, func(t *testing.T) {
			p, err := (&Recurrence{Interval: c.interval, Anchor: mustTime(t, c.zone, c.anchor),
				TimeZone: c.zone}).period()
			if err != nil {
				t.Fatal(err)
			}
			start, end := p.at(mustTime(t, c.zone, c.at))
			if want := mustTime(t, c.zone, c.start); !start.Equal(want) {
				t.Fatalf("start %v, want %v", start, want)
			}
			if want := mustTime(t, c.zone, c.end); !end.Equal(want) {
				t.Fatalf("end %v, want %v", end, want)
			}
		})
	}
	if start, end := mustTime(t, ro, "2026-03-29 00:00"), mustTime(t, ro, "2026-03-30 00:00"); end.Sub(start) !=
		23*time.Hour {
		t.Fatalf("the day clocks go forward is %v long, want 23h", end.Sub(start))
	}
	for _, bad := range []string{"", "P", "P0D", "PT1H", "1D", "P1.5D"} {
		if _, err := (&Recurrence{Interval: bad}).period(); err == nil {
			t.Errorf("interval %q taken", bad)
		}
	}
	if _, err := (&Recurrence{Interval: "P1D", TimeZone: "Nowhere/Else"}).period(); err == nil {
		t.Error("an unknown time zone taken")
	}
}

// windowService is a ResourceS storing each change at once over a daily seconds allowance (100, Bucharest days) and
// account lines (10, no windows), both of account a.
func windowService(t *testing.T, retention time.Duration) (*ResourceService, *DataManager) {
	t.Helper()
	Cache.Clear(nil)
	cfg := config.NewDefaultCGRConfig()
	cfg.ResourceSCfg().StoreInterval = -1
	data, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	dm := NewDataManager(data, cfg.CacheCfg(), nil)
	for _, p := range []*ResourceProfile{
		{Tenant: "t", ID: "lines", ThresholdIDs: []string{utils.MetaNone}, Limit: 10, Weight: 20, UsageTTL: time.Hour,
			Stored: true},
		{Tenant: "t", ID: "seconds", ThresholdIDs: []string{utils.MetaNone}, Limit: 100, Weight: 10,
			UsageTTL: time.Hour, Stored: true, WindowRetention: retention, Recurrence: &Recurrence{Interval: "P1D",
				Anchor: mustTime(t, "Europe/Bucharest", "2026-12-01 00:00"), TimeZone: "Europe/Bucharest"}},
	} {
		if err := dm.SetResourceProfile(p, true); err != nil {
			t.Fatal(err)
		}
	}
	return NewResourceService(dm, cfg, NewFilterS(cfg, nil, dm), nil), dm
}

// windowEvent is claimEvent happening at at.
func windowEvent(id, usage string, units map[string]any, final bool, at time.Time) *utils.CGREvent {
	ev := claimEvent(id, usage, units, final)
	ev.Time = &at
	return ev
}

// Each window is its own record: a day's claims and captures count in that day's record only, the next day starts
// empty, and usage reported late lands in the day it happened in.
func TestEachWindowIsItsOwnRecord(t *testing.T) {
	rS, dm := windowService(t, 0)
	// windows still to come: a claim ends with its window, so one in a day that passed holds nothing
	day1, day2 := mustTime(t, "Europe/Bucharest", "2036-12-17 22:00"), mustTime(t, "Europe/Bucharest", "2036-12-18 09:00")
	var reply string
	var excess map[string]float64
	ctx := context.Background()
	if err := rS.V1AllocateResources(ctx, windowEvent("claim-1", "c1", map[string]any{"lines": 1, "seconds": 60}, false,
		day1), &reply); err != nil {
		t.Fatal(err)
	}
	if err := rS.V1CaptureResources(ctx, windowEvent("used-1", "c1", map[string]any{"seconds": 60}, true, day1),
		&excess); err != nil {
		t.Fatal(err)
	}
	if err := rS.V1AllocateResources(ctx, windowEvent("claim-2", "c2", map[string]any{"lines": 1, "seconds": 60}, false,
		day2), &reply); err != nil {
		t.Fatalf("60 s on the next day, whose window is empty: %v", err)
	}
	if err := rS.V1AllocateResources(ctx, windowEvent("claim-3", "c3", map[string]any{"lines": 1, "seconds": 50}, false,
		day2), &reply); err == nil {
		t.Fatal("50 s on a day with 60 held was taken")
	}
	if err := rS.V1CaptureResources(ctx, windowEvent("late", "c1", map[string]any{"seconds": 30}, false, day1),
		&excess); err != nil {
		t.Fatal(err)
	}
	stored := func(id string) [2]float64 {
		t.Helper()
		r, err := dm.GetResource("t", id, true, false, utils.NonTransactional)
		if err != nil {
			t.Fatalf("%s: %v", id, err)
		}
		return held(r)
	}
	if got := stored("seconds@20361216T220000Z"); got != [2]float64{0, 90} {
		t.Fatalf("the 17th's seconds pending, posted %v, want [0 90]: the late 30 s land there", got)
	}
	if got := stored("seconds@20361217T220000Z"); got != [2]float64{60, 0} {
		t.Fatalf("the 18th's seconds pending, posted %v, want [60 0]", got)
	}
}

// A claim lapses at its window's end at the latest, whatever its usage TTL: no claim spans two windows.
func TestAClaimEndsWithItsWindow(t *testing.T) {
	end := time.Now().Add(time.Minute)
	ttl := time.Hour
	r := &Resource{Tenant: "t", ID: "seconds@w", Usages: map[string]*ResourceUsage{}, ttl: &ttl, windowEnd: end}
	if err := r.recordUsage(&ResourceUsage{Tenant: "t", ID: "c1", Units: 60}); err != nil {
		t.Fatal(err)
	}
	if got := r.Usages["c1"].ExpiryTime; !got.Equal(end) {
		t.Fatalf("a claim with a 1 h TTL a minute before its window ends lapses at %v, want %v", got, end)
	}
	never := time.Duration(-1)
	r.ttl = &never
	if err := r.recordUsage(&ResourceUsage{Tenant: "t", ID: "c2", Units: 1}); err != nil {
		t.Fatal(err)
	}
	if got := r.Usages["c2"].ExpiryTime; !got.Equal(end) {
		t.Fatalf("a claim with no TTL lapses at %v, want its window's end %v", got, end)
	}
	soon := time.Second
	r.ttl = &soon
	if err := r.recordUsage(&ResourceUsage{Tenant: "t", ID: "c3", Units: 1}); err != nil {
		t.Fatal(err)
	}
	if got := r.Usages["c3"].ExpiryTime; !got.Before(end) {
		t.Fatalf("a claim with a 1 s TTL lapses at %v, want before its window ends", got)
	}
}

// A profile whose recurrence cannot be counted is refused when it is set, not when an event first takes it.
func TestAProfileWithABadRecurrenceIsRefused(t *testing.T) {
	_, dm := windowService(t, 0)
	if err := dm.SetResourceProfile(&ResourceProfile{Tenant: "t", ID: "hours", Limit: 1,
		Recurrence: &Recurrence{Interval: "PT1H"}}, true); err == nil {
		t.Fatal("a profile counted per PT1H was set")
	}
	if _, err := dm.GetResourceProfile("t", "hours", false, false, utils.NonTransactional); err != utils.ErrNotFound {
		t.Fatalf("the refused profile reads back: %v", err)
	}
}

// A profile cloned keeps its recurrence apart from the original.
func TestAProfileCloneKeepsItsRecurrence(t *testing.T) {
	rp := &ResourceProfile{ID: "seconds", WindowRetention: time.Hour, Recurrence: &Recurrence{Interval: "P1D"}}
	cln := rp.Clone()
	if cln.WindowRetention != time.Hour || cln.Recurrence == nil || cln.Recurrence.Interval != "P1D" {
		t.Fatalf("clone %+v, want the recurrence and retention", cln)
	}
	cln.Recurrence.Interval = "P1M"
	if rp.Recurrence.Interval != "P1D" {
		t.Fatal("changing the clone's recurrence changed the original")
	}
}

// GetResourceWithConfig locks the profile before its resource, as a debit's allowance steps do: while it waits for a
// profile a debit holds, it holds no resource the debit needs next.
func TestGetResourceWithConfigWaitsForTheProfileHoldingNoResource(t *testing.T) {
	rS, _ := windowService(t, 0)
	profile := guardian.Guardian.GuardIDs("", 0, resourceProfileLockKey("t", "lines"))
	answered := make(chan error, 1)
	go func() {
		var got ResourceWithConfig
		answered <- rS.V1GetResourceWithConfig(context.Background(),
			&utils.TenantIDWithAPIOpts{TenantID: &utils.TenantID{Tenant: "t", ID: "lines"}}, &got)
	}()
	time.Sleep(50 * time.Millisecond) // it is waiting for the profile by now
	took := make(chan string, 1)
	go func() { took <- guardian.Guardian.GuardIDs("", 0, resourceLockKey("t", "lines")) }()
	select {
	case resource := <-took:
		guardian.Guardian.UnguardIDs(resource)
		guardian.Guardian.UnguardIDs(profile)
	case <-time.After(2 * time.Second):
		t.Error("the holder of the profile cannot take its resource: each waits on the other")
		guardian.Guardian.UnguardIDs(profile)
		guardian.Guardian.UnguardIDs(<-took)
	}
	if err := <-answered; err != nil {
		t.Fatal(err)
	}
}
