// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// credit is one resource of limit 75 holding nothing: a call's credit in whole units.
func credit() Resources {
	return Resources{&Resource{Tenant: "t", ID: "credit", Usages: map[string]*ResourceUsage{},
		rPrf: &ResourceProfile{Tenant: "t", ID: "credit", Limit: 75, Weight: 10}}}
}

func applied(t *testing.T, rs Resources, s *AllowanceStep) *AllowanceDone {
	t.Helper()
	if err := s.check(); err != nil {
		t.Fatal(err)
	}
	done, _, err := applyStep(rs, s, "t", "t:acc", nil)
	if err != nil {
		t.Fatal(err)
	}
	return done
}

func claimAgain(upTo float64, covered float64) *AllowanceStep {
	s := &AllowanceStep{Op: AllowanceClaim, UsageID: "call/c1", ProfileIDs: []string{"credit"},
		UnitsOf: map[string]float64{"credit": 1}, UpTo: upTo}
	if covered != 0 {
		s.Covered = map[string]float64{"credit": covered}
	}
	return s
}

func postOnClaim(units float64, final bool) *AllowanceStep {
	op := AllowanceCapture
	if final {
		op = AllowanceFinal
	}
	return &AllowanceStep{Op: op, UsageID: "call/c1", ProfileIDs: []string{"credit"},
		UnitsOf: map[string]float64{"credit": units}}
}

// A renewal keeps what the call reported used and nothing posted yet (its liability) and claims the next grant on
// top: 75 credits, a grant of 60, a renewal after 30 used and not yet posted grants 45, not 60 (RFC 8506 update,
// Stripe multicapture: authorization and captures apart).
func TestARenewalKeepsTheCallsUnpostedUse(t *testing.T) {
	rs := credit()
	if got := applied(t, rs, claimAgain(60, 0)).Granted; got != 60 {
		t.Fatalf("first grant %v, want 60", got)
	}
	if got := applied(t, rs, claimAgain(60, 30)).Granted; got != 45 {
		t.Fatalf("renewal after 30 used and unposted granted %v, want 45", got)
	}
	if got := rs[0].TotalUsage(); got != 75 {
		t.Fatalf("held %v, want 75 (30 liability + 45 authorized)", got)
	}
}

// A capture settles the liability first; what it posts past the liability comes out of the authorization, and the
// capture tells what the claim still holds and how much of it is liability, so the caller sees an authorization no
// longer covered: actual use 40 against 30 estimated leaves 35 for 45 authorized.
func TestACaptureTellsWhatTheClaimStillCovers(t *testing.T) {
	rs := credit()
	applied(t, rs, claimAgain(60, 0))
	applied(t, rs, claimAgain(60, 30))
	done := applied(t, rs, postOnClaim(40, false))
	if done.Held["credit"] != 35 || done.Liability["credit"] != 0 || done.Free["credit"] != 0 {
		t.Fatalf("held %v liability %v free %v, want 35, 0 and 0", done.Held, done.Liability, done.Free)
	}
	if len(done.Excess) != 0 {
		t.Fatalf("excess %v, want none: the claim held it", done.Excess)
	}
}

// Reports are cumulative: one older or repeated never lowers what the claim keeps.
func TestAnOlderReportChangesNothing(t *testing.T) {
	rs := credit()
	applied(t, rs, claimAgain(30, 0))
	applied(t, rs, claimAgain(30, 20))
	if got := applied(t, rs, claimAgain(30, 10)).Granted; got != 30 {
		t.Fatalf("renewal with an older report granted %v, want 30 (20 kept of 75)", got)
	}
	if got := rs[0].TotalUsage(); got != 50 {
		t.Fatalf("held %v, want 50: 20 kept + 30", got)
	}
}

// A final lets the authorization go at once and keeps the liability until it is posted: late lines settle it and
// the claim goes when nothing is owed.
func TestAFinalKeepsTheLiabilityUntilItIsPosted(t *testing.T) {
	rs := credit()
	applied(t, rs, claimAgain(60, 0))
	ttl := time.Minute
	final := postOnClaim(0, true)
	final.Covered, final.TTL = map[string]float64{"credit": 50}, &ttl
	done := applied(t, rs, final)
	if done.Held["credit"] != 50 || done.Liability["credit"] != 50 {
		t.Fatalf("after the final held %v liability %v, want 50 and 50", done.Held, done.Liability)
	}
	if got := rs[0].TotalUsage(); got != 50 {
		t.Fatalf("held %v, want 50", got)
	}
	if got := applied(t, rs, postOnClaim(30, false)).Held["credit"]; got != 20 {
		t.Fatalf("held %v after 30 posted, want 20", got)
	}
	applied(t, rs, postOnClaim(20, false))
	if _, has := rs[0].Usages["call/c1"]; has {
		t.Fatalf("claim kept after its liability was posted: %+v", rs[0].Usages["call/c1"])
	}
}

// A final that tells what was used in all settles the claim at that, below what a claim covered by estimate before it:
// 45 covered, 30 used, 30 held, and 15 free again at once. One that tells nothing keeps what was covered.
func TestAFinalSettlesAtWhatWasUsed(t *testing.T) {
	ttl := time.Minute
	for name, tc := range map[string]struct {
		told map[string]float64
		held float64
	}{"told": {map[string]float64{"credit": 30}, 30}, "none used": {map[string]float64{"credit": 0}, 0}, "untold": {nil, 45}} {
		t.Run(name, func(t *testing.T) {
			rs := credit()
			applied(t, rs, claimAgain(60, 0))
			applied(t, rs, claimAgain(60, 45))
			final := postOnClaim(0, true)
			final.Covered, final.TTL = tc.told, &ttl
			applied(t, rs, final)
			if got := rs[0].TotalUsage(); got != tc.held {
				t.Fatalf("held %v, want %v", got, tc.held)
			}
		})
	}
}

// A capture tells the room its resources have left for anyone, what an authorization no longer covered by its own
// claim could still draw on: 75, 30 claimed, 10 posted leaves 45.
func TestACaptureTellsTheRoomLeft(t *testing.T) {
	rs := credit()
	applied(t, rs, claimAgain(30, 0))
	if got := applied(t, rs, postOnClaim(10, false)).Free["credit"]; got != 45 {
		t.Fatalf("free %v, want 45", got)
	}
}

// A capture past what its claim held while other claims hold the rest tells how far the profile is short of what
// it promised (holds and posts past its limit), the room the caller has to win back by cutting other grants: 75,
// another call holding 50, this call holding 25 and posting 40 leaves the profile 15 short.
func TestACaptureTellsHowFarItsProfileIsShort(t *testing.T) {
	rs := credit()
	other := claimAgain(50, 0)
	other.UsageID = "call/c2"
	applied(t, rs, other)
	applied(t, rs, claimAgain(60, 0))
	done := applied(t, rs, postOnClaim(40, false))
	if got := done.Short["credit"]; got != 15 {
		t.Fatalf("short %v, want 15", done.Short)
	}
	if got := applied(t, rs, postOnClaim(0, false)).Short["credit"]; got != 15 {
		t.Fatalf("short %v on the next capture, want 15 told while it lasts", got)
	}
}

// A claim that gives room back (a cut: decided already, taking exactly Granted) tells what is still short on every
// profile it touched, so the caller acts on the state as it is, not on the shortfall it began with: 15 short, the
// other call cut from 50 to 40 leaves 5, to 35 nothing.
func TestACutTellsWhatIsStillShort(t *testing.T) {
	rs := credit()
	other := claimAgain(50, 0)
	other.UsageID = "call/c2"
	applied(t, rs, other)
	applied(t, rs, claimAgain(60, 0))
	applied(t, rs, postOnClaim(40, false))
	cut := func(keep float64) *AllowanceStep {
		s := claimAgain(1<<20, 0)
		s.UsageID, s.Admitted, s.Granted = "call/c2", true, keep
		return s
	}
	if got := applied(t, rs, cut(40)).Short["credit"]; got != 5 {
		t.Fatalf("short after a cut to 40: %v, want 5", got)
	}
	if got := applied(t, rs, cut(35)).Short; len(got) != 0 {
		t.Fatalf("short after a cut to 35: %v, want nothing", got)
	}
}

// A cut asked from a shortfall gives back only what is short now (Shortfall): 15 short, the other call asked to keep
// nothing gives back 15 and keeps 35; asked again once nothing is short (a replay of an old shortfall), it gives
// back nothing.
func TestACutGivesBackOnlyWhatIsShortNow(t *testing.T) {
	rs := credit()
	other := claimAgain(50, 0)
	other.UsageID = "call/c2"
	applied(t, rs, other)
	applied(t, rs, claimAgain(60, 0))
	applied(t, rs, postOnClaim(40, false))
	cut := func(key string) *AllowanceStep {
		s := claimAgain(1<<20, 0)
		s.UsageID, s.Admitted, s.Granted, s.Shortfall = "call/c2", true, 0, true
		return s
	}
	if got := applied(t, rs, cut("a")); got.Granted != 35 || len(got.Short) != 0 {
		t.Fatalf("cut while 15 short kept %v, short %v; want 35 kept and nothing short", got.Granted, got.Short)
	}
	if got := applied(t, rs, cut("b")); got.Granted != 35 {
		t.Fatalf("cut with nothing short kept %v, want 35: nothing given back", got.Granted)
	}
}

// A cut tells what it gave back of the authorization (Given), apart from the liability the claim keeps: a call with
// a 50 grant that reported 20 used (its liability) holds 30 authorized; with nothing short a cut gives back nothing,
// and 5 short gives back 5, whatever the claim's liability.
func TestACutTellsWhatItGaveBackOfTheAuthorization(t *testing.T) {
	rs := credit()
	applied(t, rs, claimAgain(50, 0))
	report := postOnClaim(0, false)
	report.Covered = map[string]float64{"credit": 20}
	applied(t, rs, report)
	cut := func() *AllowanceStep {
		s := claimAgain(1<<20, 20)
		s.Admitted, s.Granted, s.Shortfall = true, 0, true
		return s
	}
	if got := applied(t, rs, cut()); got.Granted != 30 || got.Given != 0 {
		t.Fatalf("nothing short: kept %v, gave back %v; want 30 kept, nothing given back", got.Granted, got.Given)
	}
	other := claimAgain(50, 0)
	other.UsageID = "call/c2"
	other.UpTo, other.Admitted, other.Granted = 30, true, 30 // decided: 75 limit, 50 + 30 held: 5 short
	applied(t, rs, other)
	if got := applied(t, rs, cut()); got.Granted != 25 || got.Given != 5 {
		t.Fatalf("5 short: kept %v, gave back %v; want 25 kept, 5 given back", got.Granted, got.Given)
	}
}

// Use reported past what the claim was authorized is held whole: consumption is never refused, so a call granted 60
// of 75 that reports 75 used leaves no room, and its renewal is refused rather than granted the 15 the grant never
// counted (RFC 8506: reported usage is debited whole; the next grant only comes from what is left).
func TestUseReportedPastTheGrantIsHeldWhole(t *testing.T) {
	rs := credit()
	applied(t, rs, claimAgain(60, 0))
	if done, _, err := applyStep(rs, claimAgain(60, 75), "t", "t:acc", nil); err == nil {
		t.Fatalf("renewal after 75 used on a grant of 60 granted %v, want it refused", done.Granted)
	}
}

// A capture covering past what its claim holds keeps the owed rest held: 60 authorized, 75 reported, 40 posted
// leaves 35 owed and the profile no room for another call.
func TestACaptureKeepsTheUseOwedPastTheClaim(t *testing.T) {
	rs := credit()
	applied(t, rs, claimAgain(60, 0))
	capture := postOnClaim(40, false)
	capture.Covered = map[string]float64{"credit": 75}
	if got := applied(t, rs, capture).Liability["credit"]; got != 35 {
		t.Fatalf("liability %v, want 35 owed", got)
	}
	other := claimAgain(60, 0)
	other.UsageID = "call/c2"
	if done, _, err := applyStep(rs, other, "t", "t:acc", nil); err == nil {
		t.Fatalf("another call granted %v while 35 is owed and 40 posted of 75, want it refused", done.Granted)
	}
}

// A claim tells when the window it counts in ends on each recurring profile, so use reported after it is told apart
// by when it occurred: a daily profile claimed on at 23:59:30 ends at midnight; a profile without windows tells none.
func TestAClaimTellsWhenItsWindowEnds(t *testing.T) {
	rs := credit()
	rs = append(rs, &Resource{Tenant: "t", ID: "day@20261221T000000Z", Usages: map[string]*ResourceUsage{},
		rPrf: &ResourceProfile{Tenant: "t", ID: "day", Limit: 100, Weight: 5,
			Recurrence: &Recurrence{Interval: "P1D", Anchor: time.Date(2000, 1, 3, 0, 0, 0, 0, time.UTC)}}})
	s := claimAgain(60, 0)
	s.ProfileIDs = []string{"credit", "day"}
	s.UnitsOf = map[string]float64{"credit": 1, "day": 1}
	s.Time = time.Date(2026, 12, 21, 23, 59, 30, 0, time.UTC)
	done := applied(t, rs, s)
	if want := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC); len(done.Ends) != 1 || !done.Ends["day"].Equal(want) {
		t.Fatalf("ends %v, want only the day's, at %v", done.Ends, want)
	}
}

// A claim and a release tell the room their profiles have left for anyone, as a capture does, so the caller judges
// what is left from every commit: 75 credits, a claim of 60 leaves 15, its release 75.
func TestAClaimAndAReleaseTellTheRoomLeft(t *testing.T) {
	rs := credit()
	if done := applied(t, rs, claimAgain(60, 0)); done.Free["credit"] != 15 {
		t.Fatalf("claim free %v, want 15", done.Free)
	}
	release := &AllowanceStep{Op: AllowanceRelease, UsageID: "call/c1", ProfileIDs: []string{"credit"}}
	if done := applied(t, rs, release); done.Free["credit"] != 75 {
		t.Fatalf("release free %v, want 75", done.Free)
	}
}

// Every commit's steps carry one Seq, higher than any commit applied before it, so results that come back out of
// order are put back in order.
func TestEachCommitIsNumberedAfterTheOneBefore(t *testing.T) {
	rs := credit()
	commit := func(s *AllowanceStep) uint64 {
		t.Helper()
		done, _, _, err := applyAllowances([]Resources{rs, rs}, []*AllowanceStep{s, postOnClaim(0, false)}, "t",
			"t:acc", nil)
		if err != nil {
			t.Fatal(err)
		}
		if done[0].Seq == 0 || done[0].Seq != done[1].Seq {
			t.Fatalf("seqs %d and %d, want one, above 0", done[0].Seq, done[1].Seq)
		}
		return done[0].Seq
	}
	first := commit(claimAgain(60, 0))
	if next := commit(claimAgain(60, 10)); next <= first {
		t.Fatalf("seq %d after %d", next, first)
	}
}

// A session billed 10 whole, then every 6, with room for 75: a claim ends on a block it has room for and holds the
// blocks it starts, none starts without room for the first, and one answered before holds the blocks of what it was
// granted. A cut gives back whole blocks.
func TestAnUpToClaimCountsInBlocks(t *testing.T) {
	step := func(upTo, done float64, b AllowanceBlocks) *AllowanceStep {
		s := claimAgain(upTo, done)
		b.Done = done
		s.Blocks = map[string]AllowanceBlocks{"credit": b}
		return s
	}
	ten6 := AllowanceBlocks{First: 10, Every: 6}
	for name, tc := range map[string]struct {
		upTo, done    float64
		b             AllowanceBlocks
		granted, held float64
	}{
		"to the last whole block":    {upTo: 100, b: ten6, granted: 70, held: 70},
		"part of a block asked":      {upTo: 12, b: ten6, granted: 12, held: 16},
		"less than the first asked":  {upTo: 4, b: ten6, granted: 4, held: 10},
		"later in a block":           {upTo: 100, done: 12, b: ten6, granted: 58, held: 70},
		"by the unit past the first": {upTo: 100, b: AllowanceBlocks{First: 10}, granted: 75, held: 75},
		"every 30":                   {upTo: 100, b: AllowanceBlocks{Every: 30}, granted: 60, held: 60},
		"no blocks":                  {upTo: 4, granted: 4, held: 4},
	} {
		rs := credit()
		if tc.done != 0 {
			applied(t, rs, claimAgain(1, 0)) // what it covered is held once the claim is there
		}
		if got := applied(t, rs, step(tc.upTo, tc.done, tc.b)).Granted; got != tc.granted || rs[0].TotalUsage() != tc.held {
			t.Errorf("%s: granted %v holding %v, want %v holding %v", name, got, rs[0].TotalUsage(), tc.granted, tc.held)
		}
	}
	rs := credit()
	if _, _, err := applyStep(rs, step(100, 0, AllowanceBlocks{First: 76}), "t", "t:acc", nil); !errors.Is(err,
		utils.ErrResourceUnavailable) || !strings.Contains(err.Error(), "credit") || rs[0].TotalUsage() != 0 {
		t.Fatalf("a first block of 76 with 75: %v holding %v, want unavailable naming credit", err, rs[0].TotalUsage())
	}
	again := step(100, 0, AllowanceBlocks{First: 76})
	again.Admitted, again.Granted = true, 20
	if got := applied(t, rs, again).Granted; got != 20 || rs[0].TotalUsage() != 76 {
		t.Fatalf("an admitted claim granted %v holding %v, want 20 holding 76", got, rs[0].TotalUsage())
	}
	rs = credit()
	applied(t, rs, step(100, 0, ten6)) // 70
	rs[0].rPrf.Limit = 65              // 5 short: one block of 6
	cut := step(100, 0, ten6)
	cut.Admitted, cut.Shortfall, cut.Granted = true, true, 0
	if got := applied(t, rs, cut); got.Granted != 64 || got.Given != 6 || rs[0].TotalUsage() != 64 {
		t.Fatalf("a cut kept %v and gave %v holding %v, want 64, 6 and 64", got.Granted, got.Given, rs[0].TotalUsage())
	}
	for name, s := range map[string]*AllowanceStep{"below zero": step(100, 0, AllowanceBlocks{First: -1}),
		"no UpTo": step(0, 0, ten6)} {
		if err := s.check(); err == nil {
			t.Errorf("blocks %s taken", name)
		}
	}
}

// Blocks round a session as the engine's own rates do: a rate from 0 whose increment is the first block, then one from
// its end whose increment is the next; and the quantity granted for some room is the most those rates bill within it.
func TestBlocksRoundAsRatesDo(t *testing.T) {
	start := time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)
	for _, b := range []AllowanceBlocks{{First: 1, Every: 1}, {First: 10, Every: 1}, {First: 60, Every: 1},
		{First: 60, Every: 10}, {First: 60, Every: 30}, {First: 60, Every: 60}, {First: 10, Every: 5}, {First: 1, Every: 30}} {
		first, every := time.Duration(b.First)*time.Second, time.Duration(b.Every)*time.Second
		rates := &RateInterval{Timing: &RITiming{StartTime: "00:00:00"}, Rating: &RIRate{Rates: RateGroups{
			&RGRate{RateIncrement: first, RateUnit: time.Second, Value: 1},
			&RGRate{GroupIntervalStart: first, RateIncrement: every, RateUnit: time.Second, Value: 1}}}}
		var billed [201]float64
		for q := 1; q < len(billed); q++ {
			used := time.Duration(q) * time.Second
			ts := &TimeSpan{TimeStart: start, TimeEnd: start.Add(used), DurationIndex: used, ratingInfo: &RatingInfo{}}
			spans := []*TimeSpan{ts}
			if next := ts.SplitByRateInterval(rates, false); next != nil {
				spans = append(spans, next)
			}
			for _, s := range (&CallDescriptor{}).roundTimeSpansToIncrement(spans) {
				billed[q] += s.GetDuration().Seconds()
			}
			if got := b.counted(float64(q)); got != billed[q] {
				t.Fatalf("%+v: %d s counted %v, the rates bill %v", b, q, got, billed[q])
			}
		}
		for room := range 121 {
			var most float64
			for q := 1; q < len(billed); q++ {
				if billed[q] <= float64(room) {
					most = float64(q)
				}
			}
			if got := b.within(float64(room)); got != most {
				t.Fatalf("%+v: within %d s %v, the rates bill %v within it", b, room, got, most)
			}
		}
	}
}
