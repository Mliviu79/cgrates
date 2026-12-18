// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// limitedFixture is an account with credit for far more than its call_seconds limit of a day.
func limitedFixture(t *testing.T, max string) *creditFixture {
	t.Helper()
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 1e6
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: contract.DimensionCallSeconds, Period: contract.PeriodDay, Max: contract.Decimal(max)},
		}}); err != nil {
		t.Fatal(err)
	}
	return f
}

func reserveSeconds(t *testing.T, c *Credit, id string, qty int, now time.Time) contract.ReserveReply {
	t.Helper()
	r, err := c.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: id, Tenant: "platform", Account: "a",
		Metric: contract.DimensionCallSeconds, Quantity: contract.Decimal(strconv.Itoa(qty))}, now)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func grantSeconds(t *testing.T, c *Credit, call string, want int, now time.Time) int {
	t.Helper()
	r, err := c.Grant(t.Context(), &contract.GrantRequest{V: 1, CallID: call, Tenant: "platform", Account: "a",
		CardVersion: "c", Rate: "0.01", WantSeconds: want}, now)
	if err != nil {
		t.Fatal(err)
	}
	return r.GrantedSeconds
}

// Call time reserved on a limit is not granted again: grants and reservations draw on one limit, whichever came
// first, also after a restart (the reservation is read back) and when they come at once.
func TestGrantsAndReservationsDrawOnOneCallTimeLimit(t *testing.T) {
	t.Run("reserved then granted", func(t *testing.T) {
		f := limitedFixture(t, "100")
		if r := reserveSeconds(t, f.credit, "r1", 60, f.start); !r.Allowed {
			t.Fatalf("reserve 60 of 100: %+v", r)
		}
		if got := grantSeconds(t, f.credit, "g1", 60, f.start); got != 40 {
			t.Fatalf("granted %d s, want the 40 s the reservation leaves", got)
		}
	})
	t.Run("granted then reserved", func(t *testing.T) {
		f := limitedFixture(t, "100")
		if got := grantSeconds(t, f.credit, "g1", 60, f.start); got != 60 {
			t.Fatalf("granted %d s", got)
		}
		if r := reserveSeconds(t, f.credit, "r1", 60, f.start); r.Allowed {
			t.Fatalf("reserve 60 past a 60 s grant of 100: %+v, want refused", r)
		}
	})
	t.Run("reserved, restarted, granted", func(t *testing.T) {
		f := limitedFixture(t, "100")
		if r := reserveSeconds(t, f.credit, "r1", 60, f.start); !r.Allowed {
			t.Fatalf("reserve: %+v", r)
		}
		again := &Credit{Config: testCreditConfig, Engine: f.eng, Parents: f.parents, Store: f.credit.Store, Out: f.out}
		if err := again.Load(t.Context()); err != nil {
			t.Fatal(err)
		}
		if got := grantSeconds(t, again, "g1", 60, f.start); got != 40 {
			t.Fatalf("granted %d s after a restart, want 40", got)
		}
	})
	t.Run("lapsed reservation", func(t *testing.T) {
		f := limitedFixture(t, "100")
		reserveSeconds(t, f.credit, "r1", 60, f.start)
		if got := grantSeconds(t, f.credit, "g1", 60, f.start.Add(contract.ReservationLapse+time.Second)); got != 60 {
			t.Fatalf("granted %d s once the reservation lapsed, want 60", got)
		}
	})
	t.Run("released", func(t *testing.T) {
		f := limitedFixture(t, "100")
		reserveSeconds(t, f.credit, "r1", 60, f.start)
		if err := f.credit.Release(t.Context(), &contract.ReleaseRequest{V: 1, ID: "r1", Tenant: "platform",
			Account: "a"}); err != nil {
			t.Fatal(err)
		}
		if got := grantSeconds(t, f.credit, "g1", 60, f.start); got != 60 {
			t.Fatalf("granted %d s once the reservation was released, want 60", got)
		}
	})
	t.Run("at once", func(t *testing.T) {
		f := limitedFixture(t, "120")
		var mu sync.Mutex
		total := 0
		var wg sync.WaitGroup
		for i := range 10 {
			wg.Go(func() {
				id := strconv.Itoa(i)
				n := 0
				if i%2 == 0 {
					if r := reserveSeconds(t, f.credit, "r"+id, 30, f.start); r.Allowed {
						n = 30
					}
				} else {
					n = grantSeconds(t, f.credit, "g"+id, 30, f.start)
				}
				mu.Lock()
				total += n
				mu.Unlock()
			})
		}
		wg.Wait()
		if total > 120 {
			t.Fatalf("%d s reserved and granted of a 120 s limit", total)
		}
	})
}

// Call time reserved for a call on its limit per call is not granted to the call again.
func TestAGrantLeavesWhatItsCallReservedOnItsLimitPerCall(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 1e6
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: contract.DimensionCallSeconds, Period: contract.PeriodCall, Max: "100"},
		}}); err != nil {
		t.Fatal(err)
	}
	r, err := f.credit.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: "r1", Tenant: "platform", Account: "a",
		CallID: "g1", Metric: contract.DimensionCallSeconds, Quantity: "60"}, f.start)
	if err != nil || !r.Allowed {
		t.Fatalf("reserve 60 of the call's 100: %+v %v", r, err)
	}
	if got := grantSeconds(t, f.credit, "g1", 60, f.start); got != 40 {
		t.Fatalf("granted %d s, want the 40 s the call's reservation leaves", got)
	}
}

// A reservation written but whose reply was lost still counts: the next grant reads the reservations again.
func TestAReservationWhoseReplyWasLostStillHolds(t *testing.T) {
	f := limitedFixture(t, "100")
	f.credit.Store.(*fakeCreditStore).lostReservationReplies = 1
	if _, err := f.credit.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: "r1", Tenant: "platform",
		Account: "a", Metric: contract.DimensionCallSeconds, Quantity: "60"}, f.start); err == nil {
		t.Fatal("a lost reply answered as allowed")
	}
	if got := grantSeconds(t, f.credit, "g1", 60, f.start); got != 40 {
		t.Fatalf("granted %d s past a reservation whose reply was lost, want 40", got)
	}
}

// A release that failed frees nothing; asked again, it does.
func TestAFailedReleaseFreesNothingUntilItSucceeds(t *testing.T) {
	f := limitedFixture(t, "100")
	reserveSeconds(t, f.credit, "r1", 60, f.start)
	f.credit.Store.(*fakeCreditStore).failReservationDrops = 1
	release := &contract.ReleaseRequest{V: 1, ID: "r1", Tenant: "platform", Account: "a"}
	if err := f.credit.Release(t.Context(), release); err == nil {
		t.Fatal("a failed release answered as done")
	}
	if got := grantSeconds(t, f.credit, "g1", 60, f.start); got != 40 {
		t.Fatalf("granted %d s after a failed release, want 40", got)
	}
	if err := f.credit.Release(t.Context(), release); err != nil {
		t.Fatal(err)
	}
	if got := grantSeconds(t, f.credit, "g2", 60, f.start); got != 60 {
		t.Fatalf("granted %d s after the release, want the 60 s it freed", got)
	}
}

// A line that names its reservation lets it go once counted, also when a notice about the line fails.
func TestACountedLineLetsItsReservationGoBeforeItsNotices(t *testing.T) {
	f := limitedFixture(t, "100")
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 2, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{{Metric: contract.DimensionCallSeconds,
			Period: contract.PeriodDay, Max: "100", WarnAt: []int{5}}}}); err != nil {
		t.Fatal(err)
	}
	reserveSeconds(t, f.credit, "r1", 90, f.start)
	f.out.failNotices = 1 // the warning the line crosses
	_ = f.credit.OnUsage(t.Context(), contract.Usage{V: 1, LineID: "l1", Tenant: "platform", Account: "a",
		OccurredAt: f.start, Dimension: contract.DimensionCallSeconds, Count: "10", Reservation: "r1"})
	if held := f.credit.Store.(*fakeCreditStore).reserved[contract.AccountRef{Tenant: "platform", Account: "a"}]["r1"]; held.Quantity != 0 {
		t.Fatalf("reservation %+v kept after its line was counted", held)
	}
	if f.out.failNotices != 0 {
		t.Fatal("no notice was sent: the test proves nothing")
	}
}

// A reservation on a call's limit per call counts what the call's grants already hold.
func TestAReservationOnACallCountsItsGrants(t *testing.T) {
	f := newCreditFixture(t)
	f.eng.balances["platform/a"] = 1e6
	if err := f.credit.OnAccount(t.Context(), &contract.Account{V: 1, Tenant: "platform", Account: "a",
		Status: contract.AccountActive, Limits: []contract.Limit{
			{Metric: contract.DimensionCallSeconds, Period: contract.PeriodCall, Max: "100"},
		}}); err != nil {
		t.Fatal(err)
	}
	if got := grantSeconds(t, f.credit, "g1", 60, f.start); got != 60 {
		t.Fatalf("granted %d s", got)
	}
	r, err := f.credit.Reserve(t.Context(), &contract.ReserveRequest{V: 1, ID: "r1", Tenant: "platform", Account: "a",
		CallID: "g1", Metric: contract.DimensionCallSeconds, Quantity: "60"}, f.start)
	if err != nil {
		t.Fatal(err)
	}
	if r.Allowed {
		t.Fatalf("reserved 60 s on a call whose grant holds 60 of its 100: %+v", r)
	}
}
