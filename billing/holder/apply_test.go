// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"os"
	"slices"
	"testing"
	"time"

	v1 "github.com/cgrates/cgrates/apier/v1"
	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

type call struct {
	method string
	args   any
}

// fakeEngine records calls and answers CDRsV2.ProcessEvent with cost.
type fakeEngine struct {
	calls []call
	cost  any
	err   error
}

func (f *fakeEngine) Call(_ context.Context, method string, args, reply any) error {
	f.calls = append(f.calls, call{method, args})
	if f.err != nil {
		return f.err
	}
	switch r := reply.(type) {
	case *string:
		*r = utils.OK
	case *[]*utils.EventWithFlags:
		ev := args.(*engine.ArgV1ProcessEvent).Event
		*r = []*utils.EventWithFlags{{Event: map[string]any{utils.CGRID: ev[utils.CGRID], utils.Cost: f.cost}}}
	}
	return nil
}

func decodeFixture(t *testing.T, subject, name string) any {
	t.Helper()
	data, err := os.ReadFile("../contract/testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	msg, err := contract.Decode(subject, data)
	if err != nil {
		t.Fatal(err)
	}
	return msg
}

func TestUsageIsRatedAndDebitedWithoutStoringACDR(t *testing.T) {
	eng := &fakeEngine{cost: 0.000375}
	if err := apply(t.Context(), eng, decodeFixture(t, contract.SubjectUsage, "usage.json")); err != nil {
		t.Fatal(err)
	}
	if len(eng.calls) != 1 || eng.calls[0].method != utils.CDRsV2ProcessEvent {
		t.Fatalf("calls = %+v, want one %s", eng.calls, utils.CDRsV2ProcessEvent)
	}
	args := eng.calls[0].args.(*engine.ArgV1ProcessEvent)
	for _, flag := range []string{utils.MetaRALs, utils.MetaReprocess, "*store:false", "*chargers:false"} {
		if !slices.Contains(args.Flags, flag) {
			t.Errorf("flags %v lack %s", args.Flags, flag)
		}
	}
	ev := args.Event
	want := map[string]any{
		utils.CGRID:        utils.Sha1("01JF8Z5Q3T/llm/text_in"),
		utils.RunID:        utils.MetaDefault,
		utils.RequestType:  utils.MetaPostpaid,
		utils.ToR:          utils.MetaGeneric,
		utils.AccountField: "acc-1",
		utils.Subject:      "card-7/gpt-4o-mini",
		utils.Category:     "text_in",
		utils.Usage:        1250 * time.Duration(unitScale),
	}
	for k, v := range want {
		if ev[k] != v {
			t.Errorf("%s = %v, want %v", k, ev[k], v)
		}
	}
}

func TestTenantKeyUsageIsOnlyRated(t *testing.T) {
	eng := &fakeEngine{cost: 0.0468}
	if err := apply(t.Context(), eng, decodeFixture(t, contract.SubjectUsage, "usage_tenant_key.json")); err != nil {
		t.Fatal(err)
	}
	if got := eng.calls[0].args.(*engine.ArgV1ProcessEvent).Event[utils.RequestType]; got != utils.MetaRated {
		t.Fatalf("RequestType = %v, want %s", got, utils.MetaRated)
	}
}

func TestUnratedUsageFails(t *testing.T) {
	eng := &fakeEngine{cost: -1.0}
	err := apply(t.Context(), eng, decodeFixture(t, contract.SubjectUsage, "usage.json"))
	if !errors.Is(err, errRating) {
		t.Fatalf("apply error = %v, want errRating", err)
	}
}

func TestTopUpIsAppliedOncePerID(t *testing.T) {
	eng := &fakeEngine{}
	if err := apply(t.Context(), eng, decodeFixture(t, contract.SubjectTopUp, "topup.json")); err != nil {
		t.Fatal(err)
	}
	got := eng.calls[0]
	want := &v1.AttrTopUpOnce{Tenant: "own:acme", Account: "acc-1", BalanceID: mainBalance, Value: 50, Key: "tu-42"}
	if got.method != utils.APIerSv1TopUpOnce || *got.args.(*v1.AttrTopUpOnce) != *want {
		t.Fatalf("call = %s %+v, want %s %+v", got.method, got.args, utils.APIerSv1TopUpOnce, want)
	}
}

func TestPricesLoadOneRatingPlanPerRow(t *testing.T) {
	eng := &fakeEngine{}
	if err := apply(t.Context(), eng, decodeFixture(t, contract.SubjectPrices, "prices.json")); err != nil {
		t.Fatal(err)
	}
	if len(eng.calls) != 3*5 {
		t.Fatalf("%d calls, want 15", len(eng.calls))
	}
	rate := eng.calls[0].args.(*utils.TPRateRALs).RateSlots[0]
	if rate.Rate != 0.30 || rate.RateUnit != "1000000000000" || rate.RateIncrement != "1000000" {
		t.Fatalf("rate slot = %+v, want 0.30 per 1000000 units in steps of one", rate)
	}
	prf := eng.calls[4].args.(*utils.AttrSetRatingProfile)
	if prf.Subject != "card-7/gpt-4o-mini" || prf.Category != "text_in" ||
		prf.RatingPlanActivations[0].RatingPlanId != eng.calls[3].args.(*v1.AttrLoadRatingPlan).RatingPlanId {
		t.Fatalf("rating profile = %+v", prf)
	}
}

func TestScaled(t *testing.T) {
	for in, want := range map[contract.Decimal]time.Duration{
		"0": 0, "1": 1_000_000, "67.42": 67_420_000, "0.000001": 1,
	} {
		if got, err := scaled(in); err != nil || got != want {
			t.Errorf("scaled(%s) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, in := range []contract.Decimal{"0.0000001", "99999999999999999999"} {
		if _, err := scaled(in); err == nil {
			t.Errorf("scaled(%s) gave no error", in)
		}
	}
}

func TestRatingSubjectKeepsKeySeparatorsOut(t *testing.T) {
	if got := ratingSubject("v:1", "a/b:c%"); got != "v%3A1/a%2Fb%3Ac%25" {
		t.Fatalf("ratingSubject = %s", got)
	}
}
