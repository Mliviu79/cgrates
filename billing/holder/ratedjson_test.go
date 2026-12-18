package holder

import (
	"bytes"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/cgrates/cgrates/engine"
)

// FuzzRatedEventJSONIsEncodingJSONs: the rated record written without reflection has encoding/json's bytes.
func FuzzRatedEventJSONIsEncodingJSONs(f *testing.F) {
	f.Add("acc", "k<1>&\"\\\n\u2028é", int64(1734512345123456789), 0.125, 3.5e-7, 12.0, 1e22, -0.000001, true, true)
	f.Add("", "", int64(0), 0.0, 0.0, 0.0, 0.0, 0.0, false, false)
	f.Add("a", "\xff", int64(-62135596800000000), -12.5, 1e-9, 1e21, 123456789.123456, 5e-324, true, false)
	f.Fuzz(func(t *testing.T, s1, s2 string, nanos int64, cost, f1, f2, f3, f4 float64, withSummary, withMore bool) {
		for _, v := range []float64{cost, f1, f2, f3, f4} {
			if math.IsInf(v, 0) || math.IsNaN(v) {
				return
			}
		}
		at := time.Unix(0, nanos).In(time.FixedZone("z", int(nanos%50000)))
		usage := time.Duration(nanos)
		e := ratedEvent{Account: s1, AnswerTime: at, CGRID: s2, Category: s1 + s2, Cost: cost,
			CostDetails: &engine.EventCost{CGRID: s2, RunID: "*default", StartTime: at, Usage: &usage, Cost: &cost},
			CostSource:  "billing", Destination: "*any", OriginHost: "billing", OriginID: s2, RequestType: "*rated",
			RunID: "*default", SetupTime: at.UTC(), Subject: s1, Tenant: s2, ToR: "*generic", Usage: usage}
		if withSummary {
			exp := at.Add(time.Hour)
			e.CostDetails.AccountSummary = &engine.AccountSummary{Tenant: s2, AccountID: s1, Disabled: withMore,
				BalanceSummaries: engine.BalanceSummaries{
					{UUID: s1, ID: s2, Type: "*monetary", Initial: f1, Value: f2, Weight: f3},
					nil,
					{ID: "x", Value: f4, Disabled: true},
				}}
			if withMore {
				e.CostDetails.AccountSummary.BalanceSummaries[2].Factors = engine.ValueFactors{"b": f1, "a": f2}
				e.CostDetails.AccountSummary.BalanceSummaries[2].Expires = &exp
			}
		}
		if withMore && !withSummary {
			e.CostDetails = nil
		}
		want, werr := json.Marshal(e)
		got, gerr := e.appendJSON(nil)
		if (werr != nil) != (gerr != nil) {
			t.Fatalf("errors differ: encoding/json %v, here %v", werr, gerr)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("\n got %s\nwant %s", got, want)
		}
	})
}

func BenchmarkRatedEventJSON(b *testing.B) {
	at := time.Now()
	usage, cost := 125*time.Millisecond, 0.125
	e := ratedEvent{Account: "acc-1", AnswerTime: at, CGRID: "0123456789abcdef0123456789abcdef01234567",
		Category: "tokens", Cost: cost,
		CostDetails: &engine.EventCost{CGRID: "x", RunID: "*default", StartTime: at, Usage: &usage, Cost: &cost,
			AccountSummary: &engine.AccountSummary{Tenant: "platform", AccountID: "acc-1",
				BalanceSummaries: engine.BalanceSummaries{{UUID: "u1", ID: "credit-1", Type: "*monetary",
					Initial: 10, Value: 9.875, Weight: 10}}}},
		CostSource: "billing", Destination: "*any", OriginHost: "billing", OriginID: "key", RequestType: "*rated",
		RunID: "*default", SetupTime: at, Subject: "sheet", Tenant: "platform", ToR: "*generic", Usage: usage}
	b.Run("encoding/json", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = json.Marshal(e)
		}
	})
	b.Run("append", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_, _ = e.appendJSON(make([]byte, 0, 512))
		}
	})
}
