package holder

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// TestARatedRecordIsTheEngineEventItWasAMapOf checks that the typed rated record encodes to the same bytes as the
// event map keyed by the engine's field names, so records written before and after it are the same record.
func TestARatedRecordIsTheEngineEventItWasAMapOf(t *testing.T) {
	at := time.Date(2026, 12, 17, 13, 30, 0, 123456789, time.UTC)
	usage, cost := time.Duration(1_234_567), 0.001234567
	val := 2.5
	summary := &engine.AccountSummary{Tenant: "t", AccountID: "a", BalanceSummaries: engine.BalanceSummaries{
		{UUID: "u", ID: "b", Type: utils.MetaMonetary, Value: val}}}
	details := &engine.EventCost{CGRID: "c", RunID: utils.MetaDefault, StartTime: at, Usage: &usage, Cost: &cost,
		AccountSummary: summary}
	want, err := json.Marshal(map[string]any{
		utils.CGRID: "c", utils.RunID: utils.MetaDefault, utils.OriginID: "k", utils.OriginHost: "billing",
		utils.ToR: utils.MetaGeneric, utils.RequestType: utils.MetaPostpaid, utils.Tenant: "t",
		utils.AccountField: "a", utils.Subject: "s", utils.Category: "d",
		utils.Destination: utils.MetaAny, utils.SetupTime: at, utils.AnswerTime: at,
		utils.Usage: usage, utils.Cost: cost, utils.CostSource: "billing", utils.CostDetails: details,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(ratedEvent{
		Account: "a", AnswerTime: at, CGRID: "c", Category: "d", Cost: cost, CostDetails: details,
		CostSource: "billing", Destination: utils.MetaAny, OriginHost: "billing", OriginID: "k",
		RequestType: utils.MetaPostpaid, RunID: utils.MetaDefault, SetupTime: at, Subject: "s", Tenant: "t",
		ToR: utils.MetaGeneric, Usage: usage,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("typed record\n%s\nmap\n%s", got, want)
	}
}
