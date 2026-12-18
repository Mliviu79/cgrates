package holder

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// TestOutcomeJSONIsWhatEncodingJSONWrites: the outcome written with the rated records' data as it is has the bytes
// encoding/json writes for it, with and without rated records and charges.
func TestOutcomeJSONIsWhatEncodingJSONWrites(t *testing.T) {
	data, err := json.Marshal(ratedEvent{Account: "a<&>", AnswerTime: time.Date(2026, 12, 18, 1, 2, 3, 4, time.UTC),
		CGRID: "x", Category: "tokens", Cost: 0.125, OriginID: "k\"\\\u2028", Tenant: "t"})
	if err != nil {
		t.Fatal(err)
	}
	charge := contract.Charge{Key: "k<1>", Tenant: "t", Account: "a", Cost: "0.125"}
	for name, o := range map[string]contract.Outcome{
		"rated and charges": {V: contract.Version, Seq: 7, Charges: []contract.Charge{charge},
			Rated: []contract.RatedRecord{{ID: "x/*default", Data: data}, {ID: "y<&>", Data: data}}},
		"rated only":   {V: contract.Version, Seq: 8, Rated: []contract.RatedRecord{{ID: "x", Data: data}}},
		"charges only": {V: contract.Version, Seq: 9, Charges: []contract.Charge{charge, charge}},
		"no data":      {V: contract.Version, Seq: 10, Rated: []contract.RatedRecord{{ID: "x"}}},
	} {
		want, err := json.Marshal(o)
		if err != nil {
			t.Fatal(err)
		}
		got, err := outcomeJSON(o)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("%s:\n got %s\nwant %s", name, got, want)
		}
	}
}
