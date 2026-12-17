// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

type answeringEngine struct{ events []*utils.EventWithFlags }

func (e answeringEngine) Call(_ context.Context, _ string, _, reply any) error {
	*reply.(*[]*utils.EventWithFlags) = e.events
	return nil
}

func TestARatedRecordKeepsNotWhetherItsDebitWasMadeNow(t *testing.T) {
	r := &ratedEngine{Engine: answeringEngine{events: []*utils.EventWithFlags{{Event: map[string]any{
		utils.CGRID: "c1", utils.RunID: utils.MetaDefault, utils.Cost: 0.5, engine.FreshBalance: true}}}}}
	var reply []*utils.EventWithFlags
	if err := r.Call(context.Background(), utils.CDRsV2ProcessEvent, nil, &reply); err != nil {
		t.Fatal(err)
	}
	if fresh, _ := reply[0].Event[engine.FreshBalance].(bool); !fresh {
		t.Fatal("the holder no longer sees that the debit was made now")
	}
	records := r.taken()
	if len(records) != 1 || records[0].ID != "c1/"+utils.MetaDefault {
		t.Fatalf("records %+v, want c1", records)
	}
	var ev map[string]any
	if err := json.Unmarshal(records[0].Data, &ev); err != nil {
		t.Fatal(err)
	}
	if _, ok := ev[engine.FreshBalance]; ok {
		t.Fatalf("record %s keeps %s", records[0].Data, engine.FreshBalance)
	}
}
