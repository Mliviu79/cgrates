// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// ratedEngine passes calls to the engine and keeps the rated events its charging requests answer, for one message's
// application: the holder publishes them with the message's charges (contract.Outcome), before its position moves, so a record is
// never lost and never waits for the StorDB on the charging path.
type ratedEngine struct {
	Engine
	mu      sync.Mutex
	records []contract.RatedRecord
}

func (r *ratedEngine) Call(ctx context.Context, method string, args, reply any) error {
	if err := r.Engine.Call(ctx, method, args, reply); err != nil || method != utils.CDRsV2ProcessEvent {
		return err
	}
	out, ok := reply.(*[]*utils.EventWithFlags)
	if !ok || out == nil {
		return nil
	}
	for _, ev := range *out {
		if ev == nil {
			continue
		}
		// an event the engine could not rate (negative cost) is not a record: the line is refused or asked again
		if cost, err := utils.IfaceAsFloat64(ev.Event[utils.Cost]); err != nil || cost < 0 {
			continue
		}
		data, err := json.Marshal(recordOf(ev.Event))
		if err != nil {
			return fmt.Errorf("rated record: %w", err)
		}
		r.mu.Lock()
		r.records = append(r.records, contract.RatedRecord{
			ID: utils.IfaceAsString(ev.Event[utils.CGRID]) + "/" + utils.IfaceAsString(ev.Event[utils.RunID]), Data: data})
		r.mu.Unlock()
	}
	return nil
}

// recordOf is a rated event as kept: without engine.FreshBalance, which tells the holder about this request's debit
// and is no part of the record (an engine that stores its CDRs keeps none either).
func recordOf(ev map[string]any) map[string]any {
	if _, ok := ev[engine.FreshBalance]; !ok {
		return ev
	}
	out := make(map[string]any, len(ev)-1)
	for k, v := range ev {
		if k != engine.FreshBalance {
			out[k] = v
		}
	}
	return out
}

func (r *ratedEngine) taken() []contract.RatedRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.records
}

// since is the records kept after the first n.
func (r *ratedEngine) since(n int) []contract.RatedRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]contract.RatedRecord(nil), r.records[min(n, len(r.records)):]...)
}

// keep adds records answered before, for a charge applied again without asking the engine.
func (r *ratedEngine) keep(records []contract.RatedRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, records...)
}
