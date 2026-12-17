// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/cgrates/cgrates/utils"
)

// RatedSubject is where the holder publishes the rated records of the lines it applies, for the writer
// (RatedWriter) to keep in the engine's StorDB; RatedStream is the stream holding them.
const (
	RatedSubject = "billing.rated"
	RatedStream  = "BILLING_RATED"
)

// RatedRecord is one rated event the engine answered a line's charging request with, as JSON: the record the engine
// would have stored itself (store_cdrs). ID is its CGRID and run, the record's identity in the StorDB.
type RatedRecord struct {
	ID   string `json:"id"`
	Data []byte `json:"data"`
}

// ratedEngine passes calls to the engine and keeps the rated events its charging requests answer, for one message's
// application: the holder publishes them with the message's charges, before its position moves, so a record is
// never lost and never waits for the StorDB on the charging path.
type ratedEngine struct {
	Engine
	mu      sync.Mutex
	records []RatedRecord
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
		data, err := json.Marshal(ev.Event)
		if err != nil {
			return fmt.Errorf("rated record: %w", err)
		}
		r.mu.Lock()
		r.records = append(r.records, RatedRecord{
			ID: utils.IfaceAsString(ev.Event[utils.CGRID]) + "/" + utils.IfaceAsString(ev.Event[utils.RunID]), Data: data})
		r.mu.Unlock()
	}
	return nil
}

func (r *ratedEngine) taken() []RatedRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.records
}

// since is the records kept after the first n.
func (r *ratedEngine) since(n int) []RatedRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]RatedRecord(nil), r.records[min(n, len(r.records)):]...)
}

// keep adds records answered before, for a charge applied again without asking the engine.
func (r *ratedEngine) keep(records []RatedRecord) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, records...)
}
