// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"sync"

	"github.com/cgrates/cgrates/billing/contract"
)

// ratedEngine passes calls to the engine and keeps the rated records of one message's charges (keepRecord, and the
// records of charges answered before): the holder publishes them with the message's charges (contract.Outcome),
// before its position moves, so a record is never lost and never waits for the StorDB on the charging path.
type ratedEngine struct {
	Engine
	mu      sync.Mutex
	records []contract.RatedRecord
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
