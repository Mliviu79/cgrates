// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/utils"
)

// sheetStore keeps sheets for goroutines side by side.
type sheetStore struct {
	*fakeCards
	mu sync.Mutex
}

func (s *sheetStore) PutSheet(ctx context.Context, id string, sh *contract.Sheet) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fakeCards.PutSheet(ctx, id, sh)
}

func (s *sheetStore) Sheet(ctx context.Context, id string) (*contract.Sheet, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fakeCards.Sheet(ctx, id)
}

// planLoads counts the rating plans loaded, each taking a moment.
type planLoads struct{ n atomic.Int64 }

func (e *planLoads) Call(_ context.Context, method string, _, _ any) error {
	if method == utils.APIerSv1LoadRatingPlan {
		e.n.Add(1)
		time.Sleep(time.Millisecond)
	}
	return nil
}

// A sheet that messages applied side by side need at once is loaded into the engine once (doc 36 § 7.6).
func TestASheetNeededAtOnceIsLoadedOnce(t *testing.T) {
	eng := &planLoads{}
	st := state{Cards: &sheetStore{fakeCards: newFakeCards()}, Loading: &keyedMutex{}}
	sheet := &contract.Sheet{Prices: []contract.SheetRow{{Dimension: "text_in", Unit: "1000000", UnitPrice: "0.30"}}}
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			if err := keepSheet(t.Context(), eng, st, "r-acme", "s1", sheet); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if got, want := eng.n.Load(), int64(len(amountPlaces)); got != want {
		t.Fatalf("%d rating plans loaded, want %d: the sheet's one row once", got, want)
	}
}
