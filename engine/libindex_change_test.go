// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

const (
	accountOnly    = "*string:~*req.Account:1001"
	accountOrOther = "*string:~*req.Account:1001|1002"
)

func newIndexChangeDM(t *testing.T) *DataManager {
	t.Helper()
	cfg := config.NewDefaultCGRConfig()
	dataDB, err := NewInternalDB(nil, nil, true, nil, cfg.DataDbCfg().Items)
	if err != nil {
		t.Fatal(err)
	}
	Cache.Clear(nil)
	t.Cleanup(func() { Cache.Clear(nil) })
	return NewDataManager(dataDB, cfg.CacheCfg(), nil)
}

func setLinesProfile(t *testing.T, dm *DataManager, filterIDs ...string) {
	t.Helper()
	if err := dm.SetResourceProfile(&ResourceProfile{
		Tenant:    "cgrates.org",
		ID:        "LINES",
		FilterIDs: filterIDs,
		Limit:     10,
	}, true); err != nil {
		t.Fatal(err)
	}
}

func matchLines(dm *DataManager) (bool, error) {
	ids, err := MatchingItemIDsForEvent(utils.MapStorage{utils.MetaReq: utils.MapStorage{utils.AccountField: "1001"}},
		nil, nil, nil, nil, dm, utils.CacheResourceFilterIndexes, "cgrates.org", true, false)
	if err != nil && err != utils.ErrNotFound {
		return false, err
	}
	return ids.Has("LINES"), nil
}

// A profile that drops one of two filters indexing the same key stays in that key: the filter it keeps still
// indexes it.
func TestDroppingAFilterKeepsTheProfileInKeysItsOtherFiltersIndex(t *testing.T) {
	dm := newIndexChangeDM(t)
	setLinesProfile(t, dm, accountOnly, accountOrOther)
	setLinesProfile(t, dm, accountOrOther)
	if found, err := matchLines(dm); err != nil {
		t.Fatal(err)
	} else if !found {
		t.Fatal("account 1001 no longer matches the profile after it dropped one of the two filters naming it")
	}
}

// Matches running while a profile's filters change between two that both name the account always find the profile,
// and read no index a writer is changing.
func TestMatchesFindAProfileWhileItsFiltersChange(t *testing.T) {
	dm := newIndexChangeDM(t)
	setLinesProfile(t, dm, accountOnly)

	var (
		stop   atomic.Bool
		missed atomic.Int64
		failed atomic.Value
		wg     sync.WaitGroup
	)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				found, err := matchLines(dm)
				if err != nil {
					failed.Store(err)
					return
				}
				if !found {
					missed.Add(1)
				}
			}
		}()
	}
	for i := range 2000 {
		if i%2 == 0 {
			setLinesProfile(t, dm, accountOrOther)
		} else {
			setLinesProfile(t, dm, accountOnly)
		}
	}
	stop.Store(true)
	wg.Wait()
	if err := failed.Load(); err != nil {
		t.Fatal(err)
	}
	if n := missed.Load(); n != 0 {
		t.Fatalf("%d matches missed the profile while its filters changed", n)
	}
}
