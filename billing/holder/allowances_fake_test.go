// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"slices"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// fakeAllowances keeps allowances in memory with the same rules as RedisAllowances.
type fakeAllowances struct {
	list    []*fakeAllowance
	covered map[string]int64
}

type fakeAllowance struct {
	contract.Allowance
	left int64
}

func newFakeAllowances() *fakeAllowances { return &fakeAllowances{covered: map[string]int64{}} }

func (f *fakeAllowances) Add(_ context.Context, a contract.Allowance) error {
	for _, x := range f.list {
		if x.AllowanceID == a.AllowanceID {
			return nil
		}
	}
	units, err := scaled(a.Seconds)
	if err != nil {
		return err
	}
	f.list = append(f.list, &fakeAllowance{Allowance: a, left: int64(units)})
	slices.SortFunc(f.list, func(a, b *fakeAllowance) int { return a.ExpiresAt.Compare(b.ExpiresAt) })
	return nil
}

func (f *fakeAllowances) Cover(_ context.Context, ref contract.AccountRef, role string, at time.Time, key string,
	units int64) (int64, error) {
	if got, ok := f.covered[key]; ok {
		return got, nil
	}
	var got int64
	for _, a := range f.list {
		if a.Tenant != ref.Tenant || a.Account != ref.Account || !slices.Contains(a.Roles, role) ||
			at.Before(a.StartsAt) || !at.Before(a.ExpiresAt) {
			continue
		}
		take := min(a.left, units-got)
		a.left -= take
		got += take
	}
	f.covered[key] = got
	return got, nil
}

func (f *fakeAllowances) Left(_ context.Context, ref contract.AccountRef, now time.Time) (int64, error) {
	var left int64
	for _, a := range f.list {
		if a.Tenant == ref.Tenant && a.Account == ref.Account && !now.Before(a.StartsAt) && now.Before(a.ExpiresAt) {
			left += a.left
		}
	}
	return left, nil
}

// st is the holder's state with in-memory allowances.
func st(p Parents) state { return state{Parents: p, Allowances: newFakeAllowances()} }
