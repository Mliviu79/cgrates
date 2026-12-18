// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"cmp"
	"context"
	"slices"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

type fakeCallLines struct {
	durations map[string]contract.Usage
	models    map[string]map[string]contract.Usage
	pending   map[string]map[string]contract.Usage
	ended     map[string]bool
	waiting   map[string]time.Time
}

func newFakeCallLines() *fakeCallLines {
	return &fakeCallLines{durations: map[string]contract.Usage{}, models: map[string]map[string]contract.Usage{},
		pending: map[string]map[string]contract.Usage{}, ended: map[string]bool{}, waiting: map[string]time.Time{}}
}

func (f *fakeCallLines) Pend(_ context.Context, line contract.Usage, at time.Time) error {
	if f.pending[line.CallID] == nil {
		f.pending[line.CallID] = map[string]contract.Usage{}
	}
	if _, ok := f.pending[line.CallID][line.LineID]; !ok {
		f.pending[line.CallID][line.LineID] = line
	}
	if _, ok := f.waiting[line.CallID]; !ok {
		f.waiting[line.CallID] = at
	}
	return nil
}

func (f *fakeCallLines) Pending(_ context.Context, callID string) ([]contract.Usage, error) {
	var out []contract.Usage
	for _, u := range f.pending[callID] {
		out = append(out, u)
	}
	sortPending(out)
	return out, nil
}

func (f *fakeCallLines) Release(_ context.Context, callID string, lines []contract.Usage) error {
	for _, l := range lines {
		delete(f.pending[callID], l.LineID)
	}
	delete(f.waiting, callID)
	return nil
}

func (f *fakeCallLines) EndUnanswered(_ context.Context, callID string) error {
	f.ended[callID] = true
	return nil
}

func (f *fakeCallLines) EndedUnanswered(_ context.Context, callID string) (bool, error) {
	return f.ended[callID], nil
}

func (f *fakeCallLines) Waiting(_ context.Context, before time.Time) ([]string, error) {
	var out []string
	for c, at := range f.waiting {
		if !at.After(before) {
			out = append(out, c)
		}
	}
	slices.Sort(out)
	return out, nil
}

func (f *fakeCallLines) FirstWaiting(context.Context) (time.Time, bool, error) {
	var first time.Time
	for _, at := range f.waiting {
		if first.IsZero() || at.Before(first) {
			first = at
		}
	}
	return first, !first.IsZero(), nil
}

func (f *fakeCallLines) Noticed(_ context.Context, callID string) error {
	delete(f.waiting, callID)
	return nil
}

func (f *fakeCallLines) Duration(_ context.Context, line contract.Usage) (contract.Usage, error) {
	if d, ok := f.durations[line.CallID]; ok {
		return d, nil
	}
	f.durations[line.CallID] = line
	return line, nil
}

func (f *fakeCallLines) Model(_ context.Context, line contract.Usage) (*contract.Usage, error) {
	if f.models[line.CallID] == nil {
		f.models[line.CallID] = map[string]contract.Usage{}
	}
	if _, ok := f.models[line.CallID][modelField(line)]; !ok {
		f.models[line.CallID][modelField(line)] = line
	}
	if d, ok := f.durations[line.CallID]; ok {
		return &d, nil
	}
	return nil, nil
}

func (f *fakeCallLines) Models(_ context.Context, callID string) ([]contract.Usage, error) {
	var out []contract.Usage
	for _, u := range f.models[callID] {
		out = append(out, u)
	}
	slices.SortFunc(out, func(a, b contract.Usage) int { return cmp.Compare(modelField(a), modelField(b)) })
	return out, nil
}
