// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"cmp"
	"context"
	"slices"

	"github.com/cgrates/cgrates/billing/contract"
)

type fakeCallLines struct {
	durations map[string]contract.Usage
	models    map[string]map[string]contract.Usage
}

func newFakeCallLines() *fakeCallLines {
	return &fakeCallLines{durations: map[string]contract.Usage{}, models: map[string]map[string]contract.Usage{}}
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
