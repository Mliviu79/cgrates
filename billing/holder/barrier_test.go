// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// Two messages each naming the same two trees, in opposite order, both apply: a customer of one reseller moves to
// the other while a customer of the other moves to the first (doc 36 § 8.3 R6, T28).
func TestTwoBarriersNamingTheSameTreesInOppositeOrderBothApply(t *testing.T) {
	const workers = 2
	// two resellers whose trees are on different workers, so a message naming both is a barrier
	var first, second contract.AccountRef
	for n := 0; second.Account == ""; n++ {
		ref := contract.AccountRef{Tenant: "platform", Account: "r-" + strconv.Itoa(n)}
		switch {
		case first.Account == "":
			first = ref
		case treeWorker(treeID(ref), workers) != treeWorker(treeID(first), workers):
			second = ref
		}
	}
	pos := &fakePositions{}
	h := newTestHolder(&fakeEngine{}, pos)
	h.Workers = workers
	parents := h.Parents.(fakeParents)
	acme := contract.AccountRef{Tenant: "r", Account: "acme"}
	globex := contract.AccountRef{Tenant: "r", Account: "globex"}
	parents[acme], parents[globex] = first, second
	moves := []struct {
		child contract.AccountRef
		to    contract.AccountRef
	}{{acme, second}, {globex, first}}

	d := h.newDispatch(t.Context(), 0)
	defer d.stop()
	for i, m := range moves {
		to := m.to
		data, err := json.Marshal(contract.Account{V: contract.Version, Tenant: m.child.Tenant, Account: m.child.Account,
			Status: contract.AccountActive, Parent: &to})
		if err != nil {
			t.Fatal(err)
		}
		trees, err := h.treesOf(t.Context(), contract.SubjectAccount, data)
		if err != nil {
			t.Fatal(err)
		}
		if _, barrier := d.workerOf(trees); !barrier {
			t.Fatalf("move %d names trees %v on one worker, want a barrier", i, trees)
		}
		if err := d.submit(job{seq: uint64(i + 1), subject: contract.SubjectAccount, data: data}); err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		d.mu.Lock()
		mark := d.mark
		d.mu.Unlock()
		if mark == uint64(len(moves)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("applied up to %d of %d moves", mark, len(moves))
		}
	}
	if parents[acme] != second || parents[globex] != first {
		t.Fatalf("parents after the moves: acme %v, globex %v", parents[acme], parents[globex])
	}
	if len(pos.refused) != 0 {
		t.Fatalf("refused: %+v", pos.refused)
	}
}

// failingParents cannot read any parent.
type failingParents struct{ fakeParents }

func (failingParents) Parent(context.Context, string, string) (*contract.AccountRef, error) {
	return nil, errors.New("redis unreachable")
}

// A dispatch a worker stopped because the position moved back reports that from the reading, whatever the reading
// was doing, so the holder reads the stream again rather than ending as if asked to.
func TestAStoppedDispatchReportsWhyItStopped(t *testing.T) {
	h := newTestHolder(&fakeEngine{}, &fakePositions{})
	h.Parents = failingParents{newFakeParents()}
	d := h.newDispatch(t.Context(), 0)
	defer d.stop()
	data, err := json.Marshal(contract.Credit{V: contract.Version, CreditID: "c1", Tenant: "t", Account: "a",
		Amount: "1", Source: "topup"})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		time.Sleep(50 * time.Millisecond) // while the reading retries the parent's read
		d.cancel(ErrPositionMoved)
	}()
	if err := d.submit(job{seq: 1, subject: contract.SubjectCredit, data: data}); !errors.Is(err, ErrPositionMoved) {
		t.Fatalf("submit = %v, want %v", err, ErrPositionMoved)
	}
}

// An account moved to a parent whose tree is on the same worker is still a barrier: the messages after it are filed
// under the trees its stored parent gives, so they are not read before it applied.
func TestAMoveToAParentOnTheSameWorkerIsABarrier(t *testing.T) {
	pos := &fakePositions{}
	h := newTestHolder(&fakeEngine{}, pos)
	h.Workers = 1
	parents := h.Parents.(fakeParents)
	child := contract.AccountRef{Tenant: "r", Account: "acme"}
	old, next := contract.AccountRef{Tenant: "platform", Account: "r-1"}, contract.AccountRef{Tenant: "platform", Account: "r-2"}
	parents[child] = old
	d := h.newDispatch(t.Context(), 0)
	defer d.stop()
	data, err := json.Marshal(contract.Account{V: contract.Version, Tenant: child.Tenant, Account: child.Account,
		Status: contract.AccountActive, Parent: &next})
	if err != nil {
		t.Fatal(err)
	}
	trees, err := h.treesOf(t.Context(), contract.SubjectAccount, data)
	if err != nil {
		t.Fatal(err)
	}
	if len(trees) != 2 {
		t.Fatalf("trees %v, want the old and the new parent's", trees)
	}
	if _, barrier := d.placeOf(contract.SubjectAccount, trees); !barrier {
		t.Fatal("a move between trees on one worker is not a barrier")
	}
}
