// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/telemetry"
	"go.opentelemetry.io/otel/metric"
)

// journalConflicts counts the journaled grants found answered otherwise in the store: the stored answer stands.
var journalConflicts, _ = telemetry.Meter().Int64Counter("billing.holder.journal.conflicts",
	metric.WithDescription("Journaled grants found answered otherwise in the store; the stored answer stands."),
	metric.WithUnit("{grant}"))

// journalRestored counts the calls a journaled decision brought back: the store had lost them or their decision.
var journalRestored, _ = telemetry.Meter().Int64Counter("billing.holder.journal.restored",
	metric.WithDescription("Calls whose decisions the journal brought back after the store lost them."),
	metric.WithUnit("{call}"))

// OnDecision applies a decision of the journal (contract.Decision): a call as it was stored with a decision before
// the decision was answered. A decision the credit holds already changes nothing, as for every decision while the
// store keeps its writes. One the store lost with its last writes is put back: merged into the call held (its grants,
// what they hold, its lines), or the call itself when it is not held and was not let go since (its decisions are kept
// once it is). A grant held with another answer keeps it: its sequence is in conflicts, never overwritten. restored
// says the decision was put back.
func (c *Credit) OnDecision(ctx context.Context, m *contract.Decision) (restored bool, conflicts []int, err error) {
	var rec Call
	if err := json.Unmarshal(m.Call, &rec); err != nil {
		return false, nil, fmt.Errorf("%w: decision of call %s: %v", errRefused, m.CallID, err)
	}
	auths, err := authsOf(m)
	if err != nil {
		return false, nil, fmt.Errorf("%w: authorizations of call %s: %v", errRefused, m.CallID, err)
	}
	ref := contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	if rec.CallID != m.CallID || rec.Account != ref {
		return false, nil, fmt.Errorf("%w: decision of call %s holds call %s of %s/%s", errRefused, m.CallID, rec.CallID,
			rec.Account.Tenant, rec.Account.Account)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return false, nil, err
	}
	held, ok := a.calls[rec.CallID]
	if !ok {
		for seq := range rec.Grants { // let go since: its decisions are kept, the call is not held again
			kept, err := c.Store.Decided(ctx, ref, rec.CallID, seq)
			if err != nil {
				return false, nil, err
			}
			if kept != nil {
				return false, nil, nil
			}
		}
		next := rec
		if err := wait(ctx, c.writes().enqueue(callWrite{call: next, auths: auths})); err != nil {
			return false, nil, err
		}
		journalRestored.Add(ctx, 1)
		a.calls[rec.CallID] = &next
		a.fresh[rec.CallID] = true
		c.calls.put(ref, &next)
		c.dirtyCall(&next)
		return true, nil, c.refresh(ctx, ref, time.Now())
	}
	next := *held
	changed, conflicts := mergeDecision(&next, &rec)
	journalConflicts.Add(ctx, int64(len(conflicts)))
	if !changed {
		return false, conflicts, nil
	}
	if err := wait(ctx, c.writes().enqueue(callWrite{call: next, auths: auths})); err != nil {
		return false, conflicts, err
	}
	journalRestored.Add(ctx, 1)
	c.dirtyCall(held)
	*held = next
	a.fresh[rec.CallID] = true
	c.dirtyCall(held)
	return true, conflicts, c.refresh(ctx, ref, time.Now())
}

// mergeDecision puts into call what rec, the same call as journaled with a decision, decided that call lacks: grants
// not held (a grant held with another answer is a conflict, left as it is), what they hold, and the lines claimed.
// What the call's own messages set (its answer, end, count) is call's: the stream applies them again in their
// order. changed says call took something.
func mergeDecision(call, rec *Call) (changed bool, conflicts []int) {
	for seq, reply := range rec.Grants {
		if seq >= 0 && seq < call.Indexed { // in the call's decisions stored apart
			continue
		}
		if _, ok := call.Grants[seq]; ok {
			if call.GrantHashes[seq] != rec.GrantHashes[seq] {
				conflicts = append(conflicts, seq)
			}
			continue
		}
		if call.Grants == nil {
			call.Grants, call.GrantHashes = map[int]contract.GrantReply{}, map[int]string{}
		}
		if call.GrantHashes == nil {
			call.GrantHashes = map[int]string{}
		}
		call.Grants[seq] = reply
		if h, ok := rec.GrantHashes[seq]; ok {
			call.GrantHashes[seq] = h
		}
		changed = true
	}
	if changed {
		if rec.GrantedUntil.After(call.GrantedUntil) {
			call.GrantedUntil = rec.GrantedUntil
		}
		if call.GrantedFrom.IsZero() || !rec.GrantedFrom.IsZero() && rec.GrantedFrom.Before(call.GrantedFrom) {
			call.GrantedFrom = rec.GrantedFrom
		}
		if call.AnsweredAt.IsZero() && rec.SetupUntil.After(call.SetupUntil) {
			call.SetupUntil = rec.SetupUntil
		}
		call.Indexed = max(call.Indexed, rec.Indexed)
		if call.Rate == 0 {
			call.Rate, call.WholesaleRate = rec.Rate, rec.WholesaleRate
		}
		if call.Parent == nil {
			call.Parent = rec.Parent
		}
		if len(call.Resources) == 0 {
			call.Resources = rec.Resources
		}
	}
	if len(call.Lines) == 0 && len(rec.Lines) > 0 {
		call.Lines, call.Burst, changed = rec.Lines, rec.Burst, true
	}
	if len(call.Lines) > 0 && rec.LeaseUntil.After(call.LeaseUntil) {
		call.LeaseUntil, changed = rec.LeaseUntil, true
	}
	return changed, conflicts
}

// SubjectsCover tells whether a stream taking subjects (with * and > wildcards) takes subject.
func SubjectsCover(subjects []string, subject string) bool {
	want := strings.Split(subject, ".")
	for _, s := range subjects {
		toks := strings.Split(s, ".")
		for i, t := range toks {
			if t == ">" {
				if len(want) > i {
					return true
				}
				break
			}
			if i >= len(want) || t != "*" && t != want[i] {
				break
			}
			if i == len(toks)-1 && len(toks) == len(want) {
				return true
			}
		}
	}
	return false
}
