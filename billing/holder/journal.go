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
// once it is). A grant held with another answer keeps it: its sequence is in conflicts, never overwritten. The lines
// a call put back holds are claimed again for what is left of their lease, as the engine's resources lost them with
// the store.
func (c *Credit) OnDecision(ctx context.Context, m *contract.Decision) (journalApplied, error) {
	var out journalApplied
	var err error
	out.restored, out.conflicts, out.lines, err = c.onDecision(ctx, m)
	if err != nil || out.lines == nil {
		return out, err
	}
	now := time.Now()
	if c.Lines != nil && out.lines.EndedAt.IsZero() && out.lines.LeaseUntil.After(now) {
		_, out.claim = c.Lines.Claim(ctx, out.lines.Lines, out.lines.CallID, out.lines.LeaseUntil.Sub(now))
	}
	return out, nil
}

// journalApplied is what applying a journaled decision did: restored, it put back what the store lost; conflicts are
// the grants held with another answer; lines is the call put back holding lines, claimed again (claim, its failure).
type journalApplied struct {
	restored  bool
	conflicts []int
	lines     *Call
	claim     error
}

func (c *Credit) onDecision(ctx context.Context, m *contract.Decision) (restored bool, conflicts []int, lines *Call,
	err error) {
	if len(m.Call) == 0 {
		restored, err := c.onAuthorizations(ctx, m)
		return restored, nil, nil, err
	}
	var rec Call
	if err := json.Unmarshal(m.Call, &rec); err != nil {
		return false, nil, nil, fmt.Errorf("%w: decision of call %s: %v", errRefused, m.CallID, err)
	}
	auths, err := authsOf(m)
	if err != nil {
		return false, nil, nil, fmt.Errorf("%w: authorizations of call %s: %v", errRefused, m.CallID, err)
	}
	ref := contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	if rec.CallID != m.CallID || rec.Account != ref {
		return false, nil, nil, fmt.Errorf("%w: decision of call %s holds call %s of %s/%s", errRefused, m.CallID, rec.CallID,
			rec.Account.Tenant, rec.Account.Account)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return false, nil, nil, err
	}
	held, ok := a.calls[rec.CallID]
	if !ok {
		for seq := range rec.Grants { // let go since: its decisions are kept, the call is not held again
			kept, err := c.Store.Decided(ctx, ref, rec.CallID, seq)
			if err != nil {
				return false, nil, nil, err
			}
			if kept != nil {
				return false, nil, nil, nil
			}
		}
		next := rec
		if err := wait(ctx, c.writes().enqueue(callWrite{call: next, auths: auths})); err != nil {
			return false, nil, nil, err
		}
		journalRestored.Add(ctx, 1)
		a.calls[rec.CallID] = &next
		a.fresh[rec.CallID] = true
		c.calls.put(ref, &next)
		c.dirtyCall(&next)
		if len(next.Lines) > 0 {
			lines = &next
		}
		return true, nil, lines, c.refresh(ctx, ref, time.Now())
	}
	next := *held
	changed, linesChanged, conflicts := mergeDecision(&next, &rec)
	journalConflicts.Add(ctx, int64(len(conflicts)))
	if !changed {
		return false, conflicts, nil, nil
	}
	if err := wait(ctx, c.writes().enqueue(callWrite{call: next, auths: auths})); err != nil {
		return false, conflicts, nil, err
	}
	journalRestored.Add(ctx, 1)
	c.dirtyCall(held)
	*held = next
	a.fresh[rec.CallID] = true
	c.dirtyCall(held)
	if linesChanged {
		copied := next
		lines = &copied
	}
	return true, conflicts, lines, c.refresh(ctx, ref, time.Now())
}

// mergeDecision puts into call what rec, the same call as journaled with a decision, decided that call lacks: grants
// not held (a grant held with another answer is a conflict, left as it is), what they hold, and the lines claimed.
// What the call's own messages set (its answer, end, count) is call's: the stream applies them again in their
// order. changed says call took something, lines that it took lines or a longer lease of them.
func mergeDecision(call, rec *Call) (changed, lines bool, conflicts []int) {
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
		call.Lines, call.Burst, changed, lines = rec.Lines, rec.Burst, true, true
	}
	if len(call.Lines) > 0 && rec.LeaseUntil.After(call.LeaseUntil) {
		call.LeaseUntil, changed, lines = rec.LeaseUntil, true, true
	}
	return changed, lines, conflicts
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

// journalAuthorization journals an authorization decided without a call written (a refusal), and waits until the
// stream holds it.
func (c *Credit) journalAuthorization(ctx context.Context, a authorizationWrite) error {
	if c.Journal == nil {
		return nil
	}
	d, err := decisionOf(callWrite{call: Call{CallID: a.session, Account: a.ref}, auths: []authorizationWrite{a}})
	if err != nil {
		return err
	}
	d.Call = nil
	stored, err := c.Journal.Journal(ctx, d)
	if err == nil {
		err = stored(ctx)
	}
	if err != nil {
		return fmt.Errorf("journal the authorization of %s/%d: %w", a.session, a.seq, err)
	}
	return nil
}

// onAuthorizations applies journaled authorizations of no call (refusals): kept where the store has none, or only
// the pending one taken before the decision; a decided one stands.
func (c *Credit) onAuthorizations(ctx context.Context, m *contract.Decision) (bool, error) {
	auths, err := authsOf(m)
	if err != nil {
		return false, fmt.Errorf("%w: authorizations of call %s: %v", errRefused, m.CallID, err)
	}
	restored := false
	for _, a := range auths {
		kept, _, err := c.Store.BeginAuthorization(ctx, a.ref, a.session, a.seq, a.z, a.keep)
		if err != nil {
			return restored, err
		}
		switch {
		case kept == nil:
			restored = true
		case kept.State == authorizationPending && kept.Hash == a.z.Hash:
			if err := c.Store.PutAuthorization(ctx, a.ref, a.session, a.seq, a.z, a.keep); err != nil {
				return restored, err
			}
			restored = true
		}
	}
	if restored {
		journalRestored.Add(ctx, 1)
	}
	return restored, nil
}

// HoldsDecision tells, from the credit's memory alone, whether it holds all a journaled decision put in its call: its
// grants with the same answers and its lines. Applying it again then changes nothing. A decision of no call (a refused
// authorization) is not held in memory: false.
func (c *Credit) HoldsDecision(m *contract.Decision) bool {
	if len(m.Call) == 0 {
		return false
	}
	var rec Call
	if json.Unmarshal(m.Call, &rec) != nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, ok := c.accounts[contract.AccountRef{Tenant: m.Tenant, Account: m.Account}]
	if !ok {
		return false
	}
	call, ok := a.calls[m.CallID]
	if !ok {
		return false
	}
	for seq := range rec.Grants {
		if seq >= 0 && seq < call.Indexed {
			continue
		}
		if _, ok := call.Grants[seq]; !ok || call.GrantHashes[seq] != rec.GrantHashes[seq] {
			return false
		}
	}
	return len(rec.Lines) == 0 || len(call.Lines) > 0 && !rec.LeaseUntil.After(call.LeaseUntil)
}
