// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
)

// Grant answers a request for call time. The time granted is held from the account until it is spent or released;
// the call's usage lines settle what it really cost. A repeated request gets the reply it got before. A call the
// credit holds already is granted at the rate it holds (stamped at its answer, else estimated at its first grant):
// req.Rate is read only for a call it does not hold yet: without one such a call is refused with errNotHeld. A request
// repeated with other content than its first is refused as invalid, with ErrGrantReused.
func (c *Credit) Grant(ctx context.Context, req *contract.GrantRequest, now time.Time) (contract.GrantReply, error) {
	return c.grant(ctx, req, now, grantOpts{})
}

// grantOpts is what the one asking a grant knows already, so the grant does not read it again.
type grantOpts struct {
	// unheld: the call was found neither held nor let go an instant before (its first grant asked without a rate);
	// it is not looked for among the calls let go again: one that is held meanwhile is found held
	unheld bool
	// stamp is the call's stamp as just read or made, for its parent
	stamp *Stamp
	// lines and linesUntil are recorded on the call with a grant that is not refused (Authorize)
	lines      []contract.AccountRef
	linesUntil time.Time
	// burst is what the line claimed says of the call: one of its plan's burst lines (Authorize); nil without lines
	burst *bool
	// decidedRead: decided is the decision of this grant of a call let go, as read already (Authorize reads it in
	// the round trip that begins the authorization) while the account's calls let go stood at letGo; read again when
	// it has let go another since (the call may be one)
	decidedRead bool
	decided     *Decision
	letGo       letGoMark
	// authorized is the authorization a grant not refused stands for (Authorize): written with the call, in the same
	// write, so the authorization is decided once the grant is stored. carried is set when it was.
	authorized func(contract.GrantReply) Authorization
	carried    *bool
}

func (c *Credit) grant(ctx context.Context, req *contract.GrantRequest, now time.Time, o grantOpts,
) (contract.GrantReply, error) {
	c.mu.Lock()
	d, err := c.decideGrant(ctx, req, now, o)
	var stored <-chan error
	if err == nil && d.write != nil {
		cw := callWrite{call: *d.write, journaled: true}
		if o.authorized != nil && d.reply.Refused == "" {
			cw.auths = []authorizationWrite{{ref: contract.AccountRef{Tenant: req.Tenant, Account: req.Account},
				session: req.CallID, seq: req.Seq, z: o.authorized(d.reply), keep: c.Remember}}
			*o.carried = true
		}
		stored = c.writes().enqueue(cw)
	}
	c.mu.Unlock()
	if stored == nil {
		return d.reply, err
	}
	// the credit lock is not held while the call is stored: grants of other calls are decided meanwhile, and
	// their writes go together with this one
	if err := wait(ctx, stored); err != nil {
		return contract.GrantReply{}, err
	}
	return d.reply, d.refreshed // the grant stands when the state was not pushed; it is pushed again on the next tick
}

// grantDecision is Grant's decision: the reply, the call to store before it is answered (nil when nothing changed
// and the call is stored), and the error of pushing the account's state, if it could not be.
type grantDecision struct {
	reply     contract.GrantReply
	write     *Call
	refreshed error
}

// decideGrant is Grant's decision, under c.mu.
func (c *Credit) decideGrant(ctx context.Context, req *contract.GrantRequest, now time.Time, o grantOpts,
) (grantDecision, error) {
	ref := contract.AccountRef{Tenant: req.Tenant, Account: req.Account}
	a, err := c.account(ctx, ref)
	if err != nil {
		return grantDecision{}, err
	}
	var rate float64
	hash, err := grantHash(req)
	if err != nil {
		return grantDecision{}, err
	}
	call, known := a.calls[req.CallID]
	if known {
		if reply, ok := call.Grants[req.Seq]; ok {
			if was, ok := call.GrantHashes[req.Seq]; ok && was != hash {
				return grantDecision{reply: contract.GrantReply{V: contract.Version, Refused: contract.RefusedInvalid}},
					fmt.Errorf("%w: grant %s/%d", ErrGrantReused, req.CallID, req.Seq)
			}
			d := grantDecision{reply: reply}
			if c.writes().unstored(req.CallID) { // not stored yet (pending, under way or failed): stored before it is answered again
				stored := *call
				d.write = &stored
			}
			return d, nil
		}
		if req.Seq >= 0 && req.Seq < call.Indexed {
			kept := o.decided
			if kept == nil {
				kept, err = c.Store.Decided(ctx, ref, req.CallID, req.Seq)
				if err != nil {
					return grantDecision{}, err
				}
			}
			if kept == nil {
				return grantDecision{}, fmt.Errorf("missing stored decision %s/%d", req.CallID, req.Seq)
			}
			if kept.Hash != hash {
				return grantDecision{reply: contract.GrantReply{V: contract.Version, Refused: contract.RefusedInvalid}}, fmt.Errorf("%w: grant %s/%d", ErrGrantReused, req.CallID, req.Seq)
			}
			return grantDecision{reply: kept.Reply}, nil
		}
		rate = call.Rate // the rate stamped on the call, or estimated at its first grant
	} else {
		// a call let go keeps its grants' answers for the replay window: a late repeat gets its answer
		kept := o.decided
		if !o.unheld && (!o.decidedRead || o.letGo != c.letGoOf(ref)) {
			if kept, err = c.Store.Decided(ctx, ref, req.CallID, req.Seq); err != nil {
				return grantDecision{}, err
			}
		}
		if kept != nil {
			if kept.Hash != hash {
				return grantDecision{reply: contract.GrantReply{V: contract.Version, Refused: contract.RefusedInvalid}},
					fmt.Errorf("%w: grant %s/%d", ErrGrantReused, req.CallID, req.Seq)
			}
			return grantDecision{reply: kept.Reply}, nil
		}
		if req.Rate == "" {
			return grantDecision{}, errNotHeld
		}
		if rate, err = strconv.ParseFloat(string(req.Rate), 64); err != nil {
			return grantDecision{reply: contract.GrantReply{}}, fmt.Errorf("rate: %w", err)
		}
		call = &Call{CallID: req.CallID, Account: ref, Resources: req.Resources, Rate: rate}
		if req.WholesaleRate != "" {
			if call.WholesaleRate, err = strconv.ParseFloat(string(req.WholesaleRate), 64); err != nil {
				return grantDecision{reply: contract.GrantReply{}}, fmt.Errorf("wholesale_rate: %w", err)
			}
		}
		if o.stamp != nil {
			call.Parent = o.stamp.Parent
		} else if call.Parent, err = c.stampedParent(ctx, a, req.CallID); err != nil {
			return grantDecision{}, err
		}
	}
	a.lastRate = max(a.lastRate, rate)
	reply := contract.GrantReply{V: contract.Version}
	// the call's parent is the one stamped on it, not the account's parent of today: it pays the call's wholesale
	// part, so its credit is what the grant is checked against
	parent := payerOf(a, call)
	parentOwn := StateHealthy
	if parent != nil {
		if parentOwn, err = c.ownOf(ctx, *parent, now); err != nil {
			return grantDecision{}, err
		}
	}
	org, camps, credit, err := c.evaluate(ctx, ref, a, now)
	if err != nil {
		return grantDecision{}, err
	}
	avail := org.avail
	for _, id := range keysOf(call.Resources) {
		if s, ok := camps[id]; ok {
			avail = min(avail, s.avail)
		}
	}
	// what the call takes per second is its call time rate, or what the account's calls took per second when more
	rate = callRate(a, &Call{Rate: rate})
	seconds := secondsAt(avail, rate)
	creditSeconds := secondsAt(credit, rate)
	if parent != nil && call.WholesaleRate > 0 {
		pa, err := c.account(ctx, *parent)
		if err != nil {
			return grantDecision{}, err
		}
		parentOrg, _, parentCredit, err := c.evaluate(ctx, *parent, pa, now)
		if err != nil {
			return grantDecision{}, err
		}
		seconds = min(seconds, secondsAt(parentOrg.avail, call.WholesaleRate))
		creditSeconds = min(creditSeconds, secondsAt(parentCredit, call.WholesaleRate))
	}
	limitSeconds, err := c.limitSeconds(ctx, ref, a, call, now, min(req.WantSeconds, int(math.Ceil(c.window(a)))))
	if err != nil {
		return grantDecision{}, err
	}
	next := *call
	switch {
	case a.settings.Status != contract.AccountActive:
		reply.Refused = contract.RefusedSuspended
	case parentOwn == StateExhausted || creditSeconds <= 0:
		reply.Refused = contract.RefusedInsufficientCredit
	case limitSeconds <= 0:
		reply.Refused = contract.RefusedLimit
	case seconds <= 0:
		reply.Refused = contract.RefusedBudget
	default:
		// one grant covers the account's typical call at most: the low threshold counts one such grant per call
		granted := min(seconds, req.WantSeconds, limitSeconds, int(math.Ceil(c.window(a))))
		from := now
		if call.GrantedUntil.After(now) {
			from = call.GrantedUntil
		}
		reply.GrantID = req.CallID + "/" + strconv.Itoa(req.Seq)
		reply.GrantedSeconds = granted
		reply.ValidUntil = from.Add(time.Duration(granted) * time.Second)
		// final only when the credit or a limit ran short, not when the grant covers one typical call
		reply.Final = granted < min(req.WantSeconds, int(math.Ceil(c.window(a))))
		next.GrantedUntil = reply.ValidUntil
		if next.GrantedFrom.IsZero() {
			next.GrantedFrom = from
			if next.AnsweredAt.IsZero() {
				next.SetupUntil = from.Add(c.Config.SetupWindow)
			}
		}
	}
	if reply.Refused != "" && next.GrantedFrom.IsZero() && next.AnsweredAt.IsZero() && next.SetupUntil.IsZero() {
		// a call refused before any grant or answer lapses like an unanswered setup: its answer is kept for repeats
		// until then, and for the replay window once let go
		next.SetupUntil = now.Add(c.Config.SetupWindow)
	}
	// A single grant needs no separate index; from the second one, replies go to the call's decision hash. Never
	// discard an unconfirmed write, an out-of-order sequence, or a reply without a hash.
	cutoff := 0
	if call.Indexed > 0 && !c.writes().unstored(req.CallID) {
		cutoff = call.Indexed
	}
	size := len(call.Grants) + 1
	if cutoff > 0 {
		size = 1
	}
	next.Grants = make(map[int]contract.GrantReply, size)
	next.GrantHashes = make(map[int]string, size)
	for k, v := range call.Grants {
		if k >= 0 && k < cutoff {
			continue
		}
		next.Grants[k] = v
		if h, ok := call.GrantHashes[k]; ok {
			next.GrantHashes[k] = h
		}
	}
	next.Grants[req.Seq] = reply
	next.GrantHashes[req.Seq] = hash
	if _, ok := c.Store.(*RedisCredit); ok && (call.Indexed > 0 || (len(next.Grants) > 1 && next.GrantHashes[1] != "")) {
		for next.GrantHashes[next.Indexed] != "" {
			next.Indexed++
		}
	}
	if reply.Refused == "" && len(o.lines) != 0 {
		next.Lines, next.LeaseUntil = o.lines, o.linesUntil
		if o.burst != nil && len(call.Lines) == 0 { // the first claim says; a claim asked again keeps it
			next.Burst = *o.burst
		}
	}
	c.prepTake(a, call, &next, known, now)
	// held now, stored before it is answered: a decision made meanwhile counts it held, and one whose write fails
	// stays held (unstored) until a write of the call stores it, so no credit counts free that was granted
	*call = next
	a.calls[req.CallID] = call
	a.fresh[req.CallID] = true
	c.calls.put(ref, call)
	return grantDecision{reply: reply, write: &next, refreshed: c.refresh(ctx, ref, now)}, nil
}

// Report releases what is left of a call's grants when the call says it is done with them.
func (c *Credit) Report(ctx context.Context, rep *contract.GrantReport, now time.Time) error {
	if !rep.Final {
		return nil // the call keeps its grant; its usage lines settle what it used
	}
	// a grant id is its call's id, which may itself hold '/', then "/<seq>"
	callID := rep.GrantID
	if i := strings.LastIndex(rep.GrantID, "/"); i >= 0 {
		callID = rep.GrantID[:i]
	}
	if callID != rep.CallID {
		return fmt.Errorf("%w: grant %s is not of call %s", contract.ErrInvalid, rep.GrantID, rep.CallID)
	}
	c.mu.Lock()
	ref, _, call, ok := c.callOf(rep.CallID)
	if !ok {
		c.mu.Unlock()
		return nil
	}
	c.dirtyCall(call)
	if rep.Accounts != nil && !slices.Contains(rep.Accounts, ref.Account) {
		c.mu.Unlock()
		return fmt.Errorf("%w: grant %s is not of the reporter's accounts", contract.ErrInvalid, rep.GrantID)
	}
	next := *call
	next.GrantedUntil = now
	if next.EndedAt.IsZero() { // the call's last report: it ended
		next.EndedAt = now
	}
	done := c.writes().enqueue(callWrite{call: next}) // waited for after the lock: a failed one fails the report
	*call = next
	err := c.refresh(ctx, ref, now)
	c.mu.Unlock()
	return errors.Join(err, wait(ctx, done))
}

// errNotHeld is a grant asked without a rate for a call the credit does not hold: its cards price it first (grant).
var errNotHeld = errors.New("call not held")

// ErrGrantReused is a grant request asked again under the same call and sequence with other content.
var ErrGrantReused = errors.New("grant asked again with other content")

// grantHash is the content of a grant request as its caller asked it: the fields the holder fills in when it prices a
// call (card version, rates) are not part of it.
func grantHash(req *contract.GrantRequest) (string, error) {
	b, err := json.Marshal(struct {
		Tenant      string              `json:"tenant"`
		Account     string              `json:"account"`
		Resources   []contract.Resource `json:"resources,omitempty"`
		Models      []string            `json:"models,omitempty"`
		WantSeconds int                 `json:"want_seconds"`
	}{req.Tenant, req.Account, req.Resources, req.Models, req.WantSeconds})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// limitSeconds is the call time the account's call_seconds limits (per call, and of a day, week or cycle) still allow
// the call past what its grants, and the other calls' grants, hold already, their Burst included; math.MaxInt with no
// such limit.
// A grant takes at most need: when what evaluate kept of the account shows the period limits leave at least that,
// they do not bind and every call is not gone over.
func (c *Credit) limitSeconds(ctx context.Context, ref contract.AccountRef, a *account, call *Call,
	now time.Time, need int) (int, error) {
	left := math.Inf(1)
	if p := c.live(a, now); p == nil || p.limited && p.limitFloor(now) < float64(need) {
		period, ok, err := c.callSecondsLeft(ctx, ref, a, now, true)
		if err != nil {
			return 0, err
		}
		if ok {
			left = period
		}
	}
	perCall, ok, err := callLimitLeft(a, call, now, true)
	if err != nil {
		return 0, err
	}
	if ok {
		held, err := c.reservedOn(ctx, a, now) // what reservations of this call hold counts too
		if err != nil {
			return 0, err
		}
		left = min(left, perCall-held[callLimitKey(a, call)])
	}
	if math.IsInf(left, 1) {
		return math.MaxInt, nil
	}
	return int(math.Floor(left)), nil
}

// prepTake changes what evaluate found of a call's account, and of the parent that pays its wholesale part, by what
// a grant changed of the call, so the next decision reads them without going over every call again. Under c.mu.
func (c *Credit) prepTake(a *account, was, next *Call, known bool, now time.Time) {
	a.redueCall(next.CallID) // its grant moves its deadlines
	var wasEstimate, wasHeld line
	if known {
		wasEstimate, wasHeld = c.estimateLine(a, was, now), was.heldLine(now)
	}
	started := !known && next.EndedAt.IsZero()
	if p := c.live(a, now); p != nil {
		p.change(now, wasEstimate, c.estimateLine(a, next, now), keysOf(next.Resources), started, callRate(a, next))
		for i, l := range p.limits {
			// the time the grant adds to what the call holds now; later it adds no more (the call's own time
			// catches up with its grant)
			d := next.uncountedSeconds(l.start, now, true)
			if known {
				d -= was.uncountedSeconds(l.start, now, true)
			}
			p.limits[i].granted -= max(d, 0)
		}
	}
	payer := payerOf(a, next)
	if payer == nil || next.WholesaleRate <= 0 {
		return
	}
	if p := c.live(c.accounts[*payer], now); p != nil {
		w := next.WholesaleRate
		held := next.heldLine(now)
		p.change(now, line{v: w * wasHeld.v, s: w * wasHeld.s}, line{v: w * held.v, s: w * held.s, end: held.end},
			nil, started, w)
	}
}

// secondsAt is how many whole seconds amount covers at rate. A call whose time is priced at nothing (its models are
// priced by tokens or characters alone) is covered while there is any amount left, up to the grant window.
func secondsAt(amount, rate float64) int {
	if rate <= 0 {
		if amount > 0 {
			return math.MaxInt32
		}
		return 0
	}
	return int(min(math.Floor(amount/rate), math.MaxInt32))
}
