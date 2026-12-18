// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// Credit states of an account, pushed to the admitting runtimes.
const (
	StateHealthy   = contract.StateHealthy
	StateLow       = contract.StateLow
	StateExhausted = contract.StateExhausted
)

// Call commands sent on a running call's command subject.
const (
	CmdStop          = "stop"
	CmdGrantRequired = "grant-required"
)

// DefaultSettleGrace is CreditConfig.SettleGrace unless set: a day of usage backlog before an ended call's estimate
// stops counting.
const DefaultSettleGrace = 24 * time.Hour

// CreditConfig sets how the credit states are derived.
type CreditConfig struct {
	// GrantWindow is the call time one grant covers for an account with no answered call ended yet; an account with
	// such calls is granted its average call length instead. An account is low when what it has left would not cover
	// one more of its grants for each of its running calls and one new call.
	GrantWindow time.Duration
	// MinGrant is the least call time a grant cut to the average call length covers, so that an account whose ended
	// calls were short (or answered and ended at once) is not granted a second at a time and asked again at every
	// one: set it past how long before a grant runs out the consumer asks for the next. 1 s when 0.
	MinGrant time.Duration
	// Recovery is how much more than the low threshold an account needs to turn healthy again.
	Recovery float64
	// SetupWindow is how long a call granted before its answer holds its grants while it is not known answered: a
	// call that rang out, or whose end was lost, gives them back then. Its granted time runs from its answer.
	SetupWindow time.Duration
	// SessionLease is how long a started session holds its lines without a sign of it (its answer, a grant, a usage
	// line): a consumer that stops without ending it gives them back then.
	SessionLease time.Duration
	// SettleGrace is the longest an answered call's estimated cost counts after it ended while its duration line is not
	// charged yet (OnSettled): a backlog of usage never frees credit the calls took. A call let go unsettled is counted
	// (billing.holder.calls.unsettled). A call that ended unanswered holds nothing and is let go at once.
	SettleGrace time.Duration
	// IdleRate is the per-second rate the low threshold assumes for an account with no call running and none seen
	// yet, so an account with no call is low before its credit is gone.
	IdleRate float64
}

// Call is a running call as the credit states see it.
type Call struct {
	CallID    string              `json:"call_id"`
	Account   contract.AccountRef `json:"account"`
	Resources []contract.Resource `json:"resources,omitempty"`
	Rate      float64             `json:"rate"` // per second, stamped at admission
	// WholesaleRate is what the call costs the account's parent per second, stamped at admission.
	WholesaleRate float64 `json:"wholesale_rate,omitempty"`
	// Parent is the parent stamped on the call: it pays the call's wholesale part and its grants are checked against
	// it, whatever the account's parent is later. A call kept before stamped parents has none: its account's parent
	// of the moment pays it (payerOf).
	Parent     *contract.AccountRef `json:"parent,omitempty"`
	AnsweredAt time.Time            `json:"answered_at,omitzero"` // zero while a granted call is not answered yet
	EndedAt    time.Time            `json:"ended_at,omitzero"`
	// GrantedUntil is the end of the call time its grants hold; the part still ahead is held from the account.
	GrantedUntil time.Time `json:"granted_until,omitzero"`
	// GrantedFrom is where the call's first grant began. Until the call is known answered, all it was granted from
	// there is held: its answer may come later than it happened, and the time it ran is not known before.
	GrantedFrom time.Time `json:"granted_from,omitzero"`
	// SetupUntil is when a call granted before its answer stops holding its grants unless it is known answered by
	// then (CreditConfig.SetupWindow); zero for a call first granted once answered.
	SetupUntil time.Time `json:"setup_until,omitzero"`
	// Counted is set once the call's duration line counted against its account's limits: its time no longer counts
	// towards them as running time.
	Counted bool `json:"counted,omitempty"`
	// Grants are the replies already given, by request sequence, so a repeated request gets the same grant.
	Grants map[int]contract.GrantReply `json:"grants,omitempty"`
	// Lines are the accounts whose lines the call holds (Authorize): its account first, then each parent.
	Lines []contract.AccountRef `json:"lines,omitempty"`
	// LeaseUntil is until when its lines are held (CreditConfig.SessionLease, renewed by signs of the call).
	LeaseUntil time.Time `json:"lease_until,omitzero"`
	// Burst is set when the line the call took (Authorize) is one of its plan's burst lines: past the plan's lines
	// of its account or of a parent.
	Burst bool `json:"burst,omitempty"`
	// GrantHashes are the content hashes of the requests Grants answered (grantHash): a sequence asked again with
	// other content is refused, not answered with the old reply.
	// Indexed is the exclusive end of the contiguous prefix persisted
	// alongside the call in the replay hash. Pending writes still carry their replies.
	Indexed     int            `json:"indexed_grants,omitempty"`
	GrantHashes map[int]string `json:"grant_hashes,omitempty"`
}

// Decision is a grant's answer kept after its call is let go (CreditStore.DeleteCall): the content hash of the request
// it answered and the reply.
type Decision struct {
	Hash  string              `json:"hash"`
	Reply contract.GrantReply `json:"reply"`
}

// decisions are the call's grants' answers, by request sequence.
func (call *Call) decisions() map[int]Decision {
	out := make(map[int]Decision, len(call.Grants))
	for seq, reply := range call.Grants {
		out[seq] = Decision{Hash: call.GrantHashes[seq], Reply: reply}
	}
	return out
}

// Settings is what an account message sets for the credit states.
type Settings struct {
	Status        string            `json:"status"`
	CardVersion   string            `json:"card_version,omitempty"`
	BillingMethod string            `json:"billing_method,omitempty"`
	Concurrency   *int              `json:"concurrency,omitempty"`
	BurstLines    int               `json:"burst_lines,omitempty"`
	Budgets       []contract.Budget `json:"budgets,omitempty"`
	Limits        []contract.Limit  `json:"limits,omitempty"`
	TimeZone      string            `json:"time_zone,omitempty"`
	Anchor        *time.Time        `json:"anchor,omitempty"`
	Cycle         *contract.Cycle   `json:"cycle,omitempty"`
	Options       json.RawMessage   `json:"options,omitempty"`
}

// Counter is one count of a line or charge (By) against a budget's spend or a limit's usage (Key), kept Keep (0: for
// good). Limit is the limit's cap, nil for a budget.
type Counter struct {
	Key, By string
	Amount  float64
	Limit   *float64
	Keep    time.Duration
}

// Counted is what a Counter found: the counter's total, the part of the line past the limit and whether it added.
type Counted struct {
	Total, Over float64
	Added       bool
}

// CreditStore keeps the calls and settings the credit states need, in the engine's Redis beside the position.
type CreditStore interface {
	// Calls reads the running calls. Calls it cannot read are kept aside and named in an *UnreadableCalls error,
	// returned with the others: one call's bad record never keeps every account's calls from loading.
	Calls(ctx context.Context) ([]Call, error)
	PutCall(ctx context.Context, c Call) error
	// DeleteCall lets a call go and keeps the decisions its grants were answered with (Decision) for keep (0: for
	// good), in one write: a grant asked again after its call is gone gets the answer it got, not a new grant.
	DeleteCall(ctx context.Context, c Call, keep time.Duration) error
	// Decided reads the decision a grant of a call let go was answered with; nil for none.
	Decided(ctx context.Context, a contract.AccountRef, callID string, seq int) (*Decision, error)
	// BeginAuthorization keeps z as a session's authorization (Authorize) for keep (0: for good) unless one is kept
	// already, which it returns (nil when z was kept), and reads the decision of the session's grant seq of a call
	// let go (Decided), all in one round trip.
	BeginAuthorization(ctx context.Context, a contract.AccountRef, session string, seq int, z Authorization,
		keep time.Duration) (kept *Authorization, decided *Decision, err error)
	// PutAuthorization keeps a session's authorization for keep (0: for good).
	PutAuthorization(ctx context.Context, a contract.AccountRef, session string, seq int, z Authorization,
		keep time.Duration) error
	Settings(ctx context.Context, a contract.AccountRef) (*Settings, error)
	PutSettings(ctx context.Context, a contract.AccountRef, s Settings) error
	// Spent reads what was spent against a budget in one period.
	Spent(ctx context.Context, key string) (float64, error)
	// AddSpent adds a charge's amount to a budget's spend once per charge (remembered for seen), keeping the spend
	// for keep (0: for good); it returns the total and whether it added.
	AddSpent(ctx context.Context, key, chargeKey string, amount float64, keep, seen time.Duration) (float64, bool,
		error)
	// Count adds each count to its counter once per line or charge (remembered for seen), all in one write, and
	// returns each counter's total. A limit's count (Limit set) also returns how much of the line was past it, as its
	// first count found it: a repeat returns what the first count kept, so what a line took past a limit is never lost
	// between two writes. A budget's count (AddSpent) returns no part past.
	Count(ctx context.Context, counts []Counter, seen time.Duration) ([]Counted, error)
	// Reservations reads an account's reservations by id, lapsed ones included.
	Reservations(ctx context.Context, a contract.AccountRef) (map[string]Reservation, error)
	// PutReservation keeps a reservation; an account's reservations go once none was kept for ReservationLapse.
	PutReservation(ctx context.Context, a contract.AccountRef, id string, r Reservation) error
	// DropReservation lets a reservation go; an unknown one is already gone.
	DropReservation(ctx context.Context, a contract.AccountRef, id string) error
	// CallTime reads how many answered calls of the account ended, how long they ran and the credits they took in
	// all.
	CallTime(ctx context.Context, a contract.AccountRef) (CallStats, error)
	// AddCallTime counts an answered call of the account that ran seconds and took credits, once: a call counted
	// again within keep is not counted twice. It reports whether it counted the call.
	AddCallTime(ctx context.Context, a contract.AccountRef, callID string, seconds, credits float64,
		keep time.Duration) (bool, error)
}

// Publisher carries the credit states out.
// Stored waits until what a publish sent is stored, or returns why it was not.
type Stored func(ctx context.Context) error

type Publisher interface {
	// Entitle writes an account's entitlement where runtimes watch it.
	Entitle(ctx context.Context, e contract.Entitlement) error
	// Notify publishes a state change or a warning for the account's owner.
	Notify(ctx context.Context, n contract.Notice) error
	// NotifyAsync publishes a notice as Notify does and returns once it is sent; the Stored it returns waits until it
	// is stored.
	NotifyAsync(ctx context.Context, n contract.Notice) (Stored, error)
	// Command sends a command to a running call of account.
	Command(ctx context.Context, account contract.AccountRef, callID, cmd, reason string) error
	// Charged publishes what the holder decided for the stream message seq: the charges it applied, in order, and
	// the engine's rated records of it. It returns once they are sent; the Stored it returns waits until they are
	// stored.
	Charged(ctx context.Context, seq uint64, cs []contract.Charge, rated []contract.RatedRecord) (Stored, error)
	// Filled publishes what a credit filled of its account's balance below zero.
	Filled(ctx context.Context, f contract.Fill) error
}

type account struct {
	ref      contract.AccountRef
	settings Settings
	// money is the account's monetary balances as last read or told by a debit; balance and soon are worked out from
	// it each time the account's money is taken again.
	money   Money
	balance float64
	// soon is the part of balance expiring within one grant window: it counts against exhaustion, never towards
	// staying healthy.
	soon float64
	// lastRate is the highest rate of a call seen on the account, for the low threshold with no call running.
	lastRate float64
	// done is the account's answered calls that ended: its average call length is the call time one grant covers.
	done   CallStats
	credit float64 // what the credits alone had left at the last evaluation
	own    string  // the state from this account's own credit and account budgets
	state  string  // the state pushed: the worse of its own and its parent's
	// resOwn and res are each budgeted resource's own state and the state pushed for it, by resource Key.
	resOwn map[string]string
	res    map[string]string
	parent *contract.AccountRef
	// lines is the parent's lines last pushed with the entitlement.
	lines *contract.ParentLines
	calls map[string]*Call
	// prep is what evaluate last found of the account (prepared)
	prep *prepared
	// stopping holds the running calls the account's state stops, with the reason and when the stop was last sent:
	// a call a grant still covers is stopped once its grant runs out, and the stop is sent again every StopAgain
	// until the call ends or the state recovers (Tick), as a command may be lost on its way.
	stopping map[string]stopOrder
	// told is the state each running call was last told by a command: a call never told runs as admitted (healthy),
	// or on grants when it asked for one.
	told map[string]string
	// toldAll is set once every running call was told for toldState and toldCamps; fresh holds the calls known or
	// changed since: while the state stays, only they can need a command (tell).
	toldAll   bool
	toldState string
	toldCamps map[string]string
	fresh     map[string]bool
	// limitOut is set while the account's call_seconds limits of a day, week or cycle are spent (Max plus Burst):
	// its state is exhausted for them, not for its credit.
	limitOut bool
	// limitStopped holds the running calls stopped for their call_seconds limit per call, so each is stopped once.
	limitStopped map[string]bool
	loaded       bool
	published    bool
	// nextPeriod is when the next of its budgets' or limits' periods begins: an account with no call is judged again
	// then (a new period may free it), not on every tick. Zero: not worked out yet.
	nextPeriod time.Time
	// due is the account's own deadline, callDues its calls' (deadline); redue names the calls changed since the
	// account was last judged, whose deadlines are set again then (reschedule).
	due      *deadline
	callDues map[string]*deadline
	redue    map[string]bool
	// reserved is the account's reservations by id (Reserve), read from the store once and kept as they are made,
	// used and released: grants and reservations draw on the same limits (reservedOn). nil: not read yet.
	reserved map[string]Reservation
}

// Credit derives each account's credit state from its balance, its limit and its running calls.
type Credit struct {
	Config  CreditConfig
	Engine  Engine
	Store   CreditStore
	Parents Parents
	Out     Publisher
	// Lines counts the lines of accounts and their parents: given from account messages, claimed by Authorize.
	Lines Lines
	// Stamps gives each call's stamp, for the parent stamped on it; without it a call's parent is its account's
	// parent when the call is first seen.
	Stamps interface {
		Stamped(ctx context.Context, callID string) (*Stamp, error)
	}
	// Remember is how long a line counted in a budget or limit is remembered as counted, so a replay of it never
	// counts it twice: the replay window (ReplayWindow). 0 remembers it for good.
	Remember time.Duration
	// Refence raises the fence again, only while this holder still holds the lease, once a write of the calls was
	// refused as fenced; nil leaves such a write failed.
	Refence func(context.Context) error
	// Journal puts a decision on the input stream before it is answered (contract.Decision): what Redis loses of its
	// last writes comes back when the stream is applied again. Nil journals nothing.
	Journal Journal

	mu       sync.Mutex
	accounts map[contract.AccountRef]*account
	calls    callIndex
	spent    map[string]spentEntry
	// counted names the charges whose budgets their line's write counted already (Count): OnCharge leaves them out
	counted map[string]struct{}
	// took is the credits each held call took from its own account so far, by call id, from its billed charges.
	took map[string]float64
	// tookKeys are the charges counted in took, by call id: a charge told again (a retried or replayed message) is
	// counted once.
	tookKeys map[string]map[string]bool
	// writer writes the calls, grouped (callWriter)
	writer *callWriter
	// letGo counts the calls let go by account, and loads the Loads: a decision of an account's call read before
	// (Authorize) stands while its letGoMark is the same, whatever other accounts let go
	letGo map[contract.AccountRef]uint64
	loads uint64
	// pruneAt is when the spend cache is next pruned (pruneSpent)
	pruneAt time.Time
	// prepGen counts the credit's changes: what evaluate found stands while it is the same (changed)
	prepGen uint64
	// queueState is the deadlines the clock moves (deadline): Tick handles those due, nothing else.
	queueState
}

// letGoMark is how many calls of an account were let go since the credit last loaded (Credit.letGo).
type letGoMark struct{ loads, n uint64 }

// lettingGo is the account's letGoMark now.
func (c *Credit) lettingGo(ref contract.AccountRef) letGoMark {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.letGoOf(ref)
}

// letGoOf is lettingGo under c.mu.
func (c *Credit) letGoOf(ref contract.AccountRef) letGoMark { return letGoMark{c.loads, c.letGo[ref]} }

// letCallGo counts a call of the account let go (letGo), under c.mu.
func (c *Credit) letCallGo(ref contract.AccountRef) {
	if c.letGo == nil {
		c.letGo = make(map[contract.AccountRef]uint64)
	}
	c.letGo[ref]++
}

// writes is the credit's call writer. Under c.mu.
func (c *Credit) writes() *callWriter {
	if c.writer == nil {
		c.writer = newCallWriter(c.Store, c.Refence)
		c.writer.journal = c.Journal
	}
	return c.writer
}

// UnreadableCalls names the calls the store could not read (their records do not decode), each with why.
type UnreadableCalls struct {
	IDs  []string
	Errs []error
}

func (u *UnreadableCalls) Error() string {
	return fmt.Sprintf("%d calls unreadable, kept aside: %v (first: %v)", len(u.IDs), u.IDs, u.Errs[0])
}

// Load reads the running calls back after a start. Calls written but not stored yet are waited for first: a grant
// decided and still queued would otherwise be answered while the credit read back no longer holds it. Calls the store
// cannot read are left out and the others loaded: an *UnreadableCalls error then names them, the credit loaded.
func (c *Credit) Load(ctx context.Context) error {
	c.mu.Lock()
	c.changed()
	defer c.mu.Unlock()
	if err := c.writes().drain(ctx); err != nil {
		return fmt.Errorf("wait for the calls being written: %w", err)
	}
	c.accounts = make(map[contract.AccountRef]*account)
	for _, d := range c.queue {
		d.idx = -1
	}
	c.queue = nil
	c.headChanged()
	c.letGo, c.loads = nil, c.loads+1 // a decision read before is read again
	c.calls = newCallIndex()
	c.spent = make(map[string]spentEntry)
	calls, err := c.Store.Calls(ctx)
	var unreadable *UnreadableCalls
	if errors.As(err, &unreadable) {
		err = nil
	}
	if err != nil {
		return fmt.Errorf("read running calls: %w", err)
	}
	for i := range calls {
		a, err := c.account(ctx, calls[i].Account)
		if err != nil {
			return err
		}
		a.calls[calls[i].CallID] = &calls[i]
		a.fresh[calls[i].CallID] = true
		a.redueCall(calls[i].CallID)
		c.calls.put(calls[i].Account, &calls[i])
		c.soon(a)
	}
	c.writes().stored()
	if unreadable != nil {
		return unreadable
	}
	return nil
}

// account returns the account's state, reading it from the stores the first time.
func (c *Credit) account(ctx context.Context, ref contract.AccountRef) (*account, error) {
	if a, ok := c.accounts[ref]; ok && a.loaded {
		return a, nil
	}
	a := &account{ref: ref, calls: make(map[string]*Call), resOwn: map[string]string{}, stopping: map[string]stopOrder{},
		told: map[string]string{}, limitStopped: map[string]bool{}, fresh: map[string]bool{},
		callDues: map[string]*deadline{}}
	settings, err := c.Store.Settings(ctx, ref)
	if err != nil {
		return nil, fmt.Errorf("read settings of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	if settings != nil {
		a.settings = *settings
	} else {
		a.settings = Settings{Status: contract.AccountActive}
	}
	if a.parent, err = c.Parents.Parent(ctx, ref.Tenant, ref.Account); err != nil {
		return nil, err
	}
	if a.done, err = c.Store.CallTime(ctx, ref); err != nil {
		return nil, fmt.Errorf("read the call time of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	money, err := c.read(ctx, ref)
	if err != nil {
		return nil, err
	}
	c.takeMoney(a, money)
	a.loaded = true
	c.accounts[ref] = a
	return a, nil
}

// Money is an account's monetary balances: what the engine answered a read of the account with, or the account as a
// debit made now left it (Charge's debit answer).
type Money []MoneyBalance

// MoneyBalance is one monetary balance: its value and when it expires, nil for never.
type MoneyBalance struct {
	Value   float64
	Expires *time.Time
}

// read reads the account's monetary balances from the engine; none for an account the engine does not have.
func (c *Credit) read(ctx context.Context, ref contract.AccountRef) (Money, error) {
	var acc engine.Account
	err := c.Engine.Call(ctx, utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: ref.Tenant, Account: ref.Account}, &acc)
	if err != nil && err.Error() == utils.ErrNotFound.Error() {
		return Money{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read balance of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	money := make(Money, 0, len(acc.BalanceMap[utils.MetaMonetary]))
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		mb := MoneyBalance{Value: b.GetValue()}
		if !b.ExpirationDate.IsZero() {
			at := b.ExpirationDate
			mb.Expires = &at
		}
		money = append(money, mb)
	}
	return money, nil
}

// Debited is what a message's debits left accounts with, by account. An account it does not list was not debited:
// its money is as last taken, and is not read again. An account listed with nil was debited, and the debit did not
// tell its money (answered from an earlier request's record): it is read. A nil Debited lists nothing known: every
// account's money is read.
type Debited map[contract.AccountRef]Money

// moneyOf is the account's money after a message: as the message's debits told it, as last taken when the message
// did not debit it, else read from the engine. It is worked out before the credit is locked: an account's money moves
// only from the worker applying its tree, one message after another, so no other read of it can land in between,
// and the lock is not held across the engine's answer.
func (c *Credit) moneyOf(ctx context.Context, ref contract.AccountRef, debited Debited) (Money, error) {
	if debited != nil {
		known, wasDebited := debited[ref]
		if known != nil {
			return known, nil
		}
		if !wasDebited {
			c.mu.Lock()
			a, ok := c.accounts[ref]
			var last Money
			if ok && a.loaded {
				last = a.money
			}
			c.mu.Unlock()
			if last != nil {
				return last, nil
			}
		}
	}
	return c.read(ctx, ref)
}

// takeMoney sets the account's money and the balance and soon worked out from it.
func (c *Credit) takeMoney(a *account, money Money) {
	a.money = money
	a.balance, a.soon = c.sumOf(money, time.Now())
}

// expiring reports whether any of the balances expires.
func expiring(money Money) bool {
	for _, b := range money {
		if b.Expires != nil {
			return true
		}
	}
	return false
}

// sumOf adds up the balances not expired at now, and the part of them expiring within one grant window.
func (c *Credit) sumOf(money Money, now time.Time) (sum, soon float64) {
	for _, b := range money {
		if b.Expires != nil && b.Expires.Before(now) { // expired credit is no longer spent (as Balance.IsExpiredAt)
			continue
		}
		sum += b.Value
		if b.Expires != nil && b.Expires.Before(now.Add(c.Config.GrantWindow)) {
			soon += b.Value
		}
	}
	return sum, soon
}

// OnAccount takes an account's new settings.
func (c *Credit) OnAccount(ctx context.Context, m *contract.Account) error {
	ref := contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	s := Settings{Status: m.Status, CardVersion: m.CardVersion, BillingMethod: m.BillingMethod, Concurrency: m.Concurrency,
		BurstLines: m.BurstLines, Budgets: m.Budgets, Limits: m.Limits, TimeZone: m.TimeZone, Anchor: m.Anchor, Cycle: m.Cycle,
		Options: m.Options}
	if err := c.Store.PutSettings(ctx, ref, s); err != nil {
		return err
	}
	if c.Lines != nil {
		if err := c.Lines.Set(ctx, ref, m.Concurrency, m.BurstLines); err != nil {
			return err
		}
	}
	// parent and balance are read before the credit is locked, as in OnMoney: an account message is applied by its
	// tree's worker alone, so nothing else changes them in between.
	parent, err := c.Parents.Parent(ctx, ref.Tenant, ref.Account)
	if err != nil {
		return err
	}
	money, err := c.read(ctx, ref)
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.changed()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return err
	}
	// new settings and parent; the account keeps its running calls and its last state, so a change of status
	// reaches the calls under way. The entitlement is written again: its lines or options may have changed though
	// its state did not.
	a.settings, a.published = s, false
	a.parent = parent
	a.nextPeriod = time.Time{} // its periods are worked out again from the new settings
	for id := range a.calls {  // a limit per call may have changed
		a.redueCall(id)
	}
	c.takeMoney(a, money)
	now := time.Now()
	// a parent's lines go out with each child's entitlement, so its children are pushed again too
	return errors.Join(c.refresh(ctx, ref, now), c.refreshChildren(ctx, ref, a.own, now))
}

// OnMoney takes an account's money again after the engine charged or credited it (moneyOf): debited tells what the
// message's debits left; nil reads it from the engine.
func (c *Credit) OnMoney(ctx context.Context, ref contract.AccountRef, debited Debited) error {
	money, err := c.moneyOf(ctx, ref, debited)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return err
	}
	// what evaluate found of the account stands: it holds the calls' estimates, budgets and call time, and reads the
	// balance this takes at each decision (prepared.at)
	c.takeMoney(a, money)
	// a child's entitlement follows its parent's state, not its parent's money: refresh pushes the children again
	// when the parent's state changes
	return c.refresh(ctx, ref, time.Now())
}

// OnAnswered starts counting a call's cost against its account. The call's write is enqueued under the lock its state
// changed under and waited for after letting it go (callWriter.enqueue): a failed write fails the message, applied
// again.
func (c *Credit) OnAnswered(ctx context.Context, m *contract.CallAnswered) error {
	done, err := c.answered(ctx, m)
	if err != nil {
		return err
	}
	return wait(ctx, done)
}

// answered is OnAnswered under the lock, returning its call's write to wait for.
func (c *Credit) answered(ctx context.Context, m *contract.CallAnswered) (<-chan error, error) {
	rate, err := strconv.ParseFloat(string(m.Rate), 64)
	if err != nil {
		return nil, fmt.Errorf("rate: %w", err)
	}
	ref := contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	call := Call{CallID: m.CallID, Account: ref, Resources: m.Resources, Rate: rate, AnsweredAt: m.AnsweredAt}
	if m.WholesaleRate != "" {
		if call.WholesaleRate, err = strconv.ParseFloat(string(m.WholesaleRate), 64); err != nil {
			return nil, fmt.Errorf("wholesale_rate: %w", err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return nil, err
	}
	a.lastRate = max(a.lastRate, rate)
	if call.Parent, err = c.stampedParent(ctx, a, call.CallID); err != nil {
		return nil, err
	}
	if granted, ok := a.calls[call.CallID]; ok { // granted before it was answered
		call.GrantedUntil, call.GrantedFrom, call.Grants = granted.GrantedUntil, granted.GrantedFrom, granted.Grants
		call.GrantHashes = granted.GrantHashes
		call.Indexed = granted.Indexed
		call.Lines, call.LeaseUntil, call.Burst = granted.Lines, granted.LeaseUntil, granted.Burst
		// an answer applied again after the call's end (a replay) does not start it again
		call.EndedAt, call.Counted = granted.EndedAt, granted.Counted
		// the time it was granted runs from its answer, not from when it was asked for during setup
		if span := granted.GrantedUntil.Sub(granted.GrantedFrom); granted.AnsweredAt.IsZero() && span > 0 &&
			m.AnsweredAt.Add(span).After(call.GrantedUntil) {
			call.GrantedUntil = m.AnsweredAt.Add(span)
		}
	}
	done := c.writes().enqueue(callWrite{call: call})
	if granted, ok := a.calls[call.CallID]; ok {
		c.dirtyCall(granted)
	}
	a.calls[call.CallID] = &call
	a.fresh[call.CallID] = true
	c.calls.put(ref, &call)
	c.dirtyCall(&call)
	return done, c.refresh(ctx, ref, time.Now())
}

// OnEnded stops a call's cost from growing and forgets its holds; it still counts until its duration line is charged (OnSettled), or for
// SettleGrace at most.
func (c *Credit) OnEnded(ctx context.Context, m *contract.CallEnded) error {
	c.mu.Lock()
	ref, a, call, ok := c.callOf(m.CallID)
	if !ok {
		c.mu.Unlock()
		return nil // never answered, or already settled
	}
	c.dirtyCall(call)
	ended := *call
	ended.EndedAt = m.EndedAt
	done := c.writes().enqueue(callWrite{call: ended}) // waited for after the lock, as OnAnswered's
	*call = ended
	a.fresh[m.CallID] = true
	err := c.refresh(ctx, ref, time.Now())
	c.mu.Unlock()
	return errors.Join(err, wait(ctx, done))
}

// OnSettled drops a call whose duration line was charged: the charge is in the balance now, so the call's estimate
// no longer counts. The balance is read again with it: judged on the balance before the charge, the account would
// look healthy for a moment and go low again once the charge was read, telling its owner twice.
// debited tells what the message's debits left (see OnMoney).
func (c *Credit) OnSettled(ctx context.Context, callID string, debited Debited) error {
	ref, ok := c.AccountOf(callID)
	if !ok {
		return nil
	}
	money, err := c.moneyOf(ctx, ref, debited)
	if err != nil {
		return err
	}
	// its call time is counted before it is let go from the store (a crash between the two counts it again, once, by
	// its marker), with no lock held; its delete is enqueued under the lock and waited for after
	c.mu.Lock()
	_, _, settled, ok := c.callOf(callID)
	if !ok {
		c.mu.Unlock()
		return nil
	}
	call, took := *settled, c.took[callID]
	c.mu.Unlock()
	added, ran := false, 0.0
	if !call.AnsweredAt.IsZero() && call.EndedAt.After(call.AnsweredAt) {
		ran = call.EndedAt.Sub(call.AnsweredAt).Seconds()
		if added, err = c.Store.AddCallTime(ctx, ref, callID, ran, took, c.Remember); err != nil {
			return err
		}
	}
	c.mu.Lock()
	ref, a, settled, ok := c.callOf(callID)
	if !ok {
		c.mu.Unlock()
		return nil
	}
	c.forgetTook(callID)
	if added {
		a.done.Calls, a.done.Seconds, a.done.Credits = a.done.Calls+1, a.done.Seconds+ran, a.done.Credits+took
	}
	c.dirtyCall(settled)
	done := c.writes().enqueue(callWrite{call: *settled, delete: true, keep: c.Remember})
	delete(a.calls, callID)
	c.letCallGo(ref)
	delete(a.told, callID)
	c.calls.drop(callID)
	c.takeMoney(a, money)
	err = c.refresh(ctx, ref, time.Now())
	c.mu.Unlock()
	return errors.Join(err, wait(ctx, done))
}

// AccountOf is the account of a running call the credit holds.
func (c *Credit) AccountOf(callID string) (contract.AccountRef, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	in, ok := c.calls.owner[callID]
	return in.account, ok
}

// callOf finds a running call and its account.
func (c *Credit) callOf(callID string) (contract.AccountRef, *account, *Call, bool) {
	in, ok := c.calls.owner[callID]
	if !ok {
		return contract.AccountRef{}, nil, nil, false
	}
	a, ok := c.accounts[in.account]
	if !ok {
		return contract.AccountRef{}, nil, nil, false
	}
	call, ok := a.calls[callID]
	return in.account, a, call, ok
}

// Tick handles the deadlines due at now (deadline), and nothing else: a call whose setup or settle grace ended is let
// go, a stop due is sent (again), a call past its call_seconds limit per call is stopped, an account whose credit
// expires or whose budget or limit period begins takes it, and every account touched, or whose evaluation bends or
// crosses a threshold, is judged again, its deadlines set from what it was judged on.
func (c *Credit) Tick(ctx context.Context, now time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	if !now.Before(c.pruneAt) {
		c.pruneSpent(now)
		c.pruneAt = now.Add(time.Hour)
	}
	judge := make(map[contract.AccountRef]*account)
	for len(c.queue) > 0 && !c.queue[0].at.After(now) {
		d := c.queue[0]
		a := d.acct
		if c.accounts[a.ref] != a { // an account read again since (Load)
			c.setDeadline(d, time.Time{})
			continue
		}
		if d.call == "" {
			c.setDeadline(d, time.Time{}) // set again once judged
			errs = appendErrs(errs, c.accountDueNow(a, now))
			judge[a.ref] = a
			continue
		}
		call, ok := a.calls[d.call]
		if !ok {
			c.setDeadline(d, time.Time{})
			delete(a.callDues, d.call)
			continue
		}
		touched, err := c.callDueNow(ctx, a, call, now)
		if err != nil {
			errs = append(errs, err)
			c.setDeadline(d, now.Add(retryAfter))
			continue
		}
		c.rescheduleCall(a, d.call, now)
		for _, ref := range touched {
			if t := c.accounts[ref]; t != nil {
				judge[ref] = t
			}
		}
	}
	for ref, a := range judge {
		if err := c.refresh(ctx, ref, now); err != nil {
			errs = append(errs, err)
			c.setDeadline(a.deadline(), now.Add(retryAfter))
		}
	}
	return errors.Join(errs...)
}

// accountDueNow takes the account's credit expiring and its next budget or limit period, at now.
func (c *Credit) accountDueNow(a *account, now time.Time) error {
	// credit that expires leaves the balance when it expires, not at the account's next debit or top-up
	if expiring(a.money) {
		if balance, soon := c.sumOf(a.money, now); balance != a.balance || soon != a.soon {
			a.balance, a.soon = balance, soon
			a.prep = nil // judged once the due deadlines are taken (Tick)
		}
	}
	if (len(a.settings.Budgets) > 0 || len(a.settings.Limits) > 0) && !now.Before(a.nextPeriod) {
		next, err := nextPeriodOf(a, now)
		a.nextPeriod = next
		a.prep = nil
		return err
	}
	return nil
}

// callDueNow does what is due of a call at now, and returns the accounts it changed, to judge again.
func (c *Credit) callDueNow(ctx context.Context, a *account, call *Call, now time.Time) ([]contract.AccountRef,
	error) {
	ref, id := a.ref, call.CallID
	letGo := func() []contract.AccountRef {
		touched := []contract.AccountRef{ref}
		if p := payerOf(a, call); p != nil { // its call drained the parent stamped on it too
			touched = append(touched, *p)
		}
		c.dirtyCall(call)
		delete(a.calls, id)
		c.letCallGo(ref)
		c.calls.drop(id)
		delete(a.told, id)
		delete(a.stopping, id)
		delete(a.limitStopped, id)
		return touched
	}
	// a call granted during a setup that never answered holds nothing past it (aheadSeconds): forget it, and an
	// answer that comes after all starts it again
	if call.AnsweredAt.IsZero() && call.EndedAt.IsZero() && !call.SetupUntil.IsZero() && !now.Before(call.SetupUntil) {
		if err := c.writes().delete(ctx, *call, c.Remember); err != nil {
			return nil, err
		}
		return letGo(), nil
	}
	if !call.EndedAt.IsZero() {
		if !call.AnsweredAt.IsZero() && now.Sub(call.EndedAt) <= c.Config.SettleGrace {
			return nil, nil
		}
		if !call.AnsweredAt.IsZero() {
			unsettled.Add(ctx, 1)
		}
		c.dirtyCall(call) // its call time is counted, then it is let go
		if err := c.countCall(ctx, ref, a, call); err != nil {
			return nil, err
		}
		if err := c.writes().delete(ctx, *call, c.Remember); err != nil {
			return nil, err
		}
		return letGo(), nil
	}
	return nil, errors.Join(c.stopOverrun(ctx, a, call, now), c.stopLimited(ctx, a, call, now))
}

// scope is what one scope (the account, or one of its budgeted resources) can still spend, and the calls drawing on
// it.
type scope struct {
	avail    float64 // left of the credits and the scope's budgets once the calls' cost and grants are counted
	lowAvail float64 // avail without the credit expiring within one grant window
	running  float64
	maxRate  float64
}

// evaluate derives what the account and each of its budgeted resources can still spend: its credits less its calls'
// estimated cost and the call time its grants hold (for a parent, also its children's calls at their wholesale rate),
// capped by what is left of its account budgets; a resource is capped further by what is left of its own budgets after the
// calls belonging to it. It also returns what the credits alone have left.
func (c *Credit) evaluate(ctx context.Context, ref contract.AccountRef, a *account, now time.Time) (scope,
	map[string]scope, float64, error) {
	p := c.live(a, now)
	if p == nil {
		var err error
		if p, err = c.prepare(ctx, ref, a, now); err != nil {
			return scope{}, nil, 0, err
		}
		a.prep = p
	}
	acct, camps, credit := p.at(a, now)
	return acct, camps, credit, nil
}

// line is a time function's piece: its value at a time, how much it grows a second from there, and until when.
type line struct {
	v, s float64
	end  time.Time // zero: for good
}

func (l line) plus(o line) line {
	return line{v: l.v + o.v, s: l.s + o.s, end: earliest(l.end, o.end)}
}

// at is the line's value at t, from its value at from.
func (l line) at(from, t time.Time) float64 { return l.v + l.s*t.Sub(from).Seconds() }

func earliest(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b
	case b.IsZero() || a.Before(b):
		return a
	}
	return b
}

// heldLine is heldSeconds as a line from now: what a call holds grows once its grants run out (answered), drops when
// an unanswered call's setup ends, and stays once it ended.
func (call *Call) heldLine(now time.Time) line {
	h := call.heldSeconds(now)
	switch {
	case !call.EndedAt.IsZero():
		return line{v: h}
	case now.Before(call.AnsweredAt):
		// answered at a time this clock has yet to reach (the runtime's clock runs ahead): the line bends there, so
		// nothing is kept of it until then
		return line{v: h, end: now}
	case call.AnsweredAt.IsZero():
		if !call.SetupUntil.IsZero() && !now.Before(call.SetupUntil) {
			return line{v: h}
		}
		if call.GrantedFrom.IsZero() { // held from now: shrinks until its grants' end
			if now.Before(call.GrantedUntil) {
				return line{v: h, s: -1, end: earliest(call.GrantedUntil, call.SetupUntil)}
			}
			return line{v: h, end: call.SetupUntil}
		}
		return line{v: h, end: call.SetupUntil}
	case now.Before(call.GrantedUntil):
		return line{v: h, end: call.GrantedUntil}
	}
	return line{v: h, s: 1}
}

// estimateLine is estimate as a line from now: the larger of the call's rate on its held seconds and its call rate
// on them less what its charges took, until the two cross.
func (c *Credit) estimateLine(a *account, call *Call, now time.Time) line {
	h := call.heldLine(now)
	low := line{v: call.Rate * h.v, s: call.Rate * h.s, end: h.end}
	rate := callRate(a, call)
	high := line{v: rate*h.v - c.took[call.CallID], s: rate * h.s, end: h.end}
	l := low
	if high.v > low.v || high.v == low.v && high.s > low.s {
		l = high
	}
	if ds := high.s - low.s; ds != 0 {
		if cross := (low.v - high.v) / ds; cross > 0 {
			l.end = earliest(l.end, now.Add(time.Duration(cross*float64(time.Second))))
		}
	}
	return l
}

// prepared is what evaluate found of an account, as lines in time, kept until anything changes (Credit.changed),
// one of its lines bends or the horizon ends: a decision reads it at its own time rather than going over every call
// again, and a grant changes it by what it changed of its call (Credit.prepTake).
type prepared struct {
	gen         uint64
	from, until time.Time
	held        line // the calls' estimates, and the wholesale part of the calls the account pays for
	running     float64
	maxRate     float64
	uses        []budgetUse
	limitOut    bool
	camps       map[string]*campPrep
	// limited: the account has call_seconds limits of a day, week or cycle; limits are what each had left at from
	// past what every call's grants hold, and growth how many seconds a second all calls' time can grow at most (one
	// for each answered call under way): a decision reads a lower bound of what is left, and works it out from every
	// call only when that bound could bind (Credit.limitSeconds)
	limited bool
	limits  []limitPrep
	growth  float64
}

// limitPrep is one call time limit as prepare found it: its period, and what it had left at prepared.from past what
// every call's grants hold, less the grants made since (prepTake).
type limitPrep struct {
	start, end time.Time
	granted    float64
}

// limitFloor is a lower bound of what the account's call time limits have left at t past what every call's grants
// hold; +Inf with none.
func (p *prepared) limitFloor(t time.Time) float64 {
	left := math.Inf(1)
	for _, l := range p.limits {
		left = min(left, l.granted-p.growth*max(t.Sub(p.from).Seconds(), 0))
	}
	return left
}

type campPrep struct {
	held    line
	running float64
	maxRate float64
	uses    []budgetUse
}

// at is the account's scope, its budgeted resources' and what its credits alone have left, at t.
func (p *prepared) at(a *account, t time.Time) (scope, map[string]scope, float64) {
	held := p.held.at(p.from, t)
	credit := a.balance - held
	left := within(p.uses, held)
	acct := scope{avail: min(credit, left), lowAvail: min(credit-a.soon, left), running: p.running, maxRate: p.maxRate}
	if p.limitOut {
		acct.avail, acct.lowAvail = min(acct.avail, 0), min(acct.lowAvail, 0)
	}
	out := make(map[string]scope, len(p.camps))
	for id, cp := range p.camps {
		l := within(cp.uses, cp.held.at(p.from, t))
		out[id] = scope{avail: min(acct.avail, l), lowAvail: min(acct.lowAvail, l), running: cp.running,
			maxRate: cp.maxRate}
	}
	return acct, out, credit
}

// change counts a call's estimate changing from was to next (both lines from now), within resources, and one call
// more running when started.
func (p *prepared) change(now time.Time, was, next line, resources []string, started bool, rate float64) {
	d := line{v: (next.v - next.s*now.Sub(p.from).Seconds()) - (was.v - was.s*now.Sub(p.from).Seconds()),
		s: next.s - was.s}
	p.held = p.held.plus(d)
	p.until = earliest(p.until, next.end)
	if started {
		p.running++
	}
	p.maxRate = max(p.maxRate, rate)
	for _, id := range resources {
		cp, ok := p.camps[id]
		if !ok {
			continue
		}
		cp.held = cp.held.plus(d)
		if started {
			cp.running++
		}
		cp.maxRate = max(cp.maxRate, rate)
	}
}

// changed says the credit's state changed: what evaluate found of every account is worked out again when next asked.
// Under c.mu.
func (c *Credit) changed() { c.prepGen++ }

// dirty says what evaluate found of these accounts is worked out again when next asked, and judged again by the next
// Tick at the latest (its deadline is due now until it is judged); an account not held is worked out when it is.
// Under c.mu.
func (c *Credit) dirty(refs ...contract.AccountRef) {
	for _, ref := range refs {
		if a := c.accounts[ref]; a != nil {
			a.prep = nil
			c.soon(a)
		}
	}
}

// dirtyCall says a call changed: its account's evaluation, and those of the parents counting it (the one paying its
// wholesale part, and the account's parent, which counts its calls not stamped yet), are worked out again. Under
// c.mu.
func (c *Credit) dirtyCall(call *Call) {
	a := c.accounts[call.Account]
	c.dirty(call.Account)
	if a == nil {
		return
	}
	a.redueCall(call.CallID)
	if a.parent != nil {
		c.dirty(*a.parent)
	}
	if p := payerOf(a, call); p != nil {
		c.dirty(*p)
	}
}

// live is what evaluate found of an account while it stands, else nil.
func (c *Credit) live(a *account, now time.Time) *prepared {
	if a == nil || a.prep == nil || a.prep.gen != c.prepGen || now.Before(a.prep.from) ||
		!a.prep.until.IsZero() && !now.Before(a.prep.until) {
		return nil
	}
	return a.prep
}

// prepare works out what evaluate needs of an account from every call: its credits less its calls' estimated cost
// and the call time its grants hold (for a parent, also its children's calls at their wholesale rate), its account
// budgets, and each budgeted resource's calls and budgets.
func (c *Credit) prepare(ctx context.Context, ref contract.AccountRef, a *account, now time.Time) (*prepared,
	error) {
	p := &prepared{gen: c.prepGen, from: now, camps: map[string]*campPrep{}}
	for _, id := range resourcesOf(a) {
		p.camps[id] = &campPrep{}
	}
	for _, call := range a.calls {
		l := c.estimateLine(a, call, now)
		p.held = p.held.plus(l)
		running := 0.0
		if call.EndedAt.IsZero() {
			running = 1
		}
		p.running += running
		p.maxRate = max(p.maxRate, callRate(a, call))
		for _, id := range keysOf(call.Resources) {
			if cp, ok := p.camps[id]; ok {
				cp.running += running
				cp.maxRate = max(cp.maxRate, callRate(a, call))
				cp.held = cp.held.plus(l)
			}
		}
	}
	for _, call := range c.paidBy(ref) {
		if call.EndedAt.IsZero() {
			p.running++
		}
		h := call.heldLine(now)
		p.held = p.held.plus(line{v: call.WholesaleRate * h.v, s: call.WholesaleRate * h.s, end: h.end})
		p.maxRate = max(p.maxRate, call.WholesaleRate)
	}
	p.until = earliest(p.until, p.held.end)
	var err error
	if p.uses, err = c.budgets(ctx, ref, a, contract.ScopeAccount, "", now); err != nil {
		return nil, err
	}
	p.until = earliest(p.until, periodsEnd(p.uses))
	seconds, limited, err := c.callSecondsLeft(ctx, ref, a, now, false)
	if err != nil {
		return nil, err
	}
	a.limitOut = limited && seconds <= 0
	p.limitOut = a.limitOut
	if limited {
		// call time limits count running calls' time as it passes, one second a second each at most: whether they
		// are spent stands until the time left could be gone at that pace, or their period ends
		if p.limits, p.growth, err = c.callLimitPrep(ctx, ref, a, now); err != nil {
			return nil, err
		}
		p.limited = true
		for _, l := range p.limits {
			p.until = earliest(p.until, l.end)
		}
		// a far limit's time left as a duration could overflow: one past maxCrossSeconds is judged again before
		if gone := seconds / p.growth; !a.limitOut && p.growth > 0 && gone < maxCrossSeconds {
			p.until = earliest(p.until, now.Add(time.Duration(gone*float64(time.Second))))
		}
	}
	for id, cp := range p.camps {
		if cp.uses, err = c.budgets(ctx, ref, a, contract.ScopeResource, id, now); err != nil {
			return nil, err
		}
		p.until = earliest(p.until, periodsEnd(cp.uses))
		p.until = earliest(p.until, cp.held.end)
	}
	return p, nil
}

// Settings implements SettingsReader: the account's settings as stored.
func (c *Credit) Settings(ctx context.Context, a contract.AccountRef) (*Settings, error) {
	return c.Store.Settings(ctx, a)
}

// PastLines implements SettingsReader from the calls the credit holds: a call that took a line (Authorize) is past
// them when its line was a burst line, whatever lines the account sets of its own (a parent's full lines put it on a
// burst line too); any other when the account sets lines and has as many other calls under way (every call under way
// is held from its first grant or its answer, and Load reads them all at start).
func (c *Credit) PastLines(_ context.Context, ref contract.AccountRef, callID string, lines *int) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a := c.accounts[ref]
	if a == nil {
		return false, nil
	}
	if call, ok := a.calls[callID]; ok && len(call.Lines) != 0 {
		return call.Burst, nil
	}
	if lines == nil {
		return false, nil
	}
	n := 0
	for id, call := range a.calls {
		// under way: answered, or granted before its answer; one refused before any grant holds nothing
		if id != callID && call.EndedAt.IsZero() && (!call.AnsweredAt.IsZero() || !call.GrantedFrom.IsZero()) {
			n++
		}
	}
	return n >= *lines, nil
}

// paidBy is the calls of other accounts whose wholesale part ref pays (payerOf).
func (c *Credit) paidBy(ref contract.AccountRef) []*Call {
	stamped := c.calls.paid[ref]
	calls := make([]*Call, 0, len(stamped))
	for _, call := range stamped {
		calls = append(calls, call)
	}
	for id, call := range c.calls.unstamped {
		child := c.accounts[c.calls.owner[id].account]
		if child == nil || child.parent == nil || *child.parent != ref || call.Account == ref {
			continue
		}
		calls = append(calls, call)
	}
	return calls
}

// stampedParent is the parent stamped on the call, nil for none; the account's parent of now when the call has no
// stamp or the credit no stamps.
func (c *Credit) stampedParent(ctx context.Context, a *account, callID string) (*contract.AccountRef, error) {
	if c.Stamps == nil {
		return a.parent, nil
	}
	s, err := c.Stamps.Stamped(ctx, callID)
	if err != nil {
		return nil, fmt.Errorf("read the stamp of call %s: %w", callID, err)
	}
	if s == nil {
		return a.parent, nil
	}
	return s.Parent, nil
}

// payerOf is the account that pays the call's wholesale part: the parent stamped on it. A call kept before stamped
// parents names none; with a wholesale rate it had a parent when it was stamped, taken to be the account's parent of
// now.
func payerOf(a *account, call *Call) *contract.AccountRef {
	if call.Parent != nil {
		return call.Parent
	}
	if call.WholesaleRate > 0 {
		return a.parent
	}
	return nil
}

// CallStats is an account's answered calls that ended: how many, how long they ran and the credits they took in all.
type CallStats struct {
	Calls   int64
	Seconds float64
	Credits float64
}

// tookCharge counts what a billed charge took from its call's own account in took, once per charge.
func (c *Credit) tookCharge(callID, chargeKey string, cost float64) {
	if c.took == nil {
		c.took, c.tookKeys = map[string]float64{}, map[string]map[string]bool{}
	}
	keys := c.tookKeys[callID]
	if keys == nil {
		keys = map[string]bool{}
		c.tookKeys[callID] = keys
	}
	if keys[chargeKey] {
		return
	}
	keys[chargeKey] = true
	c.took[callID] += cost
}

// forgetTook drops what a call took, once it is counted or let go.
func (c *Credit) forgetTook(callID string) {
	delete(c.took, callID)
	delete(c.tookKeys, callID)
}

// countCall counts a call the credit lets go in its account's call statistics, once: an answered call that ended, with
// the credits its charges took from the account while the credit held it.
func (c *Credit) countCall(ctx context.Context, ref contract.AccountRef, a *account, call *Call) error {
	took := c.took[call.CallID]
	if call.AnsweredAt.IsZero() || !call.EndedAt.After(call.AnsweredAt) {
		c.forgetTook(call.CallID)
		return nil
	}
	ran := call.EndedAt.Sub(call.AnsweredAt).Seconds()
	// counted once by call: the call is dropped after it is counted, and a drop that fails counts it again on the
	// next tick, with what it took still kept
	added, err := c.Store.AddCallTime(ctx, ref, call.CallID, ran, took, c.Remember)
	if err != nil {
		return err
	}
	c.forgetTook(call.CallID)
	if !added {
		return nil
	}
	a.done.Calls, a.done.Seconds, a.done.Credits = a.done.Calls+1, a.done.Seconds+ran, a.done.Credits+took
	return nil
}

// window is the call time, in seconds, one grant of the account covers: its average call length once answered calls
// of it ended, else the configured grant window.
func (c *Credit) window(a *account) float64 {
	if a.done.Calls > 0 {
		return max(a.done.Seconds/float64(a.done.Calls), c.Config.MinGrant.Seconds(), 1)
	}
	return c.Config.GrantWindow.Seconds()
}

// heldSeconds is the call time counted against its account: spent since answer, and granted but not yet spent.
func (call *Call) heldSeconds(now time.Time) float64 {
	return call.spentSeconds(time.Time{}, now) + call.aheadSeconds(time.Time{}, now)
}

// spentSeconds is the time the call ran since its answer and since from, until it ended or now.
func (call *Call) spentSeconds(from, now time.Time) float64 {
	if call.AnsweredAt.IsZero() {
		return 0
	}
	end := now
	if !call.EndedAt.IsZero() {
		end = call.EndedAt
	}
	start := call.AnsweredAt
	if from.After(start) {
		start = from
	}
	return max(end.Sub(start).Seconds(), 0)
}

// aheadSeconds is the call time the call's grants hold past what it spent, since from: the grants' time past now
// once the call is known answered, and all of it from where its first grant began while it is not, whether or not
// that time has passed, until its setup ends (SetupUntil). An ended call holds none.
func (call *Call) aheadSeconds(from, now time.Time) float64 {
	if !call.EndedAt.IsZero() {
		return 0
	}
	if call.AnsweredAt.IsZero() && !call.SetupUntil.IsZero() && !now.Before(call.SetupUntil) {
		return 0 // never known answered within its setup: it rang out, or its end was lost
	}
	start := now
	if call.AnsweredAt.IsZero() && !call.GrantedFrom.IsZero() {
		start = call.GrantedFrom
	}
	if from.After(start) {
		start = from
	}
	return max(call.GrantedUntil.Sub(start).Seconds(), 0)
}

// seenRate is the rate an account's next call is assumed to run at while none runs: the highest call time rate this
// process saw, or what its ended calls took per second (kept in the store, so a restart keeps it) when more.
func seenRate(a *account) float64 {
	return max(a.lastRate, tookRate(a))
}

// tookRate is what the account's ended calls took per second, all their charges included: models, recording,
// transfers and burst as well as call time. 0 before any of them ended.
func tookRate(a *account) float64 {
	if a.done.Seconds <= 0 {
		return 0
	}
	return a.done.Credits / a.done.Seconds
}

// callRate is the rate a call is held at: its call time rate, or what the account's calls took per second when more.
// A call's call time rate prices only its duration line; the rest of what it costs comes as other lines.
func callRate(a *account, call *Call) float64 {
	return max(call.Rate, tookRate(a))
}

// estimate is what a call is held for: the time it holds (heldSeconds) at its call rate (callRate), less what its
// charges took already, and never less than its duration line will cost, which is charged only once it ends.
func (c *Credit) estimate(a *account, call *Call, now time.Time) float64 {
	held := call.heldSeconds(now)
	return max(call.Rate*held, callRate(a, call)*held-c.took[call.CallID])
}

// judge derives a scope's state from what it has left. It is exhausted at 0. The low threshold covers one more grant
// window (window seconds) for each running call and one new call, at the highest running rate (with none running, the highest rate the
// account has seen, else IdleRate); credit expiring within one window does not count towards staying healthy, and
// turning healthy again needs Recovery times the threshold.
func (c *Credit) judge(prev string, s scope, lastRate, window float64) string {
	if s.avail <= 0 {
		return StateExhausted
	}
	threshold := c.threshold(s, lastRate, window)
	if prev == StateHealthy || prev == "" {
		if s.lowAvail < threshold {
			return StateLow
		}
		return StateHealthy
	}
	if s.lowAvail >= c.Config.Recovery*threshold {
		return StateHealthy
	}
	return StateLow
}

// threshold is the low threshold of a scope: one more grant window for each running call and one new call, at the
// highest running rate (with none running, the highest rate the account has seen, else IdleRate).
func (c *Credit) threshold(s scope, lastRate, window float64) float64 {
	rate := s.maxRate
	if rate == 0 {
		rate = lastRate
	}
	if rate == 0 {
		rate = c.Config.IdleRate
	}
	return (s.running + 1) * rate * window
}

// ownState derives the account's own state and each budgeted resource's own state (never better than the
// account's), and records them on the account.
func (c *Credit) ownState(ctx context.Context, ref contract.AccountRef, a *account, now time.Time) (float64, error) {
	camps := resourcesOf(a)
	if a.settings.Status != contract.AccountActive {
		a.own, a.resOwn, a.credit = StateExhausted, map[string]string{}, 0
		for _, id := range camps {
			a.resOwn[id] = StateExhausted
		}
		return 0, nil
	}
	acct, campScopes, credit, err := c.evaluate(ctx, ref, a, now)
	if err != nil {
		return 0, err
	}
	window := c.window(a)
	seen := seenRate(a)
	a.own, a.credit = c.judge(a.own, acct, seen, window), credit
	next := make(map[string]string, len(campScopes))
	for id, s := range campScopes {
		next[id] = worse(c.judge(a.resOwn[id], s, seen, window), a.own)
	}
	a.resOwn = next
	return acct.avail, nil
}

// refresh derives the account's state and pushes it when it changed. A child's state is the worse of its own and
// its parent's, so when a parent's own state changes every child is pushed again. A child's event may change its
// parent's state too (a grant or a call of the child holds the parent's credit): the parent is judged again first,
// so it is pushed with the event, not at the next tick.
func (c *Credit) refresh(ctx context.Context, ref contract.AccountRef, now time.Time) error {
	a, err := c.account(ctx, ref)
	if err != nil {
		return err
	}
	prevOwn := a.own
	avail, err := c.ownState(ctx, ref, a, now)
	if err != nil {
		return err
	}
	state := a.own
	var errs []error
	if a.parent != nil {
		errs = appendErrs(errs, c.refresh(ctx, *a.parent, now))
		parentOwn, err := c.ownOf(ctx, *a.parent, now)
		if err != nil {
			return err
		}
		state = worse(state, parentOwn)
	}
	errs = appendErrs(errs, c.push(ctx, ref, a, state, avail, now))
	if a.own != prevOwn && prevOwn != "" {
		errs = appendErrs(errs, c.refreshChildren(ctx, ref, a.own, now))
	}
	c.reschedule(a, now)
	return errors.Join(errs...)
}

func (c *Credit) ownOf(ctx context.Context, ref contract.AccountRef, now time.Time) (string, error) {
	a, err := c.account(ctx, ref)
	if err != nil {
		return "", err
	}
	if a.own == "" {
		if _, err := c.ownState(ctx, ref, a, now); err != nil {
			return "", err
		}
	}
	return a.own, nil
}

func (c *Credit) refreshChildren(ctx context.Context, ref contract.AccountRef, parentOwn string, now time.Time) error {
	children, err := c.Parents.Children(ctx, ref.Tenant, ref.Account)
	if err != nil {
		return fmt.Errorf("read children of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	var errs []error
	for _, childRef := range children {
		if _, err := c.ownOf(ctx, childRef, now); err != nil {
			errs = append(errs, err)
			continue
		}
		child := c.accounts[childRef]
		acct, _, _, err := c.evaluate(ctx, childRef, child, now)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		errs = appendErrs(errs, c.push(ctx, childRef, child, worse(child.own, parentOwn), acct.avail, now))
		c.reschedule(child, now)
	}
	return errors.Join(errs...)
}

// parentLines is the lines of the account's parent, nil without a parent or when the parent sets no limit.
func (c *Credit) parentLines(ctx context.Context, a *account) (*contract.ParentLines, error) {
	if a.parent == nil {
		return nil, nil
	}
	p, err := c.account(ctx, *a.parent)
	if err != nil {
		return nil, err
	}
	if p.settings.Concurrency == nil {
		return nil, nil
	}
	return &contract.ParentLines{AccountRef: *a.parent, Concurrency: *p.settings.Concurrency, Options: p.settings.Options}, nil
}

func sameLines(x, y *contract.ParentLines) bool {
	if x == nil || y == nil {
		return x == y
	}
	return x.AccountRef == y.AccountRef && x.Concurrency == y.Concurrency && bytes.Equal(x.Options, y.Options)
}

// push writes the account's entitlement when its state or a resource's changed, tells the owner, and sends the
// running calls whose state got worse a command: stop when exhausted, grant-required when they turned low.
func (c *Credit) push(ctx context.Context, ref contract.AccountRef, a *account, state string, avail float64,
	now time.Time) error {
	camps := make(map[string]string, len(a.resOwn))
	for id, own := range a.resOwn {
		camps[id] = worse(own, state)
	}
	lines, err := c.parentLines(ctx, a)
	if err != nil {
		return err
	}
	var errs []error
	if !a.published || state != a.state || !maps.Equal(camps, a.res) || !sameLines(lines, a.lines) {
		errs = appendErrs(errs, c.entitle(ctx, ref, a, state, camps, lines, avail, now))
	}
	errs = appendErrs(errs, c.tell(ctx, a, state, camps, now))
	return errors.Join(errs...)
}

// entitle writes the account's changed entitlement and tells the owner of a change in credit.
func (c *Credit) entitle(ctx context.Context, ref contract.AccountRef, a *account, state string,
	camps map[string]string, lines *contract.ParentLines, avail float64, now time.Time) error {
	prev, prevCamps := a.state, a.res
	var resources []contract.ResourceState
	for _, id := range slices.Sorted(maps.Keys(camps)) {
		resources = append(resources, contract.ResourceState{Resource: contract.ResourceOf(id), State: camps[id]})
	}
	if err := c.Out.Entitle(ctx, contract.Entitlement{V: contract.Version, Tenant: ref.Tenant, Account: ref.Account,
		Status: a.settings.Status, CreditState: state, Concurrency: a.settings.Concurrency, Resources: resources,
		Options: a.settings.Options, Parent: lines, UpdatedAt: now}); err != nil {
		return fmt.Errorf("push entitlement of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	a.state, a.res, a.lines, a.published = state, camps, lines, true
	var errs []error
	// notices tell the owner of a change in credit: an account that is not active is refused for its status, which
	// the entitlement carries, and its credit has not changed, so its owner is told nothing (nor asked to top up)
	credit := a.settings.Status == contract.AccountActive
	if credit && prev != state {
		errs = appendErrs(errs, c.Out.Notify(ctx, contract.Notice{V: contract.Version, Tenant: ref.Tenant, Account: ref.Account,
			Kind: contract.NoticeCreditState, State: state, Available: money(avail), At: now}))
	}
	for id, st := range camps {
		was, listed := prevCamps[id]
		if !listed {
			was = prev
		}
		if credit && st != was && (st != state || was != prev) { // the resource's budget moved it, not only the account
			r := contract.ResourceOf(id)
			errs = appendErrs(errs, c.Out.Notify(ctx, contract.Notice{V: contract.Version, Tenant: ref.Tenant,
				Account: ref.Account, Kind: contract.NoticeCreditState, Resource: &r, State: st, At: now}))
		}
	}
	return errors.Join(errs...)
}

// tell sends each running call whose state got worse than it was last told a command: stop when exhausted,
// grant-required when it turned low. A call that comes to be known (answered, or granted) while its account is low
// or exhausted already is told at once: the entitlement it was admitted on may be older than that state.
func (c *Credit) tell(ctx context.Context, a *account, state string, camps map[string]string, now time.Time) error {
	var errs []error
	// a call is held to the worst state of its budgeted resources, or the account's when it has none
	effective := func(resources []contract.Resource) string {
		out := state
		for _, id := range keysOf(resources) {
			if st, ok := camps[id]; ok {
				out = worse(out, st)
			}
		}
		return out
	}
	one := func(id string, call *Call) {
		if !call.EndedAt.IsZero() {
			delete(a.told, id)
			return
		}
		after := effective(call.Resources)
		if _, ok := a.stopping[id]; ok && after != StateExhausted {
			delete(a.stopping, id)
			a.redueCall(id)
		}
		before, told := a.told[id]
		if !told {
			before = StateHealthy
			if len(call.Grants) > 0 { // it runs on grants already
				before = StateLow
			}
		}
		if after == before {
			return
		}
		a.told[id] = after
		switch {
		case after == StateExhausted:
			reason := "credit_exhausted"
			switch {
			case a.limitOut && a.settings.Status == contract.AccountActive: // the plan's call time is spent
				reason = contract.RefusedLimit
			case state != StateExhausted || (a.own == StateExhausted && a.credit > 0 &&
				a.settings.Status == contract.AccountActive): // a resource's budget, or the account's, is spent
				reason = "budget_exhausted"
			}
			order := stopOrder{reason: reason}
			if call.GrantedUntil.After(now) && a.settings.Status == contract.AccountActive {
				// the call's own grant holds what it runs on: it runs it out, and is refused the next one
				order.covered = true
			} else if err := c.Out.Command(ctx, call.Account, id, CmdStop, reason); err != nil {
				errs = append(errs, err)
			} else {
				order.sent = now
			}
			a.stopping[id] = order
			a.redueCall(id)
		case after == StateLow && before == StateHealthy:
			errs = appendErrs(errs, c.Out.Command(ctx, call.Account, id, CmdGrantRequired, "credit_low"))
		}
	}
	// while the state the calls were all told stays, only calls known or changed since can need a command
	if a.toldAll && state == a.toldState && maps.Equal(camps, a.toldCamps) {
		for id := range a.fresh {
			if call, ok := a.calls[id]; ok {
				one(id, call)
			} else {
				delete(a.told, id)
			}
		}
	} else {
		for id, call := range a.calls {
			one(id, call)
		}
	}
	a.toldAll, a.toldState, a.toldCamps = true, state, camps
	clear(a.fresh)
	return errors.Join(errs...)
}

// StopAgain is how often a stop is sent again to a call that still runs: a command is published once, and a call
// that never got it would run on.
const StopAgain = 5 * time.Second

// stopOrder is a stop the account's state gives a running call.
type stopOrder struct {
	reason  string
	covered bool      // a grant covered the call when it was ordered: it is stopped once the grant runs out
	sent    time.Time // when the stop was last sent; zero while not sent yet
}

// stopOverrun stops a call of the account whose state is exhausted once the grant that covered it has run out, and
// sends the stop again every StopAgain while the call still runs.
func (c *Credit) stopOverrun(ctx context.Context, a *account, call *Call, now time.Time) error {
	order, ok := a.stopping[call.CallID]
	if !ok || order.covered && call.GrantedUntil.After(now) || !order.sent.IsZero() && now.Sub(order.sent) < StopAgain {
		return nil
	}
	if err := c.Out.Command(ctx, call.Account, call.CallID, CmdStop, order.reason); err != nil {
		return err
	}
	order.sent = now
	a.stopping[call.CallID] = order
	return nil
}

var stateRank = map[string]int{"": 0, StateHealthy: 0, StateLow: 1, StateExhausted: 2}

func worse(a, b string) string {
	if stateRank[b] > stateRank[a] {
		return b
	}
	return a
}

func money(v float64) string { return strconv.FormatFloat(v, 'f', RoundingDecimals, 64) }

// marshalCall and unmarshalCall keep calls in the store as JSON.
func marshalCall(c Call) (string, error) {
	b, err := json.Marshal(c)
	return string(b), err
}

func unmarshalCall(s string) (Call, error) {
	var c Call
	err := json.Unmarshal([]byte(s), &c)
	return c, err
}

// periodsEnd is when the first of the budgets' periods ends: a new period spends from nothing, so what evaluate kept
// of the old one stands until then. Zero when none ends.
func periodsEnd(uses []budgetUse) time.Time {
	var end time.Time
	for _, u := range uses {
		if !u.end.IsZero() {
			end = earliest(end, u.end)
		}
	}
	return end
}

// appendErrs appends the errors that are not nil: most calls succeed, and a walk over every account keeps no slot for
// each.
func appendErrs(errs []error, more ...error) []error {
	for _, err := range more {
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}
