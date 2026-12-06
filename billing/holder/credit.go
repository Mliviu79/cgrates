// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
)

// Credit states of an account, pushed to the admitting runtimes.
const (
	StateHealthy   = "healthy"   // admit locally
	StateLow       = "low"       // admit only with a grant
	StateExhausted = "exhausted" // refuse; running calls are stopped
)

// Call commands sent on a running call's command subject.
const (
	CmdStop          = "stop"
	CmdGrantRequired = "grant-required"
)

// CreditConfig sets how the credit states are derived.
type CreditConfig struct {
	// GrantWindow is the seconds of a call one grant covers; an account is low when what it has left would not cover
	// one more window for each of its running calls and one new call.
	GrantWindow time.Duration
	// Recovery is how much more than the low threshold an account needs to turn healthy again.
	Recovery float64
	// SettleGrace is how long an ended call's estimated cost still counts, until its usage lines are charged.
	SettleGrace time.Duration
	// WarnAt is the share of a credit limit used at which a postpaid account is warned.
	WarnAt float64
}

// Call is a running call as the credit states see it.
type Call struct {
	CallID  string              `json:"call_id"`
	Account contract.AccountRef `json:"account"`
	Rate    float64             `json:"rate"` // per second, stamped at admission
	// IncludedRate is the part of Rate the account's included seconds pay while they last.
	IncludedRate float64 `json:"included_rate,omitempty"`
	// WholesaleRate is what the call costs the account's parent per second, stamped at admission.
	WholesaleRate float64   `json:"wholesale_rate,omitempty"`
	AnsweredAt    time.Time `json:"answered_at,omitzero"` // zero while a granted call is not answered yet
	EndedAt       time.Time `json:"ended_at,omitzero"`
	// GrantedUntil is the end of the call time its grants hold; the part still ahead is held from the account.
	GrantedUntil time.Time `json:"granted_until,omitzero"`
	// Grants are the replies already given, by request sequence, so a repeated request gets the same grant.
	Grants map[int]contract.GrantReply `json:"grants,omitempty"`
}

// Settings is what an account message sets for the credit states.
type Settings struct {
	Status         string            `json:"status"`
	CreditLimit    float64           `json:"credit_limit"`
	BillingMethods map[string]string `json:"billing_methods,omitempty"`
	Concurrency    *int              `json:"concurrency,omitempty"`
}

// CreditStore keeps the calls and settings the credit states need, in the engine's Redis beside the position.
type CreditStore interface {
	Calls(ctx context.Context) ([]Call, error)
	PutCall(ctx context.Context, c Call) error
	DeleteCall(ctx context.Context, callID string) error
	Settings(ctx context.Context, a contract.AccountRef) (*Settings, error)
	PutSettings(ctx context.Context, a contract.AccountRef, s Settings) error
}

// Publisher carries the credit states out.
type Publisher interface {
	// Entitle writes an account's entitlement where runtimes watch it.
	Entitle(ctx context.Context, e Entitlement) error
	// Notify publishes a state change or a warning for the account's owner.
	Notify(ctx context.Context, n Notice) error
	// Command sends a command to a running call.
	Command(ctx context.Context, callID, cmd, reason string) error
	// Charged publishes a charge the holder applied.
	Charged(ctx context.Context, c contract.Charge) error
}

// Entitlement is what a runtime admits a call against.
type Entitlement struct {
	V           int    `json:"v"`
	Tenant      string `json:"tenant"`
	Account     string `json:"account"`
	Status      string `json:"status"`
	CreditState string `json:"credit_state"`
	// BillingMethods are the account's (see contract.Account): the runtime stamps them on each call at admission.
	BillingMethods map[string]string `json:"billing_methods,omitempty"`
	// Concurrency is how many calls the account may run at once; nil when billing sets no limit.
	Concurrency *int      `json:"concurrency,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// Notice tells an account's owner its credit changed.
type Notice struct {
	V         int       `json:"v"`
	Tenant    string    `json:"tenant"`
	Account   string    `json:"account"`
	Kind      string    `json:"kind"` // credit_state or limit_warning
	State     string    `json:"state,omitempty"`
	Available string    `json:"available"`
	At        time.Time `json:"at"`
}

type account struct {
	settings Settings
	balance  float64
	// included is the seconds the account's running allowances still hold.
	included  float64
	own       string // the state from this account's own credit
	state     string // the state pushed: the worse of its own and its parent's
	warned    bool
	parent    *contract.AccountRef
	calls     map[string]*Call
	loaded    bool
	published bool
}

// Credit derives each account's credit state from its balance, its limit and its running calls.
type Credit struct {
	Config  CreditConfig
	Engine  Engine
	Store   CreditStore
	Parents Parents
	// Allowances are the accounts' included seconds, which pay part of their calls while they last.
	Allowances Allowances
	Out        Publisher

	mu       sync.Mutex
	accounts map[contract.AccountRef]*account
}

// Load reads the running calls back after a start.
func (c *Credit) Load(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.accounts = make(map[contract.AccountRef]*account)
	calls, err := c.Store.Calls(ctx)
	if err != nil {
		return fmt.Errorf("read running calls: %w", err)
	}
	for i := range calls {
		a, err := c.account(ctx, calls[i].Account)
		if err != nil {
			return err
		}
		a.calls[calls[i].CallID] = &calls[i]
	}
	return nil
}

// account returns the account's state, reading it from the stores the first time.
func (c *Credit) account(ctx context.Context, ref contract.AccountRef) (*account, error) {
	if a, ok := c.accounts[ref]; ok && a.loaded {
		return a, nil
	}
	a := &account{calls: make(map[string]*Call)}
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
	if a.balance, err = c.balance(ctx, ref); err != nil {
		return nil, err
	}
	if a.included, err = c.includedLeft(ctx, ref); err != nil {
		return nil, err
	}
	a.loaded = true
	c.accounts[ref] = a
	return a, nil
}

func (c *Credit) balance(ctx context.Context, ref contract.AccountRef) (float64, error) {
	var acc engine.Account
	err := c.Engine.Call(ctx, utils.APIerSv2GetAccount,
		&utils.AttrGetAccount{Tenant: ref.Tenant, Account: ref.Account}, &acc)
	if err != nil && err.Error() == utils.ErrNotFound.Error() {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read balance of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	var sum float64
	for _, b := range acc.BalanceMap[utils.MetaMonetary] {
		sum += b.GetValue()
	}
	return sum, nil
}

func (c *Credit) includedLeft(ctx context.Context, ref contract.AccountRef) (float64, error) {
	units, err := c.Allowances.Left(ctx, ref, time.Now())
	if err != nil {
		return 0, fmt.Errorf("read included seconds of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	return float64(units) / unitScale, nil
}

// OnAccount takes an account's new settings.
func (c *Credit) OnAccount(ctx context.Context, m *contract.Account) error {
	limit, err := strconv.ParseFloat(string(m.CreditLimit), 64)
	if err != nil {
		return fmt.Errorf("credit_limit: %w", err)
	}
	ref := contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	s := Settings{Status: m.Status, CreditLimit: limit, BillingMethods: m.BillingMethods,
		Concurrency: m.Concurrency}
	if err := c.Store.PutSettings(ctx, ref, s); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.accounts, ref) // read again with its new settings and parent
	return c.refresh(ctx, ref, time.Now())
}

// OnMoney reads an account's balance and included seconds again after the engine charged or credited it or a plan
// gave it seconds.
func (c *Credit) OnMoney(ctx context.Context, ref contract.AccountRef) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return err
	}
	if a.balance, err = c.balance(ctx, ref); err != nil {
		return err
	}
	if a.included, err = c.includedLeft(ctx, ref); err != nil {
		return err
	}
	return c.refresh(ctx, ref, time.Now())
}

// OnAnswered starts counting a call's cost against its account.
func (c *Credit) OnAnswered(ctx context.Context, m *contract.CallAnswered) error {
	rate, err := strconv.ParseFloat(string(m.Rate), 64)
	if err != nil {
		return fmt.Errorf("rate: %w", err)
	}
	ref := contract.AccountRef{Tenant: m.Tenant, Account: m.Account}
	call := Call{CallID: m.CallID, Account: ref, Rate: rate, AnsweredAt: m.AnsweredAt}
	if m.IncludedRate != "" {
		if call.IncludedRate, err = strconv.ParseFloat(string(m.IncludedRate), 64); err != nil {
			return fmt.Errorf("included_rate: %w", err)
		}
	}
	if m.WholesaleRate != "" {
		if call.WholesaleRate, err = strconv.ParseFloat(string(m.WholesaleRate), 64); err != nil {
			return fmt.Errorf("wholesale_rate: %w", err)
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	a, err := c.account(ctx, ref)
	if err != nil {
		return err
	}
	if granted, ok := a.calls[call.CallID]; ok { // granted before it was answered
		call.GrantedUntil, call.Grants = granted.GrantedUntil, granted.Grants
	}
	if err := c.Store.PutCall(ctx, call); err != nil {
		return err
	}
	a.calls[call.CallID] = &call
	return c.refresh(ctx, ref, time.Now())
}

// OnEnded stops a call's cost from growing; it still counts until its usage lines are charged.
func (c *Credit) OnEnded(ctx context.Context, m *contract.CallEnded) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for ref, a := range c.accounts {
		call, ok := a.calls[m.CallID]
		if !ok {
			continue
		}
		ended := *call
		ended.EndedAt = m.EndedAt
		if err := c.Store.PutCall(ctx, ended); err != nil {
			return err
		}
		*call = ended
		return c.refresh(ctx, ref, time.Now())
	}
	return nil // never answered, or already settled
}

// Tick drops settled calls and moves accounts whose running calls drained them into a worse state.
func (c *Credit) Tick(ctx context.Context, now time.Time) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	due := make(map[contract.AccountRef]bool)
	for ref, a := range c.accounts {
		if len(a.calls) == 0 {
			continue
		}
		for id, call := range a.calls {
			if !call.EndedAt.IsZero() && now.Sub(call.EndedAt) > c.Config.SettleGrace {
				if err := c.Store.DeleteCall(ctx, id); err != nil {
					errs = append(errs, err)
					continue
				}
				delete(a.calls, id)
			}
		}
		due[ref] = true
		if a.parent != nil { // its calls drain the parent too
			due[*a.parent] = true
		}
	}
	for ref := range due {
		errs = append(errs, c.refresh(ctx, ref, now))
	}
	return errors.Join(errs...)
}

// available is what the account can still spend: its balance and credit limit, less its calls' estimated cost and
// the call time its grants hold, and, for a parent, less its children's calls at their wholesale rate. The included
// seconds the account still has pay each call's included rate while they last; pool is what is left of them.
func (c *Credit) available(ref contract.AccountRef, a *account, now time.Time) (avail, running, maxRate, pool float64) {
	avail = a.balance + a.settings.CreditLimit
	pool = a.included
	for _, call := range a.calls {
		if call.EndedAt.IsZero() {
			running++
		}
		held := call.heldSeconds(now)
		covered := 0.0
		if call.IncludedRate > 0 {
			covered = min(pool, held)
			pool -= covered
		}
		avail -= call.Rate*held - call.IncludedRate*covered
		maxRate = max(maxRate, call.Rate)
	}
	for _, child := range c.accounts {
		if child.parent == nil || *child.parent != ref {
			continue
		}
		for _, call := range child.calls {
			if call.EndedAt.IsZero() {
				running++
			}
			avail -= call.WholesaleRate * call.heldSeconds(now)
			maxRate = max(maxRate, call.WholesaleRate)
		}
	}
	return avail, running, maxRate, pool
}

// heldSeconds is the call time counted against its account: spent since answer, and granted but not yet spent.
func (call *Call) heldSeconds(now time.Time) float64 {
	end := now
	if !call.EndedAt.IsZero() {
		end = call.EndedAt
	}
	var held float64
	if !call.AnsweredAt.IsZero() {
		held = end.Sub(call.AnsweredAt).Seconds()
	}
	if call.EndedAt.IsZero() && call.GrantedUntil.After(now) {
		held += call.GrantedUntil.Sub(now).Seconds()
	}
	return held
}

// ownState derives the account's own state; the low threshold covers one more grant window for each running call
// and one new call, and turning healthy again needs Recovery times that.
func (c *Credit) ownState(ref contract.AccountRef, a *account, now time.Time) (state string, avail float64) {
	if a.settings.Status != contract.AccountActive {
		return StateExhausted, 0
	}
	avail, running, maxRate, pool := c.available(ref, a, now)
	if avail <= 0 {
		if pool > 0 {
			// included seconds left: a call whose included rate is its whole rate costs nothing yet, so each call
			// asks for a grant at its own rates instead of being refused
			return StateLow, avail
		}
		return StateExhausted, avail
	}
	threshold := (running + 1) * maxRate * c.Config.GrantWindow.Seconds()
	if a.own == StateHealthy || a.own == "" {
		if avail < threshold {
			return StateLow, avail
		}
		return StateHealthy, avail
	}
	if avail >= c.Config.Recovery*threshold {
		return StateHealthy, avail
	}
	return StateLow, avail
}

// refresh derives the account's state and pushes it when it changed. A child's state is the worse of its own and
// its parent's, so when a parent's own state changes every child is pushed again.
func (c *Credit) refresh(ctx context.Context, ref contract.AccountRef, now time.Time) error {
	a, err := c.account(ctx, ref)
	if err != nil {
		return err
	}
	prevOwn := a.own
	own, avail := c.ownState(ref, a, now)
	a.own = own
	state := own
	if a.parent != nil {
		parentOwn, err := c.ownOf(ctx, *a.parent, now)
		if err != nil {
			return err
		}
		state = worse(state, parentOwn)
	}
	var errs []error
	if err := c.warn(ctx, ref, a, avail, now); err != nil {
		errs = append(errs, err)
	}
	if state != a.state || !a.published {
		errs = append(errs, c.publish(ctx, ref, a, state, avail, now))
	}
	if own != prevOwn && prevOwn != "" {
		errs = append(errs, c.refreshChildren(ctx, ref, own, now))
	}
	return errors.Join(errs...)
}

func (c *Credit) ownOf(ctx context.Context, ref contract.AccountRef, now time.Time) (string, error) {
	a, err := c.account(ctx, ref)
	if err != nil {
		return "", err
	}
	if a.own == "" {
		a.own, _ = c.ownState(ref, a, now)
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
		childOwn, err := c.ownOf(ctx, childRef, now)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		child := c.accounts[childRef]
		if state := worse(childOwn, parentOwn); state != child.state || !child.published {
			avail, _, _, _ := c.available(childRef, child, now)
			errs = append(errs, c.publish(ctx, childRef, child, state, avail, now))
		}
	}
	return errors.Join(errs...)
}

func (c *Credit) publish(ctx context.Context, ref contract.AccountRef, a *account, state string, avail float64,
	now time.Time) error {
	prev := a.state
	if err := c.Out.Entitle(ctx, Entitlement{V: contract.Version, Tenant: ref.Tenant, Account: ref.Account,
		Status: a.settings.Status, CreditState: state, BillingMethods: a.settings.BillingMethods,
		Concurrency: a.settings.Concurrency, UpdatedAt: now}); err != nil {
		return fmt.Errorf("push entitlement of %s/%s: %w", ref.Tenant, ref.Account, err)
	}
	a.state, a.published = state, true
	if prev == state {
		return nil
	}
	errs := []error{c.Out.Notify(ctx, Notice{V: contract.Version, Tenant: ref.Tenant, Account: ref.Account,
		Kind: "credit_state", State: state, Available: money(avail), At: now})}
	var cmd, reason string
	switch {
	case state == StateExhausted:
		cmd, reason = CmdStop, "credit_exhausted"
	case state == StateLow && prev == StateHealthy:
		cmd, reason = CmdGrantRequired, "credit_low"
	default:
		return errors.Join(errs...)
	}
	for id, call := range a.calls {
		if call.EndedAt.IsZero() {
			errs = append(errs, c.Out.Command(ctx, id, cmd, reason))
		}
	}
	return errors.Join(errs...)
}

// warn tells a postpaid account once when it has used WarnAt of its credit limit, and again after it recovers.
func (c *Credit) warn(ctx context.Context, ref contract.AccountRef, a *account, avail float64, now time.Time) error {
	limit := a.settings.CreditLimit
	if limit <= 0 {
		return nil
	}
	used := limit - avail
	over := used >= c.Config.WarnAt*limit
	if over == a.warned {
		return nil
	}
	a.warned = over
	if !over {
		return nil
	}
	return c.Out.Notify(ctx, Notice{V: contract.Version, Tenant: ref.Tenant, Account: ref.Account,
		Kind: "limit_warning", Available: money(avail), At: now})
}

var stateRank = map[string]int{"": 0, StateHealthy: 0, StateLow: 1, StateExhausted: 2}

func worse(a, b string) string {
	if stateRank[b] > stateRank[a] {
		return b
	}
	return a
}

func money(v float64) string { return strconv.FormatFloat(v, 'f', 6, 64) }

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
