// SPDX-License-Identifier: AGPL-3.0-or-later

// Package contract holds the JSON messages the billing holder takes from other services over NATS. Each side keeps
// its own types; the fixtures in testdata are the shared truth both sides test against.
package contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"time"
)

// Version is the only contract version this holder reads.
const Version = 1

// Subjects of the messages on the billing input stream.
const (
	SubjectCallAnswered = "billing.in.call.answered"
	SubjectCallEnded    = "billing.in.call.ended"
	SubjectUsage        = "billing.in.usage"
	SubjectTopUp        = "billing.in.topup"
	SubjectAccount      = "billing.in.account"
	SubjectAllowance    = "billing.in.allowance"
	SubjectPrices       = "billing.in.prices"
)

var (
	// ErrUnknownVersion is a message written for a contract version this holder does not read.
	ErrUnknownVersion = errors.New("unknown contract version")
	// ErrInvalid is a message that cannot be read or breaks the contract.
	ErrInvalid = errors.New("invalid message")
)

// Decimal is an exact decimal number written as a string, such as "0.0125"; money and counts are never floats.
type Decimal string

var decimalPattern = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?$`)

func (d Decimal) valid() bool { return decimalPattern.MatchString(string(d)) }

func (d Decimal) positive() bool {
	return d.valid() && d[0] != '-' && !zeroPattern.MatchString(string(d))
}

var zeroPattern = regexp.MustCompile(`^0(\.0+)?$`)

// idPattern is the form of tenant and account ids: the engine joins keys with ':', so ids never hold one.
var idPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// checkIDs refuses a tenant or account id the engine cannot key by.
func checkIDs(tenant, account string) error {
	for name, id := range map[string]string{"tenant": tenant, "account": account} {
		if id != "" && !idPattern.MatchString(id) {
			return fmt.Errorf("%s %q is not made of letters, digits, '_', '.' and '-'", name, id)
		}
	}
	return nil
}

// KeyOwner says whose provider key paid for a usage line.
type KeyOwner string

const (
	// KeyOwnerPlatform is our key: the line moves money.
	KeyOwnerPlatform KeyOwner = "platform"
	// KeyOwnerTenant is the tenant's own key: the line is rated and moves no money.
	KeyOwnerTenant KeyOwner = "tenant"
)

// CallAnswered starts a call's connected time; the key is CallID.
type CallAnswered struct {
	V           int    `json:"v"`
	CallID      string `json:"call_id"`
	Tenant      string `json:"tenant"`
	Account     string `json:"account"`
	OrgID       string `json:"org_id"`
	CampaignID  string `json:"campaign_id,omitempty"`
	IngressID   string `json:"ingress_id,omitempty"`
	CardVersion string `json:"card_version"`
	// WholesaleCardVersion prices the parent account's charge; set when the account has a parent.
	WholesaleCardVersion string  `json:"wholesale_card_version,omitempty"`
	Rate                 Decimal `json:"rate"`
	// IncludedRate is the part of Rate the account's included seconds pay while they last (the price of the call's
	// covered call seconds); empty when the account's plan covers none of the call.
	IncludedRate Decimal `json:"included_rate,omitempty"`
	// WholesaleRate is what the call costs the account's parent per second; set when the account has a parent.
	WholesaleRate Decimal   `json:"wholesale_rate,omitempty"`
	AnsweredAt    time.Time `json:"answered_at"`
}

// CallEnded ends a call; the key is CallID.
type CallEnded struct {
	V        int       `json:"v"`
	CallID   string    `json:"call_id"`
	EndedAt  time.Time `json:"ended_at"`
	Answered bool      `json:"answered"`
}

// Usage is one priced quantity of a call; the key is LineID.
type Usage struct {
	V           int       `json:"v"`
	LineID      string    `json:"line_id"`
	CallID      string    `json:"call_id"`
	Tenant      string    `json:"tenant"`
	Account     string    `json:"account"`
	OrgID       string    `json:"org_id"`
	CampaignID  string    `json:"campaign_id,omitempty"`
	OccurredAt  time.Time `json:"occurred_at"`
	Role        string    `json:"role"`
	Provider    string    `json:"provider"`
	Model       string    `json:"model"`
	Dimension   string    `json:"dimension"`
	Count       Decimal   `json:"count"`
	KeyOwner    KeyOwner  `json:"key_owner"`
	CardVersion string    `json:"card_version"`
	// WholesaleCardVersion prices the parent account's charge; set when the account has a parent.
	WholesaleCardVersion string `json:"wholesale_card_version,omitempty"`
	// Bill says whether the line takes money from the account (charge) or is only priced (rate), as decided at
	// admission from the account's billing method (see Account.BillingMethod); a line paid with the tenant's own key
	// never takes money whatever Bill says.
	Bill Bill `json:"bill"`
	// WholesaleBill is Bill for the parent's charge, decided from the parent's billing method; empty means Bill.
	WholesaleBill Bill `json:"wholesale_bill,omitempty"`
}

// Bill is whether a usage line takes money from its account.
type Bill string

// Bills.
const (
	BillCharge Bill = "charge"
	BillRate   Bill = "rate"
)

// Billing methods: how an account pays for its calls. A call reports its conversation seconds once per priced item
// (dimension DimensionCallSeconds: role base for the platform and one line per model it used, each priced at that
// model's per-minute price on the card) and its providers' own usage (tokens, characters, audio seconds, in whatever
// unit each provider bills). The method says which of the two is charged; the other is only rated, so either can be
// switched on with the data already recorded. The providers' usage priced at the cost card in effect (see
// Charge.ProviderCost) against what was charged is the call's profit or loss.
const (
	MethodMinute = "minute" // the call seconds are charged; the default
	MethodUsage  = "usage"  // the providers' usage is charged
)

// DimensionCallSeconds is the dimension of a call's conversation-seconds lines (one per priced item).
const DimensionCallSeconds = "call_seconds"

// TopUp adds money to an account's balance; the key is TopUpID.
type TopUp struct {
	V        int     `json:"v"`
	TopUpID  string  `json:"topup_id"`
	Tenant   string  `json:"tenant"`
	Account  string  `json:"account"`
	Amount   Decimal `json:"amount"`
	Currency string  `json:"currency"`
	Reason   string  `json:"reason"`
}

// Account is the current state of a billing account.
type Account struct {
	V           int      `json:"v"`
	Tenant      string   `json:"tenant"`
	Account     string   `json:"account"`
	Currency    string   `json:"currency"`
	Status      string   `json:"status"`
	CreditLimit Decimal  `json:"credit_limit"`
	Budgets     []Budget `json:"budgets"`
	// Parent is the account charged a second time for this account's usage, at its own card: a reseller's account
	// for its customers. A parent has no parent.
	Parent *AccountRef `json:"parent,omitempty"`
	// BillingMethod is MethodMinute or MethodUsage; empty means minute. The holder hands it to the runtime with the
	// account's entitlement, which stamps it on each call at admission.
	BillingMethod string `json:"billing_method,omitempty"`
	// Concurrency is how many calls the account may run at once (its plan's lines plus extra lines); nil when billing
	// sets no limit. The holder hands it to the runtime with the entitlement.
	Concurrency *int `json:"concurrency,omitempty"`
}

// Allowance grants an account included call seconds of the given roles, used before money by the call-second lines
// of those roles that are charged, from StartsAt until ExpiresAt; what is left then expires. AllowanceID makes it
// apply once.
type Allowance struct {
	V           int       `json:"v"`
	AllowanceID string    `json:"allowance_id"`
	Tenant      string    `json:"tenant"`
	Account     string    `json:"account"`
	Roles       []string  `json:"roles"`
	Seconds     Decimal   `json:"seconds"`
	StartsAt    time.Time `json:"starts_at"`
	ExpiresAt   time.Time `json:"expires_at"`
}

func (m *Allowance) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"allowance_id": m.AllowanceID, "tenant": m.Tenant,
		"account": m.Account}); err != nil {
		return err
	}
	if len(m.Roles) == 0 || slices.Contains(m.Roles, "") {
		return errors.New("roles is empty or names an empty role")
	}
	if !m.Seconds.positive() {
		return fmt.Errorf("seconds %q is not a positive decimal", m.Seconds)
	}
	if m.StartsAt.IsZero() || !m.ExpiresAt.After(m.StartsAt) {
		return errors.New("expires_at is not after starts_at")
	}
	return nil
}

// AccountRef names an account in a tenant.
type AccountRef struct {
	Tenant  string `json:"tenant"`
	Account string `json:"account"`
}

// Account statuses.
const (
	AccountActive    = "active"
	AccountSuspended = "suspended"
	AccountClosed    = "closed"
)

// Budget caps the spend of an organization or a campaign inside an account.
type Budget struct {
	Scope  string  `json:"scope"`
	ID     string  `json:"id"`
	Amount Decimal `json:"amount"`
	Period string  `json:"period"`
}

// Prices is one version of a tenant's price card. A version never changes once sent.
type Prices struct {
	V           int    `json:"v"`
	CardVersion string `json:"card_version"`
	Tenant      string `json:"tenant"`
	// Kind is CardKindPrice (empty) or CardKindCost.
	Kind        string     `json:"kind,omitempty"`
	EffectiveAt time.Time  `json:"effective_at"`
	Rows        []PriceRow `json:"rows"`
}

// Card kinds. A price card is what an account pays, chosen by the version stamped on the call. A cost card is what
// providers charge the platform: the engine prices every line paid with the platform's key at the cost card in effect
// when the usage happened (the latest effective_at not after it), so no sender names a cost card.
const (
	CardKindPrice = "price"
	CardKindCost  = "cost"
)

// PriceRow prices Unit units of a model's dimension at UnitPrice.
type PriceRow struct {
	Dimension string  `json:"dimension"`
	Model     string  `json:"model"`
	Unit      Decimal `json:"unit"`
	UnitPrice Decimal `json:"unit_price"`
}

// Decode reads the message sent on subject and checks it against the contract. It returns a pointer to one of the
// message types, an error wrapping ErrUnknownVersion for another contract version, or one wrapping ErrInvalid.
func Decode(subject string, data []byte) (any, error) {
	var msg interface{ check() error }
	switch subject {
	case SubjectCallAnswered:
		msg = new(CallAnswered)
	case SubjectCallEnded:
		msg = new(CallEnded)
	case SubjectUsage:
		msg = new(Usage)
	case SubjectTopUp:
		msg = new(TopUp)
	case SubjectAllowance:
		msg = new(Allowance)
	case SubjectAccount:
		msg = new(Account)
	case SubjectPrices:
		msg = new(Prices)
	default:
		return nil, fmt.Errorf("%w: unknown subject %q", ErrInvalid, subject)
	}
	if err := decodeVersioned(data, msg); err != nil {
		return nil, err
	}
	if err := msg.check(); err != nil {
		return nil, fmt.Errorf("%w: %s: %v", ErrInvalid, subject, err)
	}
	return msg, nil
}

func missing(fields map[string]string) error {
	for name, value := range fields {
		if value == "" {
			return fmt.Errorf("%s is empty", name)
		}
	}
	return nil
}

func (m *CallAnswered) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"call_id": m.CallID, "tenant": m.Tenant, "account": m.Account,
		"org_id": m.OrgID, "card_version": m.CardVersion}); err != nil {
		return err
	}
	if !m.Rate.valid() || m.Rate[0] == '-' {
		return fmt.Errorf("rate %q is not a decimal of zero or more", m.Rate)
	}
	if m.WholesaleRate != "" && (!m.WholesaleRate.valid() || m.WholesaleRate[0] == '-') {
		return fmt.Errorf("wholesale_rate %q is not a decimal of zero or more", m.WholesaleRate)
	}
	if err := checkIncludedRate(m.Rate, m.IncludedRate); err != nil {
		return err
	}
	if m.AnsweredAt.IsZero() {
		return errors.New("answered_at is empty")
	}
	return nil
}

func (m *CallEnded) check() error {
	if m.CallID == "" {
		return errors.New("call_id is empty")
	}
	if m.EndedAt.IsZero() {
		return errors.New("ended_at is empty")
	}
	return nil
}

func (m *Usage) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"line_id": m.LineID, "call_id": m.CallID, "tenant": m.Tenant,
		"account": m.Account, "org_id": m.OrgID, "role": m.Role, "provider": m.Provider, "model": m.Model,
		"dimension": m.Dimension, "card_version": m.CardVersion}); err != nil {
		return err
	}
	if m.OccurredAt.IsZero() {
		return errors.New("occurred_at is empty")
	}
	if !m.Count.valid() || m.Count[0] == '-' {
		return fmt.Errorf("count %q is not a decimal of zero or more", m.Count)
	}
	if m.KeyOwner != KeyOwnerPlatform && m.KeyOwner != KeyOwnerTenant {
		return fmt.Errorf("key_owner %q is neither platform nor tenant", m.KeyOwner)
	}
	if m.Bill != BillCharge && m.Bill != BillRate {
		return fmt.Errorf("bill %q is neither charge nor rate", m.Bill)
	}
	if m.WholesaleBill != "" && m.WholesaleBill != BillCharge && m.WholesaleBill != BillRate {
		return fmt.Errorf("wholesale_bill %q is neither charge nor rate", m.WholesaleBill)
	}
	return nil
}

func (m *TopUp) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"topup_id": m.TopUpID, "tenant": m.Tenant, "account": m.Account,
		"currency": m.Currency, "reason": m.Reason}); err != nil {
		return err
	}
	if !m.Amount.positive() {
		return fmt.Errorf("amount %q is not a positive decimal", m.Amount)
	}
	return nil
}

func (m *Account) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"tenant": m.Tenant, "account": m.Account,
		"currency": m.Currency}); err != nil {
		return err
	}
	if m.Parent != nil {
		if m.Parent.Tenant == "" || m.Parent.Account == "" {
			return errors.New("parent has no tenant or account")
		}
		if err := checkIDs(m.Parent.Tenant, m.Parent.Account); err != nil {
			return fmt.Errorf("parent: %w", err)
		}
		if *m.Parent == (AccountRef{Tenant: m.Tenant, Account: m.Account}) {
			return errors.New("parent is the account itself")
		}
	}
	switch m.BillingMethod {
	case "", MethodMinute, MethodUsage:
	default:
		return fmt.Errorf("billing_method %q is not minute or usage", m.BillingMethod)
	}
	switch m.Status {
	case AccountActive, AccountSuspended, AccountClosed:
	default:
		return fmt.Errorf("status %q is not active, suspended or closed", m.Status)
	}
	if !m.CreditLimit.valid() || m.CreditLimit[0] == '-' {
		return fmt.Errorf("credit_limit %q is not a decimal of zero or more", m.CreditLimit)
	}
	for i, b := range m.Budgets {
		if b.Scope != "org" && b.Scope != "campaign" {
			return fmt.Errorf("budgets[%d].scope %q is neither org nor campaign", i, b.Scope)
		}
		if b.ID == "" || b.Period == "" {
			return fmt.Errorf("budgets[%d] has no id or period", i)
		}
		if !b.Amount.valid() || b.Amount[0] == '-' {
			return fmt.Errorf("budgets[%d].amount %q is not a decimal of zero or more", i, b.Amount)
		}
	}
	if m.Concurrency != nil && *m.Concurrency < 0 {
		return fmt.Errorf("concurrency %d is negative", *m.Concurrency)
	}
	return nil
}

func (m *Prices) check() error {
	if err := checkIDs(m.Tenant, ""); err != nil {
		return err
	}
	if err := missing(map[string]string{"card_version": m.CardVersion, "tenant": m.Tenant}); err != nil {
		return err
	}
	if m.EffectiveAt.IsZero() {
		return errors.New("effective_at is empty")
	}
	switch m.Kind {
	case "", CardKindPrice, CardKindCost:
	default:
		return fmt.Errorf("kind %q is not price or cost", m.Kind)
	}
	if len(m.Rows) == 0 {
		return errors.New("rows is empty")
	}
	seen := make(map[[2]string]bool, len(m.Rows))
	for i, r := range m.Rows {
		if r.Dimension == "" || r.Model == "" {
			return fmt.Errorf("rows[%d] has no dimension or model", i)
		}
		if seen[[2]string{r.Model, r.Dimension}] {
			return fmt.Errorf("rows[%d] prices %s %s twice", i, r.Model, r.Dimension)
		}
		seen[[2]string{r.Model, r.Dimension}] = true
		if !r.Unit.positive() {
			return fmt.Errorf("rows[%d].unit %q is not a positive decimal", i, r.Unit)
		}
		if !r.UnitPrice.valid() || r.UnitPrice[0] == '-' {
			return fmt.Errorf("rows[%d].unit_price %q is not a decimal of zero or more", i, r.UnitPrice)
		}
	}
	return nil
}

// Grant subjects: request/reply, answered by the active holder only.
const (
	SubjectGrant       = "billing.grant"
	SubjectGrantReport = "billing.grant.report"
)

// Refusal reasons of a grant.
const (
	RefusedInsufficientCredit = "insufficient_credit"
	RefusedSuspended          = "suspended"
	RefusedInvalid            = "invalid_request" // the request breaks the contract or names an unknown version
)

// GrantRequest asks for call time on an account in the low state; the key is (CallID, Seq).
type GrantRequest struct {
	V           int     `json:"v"`
	CallID      string  `json:"call_id"`
	Seq         int     `json:"seq"`
	Tenant      string  `json:"tenant"`
	Account     string  `json:"account"`
	OrgID       string  `json:"org_id"`
	CampaignID  string  `json:"campaign_id,omitempty"`
	CardVersion string  `json:"card_version"`
	Rate        Decimal `json:"rate"`
	// IncludedRate is the part of Rate the account's included seconds pay while they last (see CallAnswered).
	IncludedRate Decimal `json:"included_rate,omitempty"`
	// WholesaleRate is what the call costs the account's parent per second; set when the account has a parent.
	WholesaleRate Decimal `json:"wholesale_rate,omitempty"`
	WantSeconds   int     `json:"want_seconds"`
}

// GrantReply grants call time, or refuses it.
type GrantReply struct {
	V              int       `json:"v"`
	GrantID        string    `json:"grant_id,omitempty"`
	GrantedSeconds int       `json:"granted_seconds,omitempty"`
	ValidUntil     time.Time `json:"valid_until,omitzero"`
	// Final is the last grant the account's credit allows: the call ends when it runs out.
	Final   bool   `json:"final,omitempty"`
	Refused string `json:"refused,omitempty"`
}

// GrantReport tells how much of a grant a call used; Final releases what is left.
type GrantReport struct {
	V           int    `json:"v"`
	GrantID     string `json:"grant_id"`
	CallID      string `json:"call_id"`
	UsedSeconds int    `json:"used_seconds"`
	Final       bool   `json:"final"`
}

// DecodeGrantRequest reads a grant request; errors wrap ErrUnknownVersion or ErrInvalid like Decode.
func DecodeGrantRequest(data []byte) (*GrantRequest, error) {
	var m GrantRequest
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if err := missing(map[string]string{"call_id": m.CallID, "tenant": m.Tenant, "account": m.Account,
		"org_id": m.OrgID, "card_version": m.CardVersion}); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if m.WholesaleRate != "" && (!m.WholesaleRate.valid() || m.WholesaleRate[0] == '-') {
		return nil, fmt.Errorf("%w: wholesale_rate %q", ErrInvalid, m.WholesaleRate)
	}
	if !m.Rate.positive() || m.WantSeconds <= 0 || m.Seq < 0 {
		return nil, fmt.Errorf("%w: rate, want_seconds or seq out of range", ErrInvalid)
	}
	if err := checkIncludedRate(m.Rate, m.IncludedRate); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return &m, nil
}

// checkIncludedRate checks that an included rate, when set, is a part of the rate.
func checkIncludedRate(rate, included Decimal) error {
	if included == "" {
		return nil
	}
	if !included.valid() || included[0] == '-' {
		return fmt.Errorf("included_rate %q is not a decimal of zero or more", included)
	}
	r, errR := strconv.ParseFloat(string(rate), 64)
	i, errI := strconv.ParseFloat(string(included), 64)
	if errR != nil || errI != nil || i > r {
		return fmt.Errorf("included_rate %s is more than rate %s", included, rate)
	}
	return nil
}

// DecodeGrantReport reads a grant report.
func DecodeGrantReport(data []byte) (*GrantReport, error) {
	var m GrantReport
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if m.GrantID == "" || m.CallID == "" || m.UsedSeconds < 0 {
		return nil, fmt.Errorf("%w: grant_id, call_id or used_seconds", ErrInvalid)
	}
	return &m, nil
}

func decodeVersioned(data []byte, into any) error {
	var head struct {
		V *int `json:"v"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if head.V == nil {
		return fmt.Errorf("%w: no contract version", ErrInvalid)
	}
	if *head.V != Version {
		return fmt.Errorf("%w: %d", ErrUnknownVersion, *head.V)
	}
	if err := json.Unmarshal(data, into); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return nil
}

// SubjectCharge carries each charge the holder applied, for usage history and invoices.
const SubjectCharge = "billing.out.charge"

// Charge layers.
const (
	LayerOwn       = "own"       // the account's own charge at its card
	LayerWholesale = "wholesale" // the parent's charge for its child's usage
)

// Charge is one charge the holder applied; Key is unique per charge, so a reader that sees one twice keeps one.
type Charge struct {
	V           int       `json:"v"`
	Key         string    `json:"key"`
	Layer       string    `json:"layer"`
	LineID      string    `json:"line_id"`
	CallID      string    `json:"call_id"`
	Tenant      string    `json:"tenant"`
	Account     string    `json:"account"`
	OrgID       string    `json:"org_id"`
	CampaignID  string    `json:"campaign_id,omitempty"`
	OccurredAt  time.Time `json:"occurred_at"`
	Role        string    `json:"role"`
	Provider    string    `json:"provider"`
	Model       string    `json:"model"`
	Dimension   string    `json:"dimension"`
	Count       Decimal   `json:"count"`
	KeyOwner    KeyOwner  `json:"key_owner"`
	CardVersion string    `json:"card_version"`
	Cost        Decimal   `json:"cost"` // the price at CardVersion; it moved money only when Billed
	// Billed is whether Cost was taken from the account.
	Billed bool `json:"billed"`
	// ProviderCost is what the line costs us, at the cost card CostCardVersion in effect when it happened; on the
	// charge to the account that pays the platform, for lines paid with the platform's key that a cost card prices.
	CostCardVersion string  `json:"cost_card_version,omitempty"`
	ProviderCost    Decimal `json:"provider_cost,omitempty"`
	// Included marks the part of a line that included seconds covered: priced, not taken from the account.
	Included bool `json:"included,omitempty"`
}
