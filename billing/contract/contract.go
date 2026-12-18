// SPDX-License-Identifier: AGPL-3.0-or-later

// Package contract holds the JSON messages the billing holder takes from other services over NATS. Each side keeps
// its own types; the fixtures in testdata are the shared truth both sides test against.
package contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"strings"
	"time"
)

// Version is the only contract version this holder reads.
const Version = 1

// Subjects of the messages on the billing input stream.
const (
	SubjectCallAnswered = "billing.in.call.answered"
	SubjectCallEnded    = "billing.in.call.ended"
	SubjectUsage        = "billing.in.usage"
	SubjectCredit       = "billing.in.credit"
	SubjectAccount      = "billing.in.account"
	SubjectWithdrawal   = "billing.in.withdrawal"
	// SubjectDecision is the holder's own journal of the decisions it answered (Decision): published by the holder
	// only, never by a producer.
	SubjectDecision = "billing.in.decision"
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
	// KeyOwnerSeller is the seller's key (the tenant's): the line moves money.
	KeyOwnerSeller KeyOwner = "seller"
	// KeyOwnerCustomer is the customer's own key (the account's): the line is rated and moves no money.
	KeyOwnerCustomer KeyOwner = "customer"
)

// CallAnswered starts a call's connected time; the key is CallID.
type CallAnswered struct {
	V       int    `json:"v"`
	CallID  string `json:"call_id"`
	Tenant  string `json:"tenant"`
	Account string `json:"account"`
	// Resources are the consumer's resources the call belongs to, which budgets may limit.
	Resources []Resource `json:"resources,omitempty"`
	// CardVersion and WholesaleCardVersion price the call's lines for the account and its parent. A sender that
	// leaves them empty gets the cards the accounts are on when the holder first sees the call (Stamp).
	CardVersion          string `json:"card_version,omitempty"`
	WholesaleCardVersion string `json:"wholesale_card_version,omitempty"`
	// Rate is what the call costs the account per second, for the credit states. Empty: the holder estimates it
	// from the card's per-minute rows of Models.
	Rate Decimal `json:"rate,omitempty"`
	// WholesaleRate is what the call costs the account's parent per second; estimated like Rate when empty.
	WholesaleRate Decimal `json:"wholesale_rate,omitempty"`
	// Models are the models the call uses, the seller's own model of its base items (RoleBase) included, whose
	// per-minute rows the estimate adds.
	Models     []string  `json:"models,omitempty"`
	AnsweredAt time.Time `json:"answered_at"`
}

// CallEnded ends a call; the key is CallID.
type CallEnded struct {
	V        int       `json:"v"`
	CallID   string    `json:"call_id"`
	EndedAt  time.Time `json:"ended_at"`
	Answered bool      `json:"answered"`
	// Tenant and Account name the call's account, both or neither: with them the holder applies the end beside its
	// account's other messages; without them, alone, after everything before it.
	Tenant  string `json:"tenant,omitempty"`
	Account string `json:"account,omitempty"`
}

// Usage is one priced quantity, of a call or of none (a service's own work outside a call, such as a knowledge base
// ingest); the key is LineID.
type Usage struct {
	V      int    `json:"v"`
	LineID string `json:"line_id"`
	// CallID is the call the quantity is of; empty for one of no call, priced at the cards when it occurred. A call's
	// duration (DimensionCallSeconds) always names its call.
	CallID  string `json:"call_id,omitempty"`
	Tenant  string `json:"tenant"`
	Account string `json:"account"`
	// Resources are the call's resources (CallAnswered.Resources).
	Resources  []Resource `json:"resources,omitempty"`
	OccurredAt time.Time  `json:"occurred_at"`
	Role       string     `json:"role"`
	Provider   string     `json:"provider"`
	Model      string     `json:"model"`
	Dimension  string     `json:"dimension"`
	Count      Decimal    `json:"count"`
	KeyOwner   KeyOwner   `json:"key_owner"`
	// CardVersion and WholesaleCardVersion price the line for the account and its parent; empty takes the call's
	// stamp (Stamp).
	CardVersion          string `json:"card_version,omitempty"`
	WholesaleCardVersion string `json:"wholesale_card_version,omitempty"`
	// Reservation is the id of the reservation (ReserveRequest) this line uses: counting the line against the
	// account's limits lets the reservation go.
	Reservation string `json:"reservation,omitempty"`
}

// Billing methods: how an account pays for its calls, kept by billing (Account.BillingMethod), never by the line.
// A call reports its duration once (dimension DimensionCallSeconds, role RoleBase, at the seller's own model: its
// per-minute item) and its usage per model (tokens, characters, audio seconds, in whatever unit each provider
// bills); each model's card row has a usage price and a per-minute price. Per minute, the call's duration is charged
// at the seller's per-minute price and at the per-minute price of each model the call's usage names; per usage,
// each usage line is charged at its usage price. The other method is still priced, so either can be switched on with
// the data already recorded. The usage priced at the provider's base price (Charge.ProviderCost) against what was
// charged is the call's profit or loss.
const (
	MethodMinute = "minute" // the call's duration is charged per model; the default
	MethodUsage  = "usage"  // the models' usage is charged
)

// DimensionCallSeconds is the dimension of a call's duration line, sent once per call.
const DimensionCallSeconds = "call_seconds"

// RoleBase is the role of a seller's own items of a call: its duration (DimensionCallSeconds), its burst seconds and
// every other line it reports that no provider's model serves, such as a transfer (DimensionTransfer) or the seconds
// of its stored recording (DimensionRecordingSeconds). The seller names their provider and model as it likes; billing
// prices them at the card's rows for that model. A base item is charged under either billing method, adds no
// per-minute item and has no provider cost; a card with no row for its dimension moves no money for it.
const RoleBase = "base"

// DimensionTransfer counts a call's transfers that reached their destination, one line per transfer.
const DimensionTransfer = "transfer"

// DimensionRecordingSeconds is the length of a call's stored recording, in seconds.
const DimensionRecordingSeconds = "recording_seconds"

// DimensionBurstSeconds is the dimension the holder charges a burst call's duration under a second time: a call that
// came while its account had as many calls under way as its concurrency. Its price is the card's burst_seconds row.
const DimensionBurstSeconds = "burst_seconds"

// Credit adds an entry to an account's credits once per CreditID. Source says where it came from: a top-up never
// expires; every other source may end at ExpiresAt. No credit ever goes below zero. Usage is debited from the credits
// in order: plan credit first, then the soonest expiring, then credits without expiry, top-ups last.
type Credit struct {
	V         int        `json:"v"`
	CreditID  string     `json:"credit_id"`
	Tenant    string     `json:"tenant"`
	Account   string     `json:"account"`
	Amount    Decimal    `json:"amount"`
	Source    string     `json:"source"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	// Decimals are the decimals the system of record keeps credits to: a credit is refused when they are not the
	// engine's (general.rounding_decimals), so the ledger and the balances never keep amounts apart
	Decimals *int `json:"decimals,omitempty"`
}

// Credit sources.
const (
	SourcePlan        = "plan"
	SourceTopUp       = "topup"
	SourcePromotional = "promotional"
	SourceStaff       = "staff"
	SourceGoodwill    = "goodwill"
	SourceRefund      = "refund"
	SourceFree        = "free"
	// SourceAdjustment gives back what earlier lines paid above their volume tier (Charge.Adjustment).
	SourceAdjustment = "adjustment"
)

// Withdrawal takes up to Amount back from an account's credit once per WithdrawalID: a payment disputed or refunded
// after its credit was given. With CreditID it takes from that credit, without it from the account's top-ups. It never
// takes a credit below zero: what was already spent stays spent.
type Withdrawal struct {
	V            int     `json:"v"`
	WithdrawalID string  `json:"withdrawal_id"`
	Tenant       string  `json:"tenant"`
	Account      string  `json:"account"`
	CreditID     string  `json:"credit_id,omitempty"`
	Amount       Decimal `json:"amount"`
	// Decimals are as a Credit's
	Decimals *int `json:"decimals,omitempty"`
}

// Decision is a call's state as the holder stored it with a decision it answered (a grant, an authorization), on
// the input stream before the answer went out: after a store that lost its last writes, applying the stream again
// brings the decision back. Call and Auths are the holder's own encoding; a refused authorization has no Call.
type Decision struct {
	V       int             `json:"v"`
	Tenant  string          `json:"tenant"`
	Account string          `json:"account"`
	CallID  string          `json:"call_id"`
	Call    json.RawMessage `json:"call"`
	Auths   json.RawMessage `json:"auths,omitempty"`
}

// Account is the current state of a billing account.
type Account struct {
	V       int      `json:"v"`
	Tenant  string   `json:"tenant"`
	Account string   `json:"account"`
	Status  string   `json:"status"`
	Budgets []Budget `json:"budgets"`
	// Parent is the account charged a second time for this account's usage, at its own card: a reseller's account
	// for its customers. A parent has no parent.
	Parent *AccountRef `json:"parent,omitempty"`
	// BillingMethod is MethodMinute or MethodUsage; empty means minute. The holder applies it to the account's lines.
	BillingMethod string `json:"billing_method,omitempty"`
	// Concurrency is how many calls the account may run at once (its plan's lines plus extra lines); nil when billing
	// sets no limit. The holder hands it to the runtime with the entitlement.
	Concurrency *int `json:"concurrency,omitempty"`
	// BurstLines is how many calls past Concurrency the account's plan takes (its burst option): each is a burst
	// call, its seconds charged again at the card's burst price. 0: none.
	BurstLines int `json:"burst_lines,omitempty"`
	// CardVersion is the price card the account's calls are priced at from now on; a call keeps the card it was
	// stamped with.
	CardVersion string `json:"card_version,omitempty"`
	// TimeZone (IANA) and Anchor are the plan subscription's: budgets' days and weeks start at the Anchor's time of
	// day in TimeZone, and its billing cycles run from the Anchor by Cycle. Absent without a subscription.
	TimeZone string     `json:"time_zone,omitempty"`
	Anchor   *time.Time `json:"anchor,omitempty"`
	// Cycle is the subscription's billing cycle; absent, a cycle is a month from the Anchor's anniversaries.
	Cycle *Cycle `json:"cycle,omitempty"`
	// Limits are how much of a metric the account's plan allows; the holder counts the account's usage against them
	// and tells the account's owner (NoticeLimitWarning, NoticeLimitReached). It never stops anything: whoever runs
	// the metered action decides what reaching a limit means.
	Limits []Limit `json:"limits,omitempty"`
	// Options are what the account's plan includes (recording, burst lines, events, add-ons, ...), as billing's
	// operator defines them. The holder does not read them: it hands them to the runtime with the entitlement.
	Options json.RawMessage `json:"options,omitempty"`
}

// Cycle is a billing cycle: every Count Units (CycleUnits), with periods that run from the anchor (anniversary) or
// are aligned to the unit's boundaries in the account's time zone (calendar: top of the hour, midnight, Monday, the
// 1st of the month, quarter or year), the first one then ending at the first boundary after the anchor.
type Cycle struct {
	Unit        string `json:"unit"`
	Count       int    `json:"count"`
	BillingTime string `json:"billing_time"`
}

// Cycle units and billing times.
const (
	UnitHour           = "hour"
	UnitDay            = "day"
	UnitWeek           = "week"
	UnitMonth          = "month"
	UnitQuarter        = "quarter"
	UnitYear           = "year"
	BillingAnniversary = "anniversary"
	BillingCalendar    = "calendar"
)

func (c *Cycle) check() error {
	switch c.Unit {
	case UnitHour, UnitDay, UnitWeek, UnitMonth, UnitQuarter, UnitYear:
	default:
		return fmt.Errorf("cycle unit %q", c.Unit)
	}
	if c.Count < 1 {
		return fmt.Errorf("cycle count %d", c.Count)
	}
	if c.BillingTime != BillingAnniversary && c.BillingTime != BillingCalendar {
		return fmt.Errorf("cycle billing_time %q", c.BillingTime)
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

// Resource is something of the consumer's that calls belong to and a budget may limit, named by the consumer: its
// kind (a campaign, an assistant, a phone number: whatever the consumer calls it) and its id. Billing never knows what
// a kind means.
type Resource struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

// Key names the resource in one string: kind/id.
func (r Resource) Key() string { return r.Kind + "/" + r.ID }

// ResourceOf reads a Key back.
func ResourceOf(key string) Resource {
	kind, id, _ := strings.Cut(key, "/")
	return Resource{Kind: kind, ID: id}
}

// kindPattern is the shape of a resource kind.
var kindPattern = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

func checkResources(rs []Resource) error {
	seen := map[Resource]bool{}
	for i, r := range rs {
		if !kindPattern.MatchString(r.Kind) {
			return fmt.Errorf("resources[%d].kind %q is not a lower-case name", i, r.Kind)
		}
		if r.ID == "" {
			return fmt.Errorf("resources[%d].id is empty", i)
		}
		if seen[r] {
			return fmt.Errorf("resources[%d]: %s named twice", i, r.Key())
		}
		seen[r] = true
	}
	return nil
}

// Budget caps what the account (ScopeAccount, no Kind or ID) or one of its resources (ScopeResource, its Kind and ID)
// spends from its credits in a period: a day or a week (in the account's TimeZone, starting at its Anchor's time of
// day), the billing cycle (from the Anchor's anniversaries) or overall. A resource holds at most one budget per
// period. At 0 the work it covers stops. WarnAt lists the percentages of the budget at which the user is warned; empty
// is none.
type Budget struct {
	Scope  string  `json:"scope"`
	Kind   string  `json:"kind,omitempty"`
	ID     string  `json:"id,omitempty"`
	Amount Decimal `json:"amount"`
	Period string  `json:"period"`
	WarnAt []int   `json:"warn_at"`
}

// Limit is how much of a metric (a usage line's dimension) an account may use: in one usage line (PeriodRequest), in
// one call (PeriodCall), or in a budget period holding the line's time (PeriodDay, PeriodWeek, PeriodCycle). WarnAt
// are the percentages of Max whose crossing the owner is told of. Burst is how much more is taken past Max, each unit
// past Max charged a second time at the card's burst price of the metric (BurstDimension); past Max plus Burst the
// limit is exhausted: reservations are refused and, for call_seconds, calls are refused and running ones stopped.
type Limit struct {
	Metric string  `json:"metric"`
	Period string  `json:"period"`
	Max    Decimal `json:"max"`
	Burst  Decimal `json:"burst,omitempty"`
	WarnAt []int   `json:"warn_at,omitempty"`
}

// BurstDimension is the dimension usage of a metric past a limit's Max is charged under a second time: the card's
// burst price of the metric.
func BurstDimension(metric string) string { return metric + "_burst" }

// Limit periods beside the budget periods day, week and cycle.
const (
	PeriodRequest = "request"
	PeriodCall    = "call"
)

func checkLimits(limits []Limit) error {
	seen := map[[2]string]bool{}
	for i, l := range limits {
		if !kindPattern.MatchString(l.Metric) {
			return fmt.Errorf("limits[%d].metric %q is not a metric key", i, l.Metric)
		}
		switch l.Period {
		case PeriodRequest, PeriodCall, PeriodDay, PeriodWeek, PeriodCycle:
		default:
			return fmt.Errorf("limits[%d].period %q is not request, call, day, week or cycle", i, l.Period)
		}
		if !l.Max.valid() || l.Max[0] == '-' || strings.Trim(string(l.Max), "0.") == "" {
			return fmt.Errorf("limits[%d].max %q is not a decimal above zero", i, l.Max)
		}
		if l.Burst != "" && (!l.Burst.valid() || l.Burst[0] == '-') {
			return fmt.Errorf("limits[%d].burst %q is not a decimal of zero or more", i, l.Burst)
		}
		for _, w := range l.WarnAt {
			if w < 1 || w > 99 {
				return fmt.Errorf("limits[%d].warn_at %d is not 1 to 99", i, w)
			}
		}
		k := [2]string{l.Metric, l.Period}
		if seen[k] {
			return fmt.Errorf("limits[%d]: a second %s limit of %s", i, l.Period, l.Metric)
		}
		seen[k] = true
	}
	return nil
}

// Budget scopes and periods.
const (
	ScopeAccount  = "account"
	ScopeResource = "resource"

	PeriodDay     = "day"
	PeriodWeek    = "week"
	PeriodCycle   = "cycle"
	PeriodOverall = "overall"
)

// SubjectSheet is the request/reply subject on which the system of record answers what a card charges for one model:
// the holder asks for the few models a call uses when it first prices them, never for whole cards.
const SubjectSheet = "billing.prices.sheet"

// SheetRequest asks for a card's prices of one model served by one provider, as they stood at At: the time the call
// was answered, so a call keeps the prices it started with. An empty Provider asks for the card's own rows only.
type SheetRequest struct {
	V           int       `json:"v"`
	Tenant      string    `json:"tenant"`
	CardVersion string    `json:"card_version"`
	Provider    string    `json:"provider,omitempty"`
	Model       string    `json:"model"`
	At          time.Time `json:"at"`
}

// Sheet answers a SheetRequest: Prices are what the card charges per dimension, Costs what the provider bills the
// seller for them (the base prices). Error says why there is no sheet, such as a card the system does not know.
type Sheet struct {
	V           int        `json:"v"`
	Tenant      string     `json:"tenant"`
	CardVersion string     `json:"card_version"`
	Provider    string     `json:"provider,omitempty"`
	Model       string     `json:"model"`
	At          time.Time  `json:"at"`
	Prices      []SheetRow `json:"prices"`
	Costs       []SheetRow `json:"costs"`
	Error       string     `json:"error,omitempty"`
}

// SubjectSheets is the request/reply subject on which the system of record answers a card's sheets of several models
// at once: a call's models asked in one round trip as the call starts, rather than one request per model.
const SubjectSheets = "billing.prices.sheets"

// SubjectDecimals is request/reply: the holder asks the system of record, as it starts, the decimals it keeps
// credits to (Decimals), and stops when they are not the engine's. The request has no body.
const SubjectDecimals = "billing.decimals"

// Decimals answers SubjectDecimals.
type Decimals struct {
	V              int `json:"v"`
	CreditDecimals int `json:"credit_decimals"`
}

// DecodeDecimals reads an answer to SubjectDecimals.
func DecodeDecimals(data []byte) (*Decimals, error) {
	var m Decimals
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if m.CreditDecimals < 0 || m.CreditDecimals > 9 {
		return nil, fmt.Errorf("%w: credit_decimals %d is not 0 to 9", ErrInvalid, m.CreditDecimals)
	}
	return &m, nil
}

// SheetsRequest asks for a card's sheets of several models, each as SheetRequest asks for one, as they stood at At.
type SheetsRequest struct {
	V           int          `json:"v"`
	Tenant      string       `json:"tenant"`
	CardVersion string       `json:"card_version"`
	At          time.Time    `json:"at"`
	Models      []SheetModel `json:"models"`
}

// SheetModel is a model served by a provider; an empty Provider asks for the card's own rows only.
type SheetModel struct {
	Provider string `json:"provider,omitempty"`
	Model    string `json:"model"`
}

// Sheets answers a SheetsRequest: one Sheet per model asked, in the order asked, each with its own Error.
type Sheets struct {
	V      int     `json:"v"`
	Sheets []Sheet `json:"sheets"`
}

// SheetRow prices Unit units of a dimension at UnitPrice. A cost row says from when that cost applies (From).
//
// A price row's ChargeModel says how its usage is priced; empty is ChargeUnit. A package, graduated or volume row
// counts its usage over Accumulate (no default): each call, the account's billing cycle, or the account across
// cycles.
//   - ChargeUnit: every Unit units at UnitPrice.
//   - ChargePackage: each started block of Unit units at UnitPrice.
//   - ChargeGraduated: each range of Tiers at its own price per Unit units.
//   - ChargeVolume: all units at the price per Unit units of the tier the count reached.
//
// A tiered row's UnitPrice is its first tier's. Cost rows are unit rows.
type SheetRow struct {
	Dimension   string     `json:"dimension"`
	Unit        Decimal    `json:"unit"`
	UnitPrice   Decimal    `json:"unit_price"`
	From        *time.Time `json:"from,omitempty"`
	ChargeModel string     `json:"charge_model,omitempty"`
	Accumulate  string     `json:"accumulate,omitempty"`
	Tiers       []Tier     `json:"tiers,omitempty"`
}

// Tier is a range of a tiered row's count, from the previous tier's UpTo (0 for the first) up to UpTo, excluded;
// the last tier has no UpTo. Its UnitPrice is per the row's Unit units.
type Tier struct {
	UpTo      Decimal `json:"up_to,omitempty"`
	UnitPrice Decimal `json:"unit_price"`
}

// Charge models and what their usage is counted over.
const (
	ChargeUnit      = "unit"
	ChargePackage   = "package"
	ChargeGraduated = "graduated"
	ChargeVolume    = "volume"

	AccumulateCall    = "call"
	AccumulateCycle   = "cycle"
	AccumulateAccount = "account"
)

// Tiered reports whether the row's price depends on more than the line: package, graduated or volume.
func (r SheetRow) Tiered() bool { return r.ChargeModel != "" && r.ChargeModel != ChargeUnit }

// checkModel refuses a row whose charge model, accumulation or tiers do not go together; cost is a cost row.
func (r SheetRow) checkModel(cost bool) error {
	switch r.ChargeModel {
	case "", ChargeUnit:
		if r.Accumulate != "" || len(r.Tiers) > 0 {
			return errors.New("a unit row has no accumulate or tiers")
		}
		return nil
	case ChargePackage, ChargeGraduated, ChargeVolume:
	default:
		return fmt.Errorf("charge_model %q is not unit, package, graduated or volume", r.ChargeModel)
	}
	if cost {
		return errors.New("a cost row is a unit row")
	}
	switch r.Accumulate {
	case AccumulateCall, AccumulateCycle, AccumulateAccount:
	default:
		return fmt.Errorf("accumulate %q is not call, cycle or account", r.Accumulate)
	}
	if r.ChargeModel == ChargePackage {
		if len(r.Tiers) > 0 {
			return errors.New("a package row has no tiers")
		}
		return nil
	}
	if len(r.Tiers) == 0 {
		return errors.New("a tiered row has tiers")
	}
	prev := new(big.Rat)
	for i, t := range r.Tiers {
		if !t.UnitPrice.valid() || t.UnitPrice[0] == '-' {
			return fmt.Errorf("tiers[%d].unit_price %q is not a decimal of zero or more", i, t.UnitPrice)
		}
		last := i == len(r.Tiers)-1
		switch {
		case last && t.UpTo != "":
			return fmt.Errorf("tiers[%d]: the last tier has no up_to", i)
		case last:
		case !t.UpTo.positive():
			return fmt.Errorf("tiers[%d].up_to %q is not a positive decimal", i, t.UpTo)
		default:
			upTo, _ := new(big.Rat).SetString(string(t.UpTo))
			if upTo.Cmp(prev) <= 0 {
				return fmt.Errorf("tiers[%d].up_to %s is not above the tier before", i, t.UpTo)
			}
			prev = upTo
		}
	}
	if !sameDecimal(r.UnitPrice, r.Tiers[0].UnitPrice) {
		return fmt.Errorf("unit_price %s is not the first tier's %s", r.UnitPrice, r.Tiers[0].UnitPrice)
	}
	return nil
}

// sameDecimal reports whether two valid decimals are the same number.
func sameDecimal(a, b Decimal) bool {
	x, ok1 := new(big.Rat).SetString(string(a))
	y, ok2 := new(big.Rat).SetString(string(b))
	return ok1 && ok2 && x.Cmp(y) == 0
}

// DecodeSheetRequest reads a sheet request; errors wrap ErrUnknownVersion or ErrInvalid like Decode.
func DecodeSheetRequest(data []byte) (*SheetRequest, error) {
	var m SheetRequest
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if err := missing(map[string]string{"tenant": m.Tenant, "card_version": m.CardVersion, "model": m.Model}); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := checkIDs(m.Tenant, ""); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if m.At.IsZero() {
		return nil, fmt.Errorf("%w: at is empty", ErrInvalid)
	}
	return &m, nil
}

// DecodeSheetsRequest reads a request for several models' sheets.
func DecodeSheetsRequest(data []byte) (*SheetsRequest, error) {
	var m SheetsRequest
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if err := missing(map[string]string{"tenant": m.Tenant, "card_version": m.CardVersion}); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := checkIDs(m.Tenant, ""); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if m.At.IsZero() {
		return nil, fmt.Errorf("%w: at is empty", ErrInvalid)
	}
	if len(m.Models) == 0 {
		return nil, fmt.Errorf("%w: no models", ErrInvalid)
	}
	for i, model := range m.Models {
		if model.Model == "" {
			return nil, fmt.Errorf("%w: models[%d].model is empty", ErrInvalid, i)
		}
	}
	return &m, nil
}

// AnswerSheets answers a SheetsRequest (data) model by model, each as one SheetRequest is answered (one): a responder
// of SubjectSheet answers SubjectSheets with it.
func AnswerSheets(data []byte, one func(SheetRequest) (Sheet, error)) ([]byte, error) {
	req, err := DecodeSheetsRequest(data)
	if err != nil {
		return nil, err
	}
	out := Sheets{V: Version, Sheets: make([]Sheet, 0, len(req.Models))}
	for _, m := range req.Models {
		s, err := one(SheetRequest{V: req.V, Tenant: req.Tenant, CardVersion: req.CardVersion, Provider: m.Provider,
			Model: m.Model, At: req.At})
		if err != nil {
			return nil, err
		}
		out.Sheets = append(out.Sheets, s)
	}
	return json.Marshal(out)
}

// DecodeSheets reads the sheets of several models, each checked as DecodeSheet checks one.
func DecodeSheets(data []byte) (*Sheets, error) {
	var m Sheets
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	for i := range m.Sheets {
		if err := m.Sheets[i].check(); err != nil {
			return nil, fmt.Errorf("sheets[%d]: %w", i, err)
		}
	}
	return &m, nil
}

// DecodeSheet reads a sheet; a sheet with Error set is valid and carries no rows.
func DecodeSheet(data []byte) (*Sheet, error) {
	var m Sheet
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if err := m.check(); err != nil {
		return nil, err
	}
	return &m, nil
}

// check checks a sheet's rows; one with Error set carries none to check.
func (m *Sheet) check() error {
	if m.Error != "" {
		return nil
	}
	for name, rows := range map[string][]SheetRow{"prices": m.Prices, "costs": m.Costs} {
		seen := make(map[string]bool, len(rows))
		for i, r := range rows {
			switch {
			case r.Dimension == "":
				return fmt.Errorf("%w: %s[%d] has no dimension", ErrInvalid, name, i)
			case seen[r.Dimension]:
				return fmt.Errorf("%w: %s[%d] prices %s twice", ErrInvalid, name, i, r.Dimension)
			case !r.Unit.positive():
				return fmt.Errorf("%w: %s[%d].unit %q is not a positive decimal", ErrInvalid, name, i, r.Unit)
			case !r.UnitPrice.valid() || r.UnitPrice[0] == '-':
				return fmt.Errorf("%w: %s[%d].unit_price %q is not a decimal of zero or more", ErrInvalid, name, i,
					r.UnitPrice)
			}
			if err := r.checkModel(name == "costs"); err != nil {
				return fmt.Errorf("%w: %s[%d]: %v", ErrInvalid, name, i, err)
			}
			seen[r.Dimension] = true
		}
	}
	return nil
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
	case SubjectCredit:
		msg = new(Credit)
	case SubjectAccount:
		msg = new(Account)
	case SubjectWithdrawal:
		msg = new(Withdrawal)
	case SubjectDecision:
		msg = new(Decision)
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
	if err := missing(map[string]string{"call_id": m.CallID, "tenant": m.Tenant, "account": m.Account}); err != nil {
		return err
	}
	if m.Rate != "" && (!m.Rate.valid() || m.Rate[0] == '-') {
		return fmt.Errorf("rate %q is not a decimal of zero or more", m.Rate)
	}
	if m.WholesaleRate != "" && (!m.WholesaleRate.valid() || m.WholesaleRate[0] == '-') {
		return fmt.Errorf("wholesale_rate %q is not a decimal of zero or more", m.WholesaleRate)
	}
	if m.AnsweredAt.IsZero() {
		return errors.New("answered_at is empty")
	}
	return checkResources(m.Resources)
}

func (m *CallEnded) check() error {
	if m.CallID == "" {
		return errors.New("call_id is empty")
	}
	if (m.Tenant == "") != (m.Account == "") {
		return errors.New("tenant and account go together")
	}
	if m.Tenant != "" {
		if err := checkIDs(m.Tenant, m.Account); err != nil {
			return err
		}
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
	if err := missing(map[string]string{"line_id": m.LineID, "tenant": m.Tenant, "account": m.Account,
		"role": m.Role, "provider": m.Provider, "model": m.Model, "dimension": m.Dimension}); err != nil {
		return err
	}
	if m.CallID == "" && m.Dimension == DimensionCallSeconds {
		return errors.New("call_id is empty: a call's duration names its call")
	}
	if m.OccurredAt.IsZero() {
		return errors.New("occurred_at is empty")
	}
	if !m.Count.valid() || m.Count[0] == '-' {
		return fmt.Errorf("count %q is not a decimal of zero or more", m.Count)
	}
	if m.KeyOwner != KeyOwnerSeller && m.KeyOwner != KeyOwnerCustomer {
		return fmt.Errorf("key_owner %q is neither seller nor customer", m.KeyOwner)
	}
	return checkResources(m.Resources)
}

func (m *Credit) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"credit_id": m.CreditID, "tenant": m.Tenant, "account": m.Account, "source": m.Source}); err != nil {
		return err
	}
	if !m.Amount.positive() {
		return fmt.Errorf("amount %q is not a positive decimal", m.Amount)
	}
	switch m.Source {
	case SourceTopUp:
		if m.ExpiresAt != nil {
			return errors.New("a top-up never expires")
		}
	case SourcePlan, SourcePromotional, SourceStaff, SourceGoodwill, SourceRefund, SourceFree, SourceAdjustment:
	default:
		return fmt.Errorf("source %q is not plan, topup, promotional, staff, goodwill, refund, free or adjustment",
			m.Source)
	}
	return nil
}

func (m *Decision) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"tenant": m.Tenant, "account": m.Account, "call_id": m.CallID}); err != nil {
		return err
	}
	if len(m.Call) == 0 && len(m.Auths) == 0 {
		return errors.New("call and auths are empty")
	}
	return nil
}

func (m *Withdrawal) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"withdrawal_id": m.WithdrawalID, "tenant": m.Tenant,
		"account": m.Account}); err != nil {
		return err
	}
	if !m.Amount.positive() {
		return fmt.Errorf("amount %q is not a positive decimal", m.Amount)
	}
	return nil
}

func checkBudgets(budgets []Budget) error {
	seen := map[[4]string]bool{}
	for i, b := range budgets {
		switch {
		case b.Scope == ScopeAccount && (b.Kind != "" || b.ID != ""):
			return fmt.Errorf("budgets[%d]: an account budget covers the account and names no resource", i)
		case b.Scope == ScopeResource && (!kindPattern.MatchString(b.Kind) || b.ID == ""):
			return fmt.Errorf("budgets[%d]: a resource budget names its resource's kind (a lower-case name) and id", i)
		case b.Scope != ScopeAccount && b.Scope != ScopeResource:
			return fmt.Errorf("budgets[%d].scope %q is neither account nor resource", i, b.Scope)
		}
		switch b.Period {
		case PeriodDay, PeriodWeek, PeriodCycle, PeriodOverall:
		default:
			return fmt.Errorf("budgets[%d].period %q is not day, week, cycle or overall", i, b.Period)
		}
		if !b.Amount.valid() || b.Amount[0] == '-' {
			return fmt.Errorf("budgets[%d].amount %q is not a decimal of zero or more", i, b.Amount)
		}
		for _, w := range b.WarnAt {
			if w < 1 || w > 99 {
				return fmt.Errorf("budgets[%d].warn_at %d is not 1 to 99", i, w)
			}
		}
		k := [4]string{b.Scope, b.Kind, b.ID, b.Period}
		if seen[k] {
			return fmt.Errorf("budgets[%d]: a second %s budget for %s %s/%s", i, b.Period, b.Scope, b.Kind, b.ID)
		}
		seen[k] = true
	}
	return nil
}

func (m *Account) check() error {
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return err
	}
	if err := missing(map[string]string{"tenant": m.Tenant, "account": m.Account}); err != nil {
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
	if err := checkBudgets(m.Budgets); err != nil {
		return err
	}
	if err := checkLimits(m.Limits); err != nil {
		return err
	}
	if m.TimeZone != "" {
		if _, err := time.LoadLocation(m.TimeZone); err != nil {
			return fmt.Errorf("time_zone: %w", err)
		}
	}
	if (m.TimeZone == "") != (m.Anchor == nil) {
		return errors.New("time_zone and anchor come together")
	}
	if m.Cycle != nil {
		if m.Anchor == nil {
			return errors.New("a cycle comes with its anchor")
		}
		if err := m.Cycle.check(); err != nil {
			return err
		}
	}
	if m.Concurrency != nil && *m.Concurrency < 0 {
		return fmt.Errorf("concurrency %d is negative", *m.Concurrency)
	}
	if m.BurstLines < 0 {
		return fmt.Errorf("burst_lines %d is negative", m.BurstLines)
	}
	return nil
}

// Grant subjects: request/reply, answered by the active holder only.
const (
	SubjectGrant       = "billing.grant"
	SubjectGrantReport = "billing.grant.report"
)

// Reservation subjects: request/reply, answered by the active holder only. Before an action whose metric a plan
// limits, a service reserves the quantity (ReserveRequest); the usage line naming the reservation lets it go once
// counted, and a release (ReleaseRequest) lets go of one never used. An unused reservation lapses after
// ReservationLapse.
const (
	SubjectReserve = "billing.limit.reserve"
	SubjectRelease = "billing.limit.release"
)

// ReservationLapse is how long a reservation holds its quantity when no line uses it and no release comes.
const ReservationLapse = 10 * time.Minute

// ReserveRequest asks to hold Quantity of a metric on an account against its plan's limits: a limit per usage line
// against the quantity alone, a call's (when CallID names one) and a day's, week's or cycle's against what was used
// and is held. ID is the caller's, unique per account: asking again with it answers the same without holding twice.
type ReserveRequest struct {
	V        int     `json:"v"`
	ID       string  `json:"id"`
	Tenant   string  `json:"tenant"`
	Account  string  `json:"account"`
	Metric   string  `json:"metric"`
	Quantity Decimal `json:"quantity"`
	CallID   string  `json:"call_id,omitempty"`
}

// ReserveReply says whether the quantity is held. Remaining is what the tightest limit of the metric has left once
// it is (absent when no limit counts it), Period that limit's period; Refused says why not (RefusedLimit,
// RefusedInvalid).
type ReserveReply struct {
	V          int       `json:"v"`
	Allowed    bool      `json:"allowed"`
	Remaining  Decimal   `json:"remaining,omitempty"`
	Period     string    `json:"period,omitempty"`
	ValidUntil time.Time `json:"valid_until,omitzero"`
	Refused    string    `json:"refused,omitempty"`
}

// ReleaseRequest lets go of a reservation that no line will use.
type ReleaseRequest struct {
	V       int    `json:"v"`
	ID      string `json:"id"`
	Tenant  string `json:"tenant"`
	Account string `json:"account"`
}

// DecodeReserveRequest reads and checks a reservation request.
func DecodeReserveRequest(data []byte) (*ReserveRequest, error) {
	var m ReserveRequest
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if err := missing(map[string]string{"id": m.ID, "tenant": m.Tenant, "account": m.Account,
		"metric": m.Metric}); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if !m.Quantity.positive() {
		return nil, fmt.Errorf("%w: quantity %q is not above zero", ErrInvalid, m.Quantity)
	}
	return &m, nil
}

// DecodeReleaseRequest reads and checks a release.
func DecodeReleaseRequest(data []byte) (*ReleaseRequest, error) {
	var m ReleaseRequest
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if err := missing(map[string]string{"id": m.ID, "tenant": m.Tenant, "account": m.Account}); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return &m, nil
}

// Refusal reasons of a grant.
const (
	RefusedInsufficientCredit = "insufficient_credit"
	RefusedBudget             = "budget_exhausted" // a budget of the account or of one of the call's resources is spent
	RefusedSuspended          = "suspended"
	RefusedInvalid            = "invalid_request" // the request breaks the contract or names an unknown version
	// RefusedLimit: a reservation's quantity, or a grant's call time, is past a limit's Max plus its Burst.
	RefusedLimit = "limit_exhausted"
	// RefusedLines: the account, or a parent it runs within, has no line left (Authorize).
	RefusedLines = "lines_exhausted"
	// RefusedLinesUnconfigured: the account or a parent was never given lines (Authorize); logged by billing.
	RefusedLinesUnconfigured = "lines_unconfigured"
	// RefusedExpired: an authorization left pending past its setup window (Authorize asked again).
	RefusedExpired = "expired"
)

// SubjectAuthorize is request/reply, answered by the active holder only: a session (a GrantRequest's CallID) asks to
// start, holding a line of its account and of each parent and its first grant of credit, or neither. The key is
// (tenant, account, CallID, Seq) with the content: the same key and content get the first answer, other content is
// refused.
const SubjectAuthorize = "billing.authorize"

// AuthorizeReply is a session's authorization: its grant, and until when its line is held while it does not start
// (SetupUntil). Refused says why it was not authorized; no line and no credit are then held.
type AuthorizeReply struct {
	GrantReply
	SetupUntil time.Time `json:"setup_until,omitzero"`
}

// GrantRequest asks for call time on an account in the low state; the key is (CallID, Seq).
type GrantRequest struct {
	V           int        `json:"v"`
	CallID      string     `json:"call_id"`
	Seq         int        `json:"seq"`
	Tenant      string     `json:"tenant"`
	Account     string     `json:"account"`
	Resources   []Resource `json:"resources,omitempty"`
	CardVersion string     `json:"card_version,omitempty"`
	Rate        Decimal    `json:"rate,omitempty"`
	// WholesaleRate is what the call costs the account's parent per second; set when the account has a parent.
	WholesaleRate Decimal `json:"wholesale_rate,omitempty"`
	// Models and empty cards or rates work as on CallAnswered: the holder stamps the call.
	Models      []string `json:"models,omitempty"`
	WantSeconds int      `json:"want_seconds"`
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

// GrantReport tells how much of a grant a call used; Final releases what is left: the call ended.
type GrantReport struct {
	V           int    `json:"v"`
	GrantID     string `json:"grant_id"`
	CallID      string `json:"call_id"`
	UsedSeconds int    `json:"used_seconds"`
	Final       bool   `json:"final"`
	// Accounts, when set, are the only accounts the reporter may report for (a key limited to them): a grant of
	// another account's call is refused.
	Accounts []string `json:"accounts,omitempty"`
}

// DecodeGrantRequest reads a grant request; errors wrap ErrUnknownVersion or ErrInvalid like Decode.
func DecodeGrantRequest(data []byte) (*GrantRequest, error) {
	var m GrantRequest
	if err := decodeVersioned(data, &m); err != nil {
		return nil, err
	}
	if err := missing(map[string]string{"call_id": m.CallID, "tenant": m.Tenant, "account": m.Account}); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := checkIDs(m.Tenant, m.Account); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if m.WholesaleRate != "" && (!m.WholesaleRate.valid() || m.WholesaleRate[0] == '-') {
		return nil, fmt.Errorf("%w: wholesale_rate %q", ErrInvalid, m.WholesaleRate)
	}
	if (m.Rate != "" && !m.Rate.positive()) || m.WantSeconds <= 0 || m.Seq < 0 {
		return nil, fmt.Errorf("%w: rate, want_seconds or seq out of range", ErrInvalid)
	}
	if err := checkResources(m.Resources); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return &m, nil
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

// Decode into the concrete request in one pass. A nullable version shadows
// the payload's int so a missing/null v is distinct from an unknown zero.
// A payload type error can belong to a future protocol. Only then re-read
// the header to preserve the version-first error classification.
func decodeVersioned(data []byte, into any) error {
	switch m := into.(type) {
	case *Usage:
		w := struct {
			*Usage
			VersionField *int `json:"v"`
		}{Usage: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *CallAnswered:
		w := struct {
			*CallAnswered
			VersionField *int `json:"v"`
		}{CallAnswered: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *CallEnded:
		w := struct {
			*CallEnded
			VersionField *int `json:"v"`
		}{CallEnded: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *Account:
		w := struct {
			*Account
			VersionField *int `json:"v"`
		}{Account: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *Credit:
		w := struct {
			*Credit
			VersionField *int `json:"v"`
		}{Credit: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *Withdrawal:
		w := struct {
			*Withdrawal
			VersionField *int `json:"v"`
		}{Withdrawal: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *SheetRequest:
		w := struct {
			*SheetRequest
			VersionField *int `json:"v"`
		}{SheetRequest: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *Sheet:
		w := struct {
			*Sheet
			VersionField *int `json:"v"`
		}{Sheet: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *GrantRequest:
		w := struct {
			*GrantRequest
			VersionField *int `json:"v"`
		}{GrantRequest: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *GrantReport:
		w := struct {
			*GrantReport
			VersionField *int `json:"v"`
		}{GrantReport: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *ReserveRequest:
		w := struct {
			*ReserveRequest
			VersionField *int `json:"v"`
		}{ReserveRequest: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	case *ReleaseRequest:
		w := struct {
			*ReleaseRequest
			VersionField *int `json:"v"`
		}{ReleaseRequest: m}
		return readEnvelope(data, &w, &w.VersionField, &m.V)
	}
	return versionFirst(data, into)
}

func readEnvelope(data []byte, wire any, got **int, dst *int) error {
	if err := json.Unmarshal(data, wire); err != nil {
		var header struct {
			V *int `json:"v"`
		}
		if e := json.Unmarshal(data, &header); e != nil {
			return fmt.Errorf("%w: %v", ErrInvalid, e)
		}
		if e := checkVersion(header.V); e != nil {
			return e
		}
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if err := checkVersion(*got); err != nil {
		return err
	}
	*dst = Version
	return nil
}

func checkVersion(v *int) error {
	if v == nil {
		return fmt.Errorf("%w: no contract version", ErrInvalid)
	}
	if *v != Version {
		return fmt.Errorf("%w: %d", ErrUnknownVersion, *v)
	}
	return nil
}

func versionFirst(data []byte, into any) error {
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

// SubjectOutcomes carries what the holder decided for the stream messages it applied (Outcomes): the charges each made
// and the engine's rated records of them, for usage history and invoices (billing-api) and the rated record store.
// A message that made neither has no outcome.
const SubjectOutcomes = "billing.out.outcomes"

// Outcomes is one stored message of outcomes: the holder sends at once every outcome made while its previous one was
// being stored (a group commit), so one write to disk stores many. Which outcomes share a message says nothing: after
// a crash the same messages' outcomes may come again grouped otherwise, and a reader keeps each charge and rated
// record once by its key.
type Outcomes struct {
	V        int       `json:"v"`
	Outcomes []Outcome `json:"outcomes"`
}

// Outcome is what the holder decided for one stream message. Seq is the message's sequence in the billing stream: an
// outcome published again for the same message (after a crash, before the holder's position passed it) has the same
// Seq, and a reader keeps one of each charge by its Key. A charge or rated record comes again with other content only
// when Redis lost the holder's last writes and the line was decided again (a later applied_at); the reader keeps the
// first and reports the other.
type Outcome struct {
	V   int    `json:"v"`
	Seq uint64 `json:"seq"`
	// Charges are the charges the message made, in order.
	Charges []Charge `json:"charges,omitempty"`
	// Rated are the engine's rated records of the message's charging requests, when the holder publishes them
	// (the engine then stores none itself).
	Rated []RatedRecord `json:"rated,omitempty"`
}

// RatedRecord is one rated event the engine answered a charging request with: the record the engine would have
// stored itself. ID is its CGRID and run, its identity in the rated record store.
type RatedRecord struct {
	ID   string          `json:"id"`
	Data json.RawMessage `json:"data"`
}

// Charge layers.
const (
	LayerOwn       = "own"       // the account's own charge at its card
	LayerWholesale = "wholesale" // the parent's charge for its child's usage
)

// Charge is one charge the holder applied; Key is unique per charge, so a reader that sees one twice keeps one.
type Charge struct {
	V          int        `json:"v"`
	Key        string     `json:"key"`
	Layer      string     `json:"layer"`
	LineID     string     `json:"line_id"`
	CallID     string     `json:"call_id"`
	Tenant     string     `json:"tenant"`
	Account    string     `json:"account"`
	Resources  []Resource `json:"resources,omitempty"`
	OccurredAt time.Time  `json:"occurred_at"`
	// AppliedAt is when the holder applied the line and took its money: what the charge belongs to (its period,
	// its bill) follows it, never OccurredAt. A late line is applied, and spends, when it arrives.
	AppliedAt   time.Time `json:"applied_at"`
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
	// ProviderCost is what the line costs the seller whose key paid the provider: the base price of the provider's
	// model in effect when the call was answered, which applies from CostFrom. It is on the charge to the topmost
	// payer, for lines paid with the seller's key whose dimension has a base price.
	CostFrom     *time.Time `json:"cost_from,omitempty"`
	ProviderCost Decimal    `json:"provider_cost,omitempty"`
	// Debits say which credits a billed charge was taken from, in the order spent.
	Debits []Debit `json:"debits,omitempty"`
	// EvidenceMissing marks a billed charge answered from a money record kept before records held which balances
	// paid: it has a cost and no Debits. Its key was charged before; the system of record keeps that charge and holds
	// this one for an operator rather than read it as a charge that took nothing.
	EvidenceMissing bool `json:"evidence_missing,omitempty"`
	// Partial marks a charge of which only some amount places were taken before one was refused or had no price: Cost
	// is what was taken, Count the whole line's. A partially_applied or usage_unpriced notice tells the rest.
	Partial bool `json:"partial,omitempty"`
	// Adjustment is what the row's earlier lines in the same accumulation paid above the volume tier this line
	// reached: owed back to the account, which the system of record posts as a credit (source adjustment). Earlier
	// lines are never charged again; a tier priced higher than the one before has the line pay the difference in its
	// own cost. It moves money only when Billed.
	Adjustment Decimal `json:"adjustment,omitempty"`
}

// Debit is what one charge took from one credit: Credit names it, or TopUps is set for the account's balance, which
// holds the top-ups and is the one that goes below zero when a charge takes past every credit.
type Debit struct {
	Credit string  `json:"credit,omitempty"`
	TopUps bool    `json:"topups,omitempty"`
	Amount Decimal `json:"amount"`
}

// SubjectFill carries what a credit other than a top-up put into its account's balance below zero before its own:
// every credit fills the negative first.
const SubjectFill = "billing.out.fill"

// Fill is what credit CreditID put into its account's balance below zero, once per credit; Key is "fill:", the
// tenant, "/" and the credit id (FillKey), so a reader that sees one twice keeps one.
type Fill struct {
	V        int       `json:"v"`
	Key      string    `json:"key"`
	CreditID string    `json:"credit_id"`
	Tenant   string    `json:"tenant"`
	Account  string    `json:"account"`
	Amount   Decimal   `json:"amount"`
	At       time.Time `json:"at"`
}

// FillKey is the key of the fill of tenant's credit: credit ids are unique within their tenant only.
func FillKey(tenant, credit string) string { return "fill:" + tenant + "/" + credit }

// SubjectNotice carries the holder's notices for accounts' owners: credit-state changes and budget warnings.
const SubjectNotice = "billing.out.state"

// Credit states of an account or a resource, pushed to the admitting runtimes.
const (
	StateHealthy   = "healthy"   // admit locally
	StateLow       = "low"       // admit only with a grant
	StateExhausted = "exhausted" // refuse; running calls are stopped
)

// Entitlement is what a runtime admits a call against, written to the entitle key-value bucket under
// tenant.account.
type Entitlement struct {
	V           int    `json:"v"`
	Tenant      string `json:"tenant"`
	Account     string `json:"account"`
	Status      string `json:"status"`
	CreditState string `json:"credit_state"`
	// Concurrency is how many calls the account may run at once; nil when billing sets no limit.
	Concurrency *int `json:"concurrency,omitempty"`
	// Resources holds the credit state of each resource with a budget: the worse of the account's state and its
	// budgets'. A resource not listed follows CreditState; a call is held to the worst of its resources' states.
	Resources []ResourceState `json:"resources,omitempty"`
	// Options are the account's plan options, as its last account message carried them.
	Options json.RawMessage `json:"options,omitempty"`
	// Parent is the lines of the account's parent (a reseller's wholesale account) when the parent sets a limit: each
	// call takes a slot of the parent's lines too, so all of a reseller's customers together never run more calls
	// than the lines it bought.
	Parent    *ParentLines `json:"parent,omitempty"`
	UpdatedAt time.Time    `json:"updated_at"`
}

// ParentLines is a parent account's lines as the runtime counts them: its concurrency, and the burst lines its plan
// options allow.
type ParentLines struct {
	AccountRef
	Concurrency int             `json:"concurrency"`
	Options     json.RawMessage `json:"options,omitempty"`
}

// ResourceState is one budgeted resource's credit state.
type ResourceState struct {
	Resource
	State string `json:"state"`
}

// Notice kinds.
const (
	NoticeCreditState   = "credit_state"   // the account's, or one resource's, credit state changed
	NoticeBudgetWarning = "budget_warning" // a budget's spend crossed one of its warning percentages
	NoticeLimitWarning  = "limit_warning"  // the usage of a metric crossed one of its limit's warning percentages
	NoticeLimitReached  = "limit_reached"  // the usage of a metric reached its limit (a request: went over it)
	// NoticeLimitExhausted: the usage of a metric reached its limit's Max plus its Burst (a request: went over it).
	NoticeLimitExhausted = "limit_exhausted"
	NoticeUsageUnpriced  = "usage_unpriced" // a usage line moved no money: its card has no price for it, or it was refused
	// NoticeUsageWaiting: a call's usage lines have waited an hour for the call's answer or end, which price them.
	NoticeUsageWaiting = "usage_waiting"
	// NoticePartiallyApplied: a usage line took money from some of its payers and was refused for another: Charges
	// names the charges made (published as any charge), Line the line and Reason the refusal. What it did not take is
	// never taken again by the line: a repair is an operator's own operation.
	NoticePartiallyApplied = "partially_applied"
	// NoticeCreditRefused: the engine will never take a credit or withdrawal (CreditID or WithdrawalID): its id was
	// used with other content, its amount is finer than the balances keep, or its decimals are not theirs. Reason
	// says which. The system of record's ledger holds what the balances do not: an operator's to settle.
	NoticeCreditRefused = "credit_refused"
)

// Notice tells an account's owner its credit changed.
type Notice struct {
	V       int    `json:"v"`
	Tenant  string `json:"tenant"`
	Account string `json:"account"`
	Kind    string `json:"kind"`
	// Resource names the resource a resource's state or a resource budget's warning is about.
	Resource  *Resource `json:"resource,omitempty"`
	State     string    `json:"state,omitempty"`
	Available string    `json:"available,omitempty"`
	// Scope, Period, Percent, Budget and Spent describe a budget warning.
	Scope   string  `json:"scope,omitempty"`
	Period  string  `json:"period,omitempty"`
	Percent int     `json:"percent,omitempty"`
	Budget  Decimal `json:"budget,omitempty"`
	Spent   string  `json:"spent,omitempty"`
	// Dimension (the metric), Period, Percent, Limit (its Max), Burst and Used describe a limit's warning, its being
	// reached or exhausted;
	// CallID names the call of a call's limit, Line the line of a request's.
	Limit Decimal `json:"limit,omitempty"`
	Burst Decimal `json:"burst,omitempty"`
	Used  string  `json:"used,omitempty"`
	// Line, Provider, Model, Dimension and Reason describe a usage line no card priced; CallID, Line (the first) and
	// Lines (how many) describe a call's waiting lines.
	CallID    string `json:"call_id,omitempty"`
	Lines     int    `json:"lines,omitempty"`
	Line      string `json:"line,omitempty"`
	Provider  string `json:"provider,omitempty"`
	Model     string `json:"model,omitempty"`
	Dimension string `json:"dimension,omitempty"`
	Reason    string `json:"reason,omitempty"`
	// Charges are the keys of the charges a partially applied line made.
	Charges []string `json:"charges,omitempty"`
	// CreditID or WithdrawalID name what a credit_refused notice is about.
	CreditID     string    `json:"credit_id,omitempty"`
	WithdrawalID string    `json:"withdrawal_id,omitempty"`
	At           time.Time `json:"at"`
}
