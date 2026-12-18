// SPDX-License-Identifier: AGPL-3.0-or-later

// Package holder applies the billing input stream to the rating engine: one active holder at a time, in stream
// order, from the position it stored beside the engine's money writes.
package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"slices"
	"sync"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/telemetry"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// InputSubjects are the stream subjects the holder applies.
const InputSubjects = "billing.in.>"

// Holder applies the billing stream to the engine.
type Holder struct {
	Stream jetstream.Stream
	// AcceptGap lets the holder go on when messages after its applied position are gone from the stream
	// (ErrStreamGap): set by an operator who has looked, never by default
	AcceptGap bool
	Engine    Engine
	Positions Positions
	Parents   Parents
	// Calls joins each call's duration with the models it used.
	Calls CallLines
	// Cards keeps calls' stamps and the sheets their models are priced at.
	Cards Cards
	// Sheets asks the system of record what a card charges for a model.
	Sheets Sheets
	Credit *Credit
	// Conn answers grant requests while this holder holds the lease.
	Conn  *nats.Conn
	Lease *Lease
	Log   *slog.Logger
	// CallTimeout bounds the engine calls of one message.
	CallTimeout time.Duration
	// MaxBackoff bounds the wait between attempts at a message that failed.
	MaxBackoff time.Duration
	// Archive, when set, moves quiet calls' evidence out of Redis and back for a late line.
	Archive *Archiver
	// Fence, when set, is raised to each lease's generation and named on every money and position write (Fence);
	// RedisPositions must share it.
	Fence *Fence
	// Workers is how many payer trees are applied side by side (dispatch.go); 0 is 1. Window bounds the messages
	// read ahead of the stored position; 0 is DefaultWindow.
	Workers int
	Window  int
	// AccountLanes applies each account's messages on its own worker instead of its payer tree's: the children of
	// one parent go side by side (dispatch.accountPlace).
	AccountLanes bool

	// accumulations serializes the lines of one accumulation (state.Accumulations).
	accumulations keyLocks
	// estimates keeps what a card charges a second for each model, for grants of calls not yet answered
	// (state.Estimates).
	estimates rateCache
	// answering are the credit requests being answered, each on its own goroutine: one waiting for its trees never
	// holds back the others (doc 36 § 8.3 R1).
	answering answers
}

// answers are the credit requests being answered; once closed, none more starts.
type answers struct {
	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// start runs answer on its own goroutine unless the answers are closed.
func (a *answers) start(answer func()) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return false
	}
	a.wg.Go(answer)
	return true
}

// open lets answers start again, for a new lease.
func (a *answers) open() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.closed = false
}

// close stops answers from starting and waits for those started.
func (a *answers) close() {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
	a.wg.Wait()
}

// maxAnswering bounds the credit requests answered at once; past it, NATS holds the next ones until one is answered.
const maxAnswering = 1024

// Run waits for the lease, then applies the stream until ctx ends or the lease is lost.
func (h *Holder) Run(ctx context.Context) error {
	rev, err := h.Lease.Acquire(ctx)
	if err != nil {
		return err
	}
	h.Log.Info("lease taken", "holder", h.Lease.Holder, "generation", rev)
	h.forget() // what an earlier lease of this process read may have been changed by another holder since
	runCtx, cancel := context.WithCancelCause(ctx)
	h.estimates.mu.Lock()
	h.estimates.life = runCtx // background price asks end with the run
	h.estimates.mu.Unlock()
	defer cancel(nil)
	kept := make(chan struct{})
	go func() {
		defer close(kept)
		cancel(h.Lease.Keep(runCtx, rev))
	}()
	if h.Fence != nil { // the lease's create revision is its generation: no older holder writes money from now on
		h.Credit.Refence = func(ctx context.Context) error {
			ctx, cancel := context.WithTimeout(ctx, h.CallTimeout)
			defer cancel()
			return h.raiseOwnFence(ctx, h.Fence.gen.Load())
		}
		if err := h.retry(runCtx, h.Log, "raise the fence", func(ctx context.Context) error {
			return h.Fence.Raise(ctx, rev)
		}); err != nil {
			cancel(nil)
			<-kept
			return err
		}
	}
	if err := h.loadCredit(runCtx); err != nil {
		cancel(nil)
		<-kept
		return err
	}
	if h.Archive != nil { // calls kept before the archive came are listed once, as touched now
		if err := h.Archive.Index(runCtx, time.Now()); err != nil {
			cancel(nil)
			<-kept
			return fmt.Errorf("list the calls in Redis for the archive: %w", err)
		}
	}
	if lag, err := h.observeLag(); err != nil {
		h.Log.Warn("the holder's lag is not observed", "error", err)
	} else {
		defer func() { _ = lag.Unregister() }()
	}
	h.answering.open()
	subs, err := h.answerGrants(runCtx)
	if err != nil {
		cancel(nil)
		<-kept
		return err
	}
	defer func() {
		for _, sub := range subs {
			if unsubErr := sub.Unsubscribe(); unsubErr != nil {
				h.Log.Warn("grant subscription not closed", "error", unsubErr)
			}
		}
		cancel(nil)
		h.answering.close() // the requests being answered end with runCtx
	}()
	ticked, swept := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ticked)
		h.tick(runCtx)
	}()
	go func() {
		defer close(swept)
		h.archive(runCtx)
	}()
	for {
		err = h.consume(runCtx)
		if !errors.Is(err, ErrPositionMoved) {
			break
		}
		// Redis came back from a crash without its last writes: the money it lost is charged again from the stream,
		// and the credit states are read again from what it kept.
		h.Log.Warn("applied position moved back, reading the stream again", "error", err)
		h.forget()
		if err = h.loadCredit(runCtx); err != nil {
			break
		}
	}
	cancel(nil)
	<-kept
	<-ticked
	<-swept
	// the lease is lost (Keep ended runCtx with its cause, ctx still running): nothing to release. A holder stopped
	// from outside, for whatever cause (the system of record keeps other decimals), lets its lease go
	if cause := context.Cause(runCtx); cause != nil && !errors.Is(cause, context.Canceled) && ctx.Err() == nil {
		return cause
	}
	releaseCtx, done := context.WithTimeout(context.Background(), h.Lease.TTL/3)
	defer done()
	if relErr := h.Lease.Release(releaseCtx); relErr != nil { // a standby takes over at once
		h.Log.Warn("lease not released", "error", relErr)
	}
	return err
}

// noticesStored waits for the notices a message published (waits, of notices) to be stored, each bounded like an
// outcome's wait; one that is not stored is published again until it is. A notice published twice is told twice.
func (h *Holder) noticesStored(ctx context.Context, log *slog.Logger, waits []Stored, notices []contract.Notice) error {
	for i, w := range waits {
		waitCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
		err := w(waitCtx)
		cancel()
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		n := notices[i]
		log.WarnContext(ctx, "notice not stored, sending it again", "line", n.Line, "error", err)
		if err := h.retry(ctx, log, "store notice", func(ctx context.Context) error {
			return h.Credit.Out.Notify(ctx, n)
		}); err != nil {
			return err
		}
	}
	return nil
}

// handle applies one message (process) and records seq as applied if the stored position is still prev, with the
// message kept as refused when it was. Only ctx ending, the stored position moving (ErrPositionMoved) or the lease
// going to a newer generation (ErrStaleGeneration) stops it.
func (h *Holder) handle(ctx context.Context, prev, seq uint64, subject string, data []byte) error {
	refused, stored, err := h.process(ctx, seq, subject, data)
	if err != nil {
		return err
	}
	if err := stored(ctx); err != nil {
		return err
	}
	log := h.Log.With("seq", seq, "subject", subject)
	if refused != nil {
		return h.retry(ctx, log, "store refused message", func(ctx context.Context) error {
			return h.Positions.Refuse(ctx, prev, *refused)
		})
	}
	return h.retry(ctx, log, "store position", func(ctx context.Context) error {
		return h.Positions.Advance(ctx, prev, seq)
	})
}

// process applies one message, retrying until it is applied or refused; for a refused message it returns what to
// keep of it. It writes no position. The charges and rated records it made are sent, not yet stored: stored waits
// for them, sending them again until they are, and the position must not pass the message before it returned.
func (h *Holder) process(ctx context.Context, seq uint64, subject string, data []byte) (*Refused, Stored, error) {
	msg, err := contract.Decode(subject, data)
	return h.processDecoded(ctx, seq, subject, data, msg, err)
}
func (h *Holder) processDecoded(ctx context.Context, seq uint64, subject string, data []byte, msg any, err error) (*Refused, Stored, error) {
	log := h.Log.With("seq", seq, "subject", subject)
	var sent Stored // the wait for what the last attempt sent
	var sentCharges []contract.Charge
	var sentRated []contract.RatedRecord
	var noticed []Stored // the waits for the notices the last attempt published
	var sentNotices []contract.Notice
	stored := func(ctx context.Context) error {
		if err := h.noticesStored(ctx, log, noticed, sentNotices); err != nil {
			return err
		}
		if sent == nil {
			return nil
		}
		// bounded like every later attempt: an acknowledgement lost without a disconnect never comes, and the
		// stream drops a resend of a stored outcome as a duplicate
		waitCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
		err := sent(waitCtx)
		cancel()
		if err == nil || ctx.Err() != nil {
			return err
		}
		log.WarnContext(ctx, "charges not stored, sending them again", "error", err)
		return h.retry(ctx, log, "store charges", func(ctx context.Context) error {
			again, err := h.Credit.Out.Charged(ctx, seq, sentCharges, sentRated)
			if err != nil {
				return err
			}
			return again(ctx)
		})
	}
	send := func(ctx context.Context, cs []contract.Charge, rated []contract.RatedRecord) error {
		s, err := h.Credit.Out.Charged(ctx, seq, cs, rated)
		if err != nil {
			return err
		}
		sent, sentCharges, sentRated = s, cs, rated
		return nil
	}
	// tellRefused tells the system of record of a credit or withdrawal the engine will never take: its ledger holds
	// what the balances do not
	tellRefused := func(ctx context.Context, n contract.Notice) error {
		w, err := h.Credit.Out.NotifyAsync(ctx, n)
		if err != nil {
			return fmt.Errorf("publish refused credit: %w", err)
		}
		noticed, sentNotices = append(noticed[:0], w), append(sentNotices[:0], n)
		return nil
	}
	var taken []string // the charges a refused message made before its refusal
	refuse := func(reason error) (*Refused, Stored, error) {
		outcome := OutcomeRefused
		if len(taken) > 0 {
			outcome = OutcomePartiallyApplied
		}
		log.ErrorContext(ctx, "message refused", "error", reason, "outcome", outcome, "charges", len(taken))
		messages.Add(ctx, 1, metric.WithAttributes(attribute.String("result", outcome)))
		return &Refused{Seq: seq, Subject: subject, Data: string(data), Reason: reason.Error(), Outcome: outcome,
			Charges: taken, At: time.Now().UTC()}, stored, nil
	}
	if errors.Is(err, contract.ErrInvalid) {
		return refuse(err)
	}
	var refused error
	if err := h.retry(ctx, log, "apply", func(ctx context.Context) error {
		if err != nil { // a newer contract version: wait for a holder that reads it
			return err
		}
		if c, ok := msg.(*contract.Credit); ok {
			refused = nil
			fill, err := applyCredit(ctx, h.engine(), c, time.Now().UTC())
			if errors.Is(err, errRefused) { // the engine will never take it: kept as refused, the position moves
				refused = err
				return tellRefused(ctx, contract.Notice{V: contract.Version, Tenant: c.Tenant, Account: c.Account,
					Kind: contract.NoticeCreditRefused, CreditID: c.CreditID, Reason: err.Error(), At: time.Now().UTC()})
			}
			if err != nil {
				return err
			}
			if fill != nil {
				if err := h.Credit.Out.Filled(ctx, *fill); err != nil {
					return fmt.Errorf("publish fill %s: %w", fill.Key, err)
				}
			}
			return h.credit(ctx, msg, nil, nil)
		}
		if d, ok := msg.(*contract.Decision); ok && h.Credit.HoldsDecision(d) { // as every decision while Redis keeps its writes
			return nil
		}
		call := callOf(msg)
		if h.Archive != nil && call != "" {
			if restored, err := h.Archive.Restore(ctx, call, time.Now()); err != nil {
				return err
			} else if restored {
				log.InfoContext(ctx, "archived call brought back", "call", call)
			}
		}
		if d, ok := msg.(*contract.Decision); ok {
			refused = nil
			done, err := h.Credit.OnDecision(ctx, d)
			for _, seq := range done.conflicts {
				log.ErrorContext(ctx, "journaled grant answered otherwise in the store, the stored answer stands",
					"call", d.CallID, "seq", seq, "error", ErrGrantReused)
			}
			if done.restored {
				log.WarnContext(ctx, "decision brought back from the journal", "call", d.CallID)
			}
			if done.lines != nil {
				h.lines(ctx, "claimed again", d.CallID, done.claim)
			}
			if errors.Is(err, errRefused) {
				refused = err
				return nil
			}
			return err
		}
		st := h.state()
		if at := storedAt(ctx); !at.IsZero() {
			// a line is applied at the time the stream stored its message, not the clock's: applied again (a replay
			// after Redis lost its last writes, a restored snapshot) it keeps the same time, period and cycle
			st.Now = func() time.Time { return at }
		}
		var unpriced []contract.Notice
		var released []contract.Usage
		var made []contract.Charge
		var waits bool
		st.Unpriced, st.Released, st.Waits, st.Taken = &unpriced, &released, &waits, &made
		st.Money = Debited{}
		refused, taken, sent = nil, nil, nil // what an earlier attempt found is found again
		// the rated records are the holder's, published in each message's outcome: the engine keeps none of an
		// amount debit
		rated := &ratedEngine{Engine: h.engine()}
		eng, records := Engine(rated), rated.taken
		charges, applyErr := apply(ctx, eng, st, msg)
		if errors.Is(applyErr, errRefused) {
			refused = applyErr
			if w, ok := msg.(*contract.Withdrawal); ok {
				if err := tellRefused(ctx, contract.Notice{V: contract.Version, Tenant: w.Tenant, Account: w.Account,
					Kind: contract.NoticeCreditRefused, WithdrawalID: w.WithdrawalID, Reason: applyErr.Error(),
					At: time.Now().UTC()}); err != nil {
					return err
				}
			}
			if !st.tookMoney(0) { // rated only: nothing moved, a plain refusal; what was rated is kept
				return send(ctx, nil, records())
			}
			// money already taken is published like any charge and the refusal told; the message is then kept
			// with its outcome and the position moves. A replay asks the engine again: the charges made are
			// answered from their money records and the refusal comes again, as nothing later in the stream ran
			if u, ok := msg.(*contract.Usage); ok {
				unpriced = append(unpriced, partiallyApplied(u, made, applyErr, time.Now().UTC()))
			}
			for _, c := range made {
				taken = append(taken, c.Key)
			}
			charges = made
		} else if applyErr != nil {
			return applyErr
		}
		if h.Archive != nil && call != "" {
			if err := h.Archive.Touch(ctx, call, time.Now()); err != nil {
				return fmt.Errorf("list the call %s as busy: %w", call, err)
			}
		}
		if err := send(ctx, charges, records()); err != nil {
			return err
		}
		if err := h.Credit.OnCharge(ctx, charges...); err != nil {
			return fmt.Errorf("count the charges against budgets: %w", err)
		}
		// told without waiting, like the outcome: stored waits for them before the position passes the message
		noticed, sentNotices = noticed[:0], sentNotices[:0]
		for _, n := range unpriced {
			w, err := h.Credit.Out.NotifyAsync(ctx, n)
			if err != nil {
				return fmt.Errorf("publish unpriced line %s: %w", n.Line, err)
			}
			noticed, sentNotices = append(noticed, w), append(sentNotices, n)
		}
		if waits { // the credit states hear of the line once its call's answer or end applies it
			return nil
		}
		// the answer first, then the lines it released: a released duration line settles the answered call
		if err := h.credit(ctx, msg, charges, st.Money); err != nil {
			return err
		}
		for i := range released {
			if err := h.credit(ctx, &released[i], charges, st.Money); err != nil {
				return err
			}
		}
		if len(released) > 0 {
			callID := released[0].CallID
			if err := h.Calls.Release(ctx, callID, released); err != nil {
				return fmt.Errorf("let the waiting lines of call %s go: %w", callID, err)
			}
		}
		return nil
	}); err != nil {
		return nil, nil, err
	}
	if refused != nil {
		return refuse(refused)
	}
	messages.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "applied")))
	return nil, stored, nil
}

// observeLag reports how far the holder is behind its stream: the messages stored past its applied position.
func (h *Holder) observeLag() (metric.Registration, error) {
	if h.Stream == nil {
		return nil, errors.New("no stream")
	}
	m := telemetry.Meter()
	lag, err := m.Int64ObservableGauge("billing.holder.lag",
		metric.WithDescription("Billing stream messages stored past the holder's applied position."),
		metric.WithUnit("{message}"))
	if err != nil {
		return nil, err
	}
	return m.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		applied, err := h.Positions.Applied(ctx)
		if err != nil {
			return err
		}
		info, err := h.Stream.Info(ctx)
		if err != nil {
			return err
		}
		behind := int64(0)
		if last := info.State.LastSeq; last > applied {
			behind = int64(last - applied)
		}
		o.ObserveInt64(lag, behind)
		return nil
	}, lag)
}

var (
	// messages counts the stream's messages by result: applied or refused.
	messages, _ = telemetry.Meter().Int64Counter("billing.holder.messages",
		metric.WithDescription("Billing stream messages, by result: applied or refused."), metric.WithUnit("{message}"))
	// unreadableCalls counts the running calls left out of a load: their records could not be read (loadCredit).
	unreadableCalls, _ = telemetry.Meter().Int64Counter("billing.holder.calls.unreadable",
		metric.WithDescription("Running calls left out when the holder loaded them: their records could not be read."),
		metric.WithUnit("{call}"))
	// barriers counts the messages applied alone, after everything before them (dispatch.go).
	barriers, _ = telemetry.Meter().Int64Counter("billing.holder.barriers",
		metric.WithDescription("Billing stream messages applied alone: their payer trees are on different workers or unknown."),
		metric.WithUnit("{message}"))
	// answerBuckets are the holder's durations' bounds, in seconds: its answers take a few milliseconds, which the SDK's
	// default bounds (0, 5, 10, ... 10000) put in one bucket, so every quantile read as seconds
	answerBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	// applyTime is how long a message took to apply, its retries included.
	applyTime, _ = telemetry.Meter().Float64Histogram("billing.holder.apply.duration",
		metric.WithDescription("Time to apply one stream message, retries included."), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(answerBuckets...))
	// archived counts the calls whose evidence moved to the archive.
	archived, _ = telemetry.Meter().Int64Counter("billing.holder.calls.archived",
		metric.WithDescription("Calls whose evidence moved from Redis to the archive."), metric.WithUnit("{call}"))
	// grants counts grant requests by result: granted, refused or unanswered.
	grants, _ = telemetry.Meter().Int64Counter("billing.holder.grants",
		metric.WithDescription("Grant requests, by result: granted, refused or unanswered."),
		metric.WithUnit("{request}"))
	// authorizeds counts Authorize requests by result: authorized, refused or unanswered.
	authorizeds, _ = telemetry.Meter().Int64Counter("billing.holder.authorizations",
		metric.WithDescription("Authorize requests, by result: authorized, refused or unanswered."),
		metric.WithUnit("{request}"))
	// grantTime and authorizeTime are how long a grant or Authorize request took to answer, by result.
	grantTime, _ = telemetry.Meter().Float64Histogram("billing.holder.grant.duration",
		metric.WithDescription("Time from a grant request's arrival to its answer, by result."), metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(answerBuckets...))
	authorizeTime, _ = telemetry.Meter().Float64Histogram("billing.holder.authorize.duration",
		metric.WithDescription("Time from an Authorize request's arrival to its answer, by result."),
		metric.WithUnit("s"), metric.WithExplicitBucketBoundaries(answerBuckets...))
	// unsettled counts the answered calls let go before their duration line was charged (CreditConfig.SettleGrace).
	unsettled, _ = telemetry.Meter().Int64Counter("billing.holder.calls.unsettled",
		metric.WithDescription("Answered calls whose estimate stopped counting before their duration line was charged."),
		metric.WithUnit("{call}"))
)

// state is what applying a message reads and keeps beside the engine.
// engine is the engine the holder writes money through: fenced when the holder has a fence.
func (h *Holder) engine() Engine {
	if h.Fence == nil {
		return h.Engine
	}
	return fencedEngine{Engine: h.Engine, fence: h.Fence}
}

func (h *Holder) state() state {
	return state{Parents: h.Parents, Settings: h.Credit, Calls: h.Calls, Cards: h.Cards, Sheets: h.Sheets,
		Limits: h.Credit, Log: h.Log, Now: time.Now,
		Accumulations: &h.accumulations, Estimates: &h.estimates}
}

// lines logs what renewing or letting go of a session's lines failed with: a renewal failed leaves the lines to
// lapse at the end of their lease, a release failed at the end of their lease, so applying the message goes on.
func (h *Holder) lines(ctx context.Context, what, callID string, err error) {
	if err != nil {
		h.Log.WarnContext(ctx, "session lines not "+what, "call", callID, "error", err)
	}
}

// credit tells the credit states what msg changed; charges are the charges applying it made.
// debited is what the message's debits left accounts with (state.Money); nil reads every balance from the engine.
func (h *Holder) credit(ctx context.Context, msg any, charges []contract.Charge, debited Debited) error {
	switch m := msg.(type) {
	case *contract.Usage:
		if m.Dimension == contract.DimensionCallSeconds { // the call is over: its lines go, its estimate settles
			h.lines(ctx, "let go", m.CallID, h.Credit.Finish(ctx, m.CallID))
			if err := h.Credit.OnSettled(ctx, m.CallID, debited); err != nil {
				return err
			}
		}
		// the credit states follow the money: the line's own account, and whichever accounts its charges took money
		// from (the parent stamped on the call, not the account's parent of today)
		refs := []contract.AccountRef{{Tenant: m.Tenant, Account: m.Account}}
		for _, c := range charges {
			ref := contract.AccountRef{Tenant: c.Tenant, Account: c.Account}
			if c.Billed && c.LineID == m.LineID && !slices.Contains(refs, ref) {
				refs = append(refs, ref)
			}
		}
		if m.CallID != "" && m.Dimension != contract.DimensionCallSeconds { // a sign of the session
			h.lines(ctx, "renew", m.CallID, h.Credit.Renew(ctx, m.CallID, time.Now()))
		}
		for i, ref := range refs {
			known := debited
			if i > 0 && h.AccountLanes && debited != nil {
				// another account's balance as this message's debit left it may be older than one a message of
				// another worker told already: it is read from the engine instead
				known = nil // OnMoney reads just ref, nil forces a fresh balance
			}
			if err := h.Credit.OnMoney(ctx, ref, known); err != nil {
				return err
			}
		}
		return nil
	case *contract.Credit:
		return h.Credit.OnMoney(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account}, nil)
	case *contract.Withdrawal: // money taken outside a line: the account's money is read again
		return h.Credit.OnMoney(ctx, contract.AccountRef{Tenant: m.Tenant, Account: m.Account}, nil)
	case *contract.Account:
		return h.Credit.OnAccount(ctx, m)
	case *contract.CallAnswered:
		if err := h.Credit.OnAnswered(ctx, m); err != nil {
			return err
		}
		h.lines(ctx, "renew", m.CallID, h.Credit.Renew(ctx, m.CallID, time.Now())) // its session lease starts
	case *contract.CallEnded:
		h.lines(ctx, "let go", m.CallID, h.Credit.Finish(ctx, m.CallID))
		if err := h.Credit.OnEnded(ctx, m); err != nil {
			return err
		}
		// the call's holds were refunded: the accounts they came from are read again
		for ref := range debited {
			if err := h.Credit.OnMoney(ctx, ref, Debited{ref: nil}); err != nil {
				return err
			}
		}
	}
	return nil
}

// loadCredit reads the credit states back. Calls whose records cannot be read are logged and counted, and the holder
// goes on with the others: one bad record never stops every account's billing. Their accounts are held without them
// until someone looks into the copies kept aside.
func (h *Holder) loadCredit(ctx context.Context) error {
	err := h.Credit.Load(ctx)
	var unreadable *UnreadableCalls
	if errors.As(err, &unreadable) {
		h.Log.ErrorContext(ctx, "running calls unreadable, loaded without them", "calls", unreadable.IDs,
			"error", errors.Join(unreadable.Errs...))
		unreadableCalls.Add(ctx, int64(len(unreadable.IDs)))
		return nil
	}
	return err
}

// forget drops what the holder kept in memory from Redis, once Redis came back without its last writes.
func (h *Holder) forget() {
	for _, s := range []any{h.Parents, h.Credit.Parents, h.Cards, h.Calls, h.Credit.Store} {
		if f, ok := s.(forgetter); ok {
			f.Forget()
		}
	}
	if h.Archive != nil {
		h.Archive.recent.clear()
	}
}

// grant answers a grant request. A call the credit holds already is granted at the rate it holds, and a repeat gets
// the reply it got: neither is priced again. Only a call's first grant asks its cards (stampGrant): when the credit
// does not hold the call when it is asked, even one it dropped meanwhile.
func grant(ctx context.Context, eng Engine, st state, c *Credit, req *contract.GrantRequest,
	now time.Time,
) (contract.GrantReply, error) {
	return grantWith(ctx, eng, st, c, req, now, grantOpts{})
}

// grantWith is grant with what the one asking knows already (grantOpts).
func grantWith(ctx context.Context, eng Engine, st state, c *Credit, req *contract.GrantRequest,
	now time.Time, o grantOpts,
) (contract.GrantReply, error) {
	reply, err := c.grant(ctx, req, now, o)
	if !errors.Is(err, errNotHeld) {
		return reply, err
	}
	s, err := stampGrant(ctx, eng, st, req, o.burst)
	if errors.Is(err, errRefused) {
		return contract.GrantReply{V: contract.Version, Refused: contract.RefusedInvalid}, nil
	} else if err != nil {
		return contract.GrantReply{V: contract.Version}, err
	}
	o.unheld, o.stamp = true, &s
	return c.grant(ctx, req, now, o)
}

// answerGrants answers grant requests and reports, reservations and releases, until the subscriptions are closed.
func (h *Holder) answerGrants(ctx context.Context) ([]*nats.Subscription, error) {
	slots := make(chan struct{}, maxAnswering)
	// apart answers each request on its own goroutine: NATS calls a subscription's handler for one message at a time
	apart := func(handle nats.MsgHandler) nats.MsgHandler {
		return func(m *nats.Msg) {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			if !h.answering.start(func() {
				defer func() { <-slots }()
				handle(m)
			}) {
				<-slots // closed: no answer, the caller asks again
			}
		}
	}
	grantSub, err := h.Conn.Subscribe(contract.SubjectGrant, apart(func(m *nats.Msg) {
		ctx, span := telemetry.Received(ctx, "grant", m.Header)
		defer span.End()
		start := time.Now()
		reply := contract.GrantReply{V: contract.Version}
		req, err := contract.DecodeGrantRequest(m.Data)
		if err != nil { // a request that cannot be read never will be: say so rather than leave the caller waiting
			h.Log.WarnContext(ctx, "grant request refused", "error", err)
			reply.Refused, err = contract.RefusedInvalid, nil
		}
		// answered at once from the records the holder has: usage still queued is applied as it comes, and an
		// account crossing its low threshold is what moves its calls to grants
		if err == nil && reply.Refused == "" {
			callCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
			reply, err = grant(callCtx, h.Engine, h.state(), h.Credit, req, time.Now())
			if err == nil && reply.Refused == "" { // a sign of the session
				h.lines(ctx, "renew", req.CallID, h.Credit.Renew(callCtx, req.CallID, time.Now()))
			}
			cancel()
		}
		if err != nil {
			telemetry.Fail(span, err)
			h.Log.ErrorContext(ctx, "grant request failed", "error", err)
			if reply.GrantedSeconds == 0 && reply.Refused == "" {
				grants.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "unanswered")))
				grantTime.Record(ctx, time.Since(start).Seconds(),
					metric.WithAttributes(attribute.String("result", "unanswered")))
				return // no answer: the caller retries the same request
			}
		}
		result := "granted"
		if reply.Refused != "" {
			result = "refused"
		}
		grants.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
		h.respond(m, reply)
		grantTime.Record(ctx, time.Since(start).Seconds(), metric.WithAttributes(attribute.String("result", result)))
	}))
	if err != nil {
		return nil, fmt.Errorf("answer grants: %w", err)
	}
	authorizations, err := h.Conn.Subscribe(contract.SubjectAuthorize, apart(func(m *nats.Msg) {
		ctx, span := telemetry.Received(ctx, "authorize", m.Header)
		defer span.End()
		start := time.Now()
		reply := contract.AuthorizeReply{GrantReply: contract.GrantReply{V: contract.Version}}
		req, err := contract.DecodeGrantRequest(m.Data)
		if err != nil {
			h.Log.WarnContext(ctx, "authorize request refused", "error", err)
			reply.Refused, err = contract.RefusedInvalid, nil
		}
		if err == nil && reply.Refused == "" {
			if h.Credit.Lines == nil {
				reply.Refused, err = contract.RefusedLinesUnconfigured, errors.New("lines are not counted by this holder")
			} else {
				callCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
				reply, err = authorize(callCtx, h.Engine, h.state(), h.Credit, req, time.Now())
				cancel()
			}
		}
		if err != nil {
			telemetry.Fail(span, err)
			h.Log.ErrorContext(ctx, "authorize request failed", "error", err)
			if reply.Refused == "" {
				authorizeds.Add(ctx, 1, metric.WithAttributes(attribute.String("result", "unanswered")))
				authorizeTime.Record(ctx, time.Since(start).Seconds(),
					metric.WithAttributes(attribute.String("result", "unanswered")))
				return // no answer: the caller asks again, and the authorization carries on
			}
		}
		result := "authorized"
		if reply.Refused != "" {
			result = "refused"
		}
		authorizeds.Add(ctx, 1, metric.WithAttributes(attribute.String("result", result)))
		h.respond(m, reply)
		authorizeTime.Record(ctx, time.Since(start).Seconds(),
			metric.WithAttributes(attribute.String("result", result)))
	}))
	if err != nil {
		return nil, errors.Join(fmt.Errorf("answer authorizations: %w", err), grantSub.Unsubscribe())
	}
	reports, err := h.Conn.Subscribe(contract.SubjectGrantReport, apart(func(m *nats.Msg) {
		ctx, span := telemetry.Received(ctx, "grant report", m.Header)
		defer span.End()
		rep, err := contract.DecodeGrantReport(m.Data)
		if err == nil {
			callCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
			err = h.Credit.Report(callCtx, rep, time.Now())
			cancel()
		}
		if errors.Is(err, contract.ErrInvalid) || errors.Is(err, contract.ErrUnknownVersion) {
			// a report that cannot be read never will be: say so rather than leave the sender to time out
			h.Log.Warn("grant report refused", "error", err)
			h.respond(m, map[string]any{"v": contract.Version, "ok": false, "error": err.Error()})
			return
		}
		if err != nil {
			h.Log.Error("grant report failed", "error", err)
			return // no answer: the sender may send it again
		}
		h.respond(m, map[string]any{"v": contract.Version, "ok": true})
	}))
	if err != nil {
		return nil, errors.Join(fmt.Errorf("answer grant reports: %w", err), grantSub.Unsubscribe(),
			authorizations.Unsubscribe())
	}
	reserves, err := h.Conn.Subscribe(contract.SubjectReserve, apart(func(m *nats.Msg) {
		ctx, span := telemetry.Received(ctx, "reserve", m.Header)
		defer span.End()
		req, err := contract.DecodeReserveRequest(m.Data)
		if err != nil {
			h.respond(m, contract.ReserveReply{V: contract.Version, Refused: contract.RefusedInvalid})
			return
		}
		callCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
		reply, err := h.Credit.Reserve(callCtx, req, time.Now())
		cancel()
		if err != nil {
			telemetry.Fail(span, err)
			h.Log.ErrorContext(ctx, "reservation failed", "error", err)
			return // no answer: the caller asks again with the same id
		}
		h.respond(m, reply)
	}))
	if err != nil {
		return nil, errors.Join(fmt.Errorf("answer reservations: %w", err), grantSub.Unsubscribe(),
			authorizations.Unsubscribe(), reports.Unsubscribe())
	}
	releases, err := h.Conn.Subscribe(contract.SubjectRelease, apart(func(m *nats.Msg) {
		ctx, span := telemetry.Received(ctx, "release", m.Header)
		defer span.End()
		req, err := contract.DecodeReleaseRequest(m.Data)
		if err != nil {
			h.respond(m, map[string]any{"v": contract.Version, "ok": false, "error": err.Error()})
			return
		}
		callCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
		err = h.Credit.Release(callCtx, req)
		cancel()
		if err != nil {
			telemetry.Fail(span, err)
			h.Log.ErrorContext(ctx, "release failed", "error", err)
			return // no answer: the caller may send it again
		}
		h.respond(m, map[string]any{"v": contract.Version, "ok": true})
	}))
	if err != nil {
		return nil, errors.Join(fmt.Errorf("answer releases: %w", err), grantSub.Unsubscribe(),
			authorizations.Unsubscribe(), reports.Unsubscribe(), reserves.Unsubscribe())
	}
	return []*nats.Subscription{grantSub, authorizations, reports, reserves, releases}, nil
}

func (h *Holder) respond(m *nats.Msg, body any) {
	data, err := json.Marshal(body)
	if err == nil {
		err = m.Respond(data)
	}
	if err != nil {
		h.Log.Warn("reply not sent", "subject", m.Subject, "error", err)
	}
}

// tick sleeps until the earliest deadline and handles what is due, until ctx ends: the credit's (Credit.Tick) and the
// notice of lines waiting for their call's answer. One timer waits for the earliest of them;
// the credit wakes it when one of its deadlines comes earlier (Credit.Wake).
func (h *Holder) tick(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var waitDue time.Time // zero: due at start
	for {
		now := time.Now()
		next := earliest(h.Credit.Next(), waitDue)
		if waitDue.IsZero() {
			next = now
		}
		timer.Reset(max(next.Sub(now), 0))
		select {
		case <-ctx.Done():
			return
		case <-h.Credit.Wake():
			timer.Stop() // since Go 1.23 a stopped timer's channel holds no stale value
			continue
		case <-timer.C:
		}
		now = time.Now()
		tickCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
		if due := h.Credit.Next(); !due.IsZero() && !due.After(now) {
			if err := h.Credit.Tick(tickCtx, now); err != nil {
				h.Log.Error("credit check failed", "error", err)
			}
		}
		if !now.Before(waitDue) {
			var err error
			if waitDue, err = h.noticeWaiting(tickCtx, now); err != nil {
				h.Log.Error("waiting lines not told", "error", err)
			}
		}
		cancel()
	}
}

// archive sweeps quiet calls into the archive when the next is due (Archiver.Sweep), on its own: its reads and the
// archive's writes hold back no message.
func (h *Holder) archive(ctx context.Context) {
	if h.Archive == nil {
		return
	}
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-timer.C:
			timer.Reset(max(time.Until(h.sweep(ctx, now)), 0))
		}
	}
}

// leaseRetry is how long a sweep waits while the lease is not this holder's.
const leaseRetry = 10 * time.Second

// sweep archives the calls quiet for the archive window, between messages, and returns when it is due again.
func (h *Holder) sweep(ctx context.Context, now time.Time) time.Time {
	sweepCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
	defer cancel()
	if h.Lease != nil { // a holder whose lease another took moves no call out of Redis
		if owns, err := h.Lease.Owns(sweepCtx); err != nil || !owns {
			h.Log.Warn("calls not archived: the lease is not this holder's", "error", err)
			return now.Add(leaseRetry)
		}
	}
	moved, next, err := h.Archive.Sweep(sweepCtx, now)
	if err != nil {
		h.Log.Error("calls not archived", "error", err)
	}
	if moved > 0 {
		archived.Add(sweepCtx, int64(moved))
	}
	return next
}

func (h *Holder) retry(ctx context.Context, log *slog.Logger, what string, do func(context.Context) error) error {
	wait := 100 * time.Millisecond
	for {
		callCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
		err := do(callCtx)
		cancel()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if errors.Is(err, ErrPositionMoved) { // retrying cannot help: the stream is read again from the stored position
			return err
		}
		if fenced(err) && h.Fence != nil {
			// the fence holds another generation: an older one after Redis lost writes (raise it again and retry),
			// or a newer one, as another holder took the lease (stop)
			gen := h.Fence.gen.Load()
			raiseCtx, cancel := context.WithTimeout(ctx, h.CallTimeout)
			raiseErr := h.raiseOwnFence(raiseCtx, gen)
			cancel()
			if errors.Is(raiseErr, ErrLeaseLost) {
				return raiseErr
			}
			if errors.Is(raiseErr, ErrStaleGeneration) {
				return raiseErr
			}
			log.Warn(what+" fenced, fence raised again", "generation", gen, "error", raiseErr)
		}
		if errors.Is(err, ErrStaleGeneration) {
			return err
		}
		log.Error(what+" failed, retrying", "error", err, "in", wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait = min(2*wait, h.MaxBackoff)
	}
}

// raiseOwnFence raises the fence to gen again, after Redis lost it, only while the lease is still this holder's: a
// holder whose lease another took since must not put the fence back below the new holder's generation.
func (h *Holder) raiseOwnFence(ctx context.Context, gen uint64) error {
	if h.Lease != nil {
		owns, err := h.Lease.Owns(ctx)
		if err != nil {
			return err
		}
		if !owns {
			return fmt.Errorf("%w: not raising the fence of generation %d", ErrLeaseLost, gen)
		}
	}
	return h.Fence.Raise(ctx, gen)
}

// waitingNoticeAfter is how long a call's lines wait for its answer or end before its owner is told.
const waitingNoticeAfter = time.Hour

// noticeWaiting tells the owners of calls whose lines have waited waitingNoticeAfter for the call's answer or end:
// the lines are not priced at a guessed time, so they move no money until one comes. Each call is told once. It
// returns when the next notice is due: the earliest call still waiting, or a line that begins waiting from now.
func (h *Holder) noticeWaiting(ctx context.Context, now time.Time) (time.Time, error) {
	retry := now.Add(retryAfter)
	calls, err := h.Calls.Waiting(ctx, now.Add(-waitingNoticeAfter))
	if err != nil {
		return retry, fmt.Errorf("read the calls with waiting lines: %w", err)
	}
	for _, callID := range calls {
		lines, err := h.Calls.Pending(ctx, callID)
		if err != nil {
			return retry, fmt.Errorf("read the waiting lines of call %s: %w", callID, err)
		}
		if len(lines) > 0 {
			first := lines[0]
			if err := h.Credit.Out.Notify(ctx, contract.Notice{V: contract.Version, Tenant: first.Tenant,
				Account: first.Account, Kind: contract.NoticeUsageWaiting, CallID: callID, Line: first.LineID,
				Lines: len(lines), At: now.UTC(), Reason: "no call.answered or call.ended for call " + callID +
					": its lines wait to be priced at its answer"}); err != nil {
				return retry, fmt.Errorf("publish waiting lines of call %s: %w", callID, err)
			}
		}
		if err := h.Calls.Noticed(ctx, callID); err != nil {
			return retry, fmt.Errorf("record the notice of call %s: %w", callID, err)
		}
	}
	next := now.Add(waitingNoticeAfter)
	first, ok, err := h.Calls.FirstWaiting(ctx)
	if err != nil {
		return retry, fmt.Errorf("read the first call with waiting lines: %w", err)
	}
	if ok {
		next = earliest(next, first.Add(waitingNoticeAfter+time.Second))
	}
	return next, nil
}

type storedAtKey struct{}

// withStoredAt carries when the stream stored the message being applied.
func withStoredAt(ctx context.Context, at time.Time) context.Context {
	if at.IsZero() {
		return ctx
	}
	return context.WithValue(ctx, storedAtKey{}, at.UTC())
}

// storedAt is when the stream stored the message being applied; zero when not known.
func storedAt(ctx context.Context) time.Time {
	at, _ := ctx.Value(storedAtKey{}).(time.Time)
	return at
}
