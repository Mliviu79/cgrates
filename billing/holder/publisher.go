// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/telemetry"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel/metric"
)

// Subjects the holder publishes on.
const (
	// NoticeSubject carries credit-state changes and budget warnings, for the owners' notices.
	NoticeSubject = contract.SubjectNotice
	// callCommandPrefix and the call id make a running call's billing command subject. It is apart from the
	// call's other commands, which carry their sender's signature.
	callCommandPrefix = "billing.call."
)

// NATSPublisher writes entitlements to a key-value bucket keyed tenant.account and publishes notices and call
// commands.
type NATSPublisher struct {
	Conn         *nats.Conn
	JS           jetstream.JetStream
	Entitlements jetstream.KeyValue

	// Lanes is how many group commits run side by side (at least one): each worker's outcomes go to its own lane
	// (OutcomeLane), so a commit holds one worker's outcomes, in its order.
	Lanes int

	queueOnce sync.Once
	outcomes  []chan queuedOutcome // per lane, the outcomes waiting for RunOutcomes to commit them
}

// CallCommand is the message sent to a running call; Account is the call's account (of the subject's tenant), so a
// reader limited to some accounts passes on only theirs.
type CallCommand struct {
	V       int    `json:"v"`
	Account string `json:"account"`
	Cmd     string `json:"cmd"`
	Reason  string `json:"reason"`
}

// Entitle implements Publisher.
func (p *NATSPublisher) Entitle(ctx context.Context, e contract.Entitlement) error {
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	_, err = p.Entitlements.Put(ctx, e.Tenant+"."+e.Account, b)
	return err
}

// Notify implements Publisher: notices go to a stream, so none is lost while their reader is down.
func (p *NATSPublisher) Notify(ctx context.Context, n contract.Notice) error {
	b, err := json.Marshal(n)
	if err != nil {
		return err
	}
	_, err = p.JS.PublishMsg(ctx, traced(ctx, NoticeSubject, b))
	return err
}

// noticeID is the stream message id of a notice told once per thing it is about: a refused credit or withdrawal is
// told again each time its message is applied again (a retry, a replay), and the stream keeps it once within its
// duplicate window; billing-api marks it once whatever comes. Other notices have none.
func noticeID(n contract.Notice) string {
	if n.Kind != contract.NoticeCreditRefused {
		return ""
	}
	if n.CreditID != "" {
		return "notice/credit_refused/" + n.Tenant + "/credit/" + n.CreditID
	}
	return "notice/credit_refused/" + n.Tenant + "/withdrawal/" + n.WithdrawalID
}

// NotifyAsync implements Publisher.
func (p *NATSPublisher) NotifyAsync(ctx context.Context, n contract.Notice) (Stored, error) {
	b, err := json.Marshal(n)
	if err != nil {
		return nil, err
	}
	msg := traced(ctx, NoticeSubject, b)
	if id := noticeID(n); id != "" {
		msg.Header.Set(jetstream.MsgIDHeader, id)
	}
	ack, err := p.JS.PublishMsgAsync(msg)
	if err != nil {
		return nil, fmt.Errorf("publish notice: %w", err)
	}
	return func(ctx context.Context) error {
		select {
		case <-ack.Ok():
			return nil
		case err := <-ack.Err():
			return fmt.Errorf("publish notice: %w", err)
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

// Journal implements Journal: the decision goes on the input stream with an id of its content, so a decision sent
// again (a write retried) is kept once within the stream's duplicate window.
func (p *NATSPublisher) Journal(ctx context.Context, d contract.Decision) (Stored, error) {
	b, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	msg := traced(ctx, contract.SubjectDecision, b)
	sum := sha256.Sum256(b)
	msg.Header.Set(jetstream.MsgIDHeader, "decision/"+d.Tenant+"/"+d.CallID+"/"+hex.EncodeToString(sum[:16]))
	ack, err := p.JS.PublishMsgAsync(msg)
	if err != nil {
		return nil, fmt.Errorf("publish decision: %w", err)
	}
	return func(ctx context.Context) error {
		select {
		case <-ack.Ok():
			return nil
		case err := <-ack.Err():
			return fmt.Errorf("publish decision: %w", err)
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

// Charged implements Publisher: a message's charges and rated records are its outcome (contract.Outcome), stored in
// the next group commit (RunOutcomes); the Stored it returns waits until that commit is acknowledged, so the holder
// may apply the next messages meanwhile. It waits while OutcomeQueue outcomes are queued: the holder applies no
// further ahead of what is stored. A message that made neither publishes nothing.
func (p *NATSPublisher) Charged(ctx context.Context, seq uint64, cs []contract.Charge,
	rated []contract.RatedRecord) (Stored, error) {
	if len(cs) == 0 && len(rated) == 0 {
		return func(context.Context) error { return nil }, nil
	}
	b, err := outcomeJSON(contract.Outcome{V: contract.Version, Seq: seq, Charges: cs, Rated: rated})
	if err != nil {
		return nil, err
	}
	o := queuedOutcome{seq: seq, data: b, done: make(chan error, 1)}
	select {
	case p.outcomeQueue(laneOf(ctx)) <- o:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return func(ctx context.Context) error {
		select {
		case err := <-o.done:
			if err != nil {
				o.done <- err // a later wait for the same outcome is told the same
				return fmt.Errorf("publish outcome %d: %w", seq, err)
			}
			o.done <- nil
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

// outcomeJSON is json.Marshal(o), byte for byte, with the rated records' data, already JSON as the holder made it,
// written in as it is: encoding/json would scan and compact each record again.
func outcomeJSON(o contract.Outcome) ([]byte, error) {
	rated := o.Rated
	o.Rated = nil
	b, err := json.Marshal(o)
	if err != nil || len(rated) == 0 {
		return b, err
	}
	b = append(b[:len(b)-1], `,"rated":[`...)
	for i, r := range rated {
		if i > 0 {
			b = append(b, ',')
		}
		id, err := json.Marshal(r.ID)
		if err != nil {
			return nil, err
		}
		b = append(b, `{"id":`...)
		b = append(b, id...)
		b = append(b, `,"data":`...)
		if r.Data == nil {
			b = append(b, "null"...)
		} else {
			b = append(b, r.Data...)
		}
		b = append(b, '}')
	}
	return append(b, "]}"...), nil
}

// Group commit of outcomes. With every write synced to disk the stream stores one message per disk sync, so one
// message per outcome holds the holder to the disk's sync rate. RunOutcomes instead keeps at most
// OutcomesInFlight messages unacknowledged and sends, as soon as one is acknowledged, everything queued since as one
// message: no timer, no minimum batch. Under light load each message holds one outcome and is stored as soon as
// before; under load an outcome waits at most for the commit in flight and its own.
const (
	// OutcomeQueue is how many outcomes may wait for a commit; a full queue holds the workers (backpressure).
	OutcomeQueue = 4096
	// OutcomesInFlight is how many outcome messages may be unacknowledged at once.
	OutcomesInFlight = 2
	// outcomesMaxBytes keeps a commit under the server's default largest message (1 MiB); an outcome larger than
	// it goes alone.
	outcomesMaxBytes = 768 << 10
)

// queuedOutcome is an outcome waiting for its commit: done is told the commit's result, once.
type queuedOutcome struct {
	seq  uint64
	data []byte
	done chan error
}

func (p *NATSPublisher) outcomeQueue(lane int) chan queuedOutcome {
	p.queueOnce.Do(func() {
		p.outcomes = make([]chan queuedOutcome, max(p.Lanes, 1))
		for i := range p.outcomes {
			p.outcomes[i] = make(chan queuedOutcome, OutcomeQueue)
		}
	})
	return p.outcomes[lane%len(p.outcomes)]
}

type laneKey struct{}

// OutcomeLane is ctx naming the lane whose group commits store the outcomes published under it.
func OutcomeLane(ctx context.Context, lane int) context.Context {
	return context.WithValue(ctx, laneKey{}, lane)
}

func laneOf(ctx context.Context) int {
	lane, _ := ctx.Value(laneKey{}).(int)
	return lane
}

// RunOutcomes stores the queued outcomes as group commits, one lane beside the other, until ctx ends; an outcome
// still queued then is never told stored, so its message is applied again after the restart.
func (p *NATSPublisher) RunOutcomes(ctx context.Context) {
	p.outcomeQueue(0)
	var lanes sync.WaitGroup
	for _, queue := range p.outcomes {
		lanes.Go(func() { p.runLane(ctx, queue) })
	}
	lanes.Wait()
}

// runLane stores one lane's outcomes as group commits until ctx ends.
func (p *NATSPublisher) runLane(ctx context.Context, queue <-chan queuedOutcome) {
	slots := make(chan struct{}, OutcomesInFlight)
	var acks sync.WaitGroup
	defer acks.Wait()
	var carry []queuedOutcome // an outcome that did not fit the last commit, first in the next
	for {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			tell(carry, ctx.Err())
			return
		}
		batch := carry
		carry = nil
		if len(batch) == 0 {
			select {
			case o := <-queue:
				batch = append(batch, o)
			case <-ctx.Done():
				return
			}
		}
		size := len(batch[0].data)
	take: // everything queued now, without waiting for more
		for {
			select {
			case o := <-queue:
				if size+1+len(o.data) > outcomesMaxBytes {
					carry = []queuedOutcome{o}
					break take
				}
				batch = append(batch, o)
				size += 1 + len(o.data)
			default:
				break take
			}
		}
		p.commit(ctx, batch, slots, &acks)
	}
}

// commit publishes batch as one message and tells each outcome the result once it is acknowledged, freeing its slot.
func (p *NATSPublisher) commit(ctx context.Context, batch []queuedOutcome, slots <-chan struct{},
	acks *sync.WaitGroup) {
	outcomeBatchSize.Record(ctx, int64(len(batch)))
	data := make([]byte, 0, 32+len(batch)*(len(batch[0].data)+1))
	data = append(data, `{"v":`...)
	data = strconv.AppendInt(data, contract.Version, 10)
	data = append(data, `,"outcomes":[`...)
	for i, o := range batch {
		if i > 0 {
			data = append(data, ',')
		}
		data = append(data, o.data...)
	}
	data = append(data, "]}"...)
	// the message id is the outcomes' sequences and a hash of their content, so the stream drops only the same commit
	// sent again within its window: other outcomes of the same sequences (a message decided again after a restart)
	// are stored, and their readers keep each charge once by its key and hash
	sum := sha256.Sum256(data)
	id := "outcomes/" + strconv.FormatUint(batch[0].seq, 10) + "-" + strconv.FormatUint(batch[len(batch)-1].seq, 10) +
		"/" + hex.EncodeToString(sum[:16])
	ack, err := p.JS.PublishMsgAsync(&nats.Msg{Subject: contract.SubjectOutcomes, Data: data},
		jetstream.WithMsgID(id))
	if err != nil {
		<-slots
		tell(batch, err)
		return
	}
	acks.Go(func() {
		defer func() { <-slots }()
		select {
		case <-ack.Ok():
			tell(batch, nil)
		case err := <-ack.Err():
			tell(batch, err)
		case <-ctx.Done():
			tell(batch, ctx.Err())
		}
	})
}

// tell gives each outcome of batch the result of its commit.
func tell(batch []queuedOutcome, err error) {
	for _, o := range batch {
		o.done <- err
	}
}

var outcomeBatchSize, _ = telemetry.Meter().Int64Histogram("billing.outcomes.batch_size",
	metric.WithDescription("Outcomes stored in one message (group commit)."), metric.WithUnit("{outcome}"))

// Filled implements Publisher: the fill key is the message id, as for charges.
func (p *NATSPublisher) Filled(ctx context.Context, f contract.Fill) error {
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	_, err = p.JS.PublishMsg(ctx, traced(ctx, contract.SubjectFill, b), jetstream.WithMsgID(f.Key))
	return err
}

// traced is a message carrying the trace of ctx, so its reader continues the trace that caused it.
func traced(ctx context.Context, subject string, data []byte) *nats.Msg {
	msg := nats.NewMsg(subject)
	msg.Data = data
	telemetry.Inject(ctx, msg.Header)
	return msg
}

// Command implements Publisher.
func (p *NATSPublisher) Command(_ context.Context, account contract.AccountRef, callID, cmd, reason string) error {
	b, err := json.Marshal(CallCommand{V: 1, Account: account.Account, Cmd: cmd, Reason: reason})
	if err != nil {
		return err
	}
	return p.Conn.Publish(callCommandPrefix+callID, b)
}
