// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/cgrates/cgrates/billing/telemetry"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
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

// NotifyAsync implements Publisher.
func (p *NATSPublisher) NotifyAsync(ctx context.Context, n contract.Notice) (Stored, error) {
	b, err := json.Marshal(n)
	if err != nil {
		return nil, err
	}
	ack, err := p.JS.PublishMsgAsync(traced(ctx, NoticeSubject, b))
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

// Charged implements Publisher: a message's charges and rated records go out as one outcome (contract.Outcome), one
// stored message whatever it made, its message id the outcome's sequence, so the stream drops a resend within its
// duplicate window; a reader keeps one charge per key for any resend after it. Its acknowledgement is awaited by the
// Stored it returns, so the holder may apply the next messages meanwhile. A message that made neither publishes
// nothing.
func (p *NATSPublisher) Charged(ctx context.Context, seq uint64, cs []contract.Charge,
	rated []contract.RatedRecord) (Stored, error) {
	if len(cs) == 0 && len(rated) == 0 {
		return func(context.Context) error { return nil }, nil
	}
	b, err := json.Marshal(contract.Outcome{V: contract.Version, Seq: seq, Charges: cs, Rated: rated})
	if err != nil {
		return nil, err
	}
	id := "outcome/" + strconv.FormatUint(seq, 10)
	ack, err := p.JS.PublishMsgAsync(traced(ctx, contract.SubjectOutcome, b), jetstream.WithMsgID(id))
	if err != nil {
		return nil, fmt.Errorf("publish outcome %d: %w", seq, err)
	}
	return func(ctx context.Context) error {
		select {
		case <-ack.Ok():
			return nil
		case err := <-ack.Err():
			return fmt.Errorf("publish outcome %d: %w", seq, err)
		case <-ctx.Done():
			return ctx.Err()
		}
	}, nil
}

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
