// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"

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

// Charged implements Publisher: the charge key is the message id, so the stream drops a resend within its
// duplicate window; a reader keeps one charge per key for any resend after it.
func (p *NATSPublisher) Charged(ctx context.Context, c contract.Charge) error {
	b, err := json.Marshal(c)
	if err != nil {
		return err
	}
	_, err = p.JS.PublishMsg(ctx, traced(ctx, contract.SubjectCharge, b), jetstream.WithMsgID(c.Key))
	return err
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
