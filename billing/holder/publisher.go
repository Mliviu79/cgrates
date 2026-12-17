// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"fmt"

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
// duplicate window; a reader keeps one charge per key for any resend after it. The charges go out together and their
// acknowledgements are awaited once, by the Stored it returns, so a message pays one stream round trip however many
// charges it made, and the holder may apply the next messages meanwhile. Its rated
// records go out with them (id: CGRID/run), awaited in the same wait: a stream full of records not yet written
// refuses them, and the holder waits rather than lose one.
func (p *NATSPublisher) Charged(ctx context.Context, cs []contract.Charge, rated []RatedRecord) (Stored, error) {
	acks := make([]jetstream.PubAckFuture, 0, len(cs)+len(rated))
	names := make([]string, 0, len(cs)+len(rated))
	for _, c := range cs {
		b, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		ack, err := p.JS.PublishMsgAsync(traced(ctx, contract.SubjectCharge, b), jetstream.WithMsgID(c.Key))
		if err != nil {
			return nil, fmt.Errorf("publish charge %s: %w", c.Key, err)
		}
		acks, names = append(acks, ack), append(names, "charge "+c.Key)
	}
	for _, r := range rated {
		ack, err := p.JS.PublishMsgAsync(traced(ctx, RatedSubject, r.Data), jetstream.WithMsgID(r.ID))
		if err != nil {
			return nil, fmt.Errorf("publish rated record %s: %w", r.ID, err)
		}
		acks, names = append(acks, ack), append(names, "rated record "+r.ID)
	}
	return func(ctx context.Context) error {
		for i, ack := range acks {
			select {
			case <-ack.Ok():
			case err := <-ack.Err():
				return fmt.Errorf("publish %s: %w", names[i], err)
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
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
