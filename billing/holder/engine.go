// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/cgrates/birpc"
	birpcctx "github.com/cgrates/birpc/context"
	"github.com/cgrates/birpc/jsonrpc"
	"github.com/cgrates/cgrates/billing/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Engine is the rating engine the holder drives.
type Engine interface {
	Call(ctx context.Context, method string, args, reply any) error
}

// Engine codecs.
const (
	CodecJSON = "json" // JSON-RPC over TCP
	CodecGOB  = "gob"  // Go's own RPC encoding over TCP
)

// RPCEngine calls the engine over one TCP connection, dialled again after the connection breaks.
type RPCEngine struct {
	address string
	codec   string
	dialer  net.Dialer

	mu     sync.Mutex
	client *birpc.Client
}

// NewRPCEngine calls the engine at address with codec CodecJSON or CodecGOB.
func NewRPCEngine(address, codec string) (*RPCEngine, error) {
	if codec != CodecJSON && codec != CodecGOB {
		return nil, fmt.Errorf("engine codec %q is neither %s nor %s", codec, CodecJSON, CodecGOB)
	}
	return &RPCEngine{address: address, codec: codec, dialer: net.Dialer{Timeout: 5 * time.Second}}, nil
}

// Call calls method once; a call on a broken connection fails and the next call dials again.
func (e *RPCEngine) Call(ctx context.Context, method string, args, reply any) (err error) {
	ctx, span := telemetry.Tracer().Start(ctx, method, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("rpc.system", "cgrates"), attribute.String("rpc.method", method)))
	defer func() {
		telemetry.Fail(span, err)
		span.End()
	}()
	client, err := e.connected(ctx)
	if err != nil {
		return err
	}
	err = client.Call(&birpcctx.Context{Context: ctx}, method, args, reply)
	var server birpc.ServerError
	if err != nil && !errors.As(err, &server) { // the connection, not the engine, failed
		e.drop(client)
	}
	return err
}

// Close closes the connection.
func (e *RPCEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.client == nil {
		return nil
	}
	err := e.client.Close()
	e.client = nil
	return err
}

func (e *RPCEngine) connected(ctx context.Context) (*birpc.Client, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.client != nil {
		return e.client, nil
	}
	conn, err := e.dialer.DialContext(ctx, "tcp", e.address)
	if err != nil {
		return nil, fmt.Errorf("dial engine: %w", err)
	}
	if e.codec == CodecJSON {
		e.client = jsonrpc.NewClient(conn)
	} else {
		e.client = birpc.NewClient(conn)
	}
	return e.client, nil
}

func (e *RPCEngine) drop(client *birpc.Client) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.client == client {
		_ = client.Close()
		e.client = nil
	}
}
