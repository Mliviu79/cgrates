// SPDX-License-Identifier: AGPL-3.0-or-later

package cores

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"reflect"

	"github.com/cgrates/birpc"
	"github.com/cgrates/cgrates/analyzers"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
	"github.com/tinylib/msgp/msgp"
	"github.com/ugorji/go/codec"
)

// msgpack-rpc message types (https://github.com/msgpack-rpc/msgpack-rpc/blob/master/spec.md).
const (
	msgpackRPCRequest  = 0
	msgpackRPCResponse = 1
)

// errMsgpackRPC is a message that is not a msgpack-rpc request of one argument.
var errMsgpackRPC = errors.New("msgpack-rpc: not a request [0, msgid, method, [argument]]")

// msgpackRPCHandle encodes and decodes the arguments and replies: times as the msgpack timestamp extension, maps
// of any as map[string]any.
func msgpackRPCHandle() *codec.MsgpackHandle {
	h := new(codec.MsgpackHandle)
	h.WriteExt = true
	h.RawToString = true
	h.MapType = reflect.TypeOf(map[string]any(nil))
	return h
}

// msgpackServerCodec serves msgpack-rpc: a request is [0, msgid, method, [argument]], a response
// [1, msgid, error, result] with error nil or a string. Generated codecs (codecgen) encode the types that have
// them without reflection; gob's per-value cost was ~17% of the engine's CPU under debits.
type msgpackServerCodec struct {
	rwc  io.ReadWriteCloser
	r    *msgp.Reader
	dec  *codec.Decoder
	enc  *codec.Encoder
	arg  msgp.Raw // the request's argument, decoded by ReadRequestBody
	out  []byte   // a response; WriteResponse calls are serialized by the server
	body []byte   // a reply's encoding
}

func newMsgpackServerCodec(rwc io.ReadWriteCloser) *msgpackServerCodec {
	h := msgpackRPCHandle()
	c := &msgpackServerCodec{rwc: rwc, r: msgp.NewReader(bufio.NewReader(rwc))}
	c.dec = codec.NewDecoderBytes(nil, h)
	c.enc = codec.NewEncoderBytes(&c.body, h)
	return c
}

func (c *msgpackServerCodec) ReadRequestHeader(r *birpc.Request) error {
	n, err := c.r.ReadArrayHeader()
	if err != nil {
		return err
	}
	if n != 4 {
		return errMsgpackRPC
	}
	typ, err := c.r.ReadInt()
	if err != nil {
		return err
	}
	if typ != msgpackRPCRequest {
		return errMsgpackRPC
	}
	if r.Seq, err = c.r.ReadUint64(); err != nil {
		return err
	}
	if r.ServiceMethod, err = c.r.ReadString(); err != nil {
		return err
	}
	if n, err = c.r.ReadArrayHeader(); err != nil {
		return err
	}
	if n != 1 {
		return errMsgpackRPC
	}
	return c.arg.DecodeMsg(c.r)
}

func (c *msgpackServerCodec) ReadRequestBody(body any) (err error) {
	if body == nil { // a request the server refuses: its argument was read with its header
		return nil
	}
	arg := []byte(c.arg)
	if len(arg) == 0 { // nil
		arg = msgp.AppendNil(nil)
	}
	c.dec.ResetBytes(arg)
	if err = c.dec.Decode(body); err != nil {
		return fmt.Errorf("msgpack-rpc: decode the argument: %w", err)
	}
	return nil
}

func (c *msgpackServerCodec) WriteResponse(r *birpc.Response, body any) error {
	out := msgp.AppendArrayHeader(c.out[:0], 4)
	out = msgp.AppendInt(out, msgpackRPCResponse)
	out = msgp.AppendUint64(out, r.Seq)
	if r.Error != utils.EmptyString {
		out = msgp.AppendString(out, r.Error)
		out = msgp.AppendNil(out)
	} else {
		out = msgp.AppendNil(out)
		c.body = c.body[:0]
		c.enc.ResetBytes(&c.body)
		if err := c.enc.Encode(body); err != nil { // the caller would wait for good: end the connection
			c.rwc.Close()
			return fmt.Errorf("msgpack-rpc: encode the reply to %d: %w", r.Seq, err)
		}
		out = append(out, c.body...)
	}
	c.out = out
	_, err := c.rwc.Write(out)
	return err
}

func (c *msgpackServerCodec) Close() error { return c.rwc.Close() }

func newCapsMsgpackCodec(conn conn, caps *engine.Caps, anz *analyzers.AnalyzerService) (r birpc.ServerCodec) {
	r = newCapsServerCodec(newMsgpackServerCodec(conn), caps)
	if anz != nil {
		var from, to string
		if a := conn.RemoteAddr(); a != nil {
			from = a.String()
		}
		if a := conn.LocalAddr(); a != nil {
			to = a.String()
		}
		return analyzers.NewAnalyzerServerCodec(r, anz, utils.MetaMsgpackRPC, from, to)
	}
	return
}
