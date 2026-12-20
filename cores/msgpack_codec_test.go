// SPDX-License-Identifier: AGPL-3.0-or-later

package cores

import (
	"bufio"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/birpc"
	"github.com/cgrates/birpc/context"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
	"github.com/tinylib/msgp/msgp"
)

type SumArgs struct {
	A, B int
	At   time.Time
	Zero time.Time
	TTL  *time.Duration
}

type SumReply struct {
	Sum      int
	At       time.Time
	ZeroAt   bool
	Seconds  float64
	Accounts map[string]float64
}

type sumSv struct{}

func (sumSv) Add(_ *context.Context, a *SumArgs, r *SumReply) error {
	*r = SumReply{Sum: a.A + a.B, At: a.At.Add(time.Second), ZeroAt: a.Zero.IsZero(), Seconds: a.TTL.Seconds(),
		Accounts: map[string]float64{"t/a": 0.5}}
	return nil
}

// msgpackDial serves the test service with the msgpack-rpc codec on a pipe and returns the client's end.
func msgpackDial(t *testing.T) (net.Conn, *msgp.Reader) {
	t.Helper()
	srv := birpc.NewServer()
	svc, err := birpc.NewService(sumSv{}, "SumSv", true)
	if err != nil {
		t.Fatal(err)
	}
	srv.Register(svc)
	server, client := net.Pipe()
	go srv.ServeCodec(newCapsMsgpackCodec(server, engine.NewCaps(0, utils.MetaBusy), nil))
	t.Cleanup(func() { client.Close() })
	return client, msgp.NewReader(bufio.NewReader(client))
}

// request is a msgpack-rpc request whose argument is a map with A, B, At, Zero and TTL, as another program's
// generated code writes it.
func request(seq uint64, method string, at time.Time) []byte {
	b := msgp.AppendArrayHeader(nil, 4)
	b = msgp.AppendInt(b, 0)
	b = msgp.AppendUint64(b, seq)
	b = msgp.AppendString(b, method)
	b = msgp.AppendArrayHeader(b, 1)
	b = msgp.AppendMapHeader(b, 5)
	b = msgp.AppendString(b, "A")
	b = msgp.AppendInt(b, 2)
	b = msgp.AppendString(b, "B")
	b = msgp.AppendInt64(b, 40)
	b = msgp.AppendString(b, "At")
	b = msgp.AppendTimeExt(b, at)
	b = msgp.AppendString(b, "Zero")
	b = msgp.AppendTimeExt(b, time.Time{})
	b = msgp.AppendString(b, "TTL")
	return msgp.AppendInt64(b, int64(90*time.Second))
}

// A msgpack-rpc request reaches the method with its argument, times included, and its reply comes back under its
// msgid; requests are answered on one connection one after another.
func TestMsgpackRPCAnswersARequest(t *testing.T) {
	conn, r := msgpackDial(t)
	at := time.Date(2026, 12, 20, 10, 0, 0, 123456789, time.UTC)
	for seq := uint64(7); seq < 9; seq++ {
		go conn.Write(request(seq, "SumSv.Add", at))
		if n, err := r.ReadArrayHeader(); err != nil || n != 4 {
			t.Fatalf("response array %d, %v", n, err)
		}
		if typ, err := r.ReadInt(); err != nil || typ != 1 {
			t.Fatalf("type %d, %v", typ, err)
		}
		if id, err := r.ReadUint64(); err != nil || id != seq {
			t.Fatalf("msgid %d, %v, want %d", id, err, seq)
		}
		if err := r.ReadNil(); err != nil {
			t.Fatalf("error not nil: %v", err)
		}
		var got struct {
			Sum      int
			At       time.Time
			ZeroAt   bool
			Seconds  float64
			Accounts map[string]float64
		}
		sz, err := r.ReadMapHeader()
		if err != nil {
			t.Fatal(err)
		}
		for range sz {
			k, err := r.ReadString()
			if err != nil {
				t.Fatal(err)
			}
			switch k {
			case "Sum":
				got.Sum, err = r.ReadInt()
			case "At":
				got.At, err = r.ReadTimeUTC()
			case "ZeroAt":
				got.ZeroAt, err = r.ReadBool()
			case "Seconds":
				got.Seconds, err = r.ReadFloat64()
			case "Accounts":
				got.Accounts = map[string]float64{}
				var n uint32
				if n, err = r.ReadMapHeader(); err == nil {
					for range n {
						var k string
						var v float64
						if k, err = r.ReadString(); err == nil {
							v, err = r.ReadFloat64()
						}
						got.Accounts[k] = v
					}
				}
			default:
				err = r.Skip()
			}
			if err != nil {
				t.Fatalf("%s: %v", k, err)
			}
		}
		if got.Sum != 42 || !got.At.Equal(at.Add(time.Second)) || !got.ZeroAt || got.Seconds != 90 ||
			got.Accounts["t/a"] != 0.5 {
			t.Fatalf("reply %+v", got)
		}
	}
}

// A request for a method the engine does not have is answered with the error under its msgid, and the connection
// keeps serving.
func TestMsgpackRPCAnswersAnUnknownMethodWithItsError(t *testing.T) {
	conn, r := msgpackDial(t)
	go conn.Write(request(3, "SumSv.Nope", time.Now()))
	if n, err := r.ReadArrayHeader(); err != nil || n != 4 {
		t.Fatalf("response array %d, %v", n, err)
	}
	r.ReadInt()
	if id, err := r.ReadUint64(); err != nil || id != 3 {
		t.Fatalf("msgid %d, %v", id, err)
	}
	if msg, err := r.ReadString(); err != nil || !strings.Contains(msg, "Nope") {
		t.Fatalf("error %q, %v", msg, err)
	}
	if err := r.Skip(); err != nil {
		t.Fatal(err)
	}
	go conn.Write(request(4, "SumSv.Add", time.Now()))
	if n, err := r.ReadArrayHeader(); err != nil || n != 4 {
		t.Fatalf("next response array %d, %v", n, err)
	}
	r.ReadInt()
	if id, err := r.ReadUint64(); err != nil || id != 4 {
		t.Fatalf("next msgid %d, %v", id, err)
	}
}
