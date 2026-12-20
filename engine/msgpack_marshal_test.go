// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"bytes"
	"sync"
	"testing"
	"time"

	"github.com/ugorji/go/codec"
)

// freshMsgpack is what Marshal wrote with a new encoder per value.
func freshMsgpack(t testing.TB, ms *CodecMsgpackMarshaler, v any) []byte {
	t.Helper()
	var b []byte
	if err := codec.NewEncoderBytes(&b, ms.mh).Encode(v); err != nil {
		t.Fatal(err)
	}
	return b
}

// A reused encoder writes the bytes a new one did, value after value, whatever was encoded before (a large value
// included), and the bytes returned are not overwritten by later values.
func TestMsgpackMarshalWritesWhatANewEncoderDid(t *testing.T) {
	ms := NewCodecMsgpackMarshaler()
	at := time.Date(2026, 12, 20, 4, 0, 0, 0, time.UTC)
	large := make([]string, 5000)
	for i := range large {
		large[i] = "a value long enough to grow the buffer"
	}
	values := []any{
		&ResourceUsage{Tenant: "billing", ID: "u1", ExpiryTime: at, Units: 1.5},
		&Resource{Tenant: "billing", ID: "r1", Posted: 42},
		[]any{"k", int64(3), 1.25},
		large,
		&ResourceUsage{Tenant: "billing", ID: "u2", Units: 2},
		"short",
	}
	var got [][]byte
	for _, v := range values {
		b, err := ms.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, b)
	}
	for i, v := range values {
		if want := freshMsgpack(t, ms, v); !bytes.Equal(got[i], want) {
			t.Errorf("value %d: % x, want % x", i, got[i], want)
		}
	}
}

// Marshal is safe for concurrent use: each caller gets its own value's bytes.
func TestMsgpackMarshalConcurrently(t *testing.T) {
	ms := NewCodecMsgpackMarshaler()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				v := &ResourceUsage{Tenant: "billing", ID: string(rune('a' + g)), Units: float64(i)}
				b, err := ms.Marshal(v)
				if err != nil {
					t.Error(err)
					return
				}
				if want := freshMsgpack(t, ms, v); !bytes.Equal(b, want) {
					t.Errorf("goroutine %d value %d: % x, want % x", g, i, b, want)
					return
				}
			}
		})
	}
	wg.Wait()
}

// A resource usage, written on every debit, costs two allocations: its own bytes and its expiry time's (the
// handle encodes times through MarshalBinary).
func TestMsgpackMarshalAllocatesItsBytesOnly(t *testing.T) {
	ms := NewCodecMsgpackMarshaler()
	v := &ResourceUsage{Tenant: "billing", ID: "u1", Units: 1}
	if _, err := ms.Marshal(v); err != nil { // the first makes the encoder
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(100, func() {
		if _, err := ms.Marshal(v); err != nil {
			t.Fatal(err)
		}
	}); n > 2 {
		t.Fatalf("%v allocations per Marshal, want 2", n)
	}
}

func BenchmarkMsgpackMarshalResourceUsage(b *testing.B) {
	ms := NewCodecMsgpackMarshaler()
	v := &ResourceUsage{Tenant: "billing", ID: "u1", Units: 1}
	b.ReportAllocs()
	for b.Loop() {
		if _, err := ms.Marshal(v); err != nil {
			b.Fatal(err)
		}
	}
}
