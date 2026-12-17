// SPDX-License-Identifier: AGPL-3.0-or-later
package contract

import (
	"bytes"
	"errors"
	"os"
	"reflect"
	"testing"
)

func TestUsageEnvelopeMatchesVersionedReader(t *testing.T) {
	raw, err := os.ReadFile("testdata/usage.json")
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{`"v":1`, `"v":0`, `"v":null`, `"v":2,"count":[]`, `"v":1,"v":null`, `"V":1`, `"v":1,"v":2`, `"x":1`, `"v":"1"`, `"v":null,"v":1`} {
		data := bytes.Replace(raw, []byte(`"v":1`), []byte(field), 1)
		var u Usage
		expected := versionFirst(data, &u)
		got, e := Decode(SubjectUsage, data)
		if expected == nil {
			if e != nil || !reflect.DeepEqual(got, &u) {
				t.Fatal(field, got, e)
			}
		} else if e == nil || errors.Is(e, ErrUnknownVersion) != errors.Is(expected, ErrUnknownVersion) {
			t.Fatal(field, expected, e)
		}
	}
}

func BenchmarkInputDecode(b *testing.B) {
	usage, err := os.ReadFile("testdata/usage.json")
	if err != nil {
		b.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		data   []byte
		target func() any
	}{
		{"usage", usage, func() any { return new(Usage) }},
		{"grant", []byte(`{"v":1,"call_id":"call","account":"a","tenant":"t","seq":1,"want_seconds":180,"models":["llm","tts","stt"]}`), func() any { return new(GrantRequest) }},
	} {
		for _, reader := range []struct {
			name string
			read func([]byte, any) error
		}{{"version-first", versionFirst}, {"single", decodeVersioned}} {
			b.Run(tc.name+"/"+reader.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if err := reader.read(tc.data, tc.target()); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestInputEnvelopeEquivalence(t *testing.T) {
	targets := []any{Usage{}, CallAnswered{}, CallEnded{}, Account{}, Credit{}, Withdrawal{}, SheetRequest{}, Sheet{}, GrantRequest{}, GrantReport{}, ReserveRequest{}, ReleaseRequest{}}
	for _, prototype := range targets {
		for _, payload := range []string{`{"v":1}`, `{}`, `null`, `{"v":0}`, `{"v":null}`, `{"v":1,"v":null}`, `{"v":2,"tenant":[]}`, `{"v":1,"tenant":[]}`, `{"v":"bad"}`, `{"V":1,"tenant":"t","account":"a"}`, `{"v":1,`} {
			old, now := reflect.New(reflect.TypeOf(prototype)).Interface(), reflect.New(reflect.TypeOf(prototype)).Interface()
			a := versionFirst([]byte(payload), old)
			b := decodeVersioned([]byte(payload), now)
			if (a == nil) != (b == nil) || errors.Is(a, ErrUnknownVersion) != errors.Is(b, ErrUnknownVersion) || errors.Is(a, ErrInvalid) != errors.Is(b, ErrInvalid) || (a == nil && !reflect.DeepEqual(old, now)) {
				t.Fatalf("%T %s: %v vs %v", prototype, payload, a, b)
			}
		}
	}
}
