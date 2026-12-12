// SPDX-License-Identifier: AGPL-3.0-or-later

package contract

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// subjectOf names the subject a fixture is sent on from its file name.
func subjectOf(t *testing.T, name string) string {
	t.Helper()
	for prefix, subject := range map[string]string{
		"call_answered": SubjectCallAnswered,
		"call_ended":    SubjectCallEnded,
		"usage":         SubjectUsage,
		"credit":        SubjectCredit,
		"account":       SubjectAccount,
		"withdrawal":    SubjectWithdrawal,
	} {
		if strings.HasPrefix(name, prefix) {
			return subject
		}
	}
	t.Fatalf("fixture %s names no message type", name)
	return ""
}

func fixtures(t *testing.T, pattern string) []string {
	t.Helper()
	names, err := filepath.Glob(filepath.Join("testdata", pattern))
	if err != nil || len(names) == 0 {
		t.Fatalf("no fixtures match %s: %v", pattern, err)
	}
	return names
}

func TestFixturesDecodeAndEncodeUnchanged(t *testing.T) {
	for _, path := range fixtures(t, "*.json") {
		t.Run(filepath.Base(path), func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			msg, err := Decode(subjectOf(t, filepath.Base(path)), data)
			if err != nil {
				t.Fatalf("Decode: %v", err)
			}
			again, err := json.Marshal(msg)
			if err != nil {
				t.Fatal(err)
			}
			var want, got map[string]any
			if err := json.Unmarshal(data, &want); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(again, &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(want, got) {
				t.Fatalf("encoded again as\n%s\nwant\n%s", again, data)
			}
		})
	}
}

func TestRefusedFixtures(t *testing.T) {
	for _, path := range fixtures(t, "refused/*.json") {
		name := filepath.Base(path)
		t.Run(name, func(t *testing.T) {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			want := ErrInvalid
			if strings.Contains(name, "unknown_version") {
				want = ErrUnknownVersion
			}
			if _, err := Decode(subjectOf(t, name), data); !errors.Is(err, want) {
				t.Fatalf("Decode error = %v, want %v", err, want)
			}
		})
	}
}

func TestDecodeRefusesUnknownSubject(t *testing.T) {
	if _, err := Decode("billing.in.other", []byte(`{"v":1}`)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Decode error = %v, want ErrInvalid", err)
	}
}

func TestDecodeRefusesMissingVersion(t *testing.T) {
	if _, err := Decode(SubjectCallEnded, []byte(`{"call_id":"c"}`)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Decode error = %v, want ErrInvalid", err)
	}
}

// TestOutputFixturesEncodeUnchanged checks the fixtures of what the holder publishes, which readers of the
// output subjects test against.
func TestOutputFixturesEncodeUnchanged(t *testing.T) {
	for path, msg := range map[string]any{"out/charge.json": new(Charge), "out/charge_rated.json": new(Charge),
		"out/charge_debits.json": new(Charge), "out/entitlement.json": new(Entitlement),
		"out/entitlement_options.json": new(Entitlement), "out/entitlement_reseller_customer.json": new(Entitlement),
		"out/notice_credit_state.json": new(Notice), "out/notice_budget_warning.json": new(Notice),
		"out/fill.json": new(Fill)} {
		data, err := os.ReadFile(filepath.Join("testdata", path))
		if err != nil {
			t.Fatal(err)
		}
		dec := json.NewDecoder(strings.NewReader(string(data)))
		dec.DisallowUnknownFields()
		if err := dec.Decode(msg); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		again, err := json.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		var want, got map[string]any
		if err := json.Unmarshal(data, &want); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(again, &got); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(want, got) {
			t.Fatalf("%s encoded again as\n%s", path, again)
		}
	}
}

func TestSheetFixturesDecodeAndEncodeUnchanged(t *testing.T) {
	for path, decode := range map[string]func([]byte) (any, error){
		"sheet/request.json":      func(b []byte) (any, error) { return DecodeSheetRequest(b) },
		"sheet/sheet.json":        func(b []byte) (any, error) { return DecodeSheet(b) },
		"sheet/unknown_card.json": func(b []byte) (any, error) { return DecodeSheet(b) },
	} {
		t.Run(path, func(t *testing.T) {
			data, err := os.ReadFile(filepath.Join("testdata", path))
			if err != nil {
				t.Fatal(err)
			}
			msg, err := decode(data)
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			again, err := json.Marshal(msg)
			if err != nil {
				t.Fatal(err)
			}
			var want, got map[string]any
			if err := json.Unmarshal(data, &want); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(again, &got); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(want, got) {
				t.Fatalf("encoded again as\n%s\nwant\n%s", again, data)
			}
		})
	}
}

func TestASheetPricingADimensionTwiceIsRefused(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "sheet", "refused_twice.json"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeSheet(data); !errors.Is(err, ErrInvalid) {
		t.Fatalf("DecodeSheet = %v, want ErrInvalid", err)
	}
}
