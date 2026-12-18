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
		"out/charge_debits.json": new(Charge), "out/charge_adjustment.json": new(Charge),
		"out/charge_evidence_missing.json": new(Charge), "out/notice_partially_applied.json": new(Notice),
		"out/notice_credit_refused.json": new(Notice),
		"out/entitlement.json":           new(Entitlement),
		"out/entitlement_options.json":   new(Entitlement), "out/entitlement_reseller_customer.json": new(Entitlement),
		"out/notice_credit_state.json": new(Notice), "out/notice_budget_warning.json": new(Notice),
		"out/notice_usage_unpriced.json": new(Notice), "out/notice_usage_waiting.json": new(Notice),
		"out/notice_limit_warning.json": new(Notice), "out/notice_limit_reached.json": new(Notice),
		"out/notice_limit_exhausted.json": new(Notice),
		"out/fill.json":                   new(Fill), "out/outcomes.json": new(Outcomes)} {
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
		"sheet/request.json":             func(b []byte) (any, error) { return DecodeSheetRequest(b) },
		"sheet/sheet.json":               func(b []byte) (any, error) { return DecodeSheet(b) },
		"sheet/sheet_charge_models.json": func(b []byte) (any, error) { return DecodeSheet(b) },
		"sheet/unknown_card.json":        func(b []byte) (any, error) { return DecodeSheet(b) },
		"sheet/sheets_request.json":      func(b []byte) (any, error) { return DecodeSheetsRequest(b) },
		"sheet/sheets.json":              func(b []byte) (any, error) { return DecodeSheets(b) },
		"sheet/decimals.json":            func(b []byte) (any, error) { return DecodeDecimals(b) },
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

// A tiered row names what its usage is counted over and its tiers, rising, the last open; a unit or cost row has
// neither.
func TestASheetRowsChargeModelIsChecked(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "sheet", "sheet_charge_models.json"))
	if err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(s *Sheet){
		"no accumulate":        func(s *Sheet) { s.Prices[0].Accumulate = "" },
		"unknown model":        func(s *Sheet) { s.Prices[0].ChargeModel = "tiered" },
		"package with tiers":   func(s *Sheet) { s.Prices[0].Tiers = s.Prices[1].Tiers },
		"no tiers":             func(s *Sheet) { s.Prices[1].Tiers = nil },
		"falling tiers":        func(s *Sheet) { s.Prices[1].Tiers[1].UpTo = "1000" },
		"last tier bounded":    func(s *Sheet) { s.Prices[2].Tiers[1].UpTo = "9000000" },
		"middle tier open":     func(s *Sheet) { s.Prices[1].Tiers[0].UpTo = "" },
		"unit price not first": func(s *Sheet) { s.Prices[2].UnitPrice = "1" },
		"unit row accumulates": func(s *Sheet) { s.Prices[0].ChargeModel, s.Prices[0].Accumulate = "unit", "call" },
		"tiered cost":          func(s *Sheet) { s.Costs[0] = s.Prices[1] },
	} {
		t.Run(name, func(t *testing.T) {
			var s Sheet
			if err := json.Unmarshal(data, &s); err != nil {
				t.Fatal(err)
			}
			change(&s)
			b, err := json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := DecodeSheet(b); !errors.Is(err, ErrInvalid) {
				t.Fatalf("DecodeSheet = %v, want ErrInvalid", err)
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

// A line may name no call (a service's work outside one), but a call's duration always names its call.
func TestAUsageLineOfNoCall(t *testing.T) {
	data, err := os.ReadFile("testdata/usage_no_call.json")
	if err != nil {
		t.Fatal(err)
	}
	msg, err := Decode(SubjectUsage, data)
	if err != nil {
		t.Fatalf("Decode = %v, want a line of no call accepted", err)
	}
	if u := msg.(*Usage); u.CallID != "" {
		t.Fatalf("call_id %q, want none", u.CallID)
	}
	duration := strings.Replace(string(data), `"dimension":"input_text"`, `"dimension":"call_seconds"`, 1)
	if _, err := Decode(SubjectUsage, []byte(duration)); !errors.Is(err, ErrInvalid) {
		t.Fatalf("Decode = %v, want a call's duration with no call refused", err)
	}
}

func TestLimitsAreChecked(t *testing.T) {
	for _, bad := range []Limit{
		{Metric: "Input", Period: PeriodDay, Max: "1"},
		{Metric: "input_text", Period: PeriodOverall, Max: "1"},
		{Metric: "input_text", Period: PeriodDay, Max: "0"},
		{Metric: "input_text", Period: PeriodDay, Max: "-1"},
		{Metric: "input_text", Period: PeriodDay, Max: "1", WarnAt: []int{100}},
		{Metric: "input_text", Period: PeriodDay, Max: "1", Burst: "-1"},
		{Metric: "input_text", Period: PeriodDay, Max: "1", Burst: "x"},
	} {
		if err := checkLimits([]Limit{bad}); err == nil {
			t.Fatalf("limit %+v accepted", bad)
		}
	}
	twice := []Limit{{Metric: "input_text", Period: PeriodDay, Max: "1"}, {Metric: "input_text", Period: PeriodDay,
		Max: "2"}}
	if err := checkLimits(twice); err == nil {
		t.Fatal("two day limits of one metric accepted")
	}
	if err := checkLimits([]Limit{{Metric: "input_text", Period: PeriodCall, Max: "0.5", Burst: "0",
		WarnAt: []int{50}}}); err != nil {
		t.Fatal(err)
	}
}

func TestReservationFixturesDecodeAndEncodeUnchanged(t *testing.T) {
	for path, decode := range map[string]func([]byte) (any, error){
		"reserve/request.json": func(b []byte) (any, error) { return DecodeReserveRequest(b) },
		"reserve/release.json": func(b []byte) (any, error) { return DecodeReleaseRequest(b) },
		"reserve/reply.json": func(b []byte) (any, error) {
			var r ReserveReply
			return &r, json.Unmarshal(b, &r)
		},
		"reserve/refused.json": func(b []byte) (any, error) {
			var r ReserveReply
			return &r, json.Unmarshal(b, &r)
		},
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
	for _, bad := range []string{`{"v":1,"id":"r","tenant":"t","account":"a","metric":"m","quantity":"0"}`,
		`{"v":1,"tenant":"t","account":"a","metric":"m","quantity":"1"}`,
		`{"v":1,"id":"r","tenant":"t","account":"a","quantity":"1"}`} {
		if _, err := DecodeReserveRequest([]byte(bad)); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: %v, want invalid", bad, err)
		}
	}
}
