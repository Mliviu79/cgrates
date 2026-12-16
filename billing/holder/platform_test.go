package holder

import (
	"testing"

	"github.com/cgrates/cgrates/billing/contract"
)

func TestAPlatformItemIsChargedUnderEitherMethodAndAddsNoMinutes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		method   string
		unpriced bool
		want     int
	}{
		{"per minute", contract.MethodMinute, false, 1},
		{"per usage", contract.MethodUsage, false, 1},
		{"no row on the card", contract.MethodMinute, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := st(newFakeParents())
			var unpriced []contract.Notice
			s.Unpriced = &unpriced
			eng := &fakeEngine{cost: 0.5}
			if tc.unpriced {
				s.Sheets.(*fakeSheets).unpriced["card-9/platform|transfer"] = true
			}
			store := s.Settings.(*fakeCreditStore)
			acme := contract.AccountRef{Tenant: "platform", Account: "acc-acme"}
			store.settings[acme] = Settings{Status: contract.AccountActive, CardVersion: "card-9", BillingMethod: tc.method}
			if _, err := apply(t.Context(), eng, s, decodeFixture(t, contract.SubjectCallAnswered,
				"call_answered_unstamped.json")); err != nil {
				t.Fatal(err)
			}
			transfer := decodeFixture(t, contract.SubjectUsage, "usage_call_seconds.json").(*contract.Usage)
			transfer.CallID, transfer.LineID, transfer.Tenant, transfer.Account = "01JF8Z5Q3U",
				"01JF8Z5Q3U/e-7/transfer", "platform", "acc-acme"
			transfer.CardVersion, transfer.Dimension, transfer.Count = "", contract.DimensionTransfer, "1"
			charges, err := apply(t.Context(), eng, s, transfer)
			if err != nil {
				t.Fatal(err)
			}
			if len(charges) != tc.want {
				t.Fatalf("charges %+v, want %d", charges, tc.want)
			}
			// a seller's own item no row prices is told, never dropped unseen
			if n := len(*s.Unpriced); tc.unpriced && (n != 1 || (*s.Unpriced)[0].Line != transfer.LineID ||
				(*s.Unpriced)[0].Dimension != contract.DimensionTransfer) || !tc.unpriced && n != 0 {
				t.Fatalf("unpriced notices %+v (priced %v)", *s.Unpriced, !tc.unpriced)
			}
			for _, c := range charges {
				if !c.Billed || c.Key != transfer.LineID || c.ProviderCost != "" {
					t.Fatalf("charge %+v, want the line billed under its own key with no provider cost", c)
				}
			}
			models, err := s.Calls.Models(t.Context(), transfer.CallID)
			if err != nil {
				t.Fatal(err)
			}
			if len(models) != 0 {
				t.Fatalf("models %+v, want none: a platform item is no model's usage", models)
			}
		})
	}
}
