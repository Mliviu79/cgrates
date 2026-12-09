// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nkeys"
)

// The golden is the platform's (backend tests/Fixtures/claims/claims.golden.json), signed once with keys whose seeds
// were discarded.
type claimsGolden struct {
	BackendPublicKey string `json:"backend_public_key"`
	CampaignClaim    string `json:"campaign_claim"`
	CampaignPayload  struct {
		Iat      int64  `json:"iat"`
		Org      string `json:"org"`
		Campaign string `json:"campaign"`
		Billing  struct {
			Tenant  string `json:"tenant"`
			Account string `json:"account"`
		} `json:"billing"`
	} `json:"campaign_payload"`
}

func readClaimsGolden(t *testing.T) claimsGolden {
	t.Helper()
	raw, err := os.ReadFile("testdata/claims.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var g claimsGolden
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	return g
}

func TestTheGoldenCampaignClaimNamesItsAccount(t *testing.T) {
	g := readClaimsGolden(t)
	p := g.CampaignPayload
	at := time.Unix(p.Iat+60, 0)
	claims := CampaignClaims{Key: g.BackendPublicKey}
	campaign := []contract.Resource{{Kind: "campaign", ID: p.Campaign}}

	if err := claims.Check(g.CampaignClaim, at, p.Billing.Tenant, p.Billing.Account, p.Org, campaign); err != nil {
		t.Fatalf("Check() = %v, want the golden's own account accepted", err)
	}
	for name, check := range map[string]func() error{
		"another account": func() error {
			return claims.Check(g.CampaignClaim, at, p.Billing.Tenant, "another", p.Org, campaign)
		},
		"another tenant": func() error {
			return claims.Check(g.CampaignClaim, at, "reseller", p.Billing.Account, p.Org, campaign)
		},
		"another organization": func() error {
			return claims.Check(g.CampaignClaim, at, p.Billing.Tenant, p.Billing.Account, "another", campaign)
		},
		"another campaign": func() error {
			return claims.Check(g.CampaignClaim, at, p.Billing.Tenant, p.Billing.Account, p.Org,
				[]contract.Resource{{Kind: "campaign", ID: "another"}})
		},
		"after it expired": func() error {
			return claims.Check(g.CampaignClaim, at.Add(8*24*time.Hour), p.Billing.Tenant, p.Billing.Account, p.Org, campaign)
		},
		"another key": func() error {
			return CampaignClaims{Key: otherKey(t)}.Check(g.CampaignClaim, at, p.Billing.Tenant, p.Billing.Account, p.Org, campaign)
		},
		"a changed payload": func() error {
			return claims.Check(changedPayload(t, g.CampaignClaim), at, p.Billing.Tenant, "another", p.Org, campaign)
		},
	} {
		if err := check(); !errors.Is(err, errRefused) {
			t.Errorf("%s: Check() = %v, want refused", name, err)
		}
	}
	if err := claims.Check("", at, p.Billing.Tenant, p.Billing.Account, p.Org, campaign); !errors.Is(err, errClaimMissing) {
		t.Errorf("Check() with no claim = %v, want errClaimMissing", err)
	}
}

func TestAClaimNotMeantForBillingIsRefused(t *testing.T) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := kp.PublicKey()
	now := time.Now()
	payload := map[string]any{"kind": "campaign", "iss": "backend", "aud": []string{"backend"}, "iat": now.Unix(),
		"exp": now.Add(time.Hour).Unix(), "org": "o", "campaign": "c", "billing": map[string]string{"tenant": "t", "account": "o"}}
	claim := signClaim(t, kp, pub, payload)
	if err := (CampaignClaims{Key: pub}).Check(claim, now, "t", "o", "o", nil); !errors.Is(err, errRefused) {
		t.Errorf("Check() = %v, want refused", err)
	}
	payload["aud"] = []string{"backend", "billing"}
	if err := (CampaignClaims{Key: pub}).Check(signClaim(t, kp, pub, payload), now, "t", "o", "o", nil); err != nil {
		t.Errorf("Check() = %v, want accepted once meant for billing", err)
	}
}

func signClaim(t *testing.T, kp nkeys.KeyPair, kid string, payload map[string]any) string {
	t.Helper()
	h, _ := json.Marshal(map[string]string{"alg": "EdDSA", "typ": claimType, "kid": kid})
	p, _ := json.Marshal(payload)
	input := base64.RawURLEncoding.EncodeToString(h) + "." + base64.RawURLEncoding.EncodeToString(p)
	sig, err := kp.Sign([]byte(input))
	if err != nil {
		t.Fatal(err)
	}
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func otherKey(t *testing.T) string {
	t.Helper()
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := kp.PublicKey()
	return pub
}

// changedPayload swaps the claim's payload for one naming another account, keeping its header and signature.
func changedPayload(t *testing.T, claim string) string {
	t.Helper()
	parts := strings.Split(claim, ".")
	raw, _ := base64.RawURLEncoding.DecodeString(parts[1])
	var p map[string]any
	if err := json.Unmarshal(raw, &p); err != nil {
		t.Fatal(err)
	}
	p["billing"] = map[string]string{"tenant": "platform", "account": "another"}
	changed, _ := json.Marshal(p)
	return parts[0] + "." + base64.RawURLEncoding.EncodeToString(changed) + "." + parts[2]
}

func TestUsageWhoseClaimNamesAnotherAccountMovesNoMoney(t *testing.T) {
	kp, err := nkeys.CreateUser()
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := kp.PublicKey()
	m := decodeFixture(t, contract.SubjectUsage, "usage.json").(*contract.Usage)
	payload := map[string]any{"kind": "campaign", "iss": "backend", "aud": []string{"backend", "billing"},
		"iat": m.OccurredAt.Add(-time.Hour).Unix(), "exp": m.OccurredAt.Add(time.Hour).Unix(), "org": m.OrgID,
		"campaign": "camp-1", "billing": map[string]string{"tenant": m.Tenant, "account": "another"}}
	m.CampaignClaim = signClaim(t, kp, pub, payload)
	s := stMethod(contract.MethodUsage)
	s.Claims = CampaignClaims{Key: pub}
	eng := &fakeEngine{cost: 0.000375}

	if _, err := apply(t.Context(), eng, s, m); !errors.Is(err, errRefused) {
		t.Fatalf("apply() = %v, want refused", err)
	}
	if got := eng.charges(); len(got) != 0 {
		t.Fatalf("charges = %+v, want none", got)
	}

	payload["billing"] = map[string]string{"tenant": m.Tenant, "account": m.Account}
	m.CampaignClaim = signClaim(t, kp, pub, payload)
	if _, err := apply(t.Context(), eng, s, m); err != nil {
		t.Fatalf("apply() with the claim of its own account = %v", err)
	}
}
