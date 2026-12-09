// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/cgrates/cgrates/billing/contract"
	"github.com/nats-io/nkeys"
)

// claimType is the JWS type of the platform's signed claims.
const claimType = "npathi+jwt"

// claimMaxLength bounds a claim before it is parsed.
const claimMaxLength = 8192

// claimSkew is how far a claim's issue may lie after the moment it is checked at.
const claimSkew = 5 * time.Minute

// errClaimMissing is a message that names an account without the claim saying the account is the call's.
var errClaimMissing = errors.New("no campaign claim")

// CampaignClaims checks the claim the platform's backend signs for a campaign: the organization, the campaign and
// the billing account its calls are charged to. A message that names a call's account carries it, so the holder
// charges the account the backend named and never a bare account id. Key is the backend's public NKey (the claims'
// kid); the claim is a compact JWS, EdDSA over header.payload.
type CampaignClaims struct {
	Key string
}

// campaignPayload is what the holder reads of a campaign claim.
type campaignPayload struct {
	Kind     string   `json:"kind"`
	Iss      string   `json:"iss"`
	Aud      []string `json:"aud"`
	Iat      int64    `json:"iat"`
	Exp      int64    `json:"exp"`
	Org      string   `json:"org"`
	Campaign string   `json:"campaign"`
	Billing  struct {
		Tenant  string `json:"tenant"`
		Account string `json:"account"`
	} `json:"billing"`
}

// Check reports whether claim is a campaign claim the backend signed, meant for billing, valid at at, naming the
// tenant, account and organization given and, when resources name a campaign, that campaign. An empty claim is
// errClaimMissing; every other failure wraps errRefused.
func (c CampaignClaims) Check(claim string, at time.Time, tenant, account, org string, resources []contract.Resource) error {
	if claim == "" {
		return errClaimMissing
	}
	p, err := c.verified(claim)
	if err != nil {
		return fmt.Errorf("%w: campaign claim: %v", errRefused, err)
	}
	switch {
	case p.Kind != "campaign" || p.Iss != "backend" || !slices.Contains(p.Aud, "billing"):
		return fmt.Errorf("%w: campaign claim: not a campaign claim the backend made for billing", errRefused)
	case p.Exp <= at.Unix() || p.Iat > at.Add(claimSkew).Unix():
		return fmt.Errorf("%w: campaign claim: not valid at %s", errRefused, at.UTC().Format(time.RFC3339))
	case p.Billing.Tenant != tenant || p.Billing.Account != account:
		return fmt.Errorf("%w: campaign claim: bills %s/%s, not %s/%s", errRefused, p.Billing.Tenant, p.Billing.Account,
			tenant, account)
	case p.Org != org:
		return fmt.Errorf("%w: campaign claim: organization %s, not %s", errRefused, p.Org, org)
	}
	for _, r := range resources {
		if r.Kind == "campaign" && r.ID != p.Campaign {
			return fmt.Errorf("%w: campaign claim: campaign %s, not %s", errRefused, p.Campaign, r.ID)
		}
	}
	return nil
}

// verified returns the payload of claim once its header and signature are the backend's.
func (c CampaignClaims) verified(claim string) (*campaignPayload, error) {
	if len(claim) > claimMaxLength {
		return nil, errors.New("too long")
	}
	parts := strings.Split(claim, ".")
	if len(parts) != 3 {
		return nil, errors.New("not a compact JWS")
	}
	var header struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
		Kid string `json:"kid"`
	}
	if err := decodePart(parts[0], &header); err != nil {
		return nil, fmt.Errorf("header: %w", err)
	}
	if header.Alg != "EdDSA" || header.Typ != claimType || header.Kid != c.Key {
		return nil, errors.New("not signed with the backend's key")
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("signature: %w", err)
	}
	key, err := nkeys.FromPublicKey(c.Key)
	if err != nil {
		return nil, fmt.Errorf("the backend's key: %w", err)
	}
	if err := key.Verify([]byte(parts[0]+"."+parts[1]), sig); err != nil {
		return nil, errors.New("signature does not verify")
	}
	var p campaignPayload
	if err := decodePart(parts[1], &p); err != nil {
		return nil, fmt.Errorf("payload: %w", err)
	}
	return &p, nil
}

// decodePart decodes one base64url part of a JWS into v.
func decodePart(part string, v any) error {
	raw, err := base64.RawURLEncoding.DecodeString(part)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, v)
}
