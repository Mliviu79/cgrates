// SPDX-License-Identifier: AGPL-3.0-or-later
package engine

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/cgrates/cgrates/utils"
)

// Opt in only on a dedicated, trusted holder/engine pair sharing one Valkey database.
var enableCallTiers = os.Getenv("CGR_LAB_CALL_TIERS") == "1"

// CallTierCommit carries typed data, never Redis commands or physical keys.
type CallTierCommit struct {
	Line, SheetKey, SheetID                  string
	Acc, CallID                              string
	BeforeCount, BeforeAmount, Count, Amount string
	Price, Adjustment, Hash                  string
}
type callTierWrite struct {
	CallTierCommit
	key, receipt, applied string
}

func checkedTier(d AmountDebit) (*callTierWrite, error) {
	t := d.Tier
	invalid := func() (*callTierWrite, error) {
		return nil, fmt.Errorf("%w: invalid tier proposal", utils.ErrInvalidAmount)
	}
	if t == nil || t.CallID == "" || !strings.HasPrefix(t.Acc, d.Tenant+"/"+d.Account+"/") || !strings.HasSuffix(t.Acc, "/"+d.Category+"/true/call/"+t.CallID) || len(t.Hash) != 64 {
		return invalid()
	}
	if _, e := hex.DecodeString(t.Hash); e != nil {
		return invalid()
	}
	places := strings.IndexByte(t.Price, '.')
	if places < 1 {
		return invalid()
	}
	places = len(t.Price) - places - 1
	if places < 1 || places > 9 || t.Price != strconv.FormatFloat(d.Amount, 'f', places, 64) {
		return invalid()
	}
	vals := [6]big.Rat{}
	adj := t.Adjustment
	if adj == "" {
		adj = strconv.FormatFloat(0, 'f', places, 64)
	}
	for i, s := range []string{t.BeforeCount, t.BeforeAmount, t.Count, t.Amount, t.Price, adj} {
		n := places
		if i == 0 || i == 2 {
			n = 6
		}
		if len(s) > 64 || len(s) < n+2 || s[len(s)-n-1] != '.' {
			return invalid()
		}
		for j, b := range s {
			if j != len(s)-n-1 && (b < '0' || b > '9') {
				return invalid()
			}
		}
		if _, ok := vals[i].SetString(s); !ok {
			return invalid()
		}
	}
	if vals[2].Cmp(&vals[0]) < 0 || vals[0].Sign() < 0 {
		return invalid()
	}
	sum := new(big.Rat).Add(&vals[1], &vals[4])
	if sum.Sub(sum, &vals[5]).Cmp(&vals[3]) != 0 {
		return invalid()
	}
	// Existing receipt storage contract. No opaque input from the RPC is written.
	b, err := json.Marshal(struct {
		Amount     string `json:"amount"`
		Adjustment string `json:"adjustment,omitempty"`
		Hash       string `json:"hash"`
	}{t.Price, t.Adjustment, t.Hash})
	if err != nil {
		return nil, err
	}
	if t.Line != "" && (!strings.HasPrefix(d.Key, t.Line) || t.SheetID == "" || t.SheetKey == "") {
		return invalid()
	}
	return &callTierWrite{*t, d.Key, string(b), d.At.UTC().Format(time.RFC3339Nano)}, nil
}
