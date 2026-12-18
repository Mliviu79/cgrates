// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// dataDBEngine answers the data_db config with db.
type dataDBEngine struct {
	fakeEngine
	db map[string]any
}

func (e *dataDBEngine) Call(_ context.Context, method string, args any, reply any) error {
	if a, ok := args.(*config.SectionWithAPIOpts); method != utils.ConfigSv1GetConfig || !ok ||
		a.Section != config.DATADB_JSN {
		return fmt.Errorf("asked %s %+v, want the data_db config", method, args)
	}
	*reply.(*map[string]any) = map[string]any{config.DATADB_JSN: e.db}
	return nil
}

// The engine's own data_db config, as JSON-RPC carries it, allows the holder's prefix.
func TestMoneyConditionsFromTheEnginesConfig(t *testing.T) {
	cfg := config.NewDefaultCGRConfig().DataDbCfg().Clone()
	cfg.Name = "10"
	cfg.Opts.RedisMoneyCondPrefixes = []string{"billing_holder:"}
	b, err := json.Marshal(cfg.AsMapInterface())
	if err != nil {
		t.Fatal(err)
	}
	var db map[string]any
	if err := json.Unmarshal(b, &db); err != nil {
		t.Fatal(err)
	}
	got, err := CheckMoneyConditions(t.Context(), &dataDBEngine{db: db}, "billing_holder:", 10)
	if err != nil || !got {
		t.Fatalf("%v, %v; want the conditions on", got, err)
	}
}

// The holder sends money conditions only to an engine that allows them on its keys, in its own Redis database.
func TestMoneyConditionsNeedTheEnginesWord(t *testing.T) {
	redis := func(name string, prefixes any) map[string]any {
		opts := map[string]any{}
		if prefixes != nil {
			opts[utils.RedisMoneyCondPrefixesCfg] = prefixes
		}
		return map[string]any{utils.DataDbTypeCfg: utils.MetaRedis, utils.DataDbNameCfg: name, utils.OptsCfg: opts}
	}
	for _, c := range []struct {
		name string
		db   map[string]any
		want bool
	}{
		{"allowed (GOB)", redis("10", []string{"billing_holder:"}), true},
		{"allowed (JSON)", redis("10", []any{"other:", "billing_"}), true},
		{"an engine that predates conditions", redis("10", nil), false},
		{"none allowed", redis("10", []string{}), false},
		{"another prefix", redis("10", []string{"other:"}), false},
		{"an empty prefix", redis("10", []string{""}), false},
		{"another database", redis("11", []string{"billing_holder:"}), false},
		{"not Redis", map[string]any{utils.DataDbTypeCfg: utils.MetaMongo, utils.DataDbNameCfg: "10"}, false},
	} {
		got, err := CheckMoneyConditions(t.Context(), &dataDBEngine{db: c.db}, "billing_holder:", 10)
		if err != nil || got != c.want {
			t.Errorf("%s: %v, %v; want %v", c.name, got, err, c.want)
		}
	}
}

// An engine that refuses a condition turns conditions off for good; one that only finds it stale does not.
func TestARefusedConditionTurnsConditionsOff(t *testing.T) {
	for _, c := range []struct {
		err error
		off bool
	}{
		{utils.ErrMoneyCondition, false},
		{errors.New("SERVER_ERROR: " + utils.ErrMoneyCondition.Error()), false},
		{utils.ErrNotImplemented, true},
		{utils.ErrMoneyConditionInvalid, true},
		{errors.New("rpc: can't find method APIerSv1.DebitAmountIf"), true},
		{errors.New("connection reset"), false},
	} {
		r := &RedisCards{MoneyConditions: true}
		r.conditionsRefused(c.err)
		if r.conditional() == c.off {
			t.Errorf("%v: conditional %v, want %v", c.err, r.conditional(), !c.off)
		}
	}
}
