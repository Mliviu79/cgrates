// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"testing"
	"time"

	"github.com/cgrates/cgrates/config"
	"github.com/cgrates/cgrates/utils"
)

// ttlEngine answers the data_db config with a money record TTL, or without one when ttl is empty.
type ttlEngine struct {
	fakeEngine
	ttl string
}

func (e *ttlEngine) Call(_ context.Context, _ string, _ any, reply any) error {
	opts := map[string]any{}
	if e.ttl != "" {
		opts[utils.RedisMoneyRecordTTLCfg] = e.ttl
	}
	*reply.(*map[string]any) = map[string]any{config.DATADB_JSN: map[string]any{utils.OptsCfg: opts}}
	return nil
}

// The holder runs only when the engine keeps each money record longer than a message can come back, with room to
// spare: a record forgotten before its charge comes again lets it be taken twice.
func TestMoneyRecordsMustOutliveEveryReplay(t *testing.T) {
	const day = 24 * time.Hour
	for _, c := range []struct {
		name                    string
		ttl                     string
		maxAge, horizon, margin time.Duration
		ok                      bool
	}{
		{"kept for good", "0s", 0, 0, 14 * day, true},
		{"stream for good, records expire", "720h0m0s", 0, 0, 14 * day, false},
		{"equal to the stream, no margin left", "720h0m0s", 30 * day, 0, 14 * day, false},
		{"stream plus margin", "1056h0m0s", 30 * day, 0, 14 * day, true},
		{"a longer horizon by hand", "1056h0m0s", 30 * day, 90 * day, 14 * day, false},
		{"a horizon adds to the stream", "1056h0m0s", 30 * day, 1 * day, 14 * day, false},
		{"stream plus horizon plus margin", "1080h0m0s", 30 * day, 1 * day, 14 * day, true},
		{"stream for good, horizon given", "8760h0m0s", 0, 90 * day, 14 * day, false},
		{"engine does not say", "", 30 * day, 0, 14 * day, false},
	} {
		err := CheckMoneyRecordRetention(t.Context(), &ttlEngine{ttl: c.ttl}, c.maxAge, c.horizon, c.margin)
		if (err == nil) != c.ok {
			t.Errorf("%s: %v", c.name, err)
		}
	}
}
