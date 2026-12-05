// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/redis/rueidis"
)

// Positions keeps the last stream sequence the holder applied. It lives in the engine's own Redis: Redis recovers
// its append-only file as a prefix of its writes, so a recovered position never runs ahead of a recovered money
// write, and after a crash the holder applies again what Redis lost.
type Positions interface {
	// Applied returns the last applied sequence, 0 when none.
	Applied(ctx context.Context) (uint64, error)
	// Advance records seq as applied.
	Advance(ctx context.Context, seq uint64) error
	// Refuse keeps a message that breaks the contract and records seq as applied, in one write.
	Refuse(ctx context.Context, r Refused) error
}

// Refused is a message the holder could not apply because it breaks the contract.
type Refused struct {
	Seq     uint64    `json:"seq"`
	Subject string    `json:"subject"`
	Data    string    `json:"data"`
	Reason  string    `json:"reason"`
	At      time.Time `json:"at"`
}

// RedisPositions keeps positions under Prefix+"position" and refused messages in the list Prefix+"refused".
type RedisPositions struct {
	Client rueidis.Client
	Prefix string
}

func (p *RedisPositions) position() string { return p.Prefix + "position" }

// Applied implements Positions.
func (p *RedisPositions) Applied(ctx context.Context) (uint64, error) {
	s, err := p.Client.Do(ctx, p.Client.B().Get().Key(p.position()).Build()).ToString()
	if rueidis.IsRedisNil(err) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(s, 10, 64)
}

// Advance implements Positions.
func (p *RedisPositions) Advance(ctx context.Context, seq uint64) error {
	return p.Client.Do(ctx, p.Client.B().Set().Key(p.position()).Value(strconv.FormatUint(seq, 10)).Build()).Error()
}

// Refuse implements Positions.
func (p *RedisPositions) Refuse(ctx context.Context, r Refused) error {
	entry, err := json.Marshal(r)
	if err != nil {
		return err
	}
	b := p.Client.B()
	results := p.Client.DoMulti(ctx,
		b.Multi().Build(),
		b.Rpush().Key(p.Prefix+"refused").Element(string(entry)).Build(),
		b.Set().Key(p.position()).Value(strconv.FormatUint(r.Seq, 10)).Build(),
		b.Exec().Build(),
	)
	errs := make([]error, 0, len(results))
	for _, res := range results {
		errs = append(errs, res.Error())
	}
	return errors.Join(errs...)
}
