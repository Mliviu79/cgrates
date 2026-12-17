// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	v1 "github.com/cgrates/cgrates/apier/v1"
	"github.com/cgrates/cgrates/engine"
	"github.com/cgrates/cgrates/utils"
	"github.com/redis/rueidis"
)

// Fence keeps a holder that lost its lease from changing money or moving the position. Each lease is a generation:
// the revision at which the lease store created the lease key, which only grows, and is kept outside Redis, so a Redis
// that comes back from a crash cannot bring back an older owner. On taking the lease the holder raises the fence key
// in the engine's Redis to its generation; every engine money write and every position write of the holder names the
// generation and is made only while the key holds it. A newer holder raising the key fences the older one out at its
// next write, even one already in flight.
//
// A Redis that lost writes in a crash may hold an older generation: the current holder's next write is then fenced,
// and the holder raises the key again before writing (Raise). The key holding a newer generation than the holder's
// means another holder took over: ErrStaleGeneration.
type Fence struct {
	Client rueidis.Client
	Key    string

	gen atomic.Uint64 // the generation raised last; 0 before any
}

// ErrStaleGeneration is a fence key holding a newer generation than this holder's lease: another holder owns the
// stream now, and this one must stop.
var ErrStaleGeneration = errors.New("lease generation is stale")

// raiseScript sets KEYS[1] to ARGV[1] unless it holds a higher generation.
var raiseScript = rueidis.NewLuaScript(`
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
if cur > tonumber(ARGV[1]) then return redis.error_reply('STALE_GENERATION ' .. cur) end
redis.call('SET', KEYS[1], ARGV[1])
return 'OK'`)

// Raise makes gen the fence's generation.
func (f *Fence) Raise(ctx context.Context, gen uint64) error {
	err := raiseScript.Exec(ctx, f.Client, []string{f.Key}, []string{strconv.FormatUint(gen, 10)}).Error()
	if err != nil && strings.HasPrefix(err.Error(), "STALE_GENERATION") {
		return fmt.Errorf("%w: generation %d, fence %v", ErrStaleGeneration, gen, err)
	}
	if err != nil {
		return err
	}
	f.gen.Store(gen)
	return nil
}

// value is the generation writes name, "" before any was raised.
func (f *Fence) value() string {
	if f == nil {
		return ""
	}
	gen := f.gen.Load()
	if gen == 0 {
		return ""
	}
	return strconv.FormatUint(gen, 10)
}

// fenced reports whether err is a write refused by the fence: the engine's or the position's.
func fenced(err error) bool {
	return err != nil && strings.Contains(err.Error(), utils.ErrMoneyFenced.Error())
}

// fencedEngine names the fence on every engine request that writes money.
type fencedEngine struct {
	Engine
	fence *Fence
}

// Call implements Engine.
func (e fencedEngine) Call(ctx context.Context, method string, args, reply any) error {
	if value := e.fence.value(); value != "" {
		opts := func(m map[string]any) map[string]any {
			if m == nil {
				m = make(map[string]any, 2)
			}
			m[utils.OptsMoneyFenceKey], m[utils.OptsMoneyFence] = e.fence.Key, value
			return m
		}
		switch a := args.(type) {
		case *engine.ArgV1ProcessEvent:
			a.APIOpts = opts(a.APIOpts)
		case *v1.AttrTopUpOnce:
			a.APIOpts = opts(a.APIOpts)
		case *v1.AttrWithdrawOnce:
			a.APIOpts = opts(a.APIOpts)
		case *v1.AttrDebitAmount:
			a.APIOpts = opts(a.APIOpts)
		case *engine.CallDescriptorWithAPIOpts:
			a.APIOpts = opts(a.APIOpts)
		}
	}
	return e.Engine.Call(ctx, method, args, reply)
}
