// Copyright ITsysCOM GmbH
// SPDX-License-Identifier: AGPL-3.0-or-later

package engine

import (
	"fmt"
	"slices"
	"strings"

	"github.com/cgrates/cgrates/utils"
)

// MoneyCondition is what a money write also checks and writes, in the same atomic step as the money: keys the caller
// owns, outside the engine's own, under a prefix the DataDB allows (data_db.opts.redisMoneyConditionPrefixes). The
// checks run first and the money and the writes are stored only when every check holds (utils.ErrMoneyCondition
// otherwise, and nothing is written). The engine gives no meaning to the keys or the values: a caller keeps its own
// state in step with the money it took, so a crash between the two cannot leave one without the other.
// A conditional write needs a fence (utils.OptsMoneyFence) whose key is under an allowed prefix and that no write of
// the condition names: only the caller holding it writes its keys. The engine's RPC is otherwise trusted as it is for
// every money request (any caller that reaches it can debit or top up any account).
type MoneyCondition struct {
	Checks []KeyCheck
	Writes []KeyWrite
}

// KeyCheck is one check of a MoneyCondition.
type KeyCheck struct {
	Kind  string // CheckAbsent, CheckFieldAbsent, CheckFieldEquals or CheckFieldEqualsOrAbsent
	Key   string
	Field string
	Value string
}

// KeyWrite is one write of a MoneyCondition, made in order after the money.
type KeyWrite struct {
	Kind  string // WriteSet, WriteHashSet, WriteSetAdd or WritePersist
	Key   string
	Field string
	Value string
}

// The kinds of KeyCheck and KeyWrite.
const (
	CheckAbsent              = "absent"                 // Key does not exist
	CheckFieldAbsent         = "field_absent"           // the hash Key has no Field
	CheckFieldEquals         = "field_equals"           // the hash Key's Field holds Value
	CheckFieldEqualsOrAbsent = "field_equals_or_absent" // the hash Key's Field holds Value, or there is no Field
	WriteSet                 = "set"                    // Key holds the string Value
	WriteHashSet             = "hset"                   // the hash Key's Field holds Value
	WriteSetAdd              = "sadd"                   // the set Key holds the member Value
	WritePersist             = "persist"                // Key no longer expires
)

// maxMoneyConditionSteps bounds the checks and writes of one condition.
const maxMoneyConditionSteps = 64

// moneyConditioner is a DataDB that can store a MoneyCondition with the money.
type moneyConditioner interface {
	// moneyConditionPrefixes are the key prefixes a condition may name; none: it takes no condition.
	moneyConditionPrefixes() []string
}

// moneyConditionPrefixes implements moneyConditioner.
func (rs *RedisStorage) moneyConditionPrefixes() []string { return rs.moneyCondPrefixes }

// engineKeyPrefixes are prefixes of the engine's own money keys: an allowed prefix that one of them starts with would
// let a condition write the engine's own state.
var engineKeyPrefixes = []string{utils.AccountPrefix, redisAccountVersionPrefix, redisMoneyRecordPrefix}

// checkMoneyCondition refuses a condition the DataDB cannot store or a request cannot send: it needs a
// moneyConditioner DataDB, a fence, known kinds and keys under an allowed prefix. A DataDB that takes no condition is
// utils.ErrNotImplemented; a condition it cannot take as sent, utils.ErrMoneyConditionInvalid.
func checkMoneyCondition(c *MoneyCondition, fence moneyFence) error {
	mc, ok := dm.dataDB.(moneyConditioner)
	if !ok || len(mc.moneyConditionPrefixes()) == 0 {
		return fmt.Errorf("%w: the DataDB takes no money condition", utils.ErrNotImplemented)
	}
	invalid := func(format string, a ...any) error {
		return fmt.Errorf("%w: "+format, append([]any{utils.ErrMoneyConditionInvalid}, a...)...)
	}
	if !fence.set() {
		return invalid("a money condition needs a fence")
	}
	if n := len(c.Checks) + len(c.Writes); n == 0 || n > maxMoneyConditionSteps {
		return invalid("%d checks and writes, want 1 to %d", n, maxMoneyConditionSteps)
	}
	allowed := func(key string) bool {
		for _, p := range mc.moneyConditionPrefixes() {
			if p == utils.EmptyString || !strings.HasPrefix(key, p) || len(key) == len(p) {
				continue
			}
			if slices.ContainsFunc(engineKeyPrefixes, func(own string) bool { return strings.HasPrefix(own, p) }) {
				continue
			}
			return true
		}
		return false
	}
	// the fence is the caller's own key: under an allowed prefix, and never written by a condition, so a condition
	// cannot raise a fence it then writes under
	if !allowed(fence.Key) {
		return invalid("fence key %q is outside the allowed prefixes", fence.Key)
	}
	for _, k := range c.Checks {
		switch k.Kind {
		case CheckAbsent:
		case CheckFieldAbsent, CheckFieldEquals, CheckFieldEqualsOrAbsent:
			if k.Field == utils.EmptyString {
				return invalid("check %s of %s names no field", k.Kind, k.Key)
			}
		default:
			return invalid("unknown check %q", k.Kind)
		}
		if !allowed(k.Key) {
			return invalid("key %q is outside the allowed prefixes", k.Key)
		}
	}
	for _, w := range c.Writes {
		switch w.Kind {
		case WriteSet, WriteSetAdd, WritePersist:
		case WriteHashSet:
			if w.Field == utils.EmptyString {
				return invalid("write %s of %s names no field", w.Kind, w.Key)
			}
		default:
			return invalid("unknown write %q", w.Kind)
		}
		if !allowed(w.Key) {
			return invalid("key %q is outside the allowed prefixes", w.Key)
		}
		if w.Key == fence.Key {
			return invalid("a money condition cannot write its fence %q", w.Key)
		}
	}
	return nil
}
