// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import (
	"sync"
	"time"
)

// kept holds values read from Redis in the process, for keys only this holder writes while it holds the lease: a
// write drops the key's value (after the write, so a reader that kept the old value meanwhile reads again), and clear
// drops them all when Redis came back without its last writes. Bounded: past keptSize it starts again empty.
type kept[K comparable, V any] struct {
	mu     sync.Mutex
	values map[K]V
}

const keptSize = 65536

func (k *kept[K, V]) get(key K) (V, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.values[key]
	return v, ok
}

func (k *kept[K, V]) put(key K, v V) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.values == nil || len(k.values) >= keptSize {
		k.values = make(map[K]V)
	}
	k.values[key] = v
}

func (k *kept[K, V]) drop(keys ...K) {
	k.mu.Lock()
	defer k.mu.Unlock()
	for _, key := range keys {
		delete(k.values, key)
	}
}

func (k *kept[K, V]) clear() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.values = nil
}

// forgetter is a store that keeps what it read from Redis in the process.
type forgetter interface {
	// Forget drops what was read from Redis.
	Forget()
}

// touchCache remembers the calls this process touched lately. A call touched less than touchFresh ago is in Redis's
// touched set and cannot have been archived (a sweep moves only calls quiet for the archive window, hours), so it is
// neither looked up nor touched again.
type touchCache struct {
	kept[string, time.Time]
}

const touchFresh = time.Minute

// fresh tells whether call was touched less than touchFresh (at most a quarter of window) before now.
func (c *touchCache) fresh(call string, now time.Time, window time.Duration) bool {
	t, ok := c.get(call)
	return ok && !now.Before(t) && now.Sub(t) < min(touchFresh, window/4)
}

// keyedMutex is a mutex per key, held only while someone holds or waits for it.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*keyedLock
}

type keyedLock struct {
	mu   sync.Mutex
	refs int
}

// lock takes key's mutex and returns its unlock.
func (k *keyedMutex) lock(key string) func() {
	k.mu.Lock()
	if k.locks == nil {
		k.locks = make(map[string]*keyedLock)
	}
	l, ok := k.locks[key]
	if !ok {
		l = &keyedLock{}
		k.locks[key] = l
	}
	l.refs++
	k.mu.Unlock()
	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		k.mu.Lock()
		if l.refs--; l.refs == 0 {
			delete(k.locks, key)
		}
		k.mu.Unlock()
	}
}
