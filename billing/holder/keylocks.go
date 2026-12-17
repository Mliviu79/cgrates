// SPDX-License-Identifier: AGPL-3.0-or-later

package holder

import "sync"

// keyLocks serializes work by key within the process: lines of one accumulation are priced, taken and counted one at
// a time (accrue), whichever worker applies them, while lines of other accumulations go side by side.
type keyLocks struct {
	mu    sync.Mutex
	locks map[string]*keyLock
}

type keyLock struct {
	sync.Mutex
	users int
}

// lock holds key until the returned func is called; a nil keyLocks holds nothing.
func (l *keyLocks) lock(key string) func() {
	if l == nil {
		return func() {}
	}
	l.mu.Lock()
	if l.locks == nil {
		l.locks = make(map[string]*keyLock)
	}
	k, ok := l.locks[key]
	if !ok {
		k = &keyLock{}
		l.locks[key] = k
	}
	k.users++
	l.mu.Unlock()
	k.Lock()
	return func() {
		k.Unlock()
		l.mu.Lock()
		if k.users--; k.users == 0 {
			delete(l.locks, key)
		}
		l.mu.Unlock()
	}
}
