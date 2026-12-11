package ipam

import "sync"

// keyedLock is a single mutex together with the number of callers that
// currently hold or wait for it.
type keyedLock struct {
	mu   sync.Mutex
	refs int
}

// keyedLocks provides a mutex per key. It serializes operations that mutate
// the same logical entity (for example all child prefix allocations below one
// parent prefix) so that they cannot lose updates against each other.
//
// The zero value is ready to use. Locks are removed once nobody references
// them anymore, so the map does not grow without bound.
type keyedLocks struct {
	mu    sync.Mutex
	locks map[string]*keyedLock
}

// Lock blocks until the lock for key is held and returns the function that
// releases it again.
func (k *keyedLocks) Lock(key string) (unlock func()) {
	k.mu.Lock()
	l, ok := k.locks[key]
	if !ok {
		l = &keyedLock{}
		if k.locks == nil {
			k.locks = make(map[string]*keyedLock)
		}
		k.locks[key] = l
	}
	l.refs++
	k.mu.Unlock()

	l.mu.Lock()

	return func() {
		l.mu.Unlock()

		k.mu.Lock()
		l.refs--
		if l.refs == 0 {
			delete(k.locks, key)
		}
		k.mu.Unlock()
	}
}
