// Package coordinator provides in-process mutual exclusion for correlation
// groups so that concurrent Reconcile workers can never create two agent Jobs
// for the same correlated group.
//
// The Kubernetes API server remains the durable source of truth (phases,
// labels and the deterministic primary selection survive controller
// restarts). This coordinator only serializes the read-modify-write critical
// section inside a single watcher process: once a worker wins a group it
// performs every suppression/dispatch decision while holding the group lock,
// which closes the stale-read race that previously allowed two primaries to
// dispatch concurrently.
package coordinator

import (
	"sort"
	"sync"

	"k8s.io/apimachinery/pkg/types"
)

// GroupCoordinator hands out one lock per logical correlation group. Workers
// participating in the same group (identified by the sorted set of member
// UIDs, or — once a group has been persisted — by its group ID) acquire the
// same lock, so only one worker at a time can run the
// evaluate → suppress → dispatch critical section for that group.
//
// A GroupCoordinator is safe for concurrent use. The zero value is not
// usable; construct one with New.
type GroupCoordinator struct {
	mu    sync.Mutex
	locks map[string]*lockEntry
}

// New returns an empty GroupCoordinator.
func New() *GroupCoordinator {
	return &GroupCoordinator{locks: make(map[string]*lockEntry)}
}

// lockEntry pairs a mutex with a reference count so keys can be evicted once
// every waiter has released the lock, keeping the map bounded by the number
// of in-flight groups rather than the cumulative number of groups ever seen.
type lockEntry struct {
	mu  sync.Mutex
	ref int
}

// Lock acquires the lock for the given key, creating it on first use. The
// returned unlock function MUST be called (defer it) exactly once.
func (g *GroupCoordinator) Lock(key string) (unlock func()) {
	g.mu.Lock()
	entry, ok := g.locks[key]
	if !ok {
		entry = &lockEntry{}
		g.locks[key] = entry
	}
	entry.ref++
	g.mu.Unlock()

	entry.mu.Lock()

	return func() {
		entry.mu.Unlock()
		g.mu.Lock()
		entry.ref--
		if entry.ref == 0 {
			delete(g.locks, key)
		}
		g.mu.Unlock()
	}
}

// Len reports the number of currently tracked group locks. It is intended for
// tests and operational diagnostics (e.g. asserting that released locks are
// evicted and the map does not grow without bound).
func (g *GroupCoordinator) Len() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.locks)
}

// MemberKey derives a stable lock key from the UIDs of every member of a
// correlation group. Sorting makes the key identical regardless of which
// member evaluates the group or in which order the API server returned the
// peers, so all workers contending for the same group serialize on one lock.
//
// A fallback groupID is appended when provided so that a group whose member
// set shrank after the initial evaluation (e.g. a peer was deleted) still
// contends on the same lock as the original evaluation.
func MemberKey(memberUIDs []types.UID, groupID string) string {
	ids := make([]string, 0, len(memberUIDs)+1)
	for _, uid := range memberUIDs {
		if uid != "" {
			ids = append(ids, string(uid))
		}
	}
	sort.Strings(ids)
	if groupID != "" {
		ids = append(ids, "gid:"+groupID)
	}
	key := "members:"
	for i, id := range ids {
		if i > 0 {
			key += "|"
		}
		key += id
	}
	return key
}
