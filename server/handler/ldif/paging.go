/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"sync"
	"time"
)

const (
	// pagingIdleTimeout is how long a paging cursor may sit unused before the
	// server drops it. This is only a safety net for clients which disappear
	// without abandoning their paging cursor; explicit abandon and connection
	// close both release the cursor immediately.
	pagingIdleTimeout = 5 * time.Minute

	// pagingMaxCursors bounds the number of concurrently active paging cursors
	// so that a misbehaving client cannot make the server hold an unbounded
	// number of result snapshots.
	pagingMaxCursors = 4096

	// pagingCookieLength is the number of random bytes in a paging cookie.
	pagingCookieLength = 16
)

type pagingStatus int

const (
	pagingOK pagingStatus = iota
	pagingNotFound
)

// pagingCursor is the server side state of one paged search. The entry list is
// a snapshot taken when the search started, so every page of a cursor is
// served from exactly the same result set. Offset is the number of entries
// already returned to the client.
//
// Page delivery for one cursor is serialized with mu, so concurrent continue
// requests on the same cookie each receive a distinct page instead of
// corrupting the shared offset. Cursor lifetime is managed by pagingStore.mu.
type pagingCursor struct {
	cookie string
	owner  string // connection identity, used to clean up on disconnect
	baseDN string
	scope  int
	filter string

	entries []*ldifEntry
	offset  int

	mu sync.Mutex // serializes page delivery, guards offset

	busy      bool   // guarded by pagingStore.mu
	abandoned bool   // guarded by pagingStore.mu
	epoch     uint64 // timer generation, guarded by pagingStore.mu
	lastUsed  uint64 // LRU ordering, guarded by pagingStore.mu
	timer     *time.Timer
}

// more reports if there are entries left after the currently returned pages.
func (c *pagingCursor) more() bool {
	return c.offset < len(c.entries)
}

// take returns the next page of entries and advances the cursor. The second
// return value reports whether more pages are available afterwards. A zero page
// size is treated as "everything that is left".
func (c *pagingCursor) take(pageSize uint32) ([]*ldifEntry, bool) {
	if c.offset >= len(c.entries) {
		return nil, false
	}
	n := len(c.entries) - c.offset
	if pageSize > 0 && int(pageSize) < n {
		n = int(pageSize)
	}
	page := c.entries[c.offset : c.offset+n]
	c.offset += n
	return page, c.more()
}

// pagingStore keeps track of active paging cursors.
type pagingStore struct {
	mu          sync.Mutex
	cursors     map[string]*pagingCursor
	idleTimeout time.Duration
	maxCursors  int
	sequence    uint64 // monotonic, orders cursors for LRU eviction
}

func newPagingStore(idleTimeout time.Duration, maxCursors int) *pagingStore {
	if idleTimeout <= 0 {
		idleTimeout = pagingIdleTimeout
	}
	if maxCursors <= 0 {
		maxCursors = pagingMaxCursors
	}
	return &pagingStore{
		cursors:     make(map[string]*pagingCursor),
		idleTimeout: idleTimeout,
		maxCursors:  maxCursors,
	}
}

// create registers a new cursor for the provided immutable result snapshot and
// returns it with its page delivery lock already held. The caller must hand it
// back through release after serving the first page.
func (s *pagingStore) create(owner, baseDN string, scope int, filter string, entries []*ldifEntry) (*pagingCursor, error) {
	s.mu.Lock()
	if len(s.cursors) >= s.maxCursors {
		if !s.evictOneLocked() {
			s.mu.Unlock()
			return nil, fmt.Errorf("too many active paging cursors")
		}
	}

	var cookie string
	for {
		cookie = newPagingCookie()
		if _, exists := s.cursors[cookie]; !exists {
			break
		}
	}

	c := &pagingCursor{
		cookie:  cookie,
		owner:   owner,
		baseDN:  baseDN,
		scope:   scope,
		filter:  filter,
		entries: entries,
		busy:    true,
	}
	s.sequence++
	c.epoch = s.sequence
	s.cursors[cookie] = c
	s.mu.Unlock()

	// The cookie is not known to any client yet, so taking the page delivery
	// lock after dropping the store lock cannot race with a continue request.
	c.mu.Lock()
	return c, nil
}

// acquire looks up the cursor and waits until any in-flight page request for it
// has finished. Concurrent continues of the same cookie are thus served in
// sequence, each receiving its own page. The returned cursor has its page
// delivery lock held and must be handed back through release. Unknown or
// already abandoned cursors report pagingNotFound.
func (s *pagingStore) acquire(cookie string) (*pagingCursor, pagingStatus) {
	s.mu.Lock()
	c, ok := s.cursors[cookie]
	if !ok {
		s.mu.Unlock()
		return nil, pagingNotFound
	}
	if c.timer != nil {
		c.timer.Stop()
	}
	// Mark the cursor busy while waiting for its page delivery lock. This
	// keeps idle expiry and LRU eviction from dropping it underneath us.
	c.busy = true
	s.mu.Unlock()

	c.mu.Lock()

	// The cursor may have been abandoned while we waited for its lock. Check
	// again now that we are the only user.
	s.mu.Lock()
	if s.cursors[c.cookie] != c || c.abandoned {
		s.mu.Unlock()
		c.mu.Unlock()
		return nil, pagingNotFound
	}
	// A previous in-flight request may have cleared busy in release while this
	// one was waiting for the lock, so claim the cursor again.
	c.busy = true
	if c.timer != nil {
		c.timer.Stop()
	}
	s.mu.Unlock()

	return c, pagingOK
}

// release finishes a request using the cursor. When more is false the cursor is
// dropped; otherwise its idle timer is re-armed. A cursor which was removed
// while a request was in flight (abandon, reload, disconnect) is not touched.
func (s *pagingStore) release(c *pagingCursor, more bool) {
	s.mu.Lock()
	if s.cursors[c.cookie] == c {
		c.busy = false
		if !more {
			s.removeLocked(c)
		} else {
			s.resetTimerLocked(c)
		}
	}
	s.mu.Unlock()
	c.mu.Unlock()
}

// remove abandons the cursor with the given cookie and reports whether the
// cursor existed. The cookie is invalid immediately, even if a page request for
// it is still in flight; such a request completes from its snapshot but the
// cursor cannot be continued afterwards.
func (s *pagingStore) remove(cookie string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	c, ok := s.cursors[cookie]
	if !ok {
		return false
	}
	s.removeLocked(c)
	return true
}

// removeByOwner drops all cursors owned by the provided connection identity.
// It is called when a client connection goes away.
func (s *pagingStore) removeByOwner(owner string) int {
	if owner == "" {
		return 0
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	removed := 0
	for _, c := range s.cursors {
		if c.owner == owner {
			s.removeLocked(c)
			removed++
		}
	}
	return removed
}

// invalidateAll drops every cursor and thereby invalidates all cookies issued
// before a directory reload.
func (s *pagingStore) invalidateAll() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, c := range s.cursors {
		s.removeLocked(c)
	}
}

// active returns the number of currently registered paging cursors.
func (s *pagingStore) active() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.cursors)
}

func (s *pagingStore) removeLocked(c *pagingCursor) {
	if s.cursors[c.cookie] != c {
		return
	}
	delete(s.cursors, c.cookie)
	c.abandoned = true
	c.busy = false
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
}

// evictOneLocked drops the oldest idle cursor. It returns false if all cursors
// are currently in use.
func (s *pagingStore) evictOneLocked() bool {
	var oldest *pagingCursor
	for _, c := range s.cursors {
		if c.busy {
			continue
		}
		if oldest == nil || c.lastUsed < oldest.lastUsed {
			oldest = c
		}
	}
	if oldest == nil {
		return false
	}
	s.removeLocked(oldest)
	return true
}

func (s *pagingStore) resetTimerLocked(c *pagingCursor) {
	s.sequence++
	c.lastUsed = s.sequence
	c.epoch++
	epoch := c.epoch
	if c.timer != nil {
		c.timer.Stop()
	}
	c.timer = time.AfterFunc(s.idleTimeout, func() {
		s.expire(c, epoch)
	})
}

func (s *pagingStore) expire(c *pagingCursor, epoch uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cursors[c.cookie] != c || c.busy || c.epoch != epoch {
		// Cursor was removed, is being used right now, or its timer was
		// re-armed after this timer fired.
		return
	}
	s.removeLocked(c)
}

func newPagingCookie() string {
	buf := make([]byte, pagingCookieLength)
	if _, err := rand.Read(buf); err != nil {
		// crypto/rand only fails in catastrophic environments; use a time
		// based fallback rather than handing out an empty cookie.
		fallback := fmt.Sprintf("%d", time.Now().UnixNano())
		return base64.RawURLEncoding.EncodeToString([]byte(fallback))
	}
	return base64.RawURLEncoding.EncodeToString(buf)
}
