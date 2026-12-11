/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-ldap/ldap/v3"
)

func testEntries(n int) []*ldifEntry {
	entries := make([]*ldifEntry, n)
	for i := range entries {
		entries[i] = &ldifEntry{Entry: &ldap.Entry{
			DN: fmt.Sprintf("uid=user%04d,ou=people,dc=example,dc=com", i),
		}}
	}
	return entries
}

func TestPagingStorePagesHaveNoDuplicatesOrGaps(t *testing.T) {
	store := newPagingStore(time.Minute, 10)
	const total = 103
	const pageSize = 10

	all := testEntries(total)
	cursor, err := store.create("conn-1", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", all)
	if err != nil {
		t.Fatal(err)
	}

	var got []*ldifEntry
	page, more := cursor.take(pageSize)
	got = append(got, page...)
	store.release(cursor, more)
	if len(page) != pageSize {
		t.Fatalf("first page size = %d, want %d", len(page), pageSize)
	}

	for more {
		cursor, status := store.acquire(cursor.cookie)
		if status != pagingOK {
			t.Fatalf("acquire status = %v", status)
		}
		page, more = cursor.take(pageSize)
		got = append(got, page...)
		store.release(cursor, more)
	}

	if len(got) != total {
		t.Fatalf("collected %d entries, want %d", len(got), total)
	}
	seen := make(map[*ldifEntry]bool, total)
	for i, entry := range got {
		if seen[entry] {
			t.Fatalf("duplicate entry at index %d: %s", i, entry.DN)
		}
		seen[entry] = true
		if entry != all[i] {
			t.Fatalf("entry at index %d = %s, want %s (order changed)", i, entry.DN, all[i].DN)
		}
	}
	if store.active() != 0 {
		t.Fatalf("active cursors after exhaustion = %d, want 0", store.active())
	}
}

func TestPagingStoreConcurrentContinueGetsDistinctPages(t *testing.T) {
	store := newPagingStore(time.Minute, 10)
	const total = 200
	const pageSize = 7

	cursor, err := store.create("conn-1", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", testEntries(total))
	if err != nil {
		t.Fatal(err)
	}
	firstPage, more := cursor.take(pageSize)
	store.release(cursor, more)
	if len(firstPage) != pageSize {
		t.Fatalf("first page size = %d", len(firstPage))
	}
	cookie := cursor.cookie

	var mu sync.Mutex
	collected := make(map[*ldifEntry]int)
	for _, e := range firstPage {
		collected[e]++
	}

	var wg sync.WaitGroup
	workers := 8
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				c, status := store.acquire(cookie)
				if status != pagingOK {
					return
				}
				page, more := c.take(pageSize)
				store.release(c, more)

				mu.Lock()
				for _, e := range page {
					collected[e]++
				}
				mu.Unlock()

				if !more {
					return
				}
			}
		}()
	}
	wg.Wait()

	if len(collected) != total {
		t.Fatalf("collected %d distinct entries, want %d", len(collected), total)
	}
	for entry, count := range collected {
		if count != 1 {
			t.Fatalf("entry %s returned %d times", entry.DN, count)
		}
	}
	if store.active() != 0 {
		t.Fatalf("active cursors = %d, want 0", store.active())
	}
}

func TestPagingStoreAbandonInvalidatesCookie(t *testing.T) {
	store := newPagingStore(time.Minute, 10)
	cursor, err := store.create("conn-1", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", testEntries(10))
	if err != nil {
		t.Fatal(err)
	}
	page, more := cursor.take(5)
	if len(page) != 5 || !more {
		t.Fatalf("unexpected first page len=%d more=%v", len(page), more)
	}
	store.release(cursor, more)
	cookie := cursor.cookie

	if !store.remove(cookie) {
		t.Fatal("remove reported cursor as unknown")
	}
	if store.active() != 0 {
		t.Fatalf("active cursors after abandon = %d, want 0", store.active())
	}
	if _, status := store.acquire(cookie); status != pagingNotFound {
		t.Fatalf("acquire after abandon = %v, want pagingNotFound", status)
	}
	if store.remove(cookie) {
		t.Fatal("second abandon of same cookie reported success")
	}
}

func TestPagingStoreReloadInvalidatesAll(t *testing.T) {
	store := newPagingStore(time.Minute, 10)
	cursor, err := store.create("conn-1", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", testEntries(10))
	if err != nil {
		t.Fatal(err)
	}
	store.release(cursor, true)

	store.invalidateAll()

	if store.active() != 0 {
		t.Fatalf("active cursors after reload = %d, want 0", store.active())
	}
	if _, status := store.acquire(cursor.cookie); status != pagingNotFound {
		t.Fatalf("acquire after reload = %v, want pagingNotFound", status)
	}
}

func TestPagingStoreRemoveByOwner(t *testing.T) {
	store := newPagingStore(time.Minute, 10)
	c1, err := store.create("conn-1", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", testEntries(4))
	if err != nil {
		t.Fatal(err)
	}
	store.release(c1, true)
	c2, err := store.create("conn-2", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", testEntries(4))
	if err != nil {
		t.Fatal(err)
	}
	store.release(c2, true)

	if removed := store.removeByOwner("conn-1"); removed != 1 {
		t.Fatalf("removeByOwner removed %d cursors, want 1", removed)
	}
	if store.active() != 1 {
		t.Fatalf("active cursors = %d, want 1", store.active())
	}
	if _, status := store.acquire(c1.cookie); status != pagingNotFound {
		t.Fatalf("cursor of closed connection still available: %v", status)
	}
	if _, status := store.acquire(c2.cookie); status != pagingOK {
		t.Fatalf("cursor of other connection not available: %v", status)
	}
	store.release(c2, false)
}

func TestPagingStoreIdleExpiry(t *testing.T) {
	store := newPagingStore(30*time.Millisecond, 10)
	cursor, err := store.create("conn-1", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", testEntries(4))
	if err != nil {
		t.Fatal(err)
	}
	cursor.take(2)
	store.release(cursor, true)

	deadline := time.Now().Add(2 * time.Second)
	for store.active() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if store.active() != 0 {
		t.Fatal("idle cursor was not expired")
	}
	if _, status := store.acquire(cursor.cookie); status != pagingNotFound {
		t.Fatalf("acquire after expiry = %v, want pagingNotFound", status)
	}
}

func TestPagingStoreMaxCursors(t *testing.T) {
	store := newPagingStore(time.Minute, 2)
	var cookies []string
	for i := 0; i < 2; i++ {
		c, err := store.create("conn-1", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", testEntries(2))
		if err != nil {
			t.Fatal(err)
		}
		cookies = append(cookies, c.cookie)
		store.release(c, true)
	}

	c, err := store.create("conn-1", "dc=example,dc=com", ldap.ScopeWholeSubtree, "(objectClass=*)", testEntries(2))
	if err != nil {
		t.Fatalf("create with full store failed: %v", err)
	}
	store.release(c, true)

	if store.active() != 2 {
		t.Fatalf("active cursors = %d, want 2", store.active())
	}
	if _, status := store.acquire(cookies[0]); status != pagingNotFound {
		t.Fatalf("oldest cursor was not evicted: %v", status)
	}
}

func TestPagingCursorTakeZeroSizeReturnsRest(t *testing.T) {
	cursor := &pagingCursor{entries: testEntries(5)}
	page, more := cursor.take(0)
	if len(page) != 5 || more {
		t.Fatalf("take(0) returned len=%d more=%v", len(page), more)
	}
	page, more = cursor.take(3)
	if len(page) != 0 || more {
		t.Fatalf("take after exhaustion returned len=%d more=%v", len(page), more)
	}
}

func TestNewPagingCookieIsUniqueAndOpaque(t *testing.T) {
	seen := make(map[string]bool)
	for i := 0; i < 1000; i++ {
		c := newPagingCookie()
		if c == "" {
			t.Fatal("empty cookie")
		}
		if seen[c] {
			t.Fatalf("duplicate cookie %q", c)
		}
		seen[c] = true
	}
}
