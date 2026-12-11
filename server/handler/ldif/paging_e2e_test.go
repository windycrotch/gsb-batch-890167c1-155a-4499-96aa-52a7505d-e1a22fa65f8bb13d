/*
 * SPDX-License-Identifier: Apache-2.0
 * Copyright 2021 The LibreGraph Authors.
 */

package ldif

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-ldap/ldap/v3"
	"github.com/sirupsen/logrus"

	"github.com/libregraph/idm/pkg/ldapserver"
)

const testBaseDN = "dc=example,dc=com"

// startTestServer generates an LDIF with n users, starts a real LDAP listener
// on loopback and returns the address, the concrete handler and a stop func.
func startTestServer(t *testing.T, n int) (string, *ldifHandler, func()) {
	t.Helper()

	dir := t.TempDir()
	fn := filepath.Join(dir, "users.ldif")
	var b strings.Builder
	b.WriteString("dn: " + testBaseDN + "\nobjectClass: top\ndc: example\n\n")
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "dn: uid=user%05d,ou=people,%s\n", i, testBaseDN)
		b.WriteString("objectClass: inetOrgPerson\n")
		b.WriteString("objectClass: posixAccount\n")
		fmt.Fprintf(&b, "uid: user%05d\n", i)
		fmt.Fprintf(&b, "cn: User %05d\n", i)
		fmt.Fprintf(&b, "sn: Number%05d\n", i)
		fmt.Fprintf(&b, "uidNumber: %d\n", 10000+i)
		b.WriteString("userPassword: secret\n\n")
	}
	if err := os.WriteFile(fn, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}

	logger := logrus.New()
	logger.SetLevel(logrus.PanicLevel)

	h, err := NewLDIFHandler(logger, fn, &Options{
		BaseDN:                  testBaseDN,
		AdminDN:                 "cn=admin," + testBaseDN,
		AllowLocalAnonymousBind: true,
	})
	if err != nil {
		t.Fatalf("NewLDIFHandler: %v", err)
	}

	srv := ldapserver.NewServer()
	srv.AddFunc("", h)
	srv.BindFunc("", h)
	srv.DeleteFunc("", h)
	srv.ModifyFunc("", h)
	srv.ModifyDNFunc("", h)
	srv.PasswordExOpFunc("", h)
	srv.SearchFunc("", h)
	srv.CloseFunc("", h)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = srv.Serve(ln)
	}()

	stop := func() {
		close(srv.Quit)
	}
	return ln.Addr().String(), h.(*ldifHandler), stop
}

func dialTest(t *testing.T, addr string) *ldap.Conn {
	t.Helper()
	conn, err := ldap.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("ldap dial: %v", err)
	}
	conn.SetTimeout(30 * time.Second)
	return conn
}

func searchRequest(pageSize uint32, cookie []byte) *ldap.SearchRequest {
	req := ldap.NewSearchRequest(
		testBaseDN,
		ldap.ScopeWholeSubtree,
		ldap.NeverDerefAliases,
		0, 0, false,
		"(objectClass=inetOrgPerson)",
		[]string{"uid", "cn"},
		nil,
	)
	req.Controls = append(req.Controls, &ldap.ControlPaging{
		PagingSize: pageSize,
		Cookie:     cookie,
	})
	return req
}

func pagingCookieOf(t *testing.T, res *ldap.SearchResult) []byte {
	t.Helper()
	control := ldap.FindControl(res.Controls, ldap.ControlTypePaging)
	if control == nil {
		t.Fatal("response has no paging control")
	}
	return control.(*ldap.ControlPaging).Cookie
}

func fullSearch(t *testing.T, conn *ldap.Conn) []string {
	t.Helper()
	// No paging control at all: this is the reference single-shot search.
	res, err := conn.Search(ldap.NewSearchRequest(
		testBaseDN,
		ldap.ScopeWholeSubtree,
		ldap.NeverDerefAliases,
		0, 0, false,
		"(objectClass=inetOrgPerson)",
		[]string{"uid", "cn"},
		nil,
	))
	if err != nil {
		t.Fatalf("full search: %v", err)
	}
	return dnsOf(res.Entries)
}

func dnsOf(entries []*ldap.Entry) []string {
	dns := make([]string, 0, len(entries))
	for _, e := range entries {
		dns = append(dns, strings.ToLower(e.DN))
	}
	sort.Strings(dns)
	return dns
}

// pagedSearch walks all pages with the given page size and returns the entries
// in server order plus the number of page requests made.
func pagedSearch(t *testing.T, conn *ldap.Conn, pageSize uint32) ([]string, int) {
	t.Helper()
	var dns []string
	var cookie []byte
	requests := 0
	for {
		res, err := conn.Search(searchRequest(pageSize, cookie))
		if err != nil {
			t.Fatalf("paged search request %d: %v", requests, err)
		}
		requests++
		for _, e := range res.Entries {
			dns = append(dns, strings.ToLower(e.DN))
		}
		cookie = pagingCookieOf(t, res)
		if len(cookie) == 0 {
			return dns, requests
		}
	}
}

func TestPagingEndToEndMatchesFullSearch(t *testing.T) {
	addr, _, stop := startTestServer(t, 253)
	defer stop()

	conn := dialTest(t, addr)
	defer conn.Close()

	want := fullSearch(t, conn)
	got, requests := pagedSearch(t, conn, 25)

	if requests != 11 { // 253 entries / 25 per page, plus the final short page
		t.Fatalf("page requests = %d, want 11", requests)
	}
	sorted := append([]string(nil), got...)
	sort.Strings(sorted)
	if len(sorted) != len(want) {
		t.Fatalf("paged search returned %d entries, want %d", len(sorted), len(want))
	}
	for i := range want {
		if sorted[i] != want[i] {
			t.Fatalf("entry %d = %q, want %q", i, sorted[i], want[i])
		}
	}
	// Within a paged walk the server order is stable and free of repeats.
	seen := make(map[string]bool, len(got))
	for _, dn := range got {
		if seen[dn] {
			t.Fatalf("duplicate entry %q in paged result", dn)
		}
		seen[dn] = true
	}
}

func TestPagingEndToEndEmptyResultHasNoCookie(t *testing.T) {
	addr, h, stop := startTestServer(t, 5)
	defer stop()

	conn := dialTest(t, addr)
	defer conn.Close()

	req := ldap.NewSearchRequest(testBaseDN, ldap.ScopeWholeSubtree, ldap.NeverDerefAliases,
		0, 0, false, "(uid=does-not-exist)", []string{"uid"}, nil)
	req.Controls = append(req.Controls, &ldap.ControlPaging{PagingSize: 10})
	res, err := conn.Search(req)
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if len(res.Entries) != 0 {
		t.Fatalf("got %d entries, want 0", len(res.Entries))
	}
	if cookie := pagingCookieOf(t, res); len(cookie) != 0 {
		t.Fatalf("empty result returned cookie %q", cookie)
	}
	if n := h.paging.active(); n != 0 {
		t.Fatalf("active cursors = %d, want 0", n)
	}
}

func TestPagingEndToEndAbandonThenReuseIsRejected(t *testing.T) {
	addr, h, stop := startTestServer(t, 40)
	defer stop()

	conn := dialTest(t, addr)
	defer conn.Close()

	first, err := conn.Search(searchRequest(10, nil))
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	if len(first.Entries) != 10 {
		t.Fatalf("first page has %d entries, want 10", len(first.Entries))
	}
	cookie := pagingCookieOf(t, first)
	if len(cookie) == 0 {
		t.Fatal("first page has no cookie")
	}
	if n := h.paging.active(); n != 1 {
		t.Fatalf("active cursors = %d, want 1", n)
	}

	// Abandon the paging sequence by sending the cookie with page size 0.
	abandon, err := conn.Search(searchRequest(0, cookie))
	if err != nil {
		t.Fatalf("abandon: %v", err)
	}
	if len(abandon.Entries) != 0 {
		t.Fatalf("abandon returned %d entries, want 0", len(abandon.Entries))
	}
	if n := h.paging.active(); n != 0 {
		t.Fatalf("active cursors after abandon = %d, want 0", n)
	}

	// Reusing the abandoned cookie must be rejected, not silently empty.
	_, err = conn.Search(searchRequest(10, cookie))
	if err == nil {
		t.Fatal("continue after abandon succeeded, want rejection")
	}
	if !ldap.IsErrorWithCode(err, ldap.LDAPResultUnwillingToPerform) {
		t.Fatalf("continue after abandon = %v, want result code %d", err, ldap.LDAPResultUnwillingToPerform)
	}

	// Abandoning twice is also rejected.
	if _, err = conn.Search(searchRequest(0, cookie)); !ldap.IsErrorWithCode(err, ldap.LDAPResultUnwillingToPerform) {
		t.Fatalf("second abandon = %v, want result code %d", err, ldap.LDAPResultUnwillingToPerform)
	}

	// The connection stays usable for unrelated searches after the error.
	if _, err := conn.Search(ldap.NewSearchRequest(testBaseDN, ldap.ScopeWholeSubtree,
		ldap.NeverDerefAliases, 0, 0, false, "(uid=user00000)", []string{"uid"}, nil)); err != nil {
		t.Fatalf("search after paging error: %v", err)
	}
}

func TestPagingEndToEndUnknownCookieIsRejected(t *testing.T) {
	addr, _, stop := startTestServer(t, 5)
	defer stop()

	conn := dialTest(t, addr)
	defer conn.Close()

	_, err := conn.Search(searchRequest(10, []byte("no-such-cursor")))
	if !ldap.IsErrorWithCode(err, ldap.LDAPResultUnwillingToPerform) {
		t.Fatalf("unknown cookie = %v, want result code %d", err, ldap.LDAPResultUnwillingToPerform)
	}
}

func TestPagingEndToEndCursorIsNotSharedBetweenClients(t *testing.T) {
	addr, h, stop := startTestServer(t, 120)
	defer stop()

	connA := dialTest(t, addr)
	defer connA.Close()
	connB := dialTest(t, addr)
	defer connB.Close()

	firstA, err := connA.Search(searchRequest(20, nil))
	if err != nil {
		t.Fatalf("client A first page: %v", err)
	}
	firstB, err := connB.Search(searchRequest(20, nil))
	if err != nil {
		t.Fatalf("client B first page: %v", err)
	}
	cookieA := pagingCookieOf(t, firstA)
	cookieB := pagingCookieOf(t, firstB)
	if string(cookieA) == string(cookieB) {
		t.Fatal("two clients received the same paging cookie")
	}
	if n := h.paging.active(); n != 2 {
		t.Fatalf("active cursors = %d, want 2", n)
	}

	restA, err := connA.Search(searchRequest(20, cookieA))
	if err != nil {
		t.Fatalf("client A second page: %v", err)
	}
	if len(restA.Entries) != 20 {
		t.Fatalf("client A second page has %d entries, want 20", len(restA.Entries))
	}
	// Client A's continuation must not disturb client B's cursor.
	restB, err := connB.Search(searchRequest(20, cookieB))
	if err != nil {
		t.Fatalf("client B second page: %v", err)
	}
	if len(restB.Entries) != 20 {
		t.Fatalf("client B second page has %d entries, want 20", len(restB.Entries))
	}
	for i := range restB.Entries {
		if strings.ToLower(restB.Entries[i].DN) != strings.ToLower(restA.Entries[i].DN) {
			t.Fatalf("clients see different sequences at %d: %q vs %q", i,
				restA.Entries[i].DN, restB.Entries[i].DN)
		}
	}

	// Abandon both so nothing is left behind.
	if _, err := connA.Search(searchRequest(0, cookieA)); err != nil {
		t.Fatalf("client A abandon: %v", err)
	}
	if _, err := connB.Search(searchRequest(0, cookieB)); err != nil {
		t.Fatalf("client B abandon: %v", err)
	}
	if n := h.paging.active(); n != 0 {
		t.Fatalf("active cursors = %d, want 0", n)
	}
}

func TestPagingEndToEndConcurrentContinueSameCursor(t *testing.T) {
	addr, h, stop := startTestServer(t, 300)
	defer stop()

	conn := dialTest(t, addr)
	defer conn.Close()

	first, err := conn.Search(searchRequest(20, nil))
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	cookie := pagingCookieOf(t, first)

	// Hammer the same cursor from several goroutines. Every request must end
	// with a definite result code and the union of all entries must be free of
	// duplicates and gaps.
	var mu sync.Mutex
	seen := make(map[string]int)
	for _, e := range first.Entries {
		seen[strings.ToLower(e.DN)]++
	}
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dialTest(t, addr)
			defer c.Close()
			cur := cookie
			for len(cur) > 0 {
				res, err := c.Search(searchRequest(20, cur))
				if err != nil {
					if !ldap.IsErrorWithCode(err, ldap.LDAPResultUnwillingToPerform) {
						t.Errorf("concurrent continue: %v", err)
					}
					return
				}
				mu.Lock()
				for _, e := range res.Entries {
					seen[strings.ToLower(e.DN)]++
				}
				mu.Unlock()
				cur = pagingCookieOf(t, res)
			}
		}()
	}
	wg.Wait()

	if n := h.paging.active(); n != 0 {
		t.Fatalf("active cursors = %d, want 0", n)
	}
	if len(seen) != 300 {
		t.Fatalf("saw %d distinct entries, want 300", len(seen))
	}
	for dn, count := range seen {
		if count != 1 {
			t.Fatalf("entry %q returned %d times", dn, count)
		}
	}
}

func TestPagingEndToEndReloadInvalidatesCursor(t *testing.T) {
	addr, h, stop := startTestServer(t, 50)
	defer stop()

	conn := dialTest(t, addr)
	defer conn.Close()

	first, err := conn.Search(searchRequest(10, nil))
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	cookie := pagingCookieOf(t, first)
	if len(cookie) == 0 {
		t.Fatal("first page has no cookie")
	}

	if err := h.Reload(context.Background()); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if n := h.paging.active(); n != 0 {
		t.Fatalf("active cursors after reload = %d, want 0", n)
	}

	if _, err := conn.Search(searchRequest(10, cookie)); !ldap.IsErrorWithCode(err, ldap.LDAPResultUnwillingToPerform) {
		t.Fatalf("continue after reload = %v, want result code %d", err, ldap.LDAPResultUnwillingToPerform)
	}
}

func TestPagingEndToEndDisconnectReleasesCursor(t *testing.T) {
	addr, h, stop := startTestServer(t, 50)
	defer stop()

	conn := dialTest(t, addr)
	first, err := conn.Search(searchRequest(10, nil))
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	if cookie := pagingCookieOf(t, first); len(cookie) == 0 {
		t.Fatal("first page has no cookie")
	}
	if n := h.paging.active(); n != 1 {
		t.Fatalf("active cursors = %d, want 1", n)
	}

	// Dropping the connection without abandon must release the cursor.
	if err := conn.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for h.paging.active() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := h.paging.active(); n != 0 {
		t.Fatalf("active cursors after disconnect = %d, want 0", n)
	}
}

func TestPagingEndToEndCursorDoesNotSurviveRestart(t *testing.T) {
	// A "restart" is represented by a fresh handler: cookies are process memory
	// only and are random per instance, so a cookie from the old instance can
	// never be found by the new one.
	addrOld, _, stopOld := startTestServer(t, 20)
	defer stopOld()

	conn := dialTest(t, addrOld)
	defer conn.Close()
	first, err := conn.Search(searchRequest(5, nil))
	if err != nil {
		t.Fatalf("first page: %v", err)
	}
	cookie := pagingCookieOf(t, first)
	if len(cookie) == 0 {
		t.Fatal("first page has no cookie")
	}

	addrNew, hNew, stopNew := startTestServer(t, 20)
	defer stopNew()

	connNew := dialTest(t, addrNew)
	defer connNew.Close()
	if _, err := connNew.Search(searchRequest(5, cookie)); !ldap.IsErrorWithCode(err, ldap.LDAPResultUnwillingToPerform) {
		t.Fatalf("old cookie on new server = %v, want result code %d", err, ldap.LDAPResultUnwillingToPerform)
	}
	if n := hNew.paging.active(); n != 0 {
		t.Fatalf("active cursors on new server = %d, want 0", n)
	}
}

func TestPagingEndToEndPerformanceAndMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping paging benchmark in short mode")
	}
	if raceEnabled {
		t.Skip("skipping timing assertions under the race detector")
	}

	const (
		total    = 5000
		pageSize = 100
		clients  = 20
	)
	addr, h, stop := startTestServer(t, total)
	defer stop()

	conn := dialTest(t, addr)
	defer conn.Close()

	// Warm up both code paths so the measurement is not dominated by one-off
	// allocation growth of the first 5000-entry result.
	_ = fullSearch(t, conn)
	_, _ = pagedSearch(t, conn, pageSize)
	runtime.GC()

	// Baseline: the best of a couple of full searches. Taking the minimum
	// filters out GC pauses which would otherwise randomly inflate the ratio.
	var baseline time.Duration
	var want []string
	for i := 0; i < 3; i++ {
		start := time.Now()
		want = fullSearch(t, conn)
		d := time.Since(start)
		if baseline == 0 || d < baseline {
			baseline = d
		}
	}
	if len(want) != total {
		t.Fatalf("full search returned %d entries, want %d", len(want), total)
	}

	// Sequential paging of all pages, also best of a few runs.
	var paged time.Duration
	var requests int
	var got []string
	for i := 0; i < 3; i++ {
		start := time.Now()
		got, requests = pagedSearch(t, conn, pageSize)
		d := time.Since(start)
		if paged == 0 || d < paged {
			paged = d
		}
	}
	if len(got) != total || requests != total/pageSize {
		t.Fatalf("paged search returned %d entries in %d requests, want %d in %d",
			len(got), requests, total, total/pageSize)
	}
	ratio := float64(paged) / float64(baseline)
	t.Logf("full search %v, paged search %v (%.2fx, %d requests)", baseline, paged, ratio, requests)
	if ratio > 3 {
		t.Fatalf("paged search took %.2fx of a full search, want <= 3x", ratio)
	}

	// --- Concurrent clients ---
	// First establish the single-client retained-memory baseline: one open
	// cursor holding a snapshot of the whole result set.
	baselineClient := dialTest(t, addr)
	defer baselineClient.Close()
	baseFirst, err := baselineClient.Search(searchRequest(pageSize, nil))
	if err != nil {
		t.Fatalf("baseline client first page: %v", err)
	}
	baseCookie := pagingCookieOf(t, baseFirst)
	if len(baseCookie) == 0 {
		t.Fatal("baseline client did not receive a cookie")
	}

	runtime.GC()
	var memSingle runtime.MemStats
	runtime.ReadMemStats(&memSingle)

	// Open 20 concurrent paging sessions and keep each cursor alive on its
	// first page, then measure the retained heap with those cursors present.
	cons := make([]*ldap.Conn, 0, clients)
	cookies := make([]([]byte), 0, clients)
	defer func() {
		for _, c := range cons {
			c.Close()
		}
	}()
	for i := 0; i < clients; i++ {
		c := dialTest(t, addr)
		res, err := c.Search(searchRequest(pageSize, nil))
		if err != nil {
			t.Fatalf("client %d first page: %v", i, err)
		}
		cookie := pagingCookieOf(t, res)
		if len(cookie) == 0 {
			t.Fatalf("client %d did not receive a cookie", i)
		}
		cons = append(cons, c)
		cookies = append(cookies, cookie)
	}

	runtime.GC()
	var memConcurrent runtime.MemStats
	runtime.ReadMemStats(&memConcurrent)
	growth := int64(memConcurrent.HeapAlloc) - int64(memSingle.HeapAlloc)
	t.Logf("retained heap with %d concurrent paging cursors relative to 1 cursor: %.2f MB",
		clients, float64(growth)/(1024*1024))
	if growth > 8*1024*1024 {
		t.Fatalf("retained heap growth %.2f MB exceeds 8 MB", float64(growth)/(1024*1024))
	}

	// Let every client page to the end while recording per-request latency.
	// Continuation requests (a cookie is passed in) are measured separately
	// from the first page of a sequence, since the first page has to resolve
	// the whole result set.
	var latencyMu sync.Mutex
	var contLatencies []time.Duration
	var firstLatencies []time.Duration
	var wg sync.WaitGroup
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(c *ldap.Conn, cookie []byte) {
			defer wg.Done()
			for {
				start := time.Now()
				res, err := c.Search(searchRequest(pageSize, cookie))
				d := time.Since(start)
				latencyMu.Lock()
				if len(cookie) == 0 {
					firstLatencies = append(firstLatencies, d)
				} else {
					contLatencies = append(contLatencies, d)
				}
				latencyMu.Unlock()
				if err != nil {
					t.Errorf("concurrent paged search: %v", err)
					return
				}
				cookie = pagingCookieOf(t, res)
				if len(cookie) == 0 {
					return
				}
			}
		}(cons[i], cookies[i])
	}
	wg.Wait()

	// Abandon the baseline client's cursor so nothing is left behind.
	if _, err := baselineClient.Search(searchRequest(0, baseCookie)); err != nil {
		t.Fatalf("baseline client abandon: %v", err)
	}

	percentile := func(samples []time.Duration, p float64) time.Duration {
		if len(samples) == 0 {
			return 0
		}
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
		idx := int(float64(len(samples)) * p)
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		return samples[idx]
	}
	contP95 := percentile(contLatencies, 0.95)
	firstP95 := percentile(firstLatencies, 0.95)
	t.Logf("continuation latency: p95 %v over %d requests (first-page p95 %v over %d)",
		contP95, len(contLatencies), firstP95, len(firstLatencies))
	if contP95 > 200*time.Millisecond {
		t.Fatalf("continuation p95 latency %v exceeds 200ms", contP95)
	}

	// All cursors must be gone once all clients finished.
	deadline := time.Now().Add(5 * time.Second)
	for h.paging.active() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := h.paging.active(); n != 0 {
		t.Fatalf("active cursors after all clients finished = %d, want 0", n)
	}
}
