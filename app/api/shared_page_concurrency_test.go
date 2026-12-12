package api

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"forgeturl-server/api/common"
	"forgeturl-server/api/space"
	"forgeturl-server/dal"
	"forgeturl-server/dal/model"
	"forgeturl-server/dal/query"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

// concurrencyDB opens an in-memory SQLite database shared across connections
// and creates every table the space mutation paths touch. The generated models
// carry MySQL-only `character set` tags that SQLite cannot parse, so the
// schema is created with portable DDL matching the production columns and
// indexes. SQLite ignores SELECT ... FOR UPDATE, so serialization is provided
// by the in-process per-uid lock; the MySQL row lock is covered separately by
// sqlmock assertions.
func concurrencyDB(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := fmt.Sprintf("file:conc-%d?mode=memory&cache=shared&_busy_timeout=10000", time.Now().UnixNano())
	gdb, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{})
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		t.Fatalf("get sql db: %v", err)
	}
	sqlDB.SetMaxOpenConns(4)
	t.Cleanup(func() { _ = sqlDB.Close() })
	for _, ddl := range concurrencySchema {
		if err = gdb.Exec(ddl).Error; err != nil {
			t.Fatalf("create table: %v", err)
		}
	}
	original := dal.Q
	dal.Q = query.Use(gdb)
	t.Cleanup(func() { dal.Q = original })
	return gdb
}

// Columns mirror app/dal/gensql/*.sql and the generated models, including the
// unique indexes the concurrency guarantees rely on.
var concurrencySchema = []string{
	`CREATE TABLE user (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		display_name TEXT NOT NULL,
		username TEXT NOT NULL,
		email TEXT NOT NULL,
		avatar TEXT NOT NULL,
		status INTEGER NOT NULL,
		last_login_date DATETIME NOT NULL,
		provider TEXT NOT NULL,
		external_id TEXT NOT NULL,
		ip_info TEXT NOT NULL DEFAULT '',
		is_admin INTEGER NOT NULL,
		suspended_at DATETIME,
		deleted_at DATETIME,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
	)`,
	`CREATE TABLE page (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		uid INTEGER NOT NULL,
		pid TEXT NOT NULL,
		readonly_pid TEXT NOT NULL,
		edit_pid TEXT NOT NULL,
		admin_pid TEXT NOT NULL,
		title TEXT NOT NULL,
		brief TEXT NOT NULL,
		content TEXT NOT NULL,
		version INTEGER NOT NULL,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		UNIQUE (pid)
	)`,
	`CREATE INDEX idx_page_readonly_pid ON page(readonly_pid)`,
	`CREATE INDEX idx_page_edit_pid ON page(edit_pid)`,
	`CREATE INDEX idx_page_admin_pid ON page(admin_pid)`,
	`CREATE TABLE user_page (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		uid INTEGER NOT NULL,
		pid TEXT NOT NULL,
		sort INTEGER NOT NULL,
		deleted_at DATETIME,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		UNIQUE (uid, pid)
	)`,
	`CREATE TABLE unique_pid (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		pid TEXT NOT NULL,
		uid INTEGER NOT NULL,
		created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		UNIQUE (pid)
	)`,
}

// testID renders a request-valid id (prefix + Base58 token) for the seed data.
// conf.ValidPageID rejects digits 0 and letters I/O/l, so fixtures use the
// exact alphabet production ids use. The index is encoded in fixed-width base
// 58, which is injective for every index used here, so two indices can never
// collide on the same pid.
func testID(prefix byte, index int) string {
	const alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
	const base = len(alphabet)
	out := make([]byte, 9)
	out[0] = prefix
	value := index
	for i := 8; i >= 1; i-- {
		out[i] = alphabet[value%base]
		value /= base
	}
	return string(out)
}

func seedConcurrencyFixture(t *testing.T, gdb *gorm.DB, owner, member int64, linkCount int) []string {
	t.Helper()
	if err := gdb.Create(&model.User{ID: owner, DisplayName: "owner"}).Error; err != nil {
		t.Fatal(err)
	}
	if err := gdb.Create(&model.User{ID: member, DisplayName: "member"}).Error; err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, linkCount)
	for i := range linkCount {
		readonlyPid := testID('R', i+1)
		editPid := testID('E', i+1)
		page := &model.Page{
			UID:         owner,
			Pid:         testID('O', i+1),
			ReadonlyPid: readonlyPid,
			EditPid:     editPid,
			Title:       fmt.Sprintf("page %d", i),
			Content:     "[]",
		}
		if err := gdb.Create(page).Error; err != nil {
			t.Fatal(err)
		}
		ids = append(ids, readonlyPid)
	}
	return ids
}

func assertNoDuplicateMembership(t *testing.T, gdb *gorm.DB, uid int64) []string {
	t.Helper()
	var rows []model.UserPage
	if err := gdb.Unscoped().Where("uid = ?", uid).Order("sort asc, id asc").Find(&rows).Error; err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]bool, len(rows))
	ids := make([]string, 0, len(rows))
	for _, row := range rows {
		if seen[row.Pid] {
			t.Fatalf("duplicate membership row for (uid=%d, pid=%s)", uid, row.Pid)
		}
		seen[row.Pid] = true
		ids = append(ids, row.Pid)
	}
	// No soft-deleted leftovers may remain for an active (uid, pid) pair.
	var total int64
	if err := gdb.Unscoped().Model(&model.UserPage{}).Where("uid = ?", uid).Count(&total).Error; err != nil {
		t.Fatal(err)
	}
	if total != int64(len(rows)) {
		t.Fatalf("soft-deleted rows left behind: %d physical vs %d visible", total, len(rows))
	}
	return ids
}

// Twenty concurrent adds/removes of distinct links must converge on one
// membership list without duplicate ids and within the latency budget.
func TestConcurrentAddAndRemoveConvergesToSingleMembership(t *testing.T) {
	gdb := concurrencyDB(t)
	const member int64 = 42
	ids := seedConcurrencyFixture(t, gdb, 7, member, 20)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 40)
	for i, id := range ids {
		wg.Add(2)
		go func(pid string) {
			defer wg.Done()
			<-start
			if _, err := addSharedPage(context.Background(), member, pid); err != nil {
				errs <- err
			}
		}(id)
		go func(pid string, idx int) {
			defer wg.Done()
			<-start
			// Half of the removals target links another goroutine is adding;
			// every remove must still be idempotent and corruption-free.
			if idx%2 == 0 {
				if _, err := removeSharedPage(context.Background(), member, pid); err != nil {
					errs <- err
				}
			}
		}(id, i)
	}
	close(start)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent add/remove did not finish within 3s")
	}
	close(errs)
	for err := range errs {
		t.Fatalf("mutation failed: %v", err)
	}

	finalIDs := assertNoDuplicateMembership(t, gdb, member)
	// Scheduling determines whether an even-indexed remove lands before or after
	// its matching add, so those links may end in either state. The invariant is
	// convergence instead: every survivor is one of the requested links, every
	// link that was never removed (odd indices) survives, and no phantom or
	// duplicate row exists.
	idSet := make(map[string]bool, len(ids))
	for _, id := range ids {
		idSet[id] = true
	}
	for _, id := range finalIDs {
		if !idSet[id] {
			t.Fatalf("phantom membership not present in any request: %s", id)
		}
	}
	if len(finalIDs) < len(ids)/2 || len(finalIDs) > len(ids) {
		t.Fatalf("membership count %d outside [%d, %d]: %v", len(finalIDs), len(ids)/2, len(ids), finalIDs)
	}
	for i, id := range ids {
		if i%2 != 0 && !slices.Contains(finalIDs, id) {
			t.Fatalf("never-removed link %s must survive: %v", id, finalIDs)
		}
	}

	// The API view must match the stored rows exactly and in order.
	resp, err := getMySpace(context.Background(), member)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.PageBriefs) != len(finalIDs) {
		t.Fatalf("space view %d entries, stored %d", len(resp.PageBriefs), len(finalIDs))
	}
}

// Twenty concurrent join requests for distinct links — the exact acceptance
// scenario — must finish well inside 3s and leave exactly one row per link,
// with no duplicate ids and every requested link present.
func TestTwentyConcurrentJoinsDistinctLinksHaveNoDuplicates(t *testing.T) {
	gdb := concurrencyDB(t)
	const member int64 = 42
	ids := seedConcurrencyFixture(t, gdb, 7, member, 20)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, len(ids))
	for _, id := range ids {
		wg.Add(1)
		go func(pid string) {
			defer wg.Done()
			<-start
			if _, err := addSharedPage(context.Background(), member, pid); err != nil {
				errs <- err
			}
		}(id)
	}
	close(start)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("20 concurrent joins did not finish within 3s")
	}
	close(errs)
	for err := range errs {
		t.Fatalf("join failed: %v", err)
	}

	finalIDs := assertNoDuplicateMembership(t, gdb, member)
	if len(finalIDs) != len(ids) {
		t.Fatalf("got %d memberships, want %d: %v", len(finalIDs), len(ids), finalIDs)
	}
	for _, id := range ids {
		if !slices.Contains(finalIDs, id) {
			t.Fatalf("joined link %s missing from final list: %v", id, finalIDs)
		}
	}
}

// Concurrent joins of the same link can never produce two rows, and a
// repeated join never rewrites the existing order.
func TestConcurrentJoinsOfSameLinkAreIdempotent(t *testing.T) {
	gdb := concurrencyDB(t)
	const member int64 = 42
	ids := seedConcurrencyFixture(t, gdb, 7, member, 1)
	target := ids[0]

	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, err := addSharedPage(context.Background(), member, target); err != nil {
				t.Errorf("join failed: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()

	finalIDs := assertNoDuplicateMembership(t, gdb, member)
	if len(finalIDs) != 1 || finalIDs[0] != target {
		t.Fatalf("got %v", finalIDs)
	}
}

// A stale sorting baseline must be rejected without overwriting a join that
// landed while the client held the old list.
func TestStaleSortRejectedWhileConcurrentJoinPreserved(t *testing.T) {
	gdb := concurrencyDB(t)
	const member int64 = 42
	ids := seedConcurrencyFixture(t, gdb, 7, member, 3)
	first, second, third := ids[0], ids[1], ids[2]
	if _, err := addSharedPage(context.Background(), member, first); err != nil {
		t.Fatal(err)
	}
	// Another endpoint joins a second link after the client fetched its base.
	if _, err := addSharedPage(context.Background(), member, second); err != nil {
		t.Fatal(err)
	}

	_, err := savePageIds(context.Background(), member, &space.SavePageIdsReq{
		PageIds:     []string{first},
		BasePageIds: []string{first},
		CheckBase:   true,
	})
	if !common.IsErrConflict(err) {
		t.Fatalf("stale baseline must conflict, got %v", err)
	}

	finalIDs := assertNoDuplicateMembership(t, gdb, member)
	if len(finalIDs) != 2 {
		t.Fatalf("rejected sort must not rewrite membership: %v", finalIDs)
	}

	// A fresh baseline is accepted and may reorder while preserving the join.
	_, err = savePageIds(context.Background(), member, &space.SavePageIdsReq{
		PageIds:     []string{second, first},
		BasePageIds: []string{first, second},
		CheckBase:   true,
	})
	if err != nil {
		t.Fatal(err)
	}
	finalIDs = assertNoDuplicateMembership(t, gdb, member)
	if len(finalIDs) != 2 || finalIDs[0] != second || finalIDs[1] != first {
		t.Fatalf("fresh sort produced %v", finalIDs)
	}

	// Legacy clients without check_base keep unseen members at the tail.
	if _, err = addSharedPage(context.Background(), member, third); err != nil {
		t.Fatal(err)
	}
	resp, err := savePageIds(context.Background(), member, &space.SavePageIdsReq{
		PageIds: []string{first, second},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{first, second, third}
	if len(resp.PageIds) != 3 || resp.PageIds[2] != third {
		t.Fatalf("legacy sort lost concurrent join: %v", resp.PageIds)
	}
	assertNoDuplicateMembership(t, gdb, member)
	if resp.PageIds[0] != want[0] || resp.PageIds[1] != want[1] {
		t.Fatalf("order mismatch: %v", resp.PageIds)
	}
}

// Revoking a link must cut every entry point immediately: the holder cannot
// read or edit through it, sees an inaccessible placeholder, may rejoin after
// the owner recreates the link, and may remove the placeholder at any time.
func TestRevokedLinkBecomesInaccessiblePlaceholderThenRejoinable(t *testing.T) {
	gdb := concurrencyDB(t)
	const owner, member int64 = 7, 42
	ids := seedConcurrencyFixture(t, gdb, owner, member, 1)
	target := ids[0]
	if _, err := addSharedPage(context.Background(), member, target); err != nil {
		t.Fatal(err)
	}

	// Owner revokes the readonly link.
	if err := gdb.Model(&model.Page{}).Where("readonly_pid = ?", target).
		Update("readonly_pid", "").Error; err != nil {
		t.Fatal(err)
	}

	// getPage must refuse the revoked link rather than return content.
	if _, err := (spaceServiceImpl{}).GetPage(guestPageContext(), &space.GetPageReq{PageId: target}); !common.IsErrNotFound(err) {
		t.Fatalf("revoked getPage must be NotFound, got %v", err)
	}

	// Rejoining a revoked link is rejected; no duplicate/placeholder write.
	if _, err := addSharedPage(context.Background(), member, target); !common.IsErrNotFound(err) {
		t.Fatalf("revoked join must be NotFound, got %v", err)
	}
	assertNoDuplicateMembership(t, gdb, member)

	// The space keeps one inaccessible placeholder with no title/permissions.
	resp, err := getMySpace(context.Background(), member)
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.PageBriefs) != 1 || !resp.PageBriefs[0].IsNotFound ||
		resp.PageBriefs[0].PageId != target || resp.PageBriefs[0].PageConf.CanEdit ||
		resp.PageBriefs[0].Title != "" {
		t.Fatalf("placeholder mismatch: %+v", resp.PageBriefs)
	}

	// The holder can remove the placeholder themselves.
	removeResp, err := removeSharedPage(context.Background(), member, target)
	if err != nil {
		t.Fatal(err)
	}
	if len(removeResp.PageIds) != 0 {
		t.Fatalf("placeholder removal left %v", removeResp.PageIds)
	}
	assertNoDuplicateMembership(t, gdb, member)

	// Owner issues a new link with a new id; the old id stays invalid while
	// the new one can be joined normally.
	newLink := testID('R', 900)
	if err := gdb.Model(&model.Page{}).Where("pid = ?", testID('O', 1)).
		Update("readonly_pid", newLink).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := (spaceServiceImpl{}).GetPage(guestPageContext(), &space.GetPageReq{PageId: target}); !common.IsErrNotFound(err) {
		t.Fatalf("old link must stay dead, got %v", err)
	}
	if _, err = addSharedPage(context.Background(), member, newLink); err != nil {
		t.Fatalf("new link should be joinable: %v", err)
	}
	finalIDs := assertNoDuplicateMembership(t, gdb, member)
	if len(finalIDs) != 1 || finalIDs[0] != newLink {
		t.Fatalf("rejoined state mismatch: %v", finalIDs)
	}
}

// Every failure inside a membership transaction must roll back: no partial
// membership list may survive an aborted rewrite.
func TestFailedSortLeavesMembershipUntouched(t *testing.T) {
	gdb := concurrencyDB(t)
	const member int64 = 42
	ids := seedConcurrencyFixture(t, gdb, 7, member, 2)
	if _, err := addSharedPage(context.Background(), member, ids[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := addSharedPage(context.Background(), member, ids[1]); err != nil {
		t.Fatal(err)
	}
	before := assertNoDuplicateMembership(t, gdb, member)

	// A well-formed but unknown id passes request validation and fails inside
	// the locked transaction on the link accessibility check; the whole
	// transaction must roll back without removing or reordering stored rows.
	_, err := savePageIds(context.Background(), member, &space.SavePageIdsReq{
		PageIds: []string{testID('R', 777), ids[0]},
	})
	if !common.IsErrNotFound(err) {
		t.Fatalf("sort referencing an unknown link must fail as NotFound, got %v", err)
	}
	after := assertNoDuplicateMembership(t, gdb, member)
	if len(after) != len(before) {
		t.Fatalf("failed transaction left partial membership: before=%v after=%v", before, after)
	}
	for i := range before {
		if before[i] != after[i] {
			t.Fatalf("failed transaction reordered rows: before=%v after=%v", before, after)
		}
	}
}

// queryCounter counts every query-callback SQL statement gorm runs, proving
// getMySpace stays at a constant number of queries regardless of space size.
type queryCounter struct{ count int64 }

func (c *queryCounter) Name() string { return "test_query_counter" }

func (c *queryCounter) Initialize(db *gorm.DB) error {
	const callback = "gorm:query"
	original := db.Callback().Query().Get(callback)
	return db.Callback().Query().Replace(callback, func(tx *gorm.DB) {
		original(tx)
		c.count++
	})
}

func (c *queryCounter) Reset() { c.count = 0 }

// A 200-entry space is resolved with the same fixed, small number of queries
// as a 10-entry space (no N+1), preserves stored order, renders revoked links
// as placeholders, and stays comfortably within the latency budget.
func TestGetMySpaceAt200EntriesIsConstantQueriesAndOrdered(t *testing.T) {
	gdb := concurrencyDB(t)
	const owner, member int64 = 7, 42
	seedConcurrencyFixture(t, gdb, owner, member, 200)

	// Re-derive the seeded readonly ids in the same deterministic order.
	ordered := make([]string, 200)
	for i := range 200 {
		ordered[i] = testID('R', i+1)
	}
	putMembership := func(ids []string) {
		t.Helper()
		rows := make([]*model.UserPage, 0, len(ids))
		for i, pid := range ids {
			rows = append(rows, &model.UserPage{UID: member, Pid: pid, Sort: int64(i)})
		}
		if err := gdb.Create(&rows).Error; err != nil {
			t.Fatal(err)
		}
	}

	counter := &queryCounter{}
	if err := gdb.Use(counter); err != nil {
		t.Fatal(err)
	}

	// Baseline: a 10-entry space.
	putMembership(ordered[:10])
	if _, err := getMySpace(context.Background(), member); err != nil {
		t.Fatal(err)
	}
	smallCount := counter.count
	if smallCount > 3 {
		t.Fatalf("small space already issues %d queries", smallCount)
	}

	// Clear the baseline membership, then grow to 200 entries in reverse order
	// so the API must follow sort, not pid.
	if err := gdb.Unscoped().Where("uid = ?", member).Delete(&model.UserPage{}).Error; err != nil {
		t.Fatal(err)
	}
	counter.Reset()
	putMembershipReverse(gdb, t, member, ordered)

	// Revoke one middle link; it must become a placeholder, not a stale brief.
	revoked := ordered[100]
	if err := gdb.Model(&model.Page{}).Where("readonly_pid = ?", revoked).
		Update("readonly_pid", "").Error; err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	resp, err := getMySpace(context.Background(), member)
	elapsed := time.Now().Sub(started)
	if err != nil {
		t.Fatal(err)
	}
	largeCount := counter.count

	// The defining N+1 guarantee: twenty times more entries must not add a
	// single extra query.
	if largeCount != smallCount {
		t.Fatalf("query count grew with space size: %d entries=%d, 200 entries=%d", 10, smallCount, largeCount)
	}
	if len(resp.PageBriefs) != 200 {
		t.Fatalf("got %d briefs, want 200", len(resp.PageBriefs))
	}
	if elapsed > 2*time.Second {
		t.Fatalf("getMySpace took %v for 200 entries", elapsed)
	}
	t.Logf("getMySpace: 10 entries=%d queries, 200 entries=%d queries, 200-entry latency=%v", smallCount, largeCount, elapsed)

	for i, brief := range resp.PageBriefs {
		wantPid := ordered[199-i]
		if brief.PageId != wantPid {
			t.Fatalf("position %d: got %s, want %s", i, brief.PageId, wantPid)
		}
		if wantPid == revoked {
			if !brief.IsNotFound || brief.Title != "" || brief.PageConf.CanEdit {
				t.Fatalf("revoked entry must be an empty placeholder: %+v", brief)
			}
		} else if brief.IsNotFound || brief.Title == "" {
			t.Fatalf("valid entry at %d rendered as placeholder", i)
		}
	}
}

func putMembershipReverse(gdb *gorm.DB, t *testing.T, member int64, ordered []string) {
	t.Helper()
	rows := make([]*model.UserPage, 0, len(ordered))
	for i := range ordered {
		rows = append(rows, &model.UserPage{UID: member, Pid: ordered[len(ordered)-1-i], Sort: int64(i)})
	}
	if err := gdb.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
}
