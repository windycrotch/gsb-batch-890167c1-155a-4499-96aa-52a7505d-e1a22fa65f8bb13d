package dal

import (
	"context"
	"reflect"
	"testing"

	"forgeturl-server/dal/query"
	"github.com/DATA-DOG/go-sqlmock"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func mockUserPages(t *testing.T) sqlmock.Sqlmock {
	t.Helper()
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	gdb, err := gorm.Open(mysql.New(mysql.Config{Conn: db, SkipInitializeWithVersion: true}), &gorm.Config{DisableAutomaticPing: true, SkipDefaultTransaction: true})
	if err != nil {
		t.Fatal(err)
	}
	original := Q
	Q = query.Use(gdb)
	t.Cleanup(func() {
		Q = original
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
		_ = db.Close()
	})
	return mock
}

func TestAppendSharedPagePreservesOrderAndRestoresSoftDeletedID(t *testing.T) {
	mock := mockUserPages(t)
	mock.ExpectQuery("SELECT .* FROM `user_page` WHERE .* ORDER BY").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"pid", "sort"}).AddRow("Oabc", 3).AddRow("Rabc", 8))
	// Upsert must clear deleted_at, otherwise a previously removed unique key
	// would prevent rejoining. The sort follows the highest existing position.
	mock.ExpectExec("INSERT INTO `user_page` .*ON DUPLICATE KEY UPDATE `deleted_at`=.*,`sort`=.*").WithArgs(int64(42), "Eabc", int64(9), nil, sqlmock.AnyArg(), sqlmock.AnyArg()).WillReturnResult(sqlmock.NewResult(10, 1))
	ids, exists, err := UserPage.AppendSharedPage(context.Background(), 42, "Eabc", Q)
	if err != nil || exists || !reflect.DeepEqual(ids, []string{"Oabc", "Rabc", "Eabc"}) {
		t.Fatalf("got %v %v %v", ids, exists, err)
	}
}

func TestAppendSharedPageAlreadyAddedKeepsSort(t *testing.T) {
	mock := mockUserPages(t)
	mock.ExpectQuery("SELECT .* FROM `user_page` WHERE .* ORDER BY").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"pid", "sort"}).AddRow("Eabc", 3).AddRow("Oabc", 8))
	ids, exists, err := UserPage.AppendSharedPage(context.Background(), 42, "Eabc", Q)
	if err != nil || !exists || !reflect.DeepEqual(ids, []string{"Eabc", "Oabc"}) {
		t.Fatalf("got %v %v %v", ids, exists, err)
	}
}

func TestRemoveSharedPageIsPhysicalAndScopedToUser(t *testing.T) {
	mock := mockUserPages(t)
	for range 2 {
		mock.ExpectExec("DELETE FROM `user_page` WHERE .*uid.*pid").WithArgs(int64(42), "Eabc").WillReturnResult(sqlmock.NewResult(0, 0))
		if _, err := UserPage.DeleteUserPageId(context.Background(), 42, "Eabc", Q); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPageOrderRejectsStaleBaseAndPreservesUnseenMemberships(t *testing.T) {
	current := []string{"Oabc", "Rabc", "Enew"}
	if _, err := ReconcilePageOrder(current, []string{"Rabc", "Oabc"}, []string{"Oabc", "Rabc"}, true); err == nil {
		t.Fatal("stale sort must conflict")
	}
	ids, err := ReconcilePageOrder(current, []string{"Rabc", "Oabc"}, nil, false)
	if err != nil || !reflect.DeepEqual(ids, []string{"Rabc", "Oabc", "Enew"}) {
		t.Fatalf("lost concurrent join: %v %v", ids, err)
	}
	if _, err = ReconcilePageOrder(current, []string{"Rabc", "Rabc"}, nil, false); err == nil {
		t.Fatal("duplicate IDs must fail normally")
	}
}

func TestEmptySpaceSaveDoesNotInsertEmptyBatch(t *testing.T) {
	mock := mockUserPages(t)
	// Diff-based rewrite only reads membership when nothing is requested:
	// no delete, no insert, no sort update — and therefore no half-written
	// state even if the transaction aborts afterwards.
	mock.ExpectQuery("SELECT .* FROM `user_page` WHERE").WithArgs(int64(42)).WillReturnRows(sqlmock.NewRows([]string{"pid"}))
	if err := UserPage.SaveUserPageIds(context.Background(), 42, nil); err != nil {
		t.Fatal(err)
	}
}

func TestSaveUserPageIdsAppliesAtomicDiffAndRealignsSort(t *testing.T) {
	mock := mockUserPages(t)
	// Current membership: O_old (kept), R_gone (removed). New list reorders
	// O_old and introduces E_new.
	mock.ExpectQuery("SELECT .* FROM `user_page` WHERE").WithArgs(int64(42)).WillReturnRows(
		sqlmock.NewRows([]string{"pid"}).AddRow("O_old").AddRow("R_gone"))
	mock.ExpectExec("DELETE FROM `user_page` WHERE .*pid").
		WithArgs(int64(42), sqlmock.AnyArg()).WillReturnResult(sqlmock.NewResult(0, 1))
	// Soft-deleted legacy rows for new ids are cleared before insert.
	mock.ExpectExec("DELETE FROM `user_page` WHERE .*pid").
		WithArgs(int64(42), sqlmock.AnyArg()).WillReturnResult(sqlmock.NewResult(0, 0))
	// Plain insert carries only the model-set columns: uid, pid, sort,
	// deleted_at (created_at/updated_at use the table DEFAULT CURRENT_TIMESTAMP).
	mock.ExpectExec("INSERT INTO `user_page`").
		WithArgs(int64(42), "E_new", int64(1), nil).WillReturnResult(sqlmock.NewResult(1, 1))
	// Sort realignment: 4 CASE pairs + uid + one placeholder per IN value.
	mock.ExpectExec("UPDATE `user_page` SET `sort`=CASE").
		WithArgs("O_old", int64(0), "E_new", int64(1), int64(42), "O_old", "E_new").
		WillReturnResult(sqlmock.NewResult(0, 2))
	if err := UserPage.SaveUserPageIds(context.Background(), 42, []string{"O_old", "E_new"}); err != nil {
		t.Fatal(err)
	}
}

func TestSaveUserPageIdsRejectsDuplicateBeforeAnyWrite(t *testing.T) {
	mock := mockUserPages(t)
	mock.ExpectQuery("SELECT .* FROM `user_page` WHERE").WithArgs(int64(42)).WillReturnRows(
		sqlmock.NewRows([]string{"pid"}).AddRow("O_old"))
	if err := UserPage.SaveUserPageIds(context.Background(), 42, []string{"O_old", "O_old"}); err == nil {
		t.Fatal("duplicate ids must be rejected")
	}
}

// Revocation must take a row lock so a concurrent join cannot slip past the
// unlink and keep reading content through the dead link.
func TestUnlinkPageByTypeLocksRowBeforeClearingLink(t *testing.T) {
	mock := mockUserPages(t)
	mock.ExpectQuery("SELECT .* FROM `page` .*FOR UPDATE").
		WithArgs(int64(7), "Oabc", 1).
		WillReturnRows(sqlmock.NewRows([]string{"uid", "pid", "readonly_pid"}).AddRow(7, "Oabc", "Rabc"))
	// gen's UpdateSimple also refreshes updated_at; the regexp pins the cleared
	// column and that the update is scoped to the owner + owner pid.
	mock.ExpectExec("UPDATE `page` SET `readonly_pid`=\\?,`updated_at`=\\? WHERE .*uid.*pid").
		WithArgs("", sqlmock.AnyArg(), int64(7), "Oabc").
		WillReturnResult(sqlmock.NewResult(0, 1))

	linkPid, err := Page.UnlinkPageByType(context.Background(), 7, "Oabc", "readonly", Q)
	if err != nil {
		t.Fatal(err)
	}
	if linkPid != "Rabc" {
		t.Fatalf("revoked link = %q, want Rabc", linkPid)
	}
}

// Revoking an already-empty link is a success without any write, so retries
// and double revocations are safe.
func TestUnlinkPageByTypeEmptyLinkIsNoop(t *testing.T) {
	mock := mockUserPages(t)
	mock.ExpectQuery("SELECT .* FROM `page` .*FOR UPDATE").
		WithArgs(int64(7), "Oabc", 1).
		WillReturnRows(sqlmock.NewRows([]string{"uid", "pid", "readonly_pid"}).AddRow(7, "Oabc", ""))

	linkPid, err := Page.UnlinkPageByType(context.Background(), 7, "Oabc", "readonly", Q)
	if err != nil || linkPid != "" {
		t.Fatalf("got link=%q err=%v", linkPid, err)
	}
}
