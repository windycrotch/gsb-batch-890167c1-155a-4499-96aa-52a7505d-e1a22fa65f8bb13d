package channel

// Optional real-MySQL validation for the production lifecycle adapter.
//
// It is skipped unless VALHALLA_TEST_MYSQL_DSN is set, e.g.:
//
//	$env:VALHALLA_TEST_MYSQL_DSN="root:maplestory@tcp(127.0.0.1:3306)/maplestory?parseTime=true"
//	go test ./channel -run TestDBLifecycleStoreMySQL -count=1 -v
//
// The test creates uniquely named account/character rows and removes them via
// cleanup (characters cascade from accounts; pending_migrations are deleted
// explicitly). It validates the same saga semantics as the hermetic probes but
// against the real guarded SQL in dbLifecycleStore.

import (
	"database/sql"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/Hucaru/Valhalla/common"
	_ "github.com/go-sql-driver/mysql"
)

type mysqlNoticeRecorder struct {
	mu      sync.Mutex
	notices []OfflineNotice
}

func (r *mysqlNoticeRecorder) add(id int32, name string, guild int32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notices = append(r.notices, OfflineNotice{CharID: id, Name: name, GuildID: guild})
}
func (r *mysqlNoticeRecorder) count(id int32) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, nt := range r.notices {
		if nt.CharID == id {
			n++
		}
	}
	return n
}

func TestDBLifecycleStoreMySQL(t *testing.T) {
	dsn := os.Getenv("VALHALLA_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set VALHALLA_TEST_MYSQL_DSN to run the real-MySQL lifecycle adapter test")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("open mysql: %v", err)
	}
	if err := db.Ping(); err != nil {
		t.Fatalf("ping mysql: %v", err)
	}
	db.SetMaxOpenConns(10)

	previousDB := common.DB
	common.DB = db
	t.Cleanup(func() {
		common.DB = previousDB
		_ = db.Close()
	})

	suffix := time.Now().UnixNano()
	username := "lc_convergence_" + itoa(suffix)

	var accountID int32
	res, err := db.Exec(`INSERT INTO accounts (username, password, pin, dob, eula, isLogedIn)
		VALUES (?, 'x', '0000', 19900101, 1, 1)`, username)
	if err != nil {
		t.Fatalf("insert account: %v", err)
	}
	aid, _ := res.LastInsertId()
	accountID = int32(aid)
	t.Cleanup(func() {
		_, _ = db.Exec("DELETE FROM pending_migrations WHERE accountID=?", accountID)
		_, _ = db.Exec("DELETE FROM accounts WHERE accountID=?", accountID) // cascades characters
	})

	insertChar := func(name string, channelID, migrationID int32, inCashShop int) int32 {
		t.Helper()
		r, err := db.Exec(`INSERT INTO characters
			(name, accountID, worldID, gender, skin, hair, face, str, dex, intt, luk, ap,
			 channelID, migrationID, inCashShop)
			VALUES (?, ?, 0, 0, 0, 30000, 20000, 4, 4, 4, 4, 0, ?, ?, ?)`,
			name, accountID, channelID, migrationID, inCashShop)
		if err != nil {
			t.Fatalf("insert character %s: %v", name, err)
		}
		cid, _ := r.LastInsertId()
		return int32(cid)
	}

	// --- Case 1: ordinary full logout against the real guarded UPDATE -------
	char1 := insertChar("LCLogout"+itoa(suffix), 0, -1, 0)
	rec1 := &mysqlNoticeRecorder{}
	store1 := NewDBLifecycleStore(OwnerChannel, 0, rec1.add)
	coord1 := NewDepartureCoordinator(store1)
	coord1.Logf = func(string, ...any) {}
	fut1 := coord1.Submit(DepartureRequest{
		AccountID: accountID, CharID: char1, Name: "LCLogout",
		Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0, Source: SourceGracefulLogout,
		Save: func() error {
			_, e := db.Exec("UPDATE characters SET fame=fame+1 WHERE ID=?", char1)
			return e
		},
	})
	if out, ok := fut1.WaitTimeout(10 * time.Second); !ok || out != OutcomeSettled {
		t.Fatalf("mysql logout outcome=%s ok=%v", out, ok)
	}
	var chChannel, chMigration, chCash int32
	var accountLoggedIn int
	if err := db.QueryRow("SELECT channelID, migrationID, inCashShop FROM characters WHERE ID=?", char1).
		Scan(&chChannel, &chMigration, &chCash); err != nil {
		t.Fatal(err)
	}
	if chChannel != -1 || chMigration != -1 || chCash != 0 {
		t.Fatalf("char1 not terminal: %d/%d/%d", chChannel, chMigration, chCash)
	}
	if err := db.QueryRow("SELECT isLogedIn FROM accounts WHERE accountID=?", accountID).Scan(&accountLoggedIn); err != nil {
		t.Fatal(err)
	}
	if accountLoggedIn != 0 {
		t.Fatalf("account still isLogedIn=1 after settlement")
	}
	if rec1.count(char1) != 1 {
		t.Fatalf("want exactly 1 world notice, got %d", rec1.count(char1))
	}

	// --- Case 2: migration save-only, then destination claim + stale settle --
	char2 := insertChar("LCMigrate"+itoa(suffix), 0, 1, 0)
	nowMS := time.Now().UnixMilli()
	if _, err := db.Exec(`INSERT INTO pending_migrations
		(accountID, characterID, worldID, destinationType, destinationID, clientIP, nonce, createdAt, expiresAt, consumedAt)
		VALUES (?, ?, 0, 'channel', 1, '127.0.0.1', ?, ?, ?, 0)`,
		accountID, char2, "nonce-"+itoa(suffix), nowMS, nowMS+30000); err != nil {
		t.Fatalf("insert pending migration: %v", err)
	}
	if _, err := db.Exec("UPDATE accounts SET isLogedIn=1 WHERE accountID=?", accountID); err != nil {
		t.Fatal(err)
	}
	rec2 := &mysqlNoticeRecorder{}
	store2 := NewDBLifecycleStore(OwnerChannel, 0, rec2.add)
	coord2 := NewDepartureCoordinator(store2)
	coord2.Logf = func(string, ...any) {}
	mig := coord2.Submit(DepartureRequest{
		AccountID: accountID, CharID: char2, Name: "LCMigrate",
		Kind: DepartureMigration, Owner: OwnerChannel, OwnerID: 0, Source: SourceMigrationHandoff,
		Save: func() error { return nil },
	})
	if out, ok := mig.WaitTimeout(10 * time.Second); !ok || out != OutcomeMigrationSaved {
		t.Fatalf("mysql migration outcome=%s ok=%v", out, ok)
	}
	if err := db.QueryRow("SELECT channelID, migrationID FROM characters WHERE ID=?", char2).
		Scan(&chChannel, &chMigration); err != nil {
		t.Fatal(err)
	}
	if chChannel != 0 || chMigration != 1 {
		t.Fatalf("migration mutated old-channel presence: %d/%d", chChannel, chMigration)
	}
	if rec2.count(char2) != 0 {
		t.Fatal("migration must not notify world offline")
	}

	// Destination claims.
	if _, err := db.Exec("UPDATE characters SET migrationID=-1, channelID=1 WHERE ID=?", char2); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE pending_migrations SET consumedAt=? WHERE characterID=?", nowMS, char2); err != nil {
		t.Fatal(err)
	}
	stale := coord2.Submit(DepartureRequest{
		AccountID: accountID, CharID: char2, Name: "LCMigrate",
		Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0, Source: SourceDuplicateEvent,
		Save: func() error { return nil },
	})
	if out, ok := stale.WaitTimeout(10 * time.Second); !ok || out != OutcomeSuperseded {
		t.Fatalf("stale mysql settlement outcome=%s ok=%v want superseded", out, ok)
	}
	if err := db.QueryRow("SELECT channelID FROM characters WHERE ID=?", char2).Scan(&chChannel); err != nil {
		t.Fatal(err)
	}
	if chChannel != 1 || rec2.count(char2) != 0 {
		t.Fatalf("stale settlement clobbered new owner: channel=%d notices=%d", chChannel, rec2.count(char2))
	}

	// --- Case 3: collapsed migration abort clears the armed row -------------
	char3 := insertChar("LCAbort"+itoa(suffix), 0, 50, 1) // armed toward cash shop
	rec3 := &mysqlNoticeRecorder{}
	store3 := NewDBLifecycleStore(OwnerChannel, 0, rec3.add)
	coord3 := NewDepartureCoordinator(store3)
	coord3.Logf = func(string, ...any) {}
	abort := coord3.Submit(DepartureRequest{
		AccountID: accountID, CharID: char3, Name: "LCAbort",
		Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
		AbortMigration: true, Source: SourceMigrationAbort,
		Save: func() error { return nil },
	})
	if out, ok := abort.WaitTimeout(10 * time.Second); !ok || out != OutcomeSettled {
		t.Fatalf("mysql abort outcome=%s ok=%v", out, ok)
	}
	if err := db.QueryRow("SELECT channelID, migrationID, inCashShop FROM characters WHERE ID=?", char3).
		Scan(&chChannel, &chMigration, &chCash); err != nil {
		t.Fatal(err)
	}
	if chChannel != -1 || chMigration != -1 || chCash != 0 || rec3.count(char3) != 1 {
		t.Fatalf("abort not converged: %d/%d/%d notices=%d", chChannel, chMigration, chCash, rec3.count(char3))
	}
	t.Log("real MySQL adapter: logout/migration/stale/abort sagas all converge correctly")
}

func itoa(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [24]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
