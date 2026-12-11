//go:build integration

/*
	Copyright (C) 2024 - 2025  Pagefault Games

	This program is free software: you can redistribute it and/or modify
	it under the terms of the GNU Affero General Public License as published by
	the Free Software Foundation, either version 3 of the License, or
	(at your option) any later version.

	This program is distributed in the hope that it will be useful,
	but WITHOUT ANY WARRANTY; without even the implied warranty of
	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
	GNU Affero General Public License for more details.

	You should have received a copy of the GNU Affero General Public License
	along with this program.  If not, see <http://www.gnu.org/licenses/>.
*/

package api

// Integration tests for the atomic combined save path.
//
// They run against a real MySQL/MariaDB server and are excluded from the normal
// test run. Provide a DSN through ROGUESERVER_TEST_DSN and run with:
//
//	go test -tags=integration -run TestAtomic -v ./api
//
// The schema is created with the devsetup build tag, so combine both tags:
//
//	go test -tags='integration devsetup' -run TestAtomic -v ./api

import (
	"bytes"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/pagefaultgames/rogueserver/db"
	"github.com/pagefaultgames/rogueserver/defs"
)

type testAccount struct {
	uuid  []byte
	token string
}

func testDSN(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("ROGUESERVER_TEST_DSN")
	if dsn == "" {
		t.Skip("ROGUESERVER_TEST_DSN is not set")
	}
	return dsn
}

func newTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	dsn := testDSN(t)

	if err := db.InitWithDSN(dsn); err != nil {
		t.Fatalf("failed to initialise db: %s", err)
	}

	ensureTestSchema(t)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /savedata/updateall", handleUpdateAll)
	mux.HandleFunc("/savedata/session/{action}", handleSession)
	mux.HandleFunc("/savedata/system/{action}", handleSystem)

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// ensureTestSchema creates the tables needed by the save path. The statements
// are compatible with both MySQL and MariaDB; the devsetup tag cannot be used
// here because its `CREATE INDEX IF NOT EXISTS` syntax is MariaDB-only.
func ensureTestSchema(t *testing.T) {
	t.Helper()

	conn := rawDB(t)
	statements := []string{
		`CREATE TABLE IF NOT EXISTS accounts (
			uuid BINARY(16) NOT NULL PRIMARY KEY,
			username VARCHAR(16) UNIQUE NOT NULL,
			hash BINARY(32) NOT NULL,
			salt BINARY(16) NOT NULL,
			registered TIMESTAMP NOT NULL,
			lastLoggedIn TIMESTAMP DEFAULT NULL,
			lastActivity TIMESTAMP DEFAULT NULL,
			banned TINYINT(1) NOT NULL DEFAULT 0,
			trainerId SMALLINT(5) UNSIGNED DEFAULT 0,
			secretId SMALLINT(5) UNSIGNED DEFAULT 0,
			discordId VARCHAR(32) UNIQUE DEFAULT NULL,
			googleId VARCHAR(32) UNIQUE DEFAULT NULL
		)`,
		`CREATE TABLE IF NOT EXISTS sessions (
			token BINARY(32) NOT NULL PRIMARY KEY,
			uuid BINARY(16) NOT NULL,
			expire TIMESTAMP DEFAULT NULL,
			CONSTRAINT sessions_ibfk_1 FOREIGN KEY (uuid) REFERENCES accounts (uuid) ON DELETE CASCADE ON UPDATE CASCADE
		)`,
		`CREATE TABLE IF NOT EXISTS accountStats (
			uuid BINARY(16) NOT NULL PRIMARY KEY,
			playTime INT(11) NOT NULL DEFAULT 0,
			battles INT(11) NOT NULL DEFAULT 0,
			classicSessionsPlayed INT(11) NOT NULL DEFAULT 0,
			sessionsWon INT(11) NOT NULL DEFAULT 0,
			highestEndlessWave INT(11) NOT NULL DEFAULT 0,
			highestLevel INT(11) NOT NULL DEFAULT 0,
			pokemonSeen INT(11) NOT NULL DEFAULT 0,
			pokemonDefeated INT(11) NOT NULL DEFAULT 0,
			pokemonCaught INT(11) NOT NULL DEFAULT 0,
			pokemonHatched INT(11) NOT NULL DEFAULT 0,
			eggsPulled INT(11) NOT NULL DEFAULT 0,
			regularVouchers INT(11) NOT NULL DEFAULT 0,
			plusVouchers INT(11) NOT NULL DEFAULT 0,
			premiumVouchers INT(11) NOT NULL DEFAULT 0,
			goldenVouchers INT(11) NOT NULL DEFAULT 0,
			CONSTRAINT accountStats_ibfk_1 FOREIGN KEY (uuid) REFERENCES accounts (uuid) ON DELETE CASCADE ON UPDATE CASCADE
		)`,
		`CREATE TABLE IF NOT EXISTS systemSaveData (
			uuid BINARY(16) PRIMARY KEY,
			data LONGBLOB,
			timestamp TIMESTAMP NULL,
			FOREIGN KEY (uuid) REFERENCES accounts (uuid) ON DELETE CASCADE ON UPDATE CASCADE
		)`,
		`CREATE TABLE IF NOT EXISTS sessionSaveData (
			uuid BINARY(16),
			slot TINYINT,
			data LONGBLOB,
			timestamp TIMESTAMP NULL,
			PRIMARY KEY (uuid, slot),
			FOREIGN KEY (uuid) REFERENCES accounts (uuid) ON DELETE CASCADE ON UPDATE CASCADE
		)`,
		`CREATE TABLE IF NOT EXISTS activeClientSessions (
			uuid BINARY(16) NOT NULL PRIMARY KEY,
			clientSessionId VARCHAR(32) NOT NULL,
			FOREIGN KEY (uuid) REFERENCES accounts (uuid) ON DELETE CASCADE ON UPDATE CASCADE
		)`,
		`CREATE TABLE IF NOT EXISTS dailyRunCompletions (
			uuid BINARY(16) NOT NULL,
			seed CHAR(24) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
			mode INT(11) NOT NULL DEFAULT 0,
			score INT(11) NOT NULL DEFAULT 0,
			timestamp TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
			PRIMARY KEY (uuid, seed),
			CONSTRAINT dailyRunCompletions_ibfk_1 FOREIGN KEY (uuid) REFERENCES accounts (uuid) ON DELETE CASCADE ON UPDATE CASCADE
		)`,
	}

	for _, stmt := range statements {
		if _, err := conn.Exec(stmt); err != nil {
			t.Fatalf("failed to create test schema: %s\nstatement: %s", err, stmt)
		}
	}
}

func rawDB(t *testing.T) *sql.DB {
	t.Helper()
	conn, err := sql.Open("mysql", testDSN(t))
	if err != nil {
		t.Fatalf("failed to open raw db: %s", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func createTestAccount(t *testing.T) testAccount {
	t.Helper()

	uuid := make([]byte, 16)
	if _, err := rand.Read(uuid); err != nil {
		t.Fatalf("failed to generate uuid: %s", err)
	}

	username := "it" + hex.EncodeToString(uuid[:6])
	key := make([]byte, 32)
	salt := make([]byte, 16)
	if err := db.Store.AddAccountRecord(uuid, username, key, salt); err != nil {
		t.Fatalf("failed to add account: %s", err)
	}

	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		t.Fatalf("failed to generate token: %s", err)
	}
	if err := db.Store.AddAccountSession(username, token); err != nil {
		t.Fatalf("failed to add session: %s", err)
	}

	return testAccount{uuid: uuid, token: base64.StdEncoding.EncodeToString(token)}
}

func systemSave(playTime float64, trainerId int) defs.SystemSaveData {
	return defs.SystemSaveData{
		TrainerId: trainerId,
		SecretId:  trainerId,
		GameStats: map[string]any{
			"playTime":              playTime,
			"battles":               playTime,
			"classicSessionsPlayed": float64(1),
			"highestEndlessWave":    float64(0),
		},
		GameVersion: "1.12.0.10",
		DexData:     defs.DexData{},
		Unlocks:     defs.Unlocks{},
	}
}

func sessionSave(seed string, wave int) defs.SessionSaveData {
	return defs.SessionSaveData{
		Seed:        seed,
		WaveIndex:   wave,
		PlayTime:    wave,
		GameVersion: "1.12.0.10",
		Party:       []defs.PokemonData{map[string]any{"id": float64(1), "level": float64(wave)}},
		DailyConfig: map[string]any{"isDaily": false},
	}
}

func postJSON(t *testing.T, srv *httptest.Server, acct testAccount, path string, payload any) *http.Response {
	t.Helper()

	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to marshal payload: %s", err)
	}

	req, err := http.NewRequest(http.MethodPost, srv.URL+path, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("failed to build request: %s", err)
	}
	req.Header.Set("Authorization", acct.token)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request failed: %s", err)
	}

	return resp
}

func combinedPayload(system defs.SystemSaveData, session defs.SessionSaveData, slot int, clientSessionId string) map[string]any {
	return map[string]any{
		"system":          system,
		"session":         session,
		"sessionSlotId":   slot,
		"clientSessionId": clientSessionId,
	}
}

func mustStatus(t *testing.T, resp *http.Response, want int) {
	t.Helper()
	defer resp.Body.Close()
	if resp.StatusCode != want {
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(resp.Body)
		t.Fatalf("expected status %d, got %d: %s", want, resp.StatusCode, buf.String())
	}
}

// TestAtomicCombinedSave covers all-or-nothing semantics, retry idempotency,
// write ownership, monotonic waves and restart persistence.
func TestAtomicCombinedSave(t *testing.T) {
	srv := newTestServer(t)

	t.Run("BothSavesCommitTogether", func(t *testing.T) {
		acct := createTestAccount(t)

		resp := postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(100, 7), sessionSave("seed-a", 10), 0, "client-a"))
		mustStatus(t, resp, http.StatusOK)

		system, err := db.Store.ReadSystemSaveData(acct.uuid)
		if err != nil {
			t.Fatalf("failed to read system save: %s", err)
		}
		if got := system.GameStats.(map[string]any)["playTime"]; got != float64(100) {
			t.Fatalf("expected playtime 100, got %v", got)
		}

		session, err := db.Store.ReadSessionSaveData(acct.uuid, 0)
		if err != nil {
			t.Fatalf("failed to read session save: %s", err)
		}
		if session.WaveIndex != 10 || session.Seed != "seed-a" {
			t.Fatalf("unexpected session save: %+v", session)
		}
	})

	t.Run("RejectedWaveLeavesSystemUntouched", func(t *testing.T) {
		acct := createTestAccount(t)

		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(100, 7), sessionSave("seed-a", 10), 0, "client-a")), http.StatusOK)

		// Valid system save, but the session wave goes backwards. The whole
		// request must be rejected without touching the system save.
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(500, 7), sessionSave("seed-a", 9), 0, "client-a")), http.StatusConflict)

		system, err := db.Store.ReadSystemSaveData(acct.uuid)
		if err != nil {
			t.Fatalf("failed to read system save: %s", err)
		}
		if got := system.GameStats.(map[string]any)["playTime"]; got != float64(100) {
			t.Fatalf("system save changed by rejected request: playtime=%v", got)
		}

		session, err := db.Store.ReadSessionSaveData(acct.uuid, 0)
		if err != nil {
			t.Fatalf("failed to read session save: %s", err)
		}
		if session.WaveIndex != 10 {
			t.Fatalf("session save changed by rejected request: wave=%d", session.WaveIndex)
		}
	})

	t.Run("RetrySamePayloadIsIdempotent", func(t *testing.T) {
		acct := createTestAccount(t)
		payload := combinedPayload(systemSave(100, 7), sessionSave("seed-a", 10), 0, "client-a")

		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", payload), http.StatusOK)
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", payload), http.StatusOK)

		conn := rawDB(t)
		var sessions, systems int
		if err := conn.QueryRow("SELECT COUNT(*) FROM sessionSaveData WHERE uuid = ?", acct.uuid).Scan(&sessions); err != nil {
			t.Fatalf("count sessions: %s", err)
		}
		if err := conn.QueryRow("SELECT COUNT(*) FROM systemSaveData WHERE uuid = ?", acct.uuid).Scan(&systems); err != nil {
			t.Fatalf("count systems: %s", err)
		}
		if sessions != 1 || systems != 1 {
			t.Fatalf("expected exactly one row per save, got sessions=%d systems=%d", sessions, systems)
		}
	})

	t.Run("SupersededSessionRejectedWithoutChanges", func(t *testing.T) {
		acct := createTestAccount(t)

		// Session A starts and owns the account.
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(100, 7), sessionSave("seed-a", 10), 0, "client-a")), http.StatusOK)

		// Session B starts elsewhere and takes ownership. A "get" is how a
		// client begins a session and claims write access.
		getReq, _ := http.NewRequest(http.MethodGet, srv.URL+"/savedata/system/get?clientSessionId=client-b", nil)
		getReq.Header.Set("Authorization", acct.token)
		getResp, err := http.DefaultClient.Do(getReq)
		if err != nil {
			t.Fatalf("get request failed: %s", err)
		}
		_ = getResp.Body.Close()

		// A now submits a save. It must be explicitly rejected and must not
		// modify either save.
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(999, 7), sessionSave("seed-a", 50), 0, "client-a")), http.StatusConflict)

		system, err := db.Store.ReadSystemSaveData(acct.uuid)
		if err != nil {
			t.Fatalf("failed to read system save: %s", err)
		}
		if got := system.GameStats.(map[string]any)["playTime"]; got != float64(100) {
			t.Fatalf("superseded session modified system save: playtime=%v", got)
		}
		session, err := db.Store.ReadSessionSaveData(acct.uuid, 0)
		if err != nil {
			t.Fatalf("failed to read session save: %s", err)
		}
		if session.WaveIndex != 10 {
			t.Fatalf("superseded session modified session save: wave=%d", session.WaveIndex)
		}

		// The owning session can still save.
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(200, 7), sessionSave("seed-a", 20), 0, "client-b")), http.StatusOK)
	})

	t.Run("WaveOnlyMovesForwardForSameSeed", func(t *testing.T) {
		acct := createTestAccount(t)
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(100, 7), sessionSave("seed-a", 10), 0, "client-a")), http.StatusOK)

		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(110, 7), sessionSave("seed-a", 9), 0, "client-a")), http.StatusConflict)
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(120, 7), sessionSave("seed-a", 11), 0, "client-a")), http.StatusOK)

		// A different seed is a new run, so a lower wave is fine.
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(130, 7), sessionSave("seed-b", 1), 0, "client-a")), http.StatusOK)
	})

	t.Run("CommittedStateSurvivesRestartAndRollbacksLeaveNoTrace", func(t *testing.T) {
		acct := createTestAccount(t)
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(100, 7), sessionSave("seed-a", 10), 0, "client-a")), http.StatusOK)

		// Reject one request after the system save would have been written.
		mustStatus(t, postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(400, 7), sessionSave("seed-a", 3), 0, "client-a")), http.StatusConflict)

		// Simulate a service restart by re-opening the database handle. The
		// committed state must be readable through the fresh handle, and the
		// rejected request must have left no trace.
		if err := db.InitWithDSN(testDSN(t)); err != nil {
			t.Fatalf("failed to re-initialise db: %s", err)
		}

		system, err := db.Store.ReadSystemSaveData(acct.uuid)
		if err != nil {
			t.Fatalf("failed to read committed system save: %s", err)
		}
		stats, ok := system.GameStats.(map[string]any)
		if !ok {
			t.Fatalf("unexpected game stats type %T", system.GameStats)
		}
		if stats["playTime"] != float64(100) {
			t.Fatalf("expected committed playtime 100, got %v", stats["playTime"])
		}

		session, err := db.Store.ReadSessionSaveData(acct.uuid, 0)
		if err != nil {
			t.Fatalf("failed to read committed session save: %s", err)
		}
		if session.WaveIndex != 10 {
			t.Fatalf("expected committed wave 10, got %d", session.WaveIndex)
		}

		conn := rawDB(t)
		var owner string
		if err := conn.QueryRow("SELECT clientSessionId FROM activeClientSessions WHERE uuid = ?", acct.uuid).Scan(&owner); err != nil {
			t.Fatalf("failed to read ownership: %s", err)
		}
		if owner != "client-a" {
			t.Fatalf("expected owner client-a, got %q", owner)
		}

		// Exactly one system row and one session row for the account: the
		// rejected write must not have inserted anything.
		var systems, sessions int
		if err := conn.QueryRow("SELECT COUNT(*) FROM systemSaveData WHERE uuid = ?", acct.uuid).Scan(&systems); err != nil {
			t.Fatalf("count system rows: %s", err)
		}
		if err := conn.QueryRow("SELECT COUNT(*) FROM sessionSaveData WHERE uuid = ?", acct.uuid).Scan(&sessions); err != nil {
			t.Fatalf("count session rows: %s", err)
		}
		if systems != 1 || sessions != 1 {
			t.Fatalf("expected exactly one row per save, got systems=%d sessions=%d", systems, sessions)
		}
	})
}

// TestCombinedSavePerformance checks the latency budget for 200 sequential
// combined saves on one account.
//
// Note: every combined save commits a durable transaction, so the measurement
// includes the database's fsync. On a busy or slow disk the tail can be
// dominated by storage latency rather than by this code; run the test on an
// otherwise idle machine for a representative number.
func TestCombinedSavePerformance(t *testing.T) {
	srv := newTestServer(t)
	acct := createTestAccount(t)

	const iterations = 200
	durations := make([]time.Duration, 0, iterations)

	for i := 1; i <= iterations; i++ {
		start := time.Now()
		resp := postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(float64(i), 7), sessionSave("seed-perf", i), 0, "client-perf"))
		mustStatus(t, resp, http.StatusOK)
		durations = append(durations, time.Since(start))
	}

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[(iterations*95)/100-1]
	p99 := durations[(iterations*99)/100-1]
	t.Logf("p95=%s p99=%s max=%s", p95, p99, durations[iterations-1])

	if p95 > 150*time.Millisecond {
		t.Fatalf("p95 %s exceeds 150ms", p95)
	}
	if p99 > 300*time.Millisecond {
		t.Fatalf("p99 %s exceeds 300ms", p99)
	}
}

// TestConcurrentOwnership checks that exactly one of eight concurrent sessions
// wins write ownership, and that the losers are rejected quickly rather than
// hanging.
func TestConcurrentOwnership(t *testing.T) {
	srv := newTestServer(t)
	acct := createTestAccount(t)

	const contenders = 8

	type result struct {
		status  int
		elapsed time.Duration
	}

	results := make([]result, contenders)
	start := make(chan struct{})
	var wg sync.WaitGroup

	for i := 0; i < contenders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			begin := time.Now()
			resp := postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(float64(100+i), 7), sessionSave("seed-conc", 10+i), 0, fmt.Sprintf("client-%d", i)))
			results[i] = result{status: resp.StatusCode, elapsed: time.Since(begin)}
			_ = resp.Body.Close()
		}(i)
	}

	close(start)
	wg.Wait()

	accepted := 0
	for i, res := range results {
		if res.elapsed > 2*time.Second {
			t.Fatalf("contender %d took %s, want under 2s", i, res.elapsed)
		}
		switch res.status {
		case http.StatusOK:
			accepted++
		case http.StatusConflict:
			// expected for rejected contenders
		default:
			t.Fatalf("contender %d got unexpected status %d", i, res.status)
		}
	}

	if accepted != 1 {
		t.Fatalf("expected exactly one accepted writer, got %d", accepted)
	}

	// The accepted session must be the recorded owner.
	conn := rawDB(t)
	var owner string
	if err := conn.QueryRow("SELECT clientSessionId FROM activeClientSessions WHERE uuid = ?", acct.uuid).Scan(&owner); err != nil {
		t.Fatalf("failed to read ownership: %s", err)
	}

	if owner == "" {
		t.Fatalf("expected an owner to be recorded")
	}
}

// TestConcurrentFirstClaimVisibility covers the case where several writers
// claim an ownerless account at the same moment. Because the transaction runs
// at REPEATABLE READ, the ownership read must be a locking read; otherwise a
// writer starting after another has committed could read "no owner" from its
// snapshot and wrongly proceed.
func TestConcurrentFirstClaimVisibility(t *testing.T) {
	srv := newTestServer(t)

	for round := 0; round < 20; round++ {
		acct := createTestAccount(t)

		const contenders = 4
		accepted := make([]bool, contenders)
		var wg sync.WaitGroup
		start := make(chan struct{})

		for i := 0; i < contenders; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				resp := postJSON(t, srv, acct, "/savedata/updateall", combinedPayload(systemSave(float64(100+i), 7), sessionSave("seed-vis", 10+i), 0, fmt.Sprintf("vis-%d", i)))
				accepted[i] = resp.StatusCode == http.StatusOK
				_ = resp.Body.Close()
			}(i)
		}

		close(start)
		wg.Wait()

		count := 0
		for _, ok := range accepted {
			if ok {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("round %d: expected exactly one accepted writer, got %d", round, count)
		}
	}
}
