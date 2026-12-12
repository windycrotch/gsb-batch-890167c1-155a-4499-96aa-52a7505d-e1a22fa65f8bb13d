package channel

// Acceptance entry point for the disconnect / migration convergence task.
//
//   go test ./channel -run TestDisconnectConvergence -count=1 -v
//
// It constructs, fully deterministically and without MySQL or NX data:
//   - normal graceful logout      (Full settlement, source=graceful-logout)
//   - active channel migration    (save-only handoff + destination claim)
//   - abnormal socket disconnect  (Full settlement, source=socket-disconnect)
//   - duplicate disconnect notices (coalesced/idempotent, single notification)
//   - 200 concurrent disconnects    (all characters/accounts converge)
//   - database failure recovery    (retry until recovery; no early unlock/notify)
//   - disconnect/migration interleaving (FIFO per character + CAS arbitration)
//   - the real Server.ClientDisconnected wiring with a stub mnet.Client
//
// The budget measurements live in TestDisconnectBudget.

import (
	"sync"
	"testing"
	"time"

	"github.com/Hucaru/Valhalla/common"
	"github.com/Hucaru/Valhalla/mnet"
	"github.com/Hucaru/Valhalla/mpacket"
	"github.com/prometheus/client_golang/prometheus"
)

func lcFastCoordinator(store LifecycleStore) *DepartureCoordinator {
	c := NewDepartureCoordinator(store)
	c.Sleep = func(time.Duration) {}
	c.Logf = func(string, ...any) {}
	return c
}

func lcWaitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for condition: %s", msg)
}

func lcSeedOnlineChar(store *MemoryLifecycleStore, charID, accountID int32, channelID int32) {
	store.SeedAccount(accountID, true)
	store.SeedCharacter(charID, accountID, channelID, -1, false, nil)
}

// TestDisconnectConvergence is the primary repeatable acceptance entry.
func TestDisconnectConvergence(t *testing.T) {
	t.Run("normal_logout_full_settlement", func(t *testing.T) {
		store := NewMemoryLifecycleStore()
		lcSeedOnlineChar(store, 5001, 1001, 0)
		coord := lcFastCoordinator(store)

		fut := coord.Submit(DepartureRequest{
			AccountID: 1001, CharID: 5001, Name: "LogoutGuy", GuildID: 77,
			Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
			Source: SourceGracefulLogout, Save: store.SaveFunc(5001),
		})
		out, ok := fut.WaitTimeout(2 * time.Second)
		if !ok {
			t.Fatal("normal logout settlement did not finish")
		}
		if out != OutcomeSettled {
			t.Fatalf("outcome=%s want %s", out, OutcomeSettled)
		}

		ch := store.Character(5001)
		if ch.ChannelID != -1 || ch.MigrationID != -1 || ch.InCashShop || ch.Pending != nil {
			t.Fatalf("character not terminal: %+v", ch)
		}
		if !store.CanLogin(1001) {
			t.Fatal("account still locked after normal logout; relogin would be rejected")
		}
		notices := store.Notices()
		if len(notices) != 1 || notices[0].CharID != 5001 || notices[0].GuildID != 77 {
			t.Fatalf("want exactly one offline notice for 5001/guild77, got %+v", notices)
		}
		wantEvents := []string{"save", "presence", "clear", "reconcile", "notify"}
		if got := store.Events(); !equalStrings(got, wantEvents) {
			t.Fatalf("settlement step order=%v want %v", got, wantEvents)
		}
		t.Logf("PASS normal logout converged: save->clear->unlock->world-offline in order %v", wantEvents)
	})

	t.Run("abnormal_disconnect_same_terminal", func(t *testing.T) {
		store := NewMemoryLifecycleStore()
		lcSeedOnlineChar(store, 5002, 1002, 2)
		coord := lcFastCoordinator(store)

		fut := coord.Submit(DepartureRequest{
			AccountID: 1002, CharID: 5002, Name: "CrashDude",
			Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 2,
			Source: SourceSocketCrash, Save: store.SaveFunc(5002),
		})
		if out, ok := fut.WaitTimeout(2 * time.Second); !ok || out != OutcomeSettled {
			t.Fatalf("crash settlement outcome=%q ok=%v", out, ok)
		}
		ch := store.Character(5002)
		if ch.ChannelID != -1 || !store.CanLogin(1002) || store.NoticeCount(5002) != 1 {
			t.Fatalf("crash did not converge: char=%+v canLogin=%v notices=%d", ch, store.CanLogin(1002), store.NoticeCount(5002))
		}
		t.Log("PASS abnormal disconnect reaches the same terminal state as normal logout")
	})

	t.Run("migration_is_save_only_and_destination_claims", func(t *testing.T) {
		store := NewMemoryLifecycleStore()
		store.SeedAccount(1003, true)
		store.SeedCharacter(5003, 1003, 0, 1, false, &MemoryPending{
			DestinationType: "channel", DestinationID: 1, ExpiresAtMS: time.Now().Add(30 * time.Second).UnixMilli(),
		})
		coord := lcFastCoordinator(store)

		// Old channel departure for the expected handoff.
		fut := coord.Submit(DepartureRequest{
			AccountID: 1003, CharID: 5003, Name: "Mover",
			Kind: DepartureMigration, Owner: OwnerChannel, OwnerID: 0,
			Source: SourceMigrationHandoff, Save: store.SaveFunc(5003),
		})
		if out, ok := fut.WaitTimeout(2 * time.Second); !ok || out != OutcomeMigrationSaved {
			t.Fatalf("migration outcome=%q ok=%v", out, ok)
		}

		// The old channel must not clear, unlock or notify for a migration.
		ch := store.Character(5003)
		if ch.ChannelID != 0 || ch.MigrationID != 1 || ch.Pending == nil {
			t.Fatalf("migration path mutated handoff presence: %+v", ch)
		}
		if store.IsAccountLoggedIn(1003) != true {
			t.Fatal("migration must keep the account online/locked for the destination")
		}
		if store.NoticeCount(5003) != 0 {
			t.Fatalf("old channel emitted offline during migration: %+v", store.Notices())
		}
		if got := store.Events(); !equalStrings(got, []string{"save"}) {
			t.Fatalf("migration saga should only save, got events %v", got)
		}

		// Destination channel consumes the nonce and claims ownership.
		store.ClaimMigration(5003, 1)

		// A late/stale full settlement from the old channel (duplicate or
		// reordered notification) must lose the ownership CAS and must not
		// emit an offline notification that clobbers channel 1.
		stale := coord.Submit(DepartureRequest{
			AccountID: 1003, CharID: 5003, Name: "Mover",
			Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
			Source: SourceDuplicateEvent, Save: store.SaveFunc(5003),
		})
		if out, ok := stale.WaitTimeout(2 * time.Second); !ok || out != OutcomeSuperseded {
			t.Fatalf("stale old-channel settlement outcome=%q ok=%v want %s", out, ok, OutcomeSuperseded)
		}
		ch = store.Character(5003)
		if ch.ChannelID != 1 || ch.MigrationID != -1 {
			t.Fatalf("stale settlement clobbered new channel ownership: %+v", ch)
		}
		if store.NoticeCount(5003) != 0 {
			t.Fatalf("stale old channel emitted offline after migration: %+v", store.Notices())
		}
		t.Log("PASS migration save-only; destination claim wins; stale old-channel offline suppressed")
	})

	t.Run("migration_disconnect_interleaving_abort_settles_once", func(t *testing.T) {
		store := NewMemoryLifecycleStore()
		store.SeedAccount(1004, true)
		store.SeedCharacter(5004, 1004, 0, 1, false, &MemoryPending{
			DestinationType: "channel", DestinationID: 1, ExpiresAtMS: time.Now().Add(30 * time.Second).UnixMilli(),
		})
		coord := lcFastCoordinator(store)

		// Ordering as produced by the real loop: ClientDisconnected classifies
		// the conn as migrating (save-only); the migration setup callback then
		// observes the flag gone and submits the abort full settlement.
		mig := coord.Submit(DepartureRequest{
			AccountID: 1004, CharID: 5004, Name: "Racer",
			Kind: DepartureMigration, Owner: OwnerChannel, OwnerID: 0,
			Source: SourceMigrationHandoff, Save: store.SaveFunc(5004),
		})
		abort := coord.Submit(DepartureRequest{
			AccountID: 1004, CharID: 5004, Name: "Racer",
			Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
			AbortMigration: true, Source: SourceMigrationAbort,
		})

		if out, ok := mig.WaitTimeout(2 * time.Second); !ok || out != OutcomeMigrationSaved {
			t.Fatalf("migration outcome=%q ok=%v", out, ok)
		}
		if out, ok := abort.WaitTimeout(2 * time.Second); !ok || out != OutcomeSettled {
			t.Fatalf("abort outcome=%q ok=%v want %s", out, ok, OutcomeSettled)
		}

		ch := store.Character(5004)
		if ch.ChannelID != -1 || ch.MigrationID != -1 || ch.Pending != nil {
			t.Fatalf("interleaved pair did not converge terminal: %+v", ch)
		}
		if !store.CanLogin(1004) {
			t.Fatal("account locked after interleaved migration/abort")
		}
		if n := store.NoticeCount(5004); n != 1 {
			t.Fatalf("want exactly 1 offline notice after interleaving, got %d: %+v", n, store.Notices())
		}
		// FIFO per character: the migration request performs the only save;
		// the abort full saga then runs presence/clear/reconcile/notify.
		wantEvents := []string{"save", "presence", "clear", "reconcile", "notify"}
		if got := store.Events(); !equalStrings(got, wantEvents) {
			t.Fatalf("interleaved event order=%v want %v", got, wantEvents)
		}
		t.Log("PASS disconnect+migration interleaving converges uniquely with one notification")
	})

	t.Run("duplicate_disconnect_notifications_single_settlement", func(t *testing.T) {
		store := NewMemoryLifecycleStore()
		lcSeedOnlineChar(store, 5005, 1005, 0)
		coord := lcFastCoordinator(store)

		req := DepartureRequest{
			AccountID: 1005, CharID: 5005, Name: "Dup",
			Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
			Source: SourceDuplicateEvent, Save: store.SaveFunc(5005),
		}
		f1 := coord.Submit(req)
		f2 := coord.Submit(req) // same character, same intent: FIFO + terminal idempotency

		o1, ok1 := f1.WaitTimeout(2 * time.Second)
		o2, ok2 := f2.WaitTimeout(2 * time.Second)
		if !ok1 || !ok2 {
			t.Fatal("duplicate settlements timed out")
		}
		if o1 != OutcomeSettled || o2 != OutcomeAlreadyTerminal {
			t.Fatalf("outcomes=%s,%s want %s,%s", o1, o2, OutcomeSettled, OutcomeAlreadyTerminal)
		}
		if n := store.NoticeCount(5005); n != 1 {
			t.Fatalf("duplicate notifications produced %d world offline events", n)
		}
		if !store.CanLogin(1005) {
			t.Fatal("account not reloginable after duplicate notifications")
		}
		t.Log("PASS repeated disconnect notifications collapse to one terminal transition")
	})

	t.Run("concurrent_200_disconnects_converge_within_5s", func(t *testing.T) {
		const n = 200
		store := NewMemoryLifecycleStore()
		for i := 0; i < n; i++ {
			charID := int32(6000 + i)
			accountID := int32(2000 + i)
			lcSeedOnlineChar(store, charID, accountID, 0)
		}
		coord := lcFastCoordinator(store)

		futures := make([]*Future, n)
		start := time.Now()
		for i := 0; i < n; i++ {
			charID := int32(6000 + i)
			accountID := int32(2000 + i)
			futures[i] = coord.Submit(DepartureRequest{
				AccountID: accountID, CharID: charID, Name: "Burst",
				Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
				Source: SourceSocketCrash, Save: store.SaveFunc(charID),
			})
		}
		for i, f := range futures {
			out, ok := f.WaitTimeout(5 * time.Second)
			if !ok {
				t.Fatalf("char %d settlement did not converge within 5s", 6000+i)
			}
			if out != OutcomeSettled {
				t.Fatalf("char %d outcome=%s want settled", 6000+i, out)
			}
		}
		wall := time.Since(start)
		if wall > 5*time.Second {
			t.Fatalf("200 concurrent disconnect convergence took %s > 5s", wall)
		}
		for i := 0; i < n; i++ {
			charID := int32(6000 + i)
			accountID := int32(2000 + i)
			ch := store.Character(charID)
			if ch.ChannelID != -1 || ch.MigrationID != -1 || ch.InCashShop {
				t.Fatalf("char %d not terminal: %+v", charID, ch)
			}
			if !store.CanLogin(accountID) {
				t.Fatalf("account %d still locked", accountID)
			}
		}
		if len(store.Notices()) != n {
			t.Fatalf("offline notices=%d want %d", len(store.Notices()), n)
		}
		t.Logf("PASS 200 concurrent disconnects converged in %s; %d chars/accounts terminal", wall, n)
	})

	t.Run("database_outage_retry_recovers_without_early_unlock", func(t *testing.T) {
		// (a) Finite fault burst: the saga retries failed steps and completes.
		store := NewMemoryLifecycleStore()
		lcSeedOnlineChar(store, 5006, 1006, 0)
		store.FailNextN(15)
		coord := lcFastCoordinator(store)
		fut := coord.Submit(DepartureRequest{
			AccountID: 1006, CharID: 5006, Name: "Retry",
			Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
			Source: SourceSocketCrash, Save: store.SaveFunc(5006),
		})
		if out, ok := fut.WaitTimeout(5 * time.Second); !ok || out != OutcomeSettled {
			t.Fatalf("fault-burst recovery outcome=%q ok=%v", out, ok)
		}
		if !store.CanLogin(1006) || store.NoticeCount(5006) != 1 {
			t.Fatalf("state after fault recovery wrong: canLogin=%v notices=%d", store.CanLogin(1006), store.NoticeCount(5006))
		}

		// (b) Sustained outage: while the database is down the account stays
		// locked and no world offline notification is sent. Recovery then
		// completes the same saga.
		store2 := NewMemoryLifecycleStore()
		lcSeedOnlineChar(store2, 5007, 1007, 0)
		coord2 := NewDepartureCoordinator(store2)
		coord2.BackoffBase = 2 * time.Millisecond
		coord2.Logf = func(string, ...any) {}
		store2.SetDBDown(true)

		fut2 := coord2.Submit(DepartureRequest{
			AccountID: 1007, CharID: 5007, Name: "Outage",
			Kind: DepartureFull, Owner: OwnerChannel, OwnerID: 0,
			Source: SourceSocketCrash, Save: store2.SaveFunc(5007),
		})
		time.Sleep(60 * time.Millisecond) // let several retries happen against the down store
		if !store2.IsAccountLoggedIn(1007) {
			t.Fatal("account was unlocked while settlement DB steps were still failing")
		}
		if n := store2.NoticeCount(5007); n != 0 {
			t.Fatalf("world notified offline before settlement completed: %d notices", n)
		}

		store2.SetDBDown(false) // database recovered
		if out, ok := fut2.WaitTimeout(5 * time.Second); !ok || out != OutcomeSettled {
			t.Fatalf("post-outage recovery outcome=%q ok=%v", out, ok)
		}
		ch := store2.Character(5007)
		if ch.ChannelID != -1 || !store2.CanLogin(1007) || store2.NoticeCount(5007) != 1 {
			t.Fatalf("post-recovery state wrong: char=%+v canLogin=%v notices=%d", ch, store2.CanLogin(1007), store2.NoticeCount(5007))
		}
		t.Log("PASS database outage retried to completion; no early unlock or offline notify")
	})

	t.Run("server_client_disconnected_wiring_duplicate_event", func(t *testing.T) {
		// Exercise the real Server.ClientDisconnected entry with a stub
		// mnet.Client and an injected kernel (no MySQL/NX involved).
		registerLifecycleTestMetricsOnce()

		store := NewMemoryLifecycleStore()
		lcSeedOnlineChar(store, 2001, 301, 0)
		coord := lcFastCoordinator(store)

		srv := &Server{
			id:          0,
			worldName:   "test-world",
			players:     NewPlayers(),
			migrating:   map[mnet.Client]bool{},
			npcChat:     map[mnet.Client]*npcChatController{},
			departures:  coord,
			logoutSaver: func(Player) error { return nil },
		}
		conn := &stubLifecycleClient{accountID: 301}
		plr := &Player{ID: 2001, Name: "WiringHero", Conn: conn, accountID: 301}
		srv.players.Add(plr)

		// First disconnect: full settlement submitted through the real wiring.
		srv.ClientDisconnected(conn)
		// Duplicate disconnect event for the same connection: the player map
		// lookup fails and the entry returns before submitting anything.
		srv.ClientDisconnected(conn)

		lcWaitUntil(t, 2*time.Second, func() bool {
			return store.NoticeCount(2001) == 1 && !store.IsAccountLoggedIn(301)
		}, "wired ClientDisconnected settlement to converge")

		if n := store.NoticeCount(2001); n != 1 {
			t.Fatalf("wiring produced %d offline notices, want 1", n)
		}
		if ch := store.Character(2001); ch.ChannelID != -1 {
			t.Fatalf("wired character not cleared: %+v", ch)
		}
		if !store.CanLogin(301) {
			t.Fatal("wired account not reloginable")
		}
		if conn.cleanups < 1 {
			t.Fatal("expected connection cleanup on disconnect")
		}
		t.Log("PASS Server.ClientDisconnected wires the kernel and duplicate events are ignored")
	})
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

var lifecycleTestMetricsOnce sync.Once

func registerLifecycleTestMetricsOnce() {
	lifecycleTestMetricsOnce.Do(func() {
		common.MetricsGauges["player_count"] = prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "player_count_lifecycle_test",
			Help: "test gauge",
		}, []string{"channel", "world"})
	})
}

// stubLifecycleClient is a minimal mnet.Client for the wiring test.
type stubLifecycleClient struct {
	accountID int32
	loggedIn  bool
	gender    byte
	worldID   byte
	channelID byte
	admin     int
	hwid      string
	csStorage any

	mu       sync.Mutex
	sent     int
	cleanups int
	closed   bool
}

func (c *stubLifecycleClient) String() string { return "stub-lifecycle-conn" }
func (c *stubLifecycleClient) Send(mpacket.Packet) {
	c.mu.Lock()
	c.sent++
	c.mu.Unlock()
}
func (c *stubLifecycleClient) Cleanup() {
	c.mu.Lock()
	c.cleanups++
	c.closed = true
	c.mu.Unlock()
}
func (c *stubLifecycleClient) Close() error                     { c.Cleanup(); return nil }
func (c *stubLifecycleClient) GetLogedIn() bool                 { return c.loggedIn }
func (c *stubLifecycleClient) SetLogedIn(v bool)                { c.loggedIn = v }
func (c *stubLifecycleClient) GetAccountID() int32              { return c.accountID }
func (c *stubLifecycleClient) SetAccountID(v int32)             { c.accountID = v }
func (c *stubLifecycleClient) GetGender() byte                  { return c.gender }
func (c *stubLifecycleClient) SetGender(v byte)                 { c.gender = v }
func (c *stubLifecycleClient) GetWorldID() byte                 { return c.worldID }
func (c *stubLifecycleClient) SetWorldID(v byte)                { c.worldID = v }
func (c *stubLifecycleClient) GetChannelID() byte               { return c.channelID }
func (c *stubLifecycleClient) SetChannelID(v byte)              { c.channelID = v }
func (c *stubLifecycleClient) GetAdminLevel() int               { return c.admin }
func (c *stubLifecycleClient) SetAdminLevel(v int)              { c.admin = v }
func (c *stubLifecycleClient) GetHWID() string                  { return c.hwid }
func (c *stubLifecycleClient) SetHWID(v string)                 { c.hwid = v }
func (c *stubLifecycleClient) GetCashShopStorage() interface{}  { return c.csStorage }
func (c *stubLifecycleClient) SetCashShopStorage(v interface{}) { c.csStorage = v }
func (c *stubLifecycleClient) OnAliveAck()                      {}
func (c *stubLifecycleClient) StartAliveLoop()                  {}
