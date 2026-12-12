package cashshop

import (
	"context"
	"log"
	"time"

	"github.com/Hucaru/Valhalla/channel"
	"github.com/Hucaru/Valhalla/common"
	"github.com/Hucaru/Valhalla/common/opcode"
	"github.com/Hucaru/Valhalla/internal"
	"github.com/Hucaru/Valhalla/mnet"
	"github.com/Hucaru/Valhalla/mpacket"
)

// Server state
type Server struct {
	id        byte
	worldName string
	dispatch  chan func()
	world     mnet.Server
	ip        []byte
	port      int16
	migrating map[mnet.Client]bool
	players   channel.Players
	channels  [20]internal.Channel

	// departures runs the shared convergence kernel with the cash-shop
	// ownership scope.
	departures *channel.DepartureCoordinator
}

func (server *Server) departureCoordinator() *channel.DepartureCoordinator {
	if server.departures == nil {
		store := channel.NewDBLifecycleStore(channel.OwnerCashShop, 50, func(charID int32, name string, guildID int32) {
			if server == nil {
				return
			}
			// Marshal the world send onto the cash-shop dispatch loop so the
			// coordinator worker does not race the world connection assignment.
			server.post(func() {
				if server.world != nil {
					server.world.Send(internal.PacketChannelPlayerDisconnect(charID, name, guildID))
				}
			})
		})
		server.departures = channel.NewDepartureCoordinator(store)
	}
	return server.departures
}

// post queues work on the cash-shop dispatch loop. When the queue cannot
// accept immediately a helper goroutine waits so callers never block.
func (server *Server) post(fn func()) {
	if server == nil || fn == nil {
		return
	}
	if server.dispatch == nil {
		fn()
		return
	}
	select {
	case server.dispatch <- fn:
	default:
		go func() {
			defer func() { _ = recover() }()
			server.dispatch <- fn
		}()
	}
}

// Initialise the server
func (server *Server) Initialise(work chan func(), dbConfig common.DBConfig) {
	server.dispatch = work
	server.id = 50
	server.players = channel.NewPlayers()
	server.migrating = make(map[mnet.Client]bool)

	if err := common.ConnectToDB(dbConfig); err != nil {
		log.Fatal(err)
	}
	common.CleanupExpiredPendingMigrations()
	log.Println("Connected to database")

	log.Println("Initialised game state")

	common.StartMetrics()
	log.Println("Started serving metrics on :" + common.MetricsPort)
}

// RegisterWithWorld server
func (server *Server) RegisterWithWorld(conn mnet.Server, ip []byte, port int16) {
	server.world = conn
	server.ip = ip
	server.port = port

	server.registerWithWorld()
}

func (server *Server) registerWithWorld() {
	p := mpacket.CreateInternal(opcode.CashShopNew)
	p.WriteBytes(server.ip)
	p.WriteInt16(server.port)
	server.world.Send(p)
}

// ClientDisconnected from server
func (server *Server) ClientDisconnected(conn mnet.Client) {
	plr, err := server.players.GetFromConn(conn)
	if err != nil {
		conn.Cleanup()
		return
	}

	accountID := conn.GetAccountID()
	expectedMigration := server.migrating[conn]
	if expectedMigration {
		delete(server.migrating, conn)
	}
	if storage := conn.GetCashShopStorage(); storage != nil {
		if cashStorage, ok := storage.(*CashShopStorage); ok {
			log.Printf("Saving cash shop storage for account %d on disconnect\n", accountID)
			if saveErr := cashStorage.save(); saveErr != nil {
				log.Println("Failed to save cash shop storage for account", accountID, ":", saveErr)
			}
		}
	}

	if remPlrErr := server.players.RemoveFromConn(conn); remPlrErr != nil {
		log.Println(remPlrErr)
	}

	conn.SetCashShopStorage(nil)
	conn.Cleanup()

	// Cash-shop disconnect notifications historically carry guildID 0; guild
	// state is reconciled through the channel/world party and guild events.
	guildID := int32(0)

	if expectedMigration {
		// Expected handoff back to a channel (or onward): save the character
		// snapshot only. The destination owns presence, the account lock and
		// the world online state; the cash shop must not emit offline.
		server.departureCoordinator().Submit(channel.DepartureRequest{
			AccountID: accountID,
			CharID:    plr.ID,
			Name:      plr.Name,
			GuildID:   guildID,
			Kind:      channel.DepartureMigration,
			Owner:     channel.OwnerCashShop,
			OwnerID:   50,
			Source:    channel.SourceMigrationHandoff,
			Save:      func() error { return plr.Logout() },
		})
		return
	}

	// Normal cash-shop logout or abnormal disconnect converges on the same
	// retried full settlement as the channel: save -> guarded inCashShop clear
	// -> account reconcile -> world offline notification.
	server.departureCoordinator().Submit(channel.DepartureRequest{
		AccountID: accountID,
		CharID:    plr.ID,
		Name:      plr.Name,
		GuildID:   guildID,
		Kind:      channel.DepartureFull,
		Owner:     channel.OwnerCashShop,
		OwnerID:   50,
		Source:    channel.SourceSocketCrash,
		Save:      func() error { return plr.Logout() },
	})
}

// CheckpointAll now uses the saver to flush debounced/coalesced deltas for every player.
func (server *Server) CheckpointAll(ctx context.Context) {
	if server.dispatch == nil {
		return
	}

	done := make(chan struct{})

	select {
	case <-ctx.Done():
		log.Println("CheckpointAll: cancelled before scheduling flush:", ctx.Err())
		return

	case server.dispatch <- func() {
		server.players.Flush()
		close(done)
	}:
	}

	select {
	case <-ctx.Done():
		log.Println("CheckpointAll: cancelled while waiting for flush:", ctx.Err())
		return
	case <-time.After(10 * time.Second):
		log.Println("CheckpointAll: timed out waiting for dispatcher flush (dispatcher may be stopped)")
		return
	case <-done:
		return
	}
}

// startAutosave periodically flushes deltas via the saver.
func (server *Server) StartAutosave(ctx context.Context) {
	if server.dispatch == nil {
		return
	}
	const interval = 30 * time.Second

	var scheduleNext func()
	scheduleNext = func() {
		select {
		case <-ctx.Done():
			return
		default:
		}
		time.AfterFunc(interval, func() {
			select {
			case <-ctx.Done():
				return
			case server.dispatch <- func() {
				server.players.Flush()
				scheduleNext()
			}:
			}
		})
	}

	select {
	case <-ctx.Done():
		return
	case server.dispatch <- func() {
		server.players.Flush()
		scheduleNext()
	}:
	}
}

// GetOrLoadStorage gets or loads cash shop storage for an account
func (server *Server) GetOrLoadStorage(conn mnet.Client) (*CashShopStorage, error) {
	if storage := conn.GetCashShopStorage(); storage != nil {
		if cashStorage, ok := storage.(*CashShopStorage); ok {
			return cashStorage, nil
		}
	}

	accountID := conn.GetAccountID()
	storage, err := LoadStorageByAccountID(accountID)
	if err != nil {
		return nil, err
	}

	conn.SetCashShopStorage(storage)
	return storage, nil
}
