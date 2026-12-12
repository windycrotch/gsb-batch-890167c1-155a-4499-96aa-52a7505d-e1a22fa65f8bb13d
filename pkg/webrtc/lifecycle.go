package webrtc

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"v/pkg/chat"

	fws "github.com/fasthttp/websocket"
	"github.com/gofiber/websocket/v2"
)

// Deployment-tunable lifecycle parameters. Tests lower IdleTimeout to keep the
// reclaim probe fast; the production default satisfies the 30s budget.
var (
	// IdleTimeout is how long a room is retained after its last websocket
	// connection (signaling, chat or viewer panel) has been released. A room
	// created only by a page visit (no connection) is reclaimed on the same
	// schedule.
	IdleTimeout = envDuration("ROOM_IDLE_TIMEOUT", 30*time.Second)

	// ShutdownDrainBudget bounds how long ShutdownAll waits for member
	// connections to unwind after explicit close notices have been sent.
	ShutdownDrainBudget = 4 * time.Second
)

// Close codes/reasons used for explicit member notifications.
const (
	CloseGoingAway  = websocket.CloseGoingAway // 1001
	ShutdownReason  = "server is shutting down"
	IdleCloseReason = "room is idle and has been reclaimed"

	// ShutdownCloseWriteWait bounds a single close-notice write.
	ShutdownCloseWriteWait = 2 * time.Second
)

// RoomsLock protects the Rooms/Streams indexes together with the per-room
// reference counts and idle timers. It is never held while performing network
// I/O or while waiting on another package's lock.
var (
	RoomsLock sync.RWMutex
	Rooms     = map[string]*Room{}
	Streams   = map[string]*Room{}
)

// shuttingDown is latched once process shutdown begins. New leases are
// rejected and idle reclamation is suspended while shutdown runs.
var shuttingDown atomic.Bool

// ShuttingDown reports whether graceful shutdown has started.
func ShuttingDown() bool { return shuttingDown.Load() }

func envDuration(key string, fallback time.Duration) time.Duration {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	if seconds, err := strconv.Atoi(raw); err == nil && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return fallback
}

// StreamUUID derives the stable stream-address key for a room uuid. It is the
// same SHA-256 derivation used by the original createOrGetRoom.
func StreamUUID(uuid string) string {
	h := sha256.New()
	h.Write([]byte(uuid))
	return fmt.Sprintf("%x", h.Sum(nil))
}

// Room is the aggregate state for one room address and its aliased stream
// address. Both global maps point at the same *Room for a given session.
type Room struct {
	UUID  string
	SUUID string

	Peers *Peers
	Hub   *chat.Hub

	// Viewers tracks the lightweight viewer-count panel websockets so they
	// receive an explicit close notice on shutdown.
	Viewers *ConnSet

	// leases tracks every live handler lease (signaling, chat and viewer panel)
	// so a shutdown close notice can reach a connection whose handler has
	// acquired its lease but has not yet registered itself in Peers/Hub.
	// Guarded by RoomsLock.
	leases map[*Lease]struct{}

	// refs is the number of currently live websocket handler leases (room
	// signaling, stream signaling, chat and viewer panel).
	refs int
	// idleTimer fires IdleTimeout after refs reaches zero.
	idleTimer *time.Timer
	// idleAfter records the idle duration captured when the timer was armed, so
	// the reclaim log never reads the mutable package-level IdleTimeout.
	idleAfter time.Duration
	// reaped is set once the room has been removed from both indexes.
	reaped bool
}

// Lease represents one live connection attached to a Room. Release is
// idempotent and must be called when the connection handler exits.
//
// connMu guards conn so a shutdown close-notice can be written without racing
// with the underlying handler returning (at which point fasthttp may recycle
// the hijacked-connection wrapper). CloseNotice and Release both take connMu.
type Lease struct {
	room *Room
	once sync.Once

	connMu sync.Mutex
	conn   *fws.Conn
}

// ConnSet is a concurrency-safe set of fiber websocket connections used for
// broadcasting close notices (viewer panels).
type ConnSet struct {
	mu    sync.Mutex
	conns map[*websocket.Conn]struct{}
}

// NewConnSet creates an empty connection set.
func NewConnSet() *ConnSet {
	return &ConnSet{conns: make(map[*websocket.Conn]struct{})}
}

// Add registers c and returns an idempotent unregister function.
func (s *ConnSet) Add(c *websocket.Conn) func() {
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}
}

// Len returns the number of tracked connections.
func (s *ConnSet) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// CloseAll sends a close frame with code/reason to every tracked connection
// and then closes the underlying sockets.
func (s *ConnSet) CloseAll(code int, reason string) {
	s.mu.Lock()
	conns := make([]*websocket.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	payload := websocket.FormatCloseMessage(code, reason)
	deadline := time.Now().Add(ShutdownCloseWriteWait)
	for _, c := range conns {
		_ = c.WriteControl(websocket.CloseMessage, payload, deadline)
		_ = c.Close()
	}
}

// NewRoom constructs a fully initialized room with its chat hub running.
func NewRoom(uuid string) *Room {
	r := &Room{
		UUID:    uuid,
		SUUID:   StreamUUID(uuid),
		Peers:   NewPeers(),
		Hub:     chat.NewHub(),
		Viewers: NewConnSet(),
	}
	go r.Hub.Run()
	return r
}

// GetOrCreateRoom returns the room for uuid, creating a fresh empty room (and
// its stream alias) if none exists.
func GetOrCreateRoom(uuid string) *Room {
	RoomsLock.Lock()
	defer RoomsLock.Unlock()
	return getOrCreateRoomLocked(uuid)
}

func getOrCreateRoomLocked(uuid string) *Room {
	if room := Rooms[uuid]; room != nil {
		if _, ok := Streams[room.SUUID]; !ok {
			Streams[room.SUUID] = room
		}
		return room
	}

	room := NewRoom(uuid)
	Rooms[uuid] = room
	Streams[room.SUUID] = room
	// A room created by a plain page visit has no connection yet; arm the same
	// idle timer so an abandoned page/room is eventually reclaimed.
	room.armIdleTimerLocked()
	return room
}

// GetRoom returns the room registered under the room uuid, or nil.
func GetRoom(uuid string) *Room {
	RoomsLock.RLock()
	defer RoomsLock.RUnlock()
	return Rooms[uuid]
}

// GetStream returns the room aliased under the stream suuid, or nil.
func GetStream(suuid string) *Room {
	RoomsLock.RLock()
	defer RoomsLock.RUnlock()
	return Streams[suuid]
}

// Acquire increments the room's connection reference count and cancels a
// pending idle reclamation. It returns nil when the room has already been
// reaped or shut down; callers must reject the connection in that case.
// The connection is bound later via Lease.BindConn.
func (r *Room) Acquire() *Lease {
	return r.AcquireConn(nil)
}

// AcquireConn is Acquire with the underlying connection recorded up-front so
// graceful shutdown can notify it without a window in which the lease is held
// but the connection is not yet reachable.
func (r *Room) AcquireConn(conn *fws.Conn) *Lease {
	RoomsLock.Lock()
	defer RoomsLock.Unlock()
	if r.reaped || shuttingDown.Load() {
		return nil
	}
	r.refs++
	if r.idleTimer != nil {
		r.idleTimer.Stop()
		r.idleTimer = nil
	}
	l := &Lease{room: r, conn: conn}
	if r.leases == nil {
		r.leases = make(map[*Lease]struct{})
	}
	r.leases[l] = struct{}{}
	return l
}

// BindConn associates the underlying websocket with the lease so that a
// broadcast close notice during shutdown reaches it even before the handler
// has registered the connection in Peers/Hub. It is a no-op after Release.
func (l *Lease) BindConn(c *fws.Conn) {
	if l == nil || l.room == nil || c == nil {
		return
	}
	l.connMu.Lock()
	l.conn = c
	l.connMu.Unlock()
}

// CloseNotice writes a websocket close frame to the lease's connection, if it
// has not been released yet. It runs under connMu so it can never race with the
// handler returning and fasthttp recycling the connection wrapper.
func (l *Lease) CloseNotice(code int, reason string) {
	if l == nil {
		return
	}
	l.connMu.Lock()
	defer l.connMu.Unlock()
	if l.conn == nil {
		return
	}
	payload := websocket.FormatCloseMessage(code, reason)
	_ = l.conn.WriteControl(websocket.CloseMessage, payload, time.Now().Add(ShutdownCloseWriteWait))
	_ = l.conn.Close()
}

// Release returns the lease and arms the idle reclamation timer when this was
// the last connection.
func (l *Lease) Release() {
	if l == nil || l.room == nil {
		return
	}
	l.once.Do(func() { releaseLease(l.room, l) })
}

func releaseLease(r *Room, l *Lease) {
	// Take connMu before touching the registry so a concurrent CloseNotice
	// finishes writing before the handler returns and fasthttp recycles the
	// wrapper.
	l.connMu.Lock()
	defer l.connMu.Unlock()

	RoomsLock.Lock()
	defer RoomsLock.Unlock()
	r.refs--
	if r.refs < 0 {
		// Defensive: never let accounting drift negative.
		r.refs = 0
	}
	if r.leases != nil {
		delete(r.leases, l)
	}
	l.conn = nil
	if r.refs == 0 && !r.reaped && !shuttingDown.Load() {
		r.armIdleTimerLocked()
	}
}

func (r *Room) armIdleTimerLocked() {
	if r.idleTimer != nil {
		r.idleTimer.Stop()
	}
	// Read IdleTimeout once, under the registry lock, at arm time; the async
	// callback must never touch the mutable package variable.
	r.idleAfter = IdleTimeout
	d := r.idleAfter
	r.idleTimer = time.AfterFunc(d, func() { reclaimRoom(r) })
}

// reclaimRoom removes an idle room from both indexes and releases its
// background resources. It is safe to race with a new connection: any Acquire
// that wins the lock first cancels the timer and bumps refs, and the callback
// re-checks both conditions under the lock.
func reclaimRoom(r *Room) {
	RoomsLock.Lock()
	if r.reaped || r.refs != 0 || shuttingDown.Load() {
		RoomsLock.Unlock()
		return
	}
	// Epoch check: the indexes may already point at a different (newer) room
	// reusing the same address. Never delete the new generation.
	if Rooms[r.UUID] != r || Streams[r.SUUID] != r {
		RoomsLock.Unlock()
		return
	}
	r.reaped = true
	if r.idleTimer != nil {
		r.idleTimer.Stop()
		r.idleTimer = nil
	}
	idle := r.idleAfter
	delete(Rooms, r.UUID)
	delete(Streams, r.SUUID)
	RoomsLock.Unlock()

	log.Printf("webrtc: room %s / stream %s reclaimed after %s idle", r.UUID, r.SUUID, idle)
	// Stopping the hub terminates its Run goroutine and rejects any late
	// registration.
	r.Hub.Close()
}

// RoomCount returns the number of live room entries (used by diagnostics and
// tests).
func RoomCount() int {
	RoomsLock.RLock()
	defer RoomsLock.RUnlock()
	return len(Rooms)
}

// StreamCount returns the number of stream mapping entries.
func StreamCount() int {
	RoomsLock.RLock()
	defer RoomsLock.RUnlock()
	return len(Streams)
}

// TotalLeases returns the sum of active connection leases across rooms.
func TotalLeases() int {
	RoomsLock.RLock()
	defer RoomsLock.RUnlock()
	total := 0
	for _, r := range Rooms {
		total += r.refs
	}
	return total
}

// ResetForTest clears all room state and stops lifecycle timers. Intended for
// test isolation; production code never calls it.
func ResetForTest() {
	shuttingDown.Store(false)
	RoomsLock.Lock()
	for _, r := range Rooms {
		if r.idleTimer != nil {
			r.idleTimer.Stop()
		}
		r.reaped = true
		r.Hub.Close()
	}
	Rooms = map[string]*Room{}
	Streams = map[string]*Room{}
	RoomsLock.Unlock()
}

// ShutdownAll performs the coordinated graceful shutdown of every room:
//   - marks the process shutting down so new leases are rejected;
//   - stops idle timers;
//   - sends an explicit 1001 close notice to chat, viewer-panel and signaling
//     connections;
//   - waits for connection handlers to unwind (leases to reach zero);
//   - removes all room/stream indexes and stops hub goroutines.
//
// It returns when the drain budget is exhausted or all rooms have unwound.
func ShutdownAll(ctx context.Context) {
	shuttingDown.Store(true)

	RoomsLock.Lock()
	rooms := make([]*Room, 0, len(Rooms))
	leases := make([]*Lease, 0)
	for _, r := range Rooms {
		rooms = append(rooms, r)
		if r.idleTimer != nil {
			r.idleTimer.Stop()
			r.idleTimer = nil
		}
		// Every lease attached to this room, whether or not its handler has
		// already registered the connection in Peers/Hub. This is what
		// guarantees a connection that just acquired a lease still receives a
		// close notice.
		for l := range r.leases {
			leases = append(leases, l)
		}
	}
	RoomsLock.Unlock()

	var noticeWG sync.WaitGroup
	for _, r := range rooms {
		noticeWG.Add(1)
		go func(room *Room) {
			defer noticeWG.Done()
			// Chat members receive a close frame through their hub.
			room.Hub.ShutdownNotice(ctx, CloseGoingAway, ShutdownReason)
			// Viewer-count panel connections.
			room.Viewers.CloseAll(CloseGoingAway, ShutdownReason)
			// WebRTC signaling connections (and their peer connections).
			room.Peers.CloseAllMembers(CloseGoingAway, ShutdownReason)
		}(r)
	}

	// Close-notice sweep over every leased websocket, guarded by each lease's
	// connMu so it never races with a handler returning. Idempotent: a
	// connection that already received a close frame errors with "close sent",
	// which CloseNotice ignores.
	sweepWG := make(chan struct{})
	go func() {
		defer close(sweepWG)
		for _, l := range leases {
			l.CloseNotice(CloseGoingAway, ShutdownReason)
		}
	}()

	noticeDone := make(chan struct{})
	go func() { noticeWG.Wait(); close(noticeDone) }()
	select {
	case <-noticeDone:
	case <-ctx.Done():
	case <-time.After(ShutdownDrainBudget):
	}
	select {
	case <-sweepWG:
	case <-ctx.Done():
	case <-time.After(ShutdownCloseWriteWait):
	}

	// Wait for the websocket handler goroutines to observe socket closure and
	// release their leases.
	deadline := time.Now().Add(ShutdownDrainBudget)
	for time.Now().Before(deadline) {
		if TotalLeases() == 0 {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(20 * time.Millisecond):
		}
	}

	RoomsLock.Lock()
	for uuid, r := range Rooms {
		r.reaped = true
		if r.idleTimer != nil {
			r.idleTimer.Stop()
			r.idleTimer = nil
		}
		delete(Rooms, uuid)
		delete(Streams, r.SUUID)
		r.Hub.Close()
	}
	RoomsLock.Unlock()
}
