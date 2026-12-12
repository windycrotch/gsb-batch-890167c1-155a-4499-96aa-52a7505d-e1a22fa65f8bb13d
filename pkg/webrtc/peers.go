package webrtc

import (
	"encoding/json"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gofiber/websocket/v2"
	"github.com/pion/rtcp"
	"github.com/pion/webrtc/v3"
)

// SignalingWriteTimeout bounds a single websocket write so a half-open or slow
// signaling peer cannot stall the shared list lock indefinitely.
const SignalingWriteTimeout = 5 * time.Second

var (
	turnConfig = webrtc.Configuration{
		ICETransportPolicy: webrtc.ICETransportPolicyRelay,
		ICEServers: []webrtc.ICEServer{
			{
				URLs: []string{"stun:relay.metered.ca:80"},
			},
			{
				URLs: []string{
					"turn:relay.metered.ca:80",
				},
				Username:       "f656bb327ada11408d2cd592",
				Credential:     "D5FTwyiln3XE0vFq",
				CredentialType: webrtc.ICECredentialTypePassword,
			},
		},
	}
)

// Peers holds the live WebRTC signaling sessions and the fan-out tracks for a
// room. Connections is the authoritative membership list; memberCount is an
// atomic mirror maintained by every add/remove path so viewer-count pushes
// never block behind signaling writes.
type Peers struct {
	ListLock    sync.RWMutex
	Connections []PeerConnectionState
	TrackLocals map[string]*webrtc.TrackLocalStaticRTP

	memberCount atomic.Int64

	subSeq uint64
	subs   map[uint64]chan int
}

// NewPeers creates an initialized Peers registry.
func NewPeers() *Peers {
	return &Peers{
		TrackLocals: make(map[string]*webrtc.TrackLocalStaticRTP),
		subs:        make(map[uint64]chan int),
	}
}

// Count returns the current number of signaling connections. It is safe to
// call concurrently with add/remove and never takes ListLock for reading the
// mirrored counter.
func (p *Peers) Count() int {
	return int(p.memberCount.Load())
}

// AddConnection appends a signaling session and notifies count subscribers.
func (p *Peers) AddConnection(pc PeerConnectionState) int {
	p.ListLock.Lock()
	p.Connections = append(p.Connections, pc)
	n := len(p.Connections)
	p.memberCount.Store(int64(n))
	p.notifySubscribersLocked(n)
	p.ListLock.Unlock()
	return n
}

// RemoveConnection removes the session matching target (by PeerConnection
// identity). It is idempotent and returns the new count.
func (p *Peers) RemoveConnection(target PeerConnectionState) int {
	p.ListLock.Lock()
	for i := range p.Connections {
		if p.Connections[i].PeerConnection == target.PeerConnection {
			p.removeAtLocked(i)
			break
		}
	}
	n := len(p.Connections)
	p.memberCount.Store(int64(n))
	p.ListLock.Unlock()
	return n
}

// removeAtLocked removes index i and refreshes the counter/subscribers. Callers
// must hold ListLock (write).
func (p *Peers) removeAtLocked(i int) {
	p.Connections = append(p.Connections[:i], p.Connections[i+1:]...)
	n := len(p.Connections)
	p.memberCount.Store(int64(n))
	p.notifySubscribersLocked(n)
}

// SubscribeCount registers a buffered count channel. The current count is
// delivered immediately. The returned id is used with UnsubscribeCount.
func (p *Peers) SubscribeCount(buffer int) (uint64, <-chan int) {
	if buffer < 1 {
		buffer = 1
	}
	ch := make(chan int, buffer)
	p.ListLock.Lock()
	p.subSeq++
	id := p.subSeq
	p.subs[id] = ch
	n := len(p.Connections)
	p.ListLock.Unlock()
	ch <- n
	return id, ch
}

// UnsubscribeCount removes a subscription and closes its channel.
func (p *Peers) UnsubscribeCount(id uint64) {
	p.ListLock.Lock()
	ch := p.subs[id]
	delete(p.subs, id)
	p.ListLock.Unlock()
	if ch != nil {
		close(ch)
	}
}

// notifySubscribersLocked pushes the new count without blocking. Slow panel
// loops simply keep the latest value; the periodic ticker in the viewer
// handler re-sends the exact count as a fallback.
func (p *Peers) notifySubscribersLocked(n int) {
	for _, ch := range p.subs {
		select {
		case ch <- n:
		default:
		}
	}
}

// CloseAllMembers sends an explicit close notice to every signaling websocket
// and closes all peer connections. Used by graceful shutdown.
func (p *Peers) CloseAllMembers(code int, reason string) {
	p.ListLock.RLock()
	states := make([]PeerConnectionState, len(p.Connections))
	copy(states, p.Connections)
	p.ListLock.RUnlock()

	for i := range states {
		state := states[i]
		if state.Websocket != nil {
			_ = state.Websocket.WriteClose(code, reason, ShutdownCloseWriteWait)
			_ = state.Websocket.Close()
		}
		if state.PeerConnection != nil {
			_ = state.PeerConnection.Close()
		}
	}
}

type PeerConnectionState struct {
	PeerConnection *webrtc.PeerConnection
	Websocket      *ThreadSafeWriter
}

type ThreadSafeWriter struct {
	Conn  *websocket.Conn
	Mutex sync.Mutex
}

func (t *ThreadSafeWriter) WriteJSON(v interface{}) error {
	t.Mutex.Lock()
	defer t.Mutex.Unlock()
	_ = t.Conn.SetWriteDeadline(time.Now().Add(SignalingWriteTimeout))
	return t.Conn.WriteJSON(v)
}

// WriteClose sends a websocket close control frame under the writer mutex.
func (t *ThreadSafeWriter) WriteClose(code int, reason string, wait time.Duration) error {
	t.Mutex.Lock()
	defer t.Mutex.Unlock()
	return t.Conn.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(code, reason),
		time.Now().Add(wait),
	)
}

// Close closes the underlying websocket.
func (t *ThreadSafeWriter) Close() error {
	t.Mutex.Lock()
	defer t.Mutex.Unlock()
	return t.Conn.Close()
}

func (p *Peers) AddTrack(t *webrtc.TrackRemote) *webrtc.TrackLocalStaticRTP {
	p.ListLock.Lock()
	defer func() {
		p.ListLock.Unlock()
		p.SignalPeerConnections()
	}()

	trackLocal, err := webrtc.NewTrackLocalStaticRTP(t.Codec().RTPCodecCapability, t.ID(), t.StreamID())
	if err != nil {
		log.Println(err.Error())
		return nil
	}

	p.TrackLocals[t.ID()] = trackLocal
	return trackLocal
}

func (p *Peers) RemoveTrack(t *webrtc.TrackLocalStaticRTP) {
	p.ListLock.Lock()
	defer func() {
		p.ListLock.Unlock()
		p.SignalPeerConnections()
	}()

	delete(p.TrackLocals, t.ID())
}

// SignalPeerConnections renegotiates every live peer connection: it drops
// sessions whose PeerConnection is closed, reconciles senders with the shared
// local-track set and pushes a fresh offer. The sweep is bounded: each pass
// either makes progress or stops, and an attempt counter prevents a runaway
// loop when a peer is persistently failing.
func (p *Peers) SignalPeerConnections() {
	p.ListLock.Lock()
	defer p.ListLock.Unlock()

	for attempt := 0; attempt < 25; attempt++ {
		if !p.signalOnceLocked() {
			return
		}
	}
	log.Println("webrtc: signaling sync gave up after 25 attempts")
}

// signalOnceLocked performs one full reconciliation pass. It returns true when
// a retry may make further progress (a closed peer was dropped or a transient
// write/offer error occurred).
func (p *Peers) signalOnceLocked() (retry bool) {
	for i := 0; i < len(p.Connections); i++ {
		if p.Connections[i].PeerConnection == nil {
			p.removeAtLocked(i)
			i--
			retry = true
			continue
		}
		if p.Connections[i].PeerConnection.ConnectionState() == webrtc.PeerConnectionStateClosed {
			p.removeAtLocked(i)
			i--
			retry = true
			continue
		}

		existingSenders := map[string]bool{}
		senders := p.Connections[i].PeerConnection.GetSenders()
		for _, sender := range senders {
			if sender == nil || sender.Track() == nil {
				continue
			}

			existingSenders[sender.Track().ID()] = true

			if _, ok := p.TrackLocals[sender.Track().ID()]; !ok {
				if err := p.Connections[i].PeerConnection.RemoveTrack(sender); err != nil {
					retry = true
					continue
				}
			}
		}

		receivers := p.Connections[i].PeerConnection.GetReceivers()
		for _, receiver := range receivers {
			if receiver == nil || receiver.Track() == nil {
				continue
			}

			existingSenders[receiver.Track().ID()] = true
		}

		for trackID := range p.TrackLocals {
			if _, ok := existingSenders[trackID]; !ok {
				track := p.TrackLocals[trackID]
				if track == nil {
					continue
				}
				if _, err := p.Connections[i].PeerConnection.AddTrack(track); err != nil {
					retry = true
					continue
				}
			}
		}

		offer, err := p.Connections[i].PeerConnection.CreateOffer(nil)
		if err != nil {
			retry = true
			continue
		}

		if err = p.Connections[i].PeerConnection.SetLocalDescription(offer); err != nil {
			retry = true
			continue
		}

		offerString, err := json.Marshal(offer)
		if err != nil {
			retry = true
			continue
		}

		if p.Connections[i].Websocket == nil {
			continue
		}

		if err = p.Connections[i].Websocket.WriteJSON(&websocketMessage{
			Event: "offer",
			Data:  string(offerString),
		}); err != nil {
			retry = true
		}
	}

	p.DispatchKeyFramesLocked()
	return retry
}

func (p *Peers) DispatchKeyFrame() {
	p.ListLock.Lock()
	defer p.ListLock.Unlock()
	p.DispatchKeyFramesLocked()
}

func (p *Peers) DispatchKeyFramesLocked() {
	for i := range p.Connections {
		if p.Connections[i].PeerConnection == nil {
			continue
		}
		for _, receiver := range p.Connections[i].PeerConnection.GetReceivers() {
			if receiver == nil || receiver.Track() == nil {
				continue
			}

			_ = p.Connections[i].PeerConnection.WriteRTCP([]rtcp.Packet{
				&rtcp.PictureLossIndication{
					MediaSSRC: uint32(receiver.Track().SSRC()),
				},
			})
		}
	}
}

// StartKeyFrameDispatcher runs the periodic key-frame request loop. The
// returned stop function terminates the goroutine. It snapshots the room list
// under the registry lock so concurrent reclamation never races with map
// iteration.
func StartKeyFrameDispatcher() (stop func()) {
	stopCh := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second * 3)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				RoomsLock.RLock()
				rooms := make([]*Room, 0, len(Rooms))
				for _, room := range Rooms {
					rooms = append(rooms, room)
				}
				RoomsLock.RUnlock()
				for _, room := range rooms {
					if room.Peers != nil {
						room.Peers.DispatchKeyFrame()
					}
				}
			}
		}
	}()
	return func() {
		close(stopCh)
		<-done
	}
}

type websocketMessage struct {
	Event string `json:"event"`
	Data  string `json:"data"`
}
