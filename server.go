// license that can be found in the LICENSE file.

// Package udpsocket is a simple UDP server to make a virtual secure channel with the clients
package udpsocket

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"github.com/theredrad/udpsocket/crypto"
	"github.com/theredrad/udpsocket/encoding"
	"github.com/theredrad/udpsocket/encoding/pb"
	"io/ioutil"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// HandlerFunc is called when a custom message type is received from the client
type HandlerFunc func(id string, t byte, p []byte)

type Option func(*Server)

// custom error types
var (
	ErrInvalidRecordType            = errors.New("invalid record type")
	ErrInsecureEncryptionKeySize    = errors.New("insecure encryption key size")
	ErrClientSessionNotFound        = errors.New("client session not found")
	ErrClientAddressIsNotRegistered = errors.New("client address is not registered")
	ErrClientNotFound               = errors.New("client not found")
	ErrMinimumPayloadSizeLimit      = errors.New("minimum payload size limit")
	ErrClientCookieIsInvalid        = errors.New("client cookie is invalid")
	ErrInvalidPayloadBodySize       = errors.New("payload body size is invalid")
	ErrServerIsNotRunning           = errors.New("server is not running")
	ErrClientSessionIsClosed        = errors.New("client session is closed")
)

const (
	HandshakeClientHelloRecordType byte = 1 << iota
	HandshakeHelloVerifyRecordType
	HandshakeServerHelloRecordType
	PingRecordType
	PongRecordType
	UnAuthenticated

	defaultRSAKeySize         int = 2048 // default RSA key size, this options is used to initiate new RSA implementation if no asymmetric encryption is passed
	defaultMinimumPayloadSize int = 3
	defaultReadBufferSize     int = 2048

	insecureSymmKeySize int = 32 // A symmetric key smaller than 256 bits is not secure. 256-bits = 32 bytes in size
)

// incoming bytes are parsed to the record struct
type record struct {
	Type       byte
	ProtoMajor uint8
	ProtoMinor uint8
	Body       []byte
	Extra      []byte
}

// rawRecord is sent to the rawRecords channel when a new payload has been received
type rawRecord struct {
	payload []byte
	addr    *net.UDPAddr
}

// Client is an authenticated UDP client
type Client struct {
	ID string

	sessionID []byte // Session ID is a secret byte array that indicates the client is already done the handshake process, the client must prepend these bytes into the start of each record body before encryption

	addr *net.UDPAddr // UDP address of the client

	eKey []byte // Client encryption key to decrypt & encrypt a record body with the symmetric encryption algorithm

	lastHeartbeat *time.Time // last time when a record has been received from the client.

	// active is 1 while the session is registered & not expired.
	// It is flipped to 0 atomically when the session is garbage collected or
	// replaced by a re-handshake, so any in-flight broadcast stops before writing.
	active int32

	sync.Mutex
}

// isActive reports whether the session is still registered & valid.
func (c *Client) isActive() bool {
	return atomic.LoadInt32(&c.active) == 1
}

// close marks the session inactive; it returns false when the session was already closed.
func (c *Client) close() bool {
	return atomic.CompareAndSwapInt32(&c.active, 1, 0)
}

// touchHeartbeat updates the last heartbeat timestamp under the client lock.
func (c *Client) touchHeartbeat(t time.Time) {
	c.Lock()
	c.lastHeartbeat = &t
	c.Unlock()
}

// heartbeatExpired reports whether the client heartbeat is older than the expiration duration.
func (c *Client) heartbeatExpired(expiration time.Duration, now time.Time) bool {
	c.Lock()
	defer c.Unlock()
	return c.lastHeartbeat != nil && now.After(c.lastHeartbeat.Add(expiration))
}

// ValidateSessionID compares the client session ID with the given one.
// A closed (recycled / replaced) session never validates again.
func (c *Client) ValidateSessionID(sessionID []byte) bool {
	if !c.isActive() {
		return false
	}
	return bytes.Equal(c.sessionID, sessionID)
}

// The Server is a UDP listener that handles the handshake process, encryption, client authentication, sending records to the client & proxy custom record types to the HandlerFunc
type Server struct {
	protocolVersion     [2]byte             // Protocol version
	readBufferSize      int                 // Buffer limit size for incoming bytes
	minimumPayloadSize  int                 // Minimum payload size to ignore too short incoming bytes
	heartbeatExpiration time.Duration       // Expiration time of last heartbeat to delete client
	conn                *net.UDPConn        // UDP connection to listen
	authClient          AuthClient          // an implementation of the AuthClient to authenticate the user token, if not set, no authentication will apply
	transcoder          encoding.Transcoder // an implementation of the Transcoder to encode & decode the record body, if not set, an implementation of the Protobuf will use
	asymmCrypto         crypto.Asymmetric   // an implementation of Asymmetric encryption to decrypt the body of the client handshake hello record
	symmCrypto          crypto.Symmetric    // an implementation of Symmetric encryption to encrypt & decrypt records body for the client after a successful handshake
	handler             HandlerFunc         // Handler func which is called when a custom record type received
	clients             map[string]*Client  // Map of client with index of client ID
	sessions            map[string]*Client  // Map of client with index of IP_PORT
	rawRecords          chan rawRecord      // raw records channel
	logger              *log.Logger         // Logger
	sessionManager      *sessionManager     // the Session manager generates cookie & session ID

	// mapMu guards clients & sessions maps against concurrent handshake / GC / broadcast access.
	mapMu sync.RWMutex

	// stateMu guards the per-Serve-cycle stopCh & rawRecords channel and the running flag transitions.
	stateMu sync.Mutex
	stopCh  chan struct{}
	running int32 // 1 while Serve is active; flips to 0 on Stop, registrations are rejected while 0
	started int32 // 1 once Serve has run at least once; never resets, so "never started" stays registrable

	wg *sync.WaitGroup
}

// NewServer accepts UDP connection & configs & returns a new instance of the Server
// If options is nil or any required options isn't passed, a default instance of it will be set, e.g. Protobuf implementation if no Transcoder is set
func NewServer(conn *net.UDPConn, options ...Option) (*Server, error) {
	s := Server{
		conn: conn,

		clients:  make(map[string]*Client),
		sessions: make(map[string]*Client),

		wg: &sync.WaitGroup{},

		rawRecords: make(chan rawRecord),
		stopCh:     make(chan struct{}),
	}

	for _, opt := range options {
		opt(&s)
	}

	if s.readBufferSize == 0 {
		s.readBufferSize = defaultReadBufferSize
	}

	if s.minimumPayloadSize == 0 {
		s.minimumPayloadSize = defaultMinimumPayloadSize
	}

	if s.symmCrypto == nil {
		s.symmCrypto = crypto.NewAES(crypto.AES_CBC)
	}

	var err error
	if s.asymmCrypto == nil {
		s.asymmCrypto, err = crypto.NewRSA(defaultRSAKeySize)
		if err != nil {
			return nil, err
		}
	}

	if s.authClient == nil {
		s.authClient = &DefaultAuthClient{}
	}

	if s.transcoder == nil {
		s.transcoder = &pb.Protobuf{}
	}

	s.sessionManager, err = newSessionManager()
	if err != nil {
		return nil, err
	}

	if s.logger == nil { // discard logging if no logger is set
		s.logger = log.New(ioutil.Discard, "", 0)
	}

	return &s, nil
}

// SetHandler sets the handler function as a callback to call when a custom record type is received from the client
func (s *Server) SetHandler(f HandlerFunc) {
	s.handler = f
}

func (s *Server) handleRawRecords(stop <-chan struct{}) {
	defer s.wg.Done()
	for {
		select {
		case <-stop:
			return
		case r, ok := <-s.rawRecords:
			if !ok {
				return
			}
			s.handleRecord(r.payload, r.addr)
		}
	}
}

// isRunning reports whether the server currently accepts & serves records.
func (s *Server) isRunning() bool {
	return atomic.LoadInt32(&s.running) == 1
}

// Serve starts listening to the UDP port for incoming bytes & then sends payload and sender address into the rawRecords channel if no error is found.
// Each Serve call starts a fresh lifecycle; Stop ends it and a later Serve reuses the still-registered,
// not-yet-expired sessions without requiring clients to handshake again.
func (s *Server) Serve() {
	s.stateMu.Lock()
	if s.isRunning() { // a Serve cycle is already active, do not start a second one
		s.stateMu.Unlock()
		return
	}
	s.stopCh = make(chan struct{})
	s.rawRecords = make(chan rawRecord)
	stopCh := s.stopCh
	rawRecords := s.rawRecords
	atomic.StoreInt32(&s.running, 1)
	atomic.StoreInt32(&s.started, 1)

	if s.heartbeatExpiration > 0 {
		ticker := time.NewTicker(s.heartbeatExpiration)
		s.wg.Add(1)
		go s.clientGarbageCollection(stopCh, ticker)
	}

	s.wg.Add(1)
	go s.handleRawRecords(stopCh)
	s.stateMu.Unlock()

	s.conn.SetReadDeadline(time.Time{}) // reset read deadline @TODO: handle error
	for {
		select {
		case <-stopCh:
			return
		default:
			buf := make([]byte, s.readBufferSize)
			n, addr, err := s.conn.ReadFromUDP(buf)
			if err != nil {
				if errors.Is(err, net.ErrClosed) {
					continue
				}

				// A deadline triggered by Stop unblocks the read; re-check the stop signal
				// instead of spinning on the expired deadline.
				select {
				case <-stopCh:
					return
				default:
				}

				s.logger.Printf("error while reading from udp: %s", err)
				continue
			}
			select {
			case <-stopCh:
				return
			case rawRecords <- rawRecord{
				payload: buf[0:n],
				addr:    addr,
			}:
			}
		}
	}
}

// Stop gracefully stops the current Serve cycle. It is idempotent & safe to call multiple times.
// After Stop the server rejects new session registrations; registered & not-expired sessions
// remain in memory and keep working when Serve is started again.
func (s *Server) Stop() {
	s.stateMu.Lock()
	if !s.isRunning() {
		s.stateMu.Unlock()
		return
	}
	atomic.StoreInt32(&s.running, 0)
	stopCh := s.stopCh
	rawRecords := s.rawRecords
	s.stateMu.Unlock()

	s.conn.SetReadDeadline(time.Unix(0, 1)) // unblock the blocking ReadFromUDP
	close(stopCh)
	close(rawRecords)
	s.wg.Wait()
}

// handlerRecord validate & parse incoming bytes to a record instance, then process it depends on the record type
// all incoming bytes will ignore if it doesn't meet minimum payload size (to prevent process empty or wrong formatted records)
func (s *Server) handleRecord(record []byte, addr *net.UDPAddr) {
	if len(record) < s.minimumPayloadSize {
		s.logger.Println(ErrMinimumPayloadSizeLimit)
		return
	}

	r, err := parseRecord(record)
	if err != nil {
		s.logger.Printf("error while parsing record: %s", err)
		return
	}

	switch r.Type {
	case HandshakeClientHelloRecordType:
		s.handleHandshakeRecord(context.Background(), addr, r)
	case PingRecordType:
		s.handlePingRecord(context.Background(), addr, r)
	default:
		s.handleCustomRecord(context.Background(), addr, r)
	}
}

// handleHandshakeRecord handles handshake process
// HandshakeClientHello record is encrypted by the server public key & contains the client encryption key
// if the ClientHello was valid, the server generates a unique cookie for the client address, encrypt it with the client key & then send it
// client must send the HandshakeClientHelloVerify request (same as Hello) with the generated cookie & the token to prove that the sender address is valid
// server validate the HelloVerify record, then authenticate the client token & if they're valid, generate a session ID, encrypt it & send it back as ServerHello record
// after client registration, the client must prepend the Session ID before the record body unencrypted bytes, then encrypt them & compose the record
func (s *Server) handleHandshakeRecord(ctx context.Context, addr *net.UDPAddr, r *record) {
	var payload []byte
	payload, err := s.asymmCrypto.Decrypt(r.Body)
	if err != nil {
		s.logger.Printf("error while decrypting record body: %s", err)
		return
	}

	var handshake encoding.HandshakeRecord
	handshake, err = s.transcoder.UnmarshalHandshake(payload)
	if err != nil {
		s.logger.Printf("error while unmarshaling ClientHello record: %s", err)
		return
	}

	//TODO validate the client random

	if len(handshake.GetCookie()) == 0 {
		cookie := s.sessionManager.GetAddrCookieHMAC(addr, []byte(handshake.GetClientVersion()), handshake.GetSessionId(), handshake.GetRandom()) //TODO session id is empty

		if len(handshake.GetKey()) < insecureSymmKeySize {
			s.logger.Printf("error while parsing ClientHello record: %s", ErrInsecureEncryptionKeySize)
			return
		}

		serverHandshakeVerify := s.transcoder.NewHandshakeRecord()
		serverHandshakeVerify.SetCookie(cookie)
		serverHandshakeVerify.SetTimestamp(time.Now().UnixNano() / int64(time.Millisecond))

		var handshakePayload []byte
		handshakePayload, err = s.transcoder.MarshalHandshake(serverHandshakeVerify)
		if err != nil {
			s.logger.Printf("error while creating HelloVerify record: %s", err)
			return
		}

		handshakePayload, err = s.symmCrypto.Encrypt(handshakePayload, handshake.GetKey())
		if err != nil {
			s.logger.Printf("error while encrypting HelloVerify record: %s", err)
			return
		}

		handshakePayload = composeRecordBytes(HandshakeHelloVerifyRecordType, s.protocolVersion, handshakePayload)

		err = s.sendToAddr(addr, handshakePayload)
		if err != nil {
			s.logger.Printf("error while sending HelloVerify record to the client: %s", err)
			return
		}
	} else {
		cookie := s.sessionManager.GetAddrCookieHMAC(addr, []byte(handshake.GetClientVersion()), handshake.GetSessionId(), handshake.GetRandom()) //TODO session id is empty
		if !crypto.HMACEqual(handshake.GetCookie(), cookie) {
			s.logger.Printf("error while validation HelloVerify record cookie: %s", ErrClientCookieIsInvalid)
			return
		}

		if len(handshake.GetKey()) < insecureSymmKeySize {
			s.logger.Printf("error while validating HelloVerify record key: %s", ErrInsecureEncryptionKeySize)
			return
		}

		var token []byte
		if len(r.Extra) > 0 {
			token, err = s.symmCrypto.Decrypt(r.Extra, handshake.GetKey())
			if err != nil {
				s.logger.Printf("error while decrypting HelloVerify record token: %s", err)
				return
			}
		}

		var ID string
		ID, err = s.authClient.Authenticate(ctx, token)
		if err != nil {
			s.logger.Printf("error while authenticating client token: %s", err)
			return
		}

		var cl *Client
		cl, err = s.registerClient(addr, ID, handshake.GetKey())
		if err != nil {
			s.logger.Printf("error while registering client: %s", err)
			return
		}
		serverHandshakeHello := s.transcoder.NewHandshakeRecord()
		serverHandshakeHello.SetSessionId(cl.sessionID)
		serverHandshakeHello.SetTimestamp(time.Now().UnixNano() / int64(time.Millisecond))

		var handshakePayload []byte
		handshakePayload, err = s.transcoder.MarshalHandshake(serverHandshakeHello)
		if err != nil {
			s.logger.Printf("error while marshaling server hello record: %s", err)
			return
		}

		err = s.sendToClient(cl, HandshakeServerHelloRecordType, handshakePayload)
		if err != nil {
			s.logger.Printf("error while sending server hello record: %s", err)
			return
		}
	}
}

// handlePingRecord handles ping record and sends pong response
func (s *Server) handlePingRecord(ctx context.Context, addr *net.UDPAddr, r *record) {
	cl, ok := s.findClientByAddr(addr)
	if !ok {
		s.logger.Printf("error while authenticating ping record: %s", ErrClientAddressIsNotRegistered)
		return
	}

	pong := s.transcoder.NewPongRecord()
	pong.SetReceivedAt(time.Now().UnixNano())

	var payload []byte
	var err error
	payload, err = s.symmCrypto.Decrypt(r.Body, cl.eKey)
	if err != nil {
		s.logger.Printf("error while decrypting ping record: %s", err)
		return
	}

	var sessionID, body []byte
	sessionID, body, err = parseSessionID(payload, len(cl.sessionID))
	if err != nil {
		s.logger.Printf("error while parsing session id for ping: %s", err)
		return
	}

	if !cl.ValidateSessionID(sessionID) {
		s.logger.Printf("error while validating session id for ping: %s", ErrClientSessionNotFound)
		s.unAuthenticated(addr)
		return
	}

	var ping encoding.PingRecord
	ping, err = s.transcoder.UnmarshalPing(body)
	if err != nil {
		s.logger.Printf("error while unmarshaling ping record: %s", err)
		return
	}

	pong.SetPingSentAt(ping.GetSentAt())
	pong.SetSentAt(time.Now().UnixNano())

	var pongPayload []byte
	pongPayload, err = s.transcoder.MarshalPong(pong)
	if err != nil {
		s.logger.Printf("error while marshaling pong record: %s", err)
		return
	}

	err = s.sendToClient(cl, PongRecordType, pongPayload)
	if err != nil {
		s.logger.Printf("error while sending pong record: %s", err)
		return
	}

	cl.touchHeartbeat(time.Now())
}

// handleCustomRecord handle custom record with authorizing the record and call the handler func if is set
func (s *Server) handleCustomRecord(ctx context.Context, addr *net.UDPAddr, r *record) {
	cl, ok := s.findClientByAddr(addr)
	if !ok {
		s.logger.Printf("error while authenticating other type record: %s", ErrClientAddressIsNotRegistered)
		s.unAuthenticated(addr)
		return
	}

	payload, err := s.symmCrypto.Decrypt(r.Body, cl.eKey)
	if err != nil {
		s.logger.Printf("error while decrypting other type record: %s", err)
		return
	}

	var sessionID, body []byte
	sessionID, body, err = parseSessionID(payload, len(cl.sessionID))
	if err != nil {
		s.logger.Printf("error while parsing session id for ping: %s", err)
		return
	}

	if !cl.ValidateSessionID(sessionID) {
		s.logger.Printf("error while validating client session for other type record: %s", ErrClientSessionNotFound)
		s.unAuthenticated(addr)
		return
	}

	if s.handler != nil {
		s.handler(cl.ID, r.Type, body)
	}

	cl.touchHeartbeat(time.Now())
}

// parseSessionID parses the session ID from the record decrypted body, the session ID must prepend to the body before encryption in the client
func parseSessionID(p []byte, sLen int) ([]byte, []byte, error) {
	if len(p) < sLen {
		return nil, nil, ErrInvalidPayloadBodySize
	}
	return p[:sLen], p[sLen:], nil
}

// addrKey is the sessions-map key for a UDP address.
func addrKey(addr *net.UDPAddr) string {
	return fmt.Sprintf("%s_%d", addr.IP.String(), addr.Port)
}

// registerClient generates a new session ID & registers an address with token ID & encryption key as a Client.
// Re-handshake from the same address (or the same client ID from a new address) atomically retires the
// previous session: the old Client is marked inactive and removed from both indexes before the new one is
// published, so broadcasts can never hit the stale session and the old session ID stops validating.
func (s *Server) registerClient(addr *net.UDPAddr, ID string, eKey []byte) (*Client, error) {
	// Reject registrations only once the server has been explicitly stopped; a server that has
	// never been Serve'd still allows direct registration (used by embedders & tests).
	if atomic.LoadInt32(&s.started) == 1 && !s.isRunning() {
		return nil, ErrServerIsNotRunning
	}

	sessionID, err := s.sessionManager.GenerateSessionID(addr, ID)
	if err != nil {
		return nil, err
	}

	now := time.Now()
	cl := &Client{
		ID:            ID,
		sessionID:     sessionID,
		addr:          addr,
		eKey:          eKey,
		lastHeartbeat: &now,
		active:        1,
	}

	key := addrKey(addr)

	s.mapMu.Lock()
	defer s.mapMu.Unlock()

	// Re-check under the lock: a concurrent Stop must not let a late handshake register a new session.
	if atomic.LoadInt32(&s.started) == 1 && !s.isRunning() {
		return nil, ErrServerIsNotRunning
	}

	// Retire the session currently bound to this address.
	if oldByAddr, ok := s.sessions[key]; ok && oldByAddr != cl {
		oldByAddr.close()
		delete(s.sessions, key)
		// Only remove the ID index when it still points to the retired session; a newer registration
		// for the same ID must not be accidentally deleted.
		if current, ok := s.clients[oldByAddr.ID]; ok && current == oldByAddr {
			delete(s.clients, oldByAddr.ID)
		}
	}

	// Retire any previous session registered with the same client ID (e.g. client moved to a new address).
	if oldByID, ok := s.clients[ID]; ok && oldByID != cl {
		oldByID.close()
		delete(s.clients, ID)
		if current, ok := s.sessions[addrKey(oldByID.addr)]; ok && current == oldByID {
			delete(s.sessions, addrKey(oldByID.addr))
		}
	}

	s.clients[ID] = cl
	s.sessions[key] = cl

	return cl, nil
}

// removeClient unregisters a client only when both indexes still point to that exact client instance.
// This makes garbage collection safe against a concurrent re-handshake that replaced the session.
func (s *Server) removeClient(c *Client) bool {
	key := addrKey(c.addr)

	s.mapMu.Lock()
	defer s.mapMu.Unlock()

	if current, ok := s.sessions[key]; !ok || current != c {
		return false
	}
	if current, ok := s.clients[c.ID]; !ok || current != c {
		return false
	}

	if !c.close() {
		return false
	}
	delete(s.sessions, key)
	delete(s.clients, c.ID)
	return true
}

// snapshotClients returns a point-in-time copy of the currently registered clients.
// Every returned client is active at snapshot time; callers re-check activity before writing.
func (s *Server) snapshotClients() []*Client {
	s.mapMu.RLock()
	clients := make([]*Client, 0, len(s.clients))
	for _, client := range s.clients {
		clients = append(clients, client)
	}
	s.mapMu.RUnlock()
	return clients
}

// returns the Client by the Session ID
func (s *Server) findClientBySessionID(sessionID []byte) (*Client, bool) {
	s.mapMu.RLock()
	defer s.mapMu.RUnlock()
	for _, client := range s.clients {
		if client.isActive() && bytes.Equal(client.sessionID, sessionID) {
			return client, true
		}
	}
	return nil, false
}

// returns the Client ID by the session ID
func (s *Server) findClientIDBySessionID(sessionID []byte) (string, bool) {
	cl, ok := s.findClientBySessionID(sessionID)
	if !ok {
		return "", ok
	}

	return cl.ID, true
}

// returns the Client by IP & Port
func (s *Server) findClientByAddr(addr *net.UDPAddr) (*Client, bool) {
	s.mapMu.RLock()
	cl, ok := s.sessions[addrKey(addr)]
	s.mapMu.RUnlock()
	if !ok || !cl.isActive() {
		return nil, false
	}

	return cl, true
}

// sendToAddr writes record bytes to the UDP address
func (s *Server) sendToAddr(addr *net.UDPAddr, record []byte) error {
	_, err := s.conn.WriteToUDP(record, addr)
	return err
}

// sends a record byte array to the Client. the record type is prepended to the record body as a byte.
// A recycled or replaced session is rejected here even if the caller holds a stale pointer,
// so no write can ever land on a closed session.
func (s *Server) sendToClient(client *Client, typ byte, payload []byte) error {
	client.Lock()
	defer client.Unlock()

	if !client.isActive() {
		return ErrClientSessionIsClosed
	}

	encrypted, err := s.symmCrypto.Encrypt(payload, client.eKey)
	if err != nil {
		return err
	}
	record := composeRecordBytes(typ, s.protocolVersion, encrypted)
	return s.sendToAddr(client.addr, record)
}

// SendToClientByID sends bytes to the Client by ID
func (s *Server) SendToClientByID(clientID string, typ byte, payload []byte) error {
	s.mapMu.RLock()
	cl, ok := s.clients[clientID]
	s.mapMu.RUnlock()
	if !ok || !cl.isActive() {
		return ErrClientNotFound
	}

	return s.sendToClient(cl, typ, payload)
}

// clientGarbageCollection periodically removes sessions whose heartbeat expired.
// It owns its ticker for the whole Serve cycle and stops it on exit, so no shared ticker
// field is read concurrently (the previous select-only `break` also leaked this goroutine).
// Removals go through removeClient so a concurrently re-registered session is never deleted.
func (s *Server) clientGarbageCollection(stop <-chan struct{}, ticker *time.Ticker) {
	defer s.wg.Done()
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			now := time.Now()
			for _, c := range s.snapshotClients() {
				if c.heartbeatExpired(s.heartbeatExpiration, now) {
					s.removeClient(c)
				}
			}
		}
	}
}

// BroadcastToClients broadcasts bytes to all registered Clients that are active at send time.
// It works on a point-in-time snapshot and re-checks each session under its lock right before writing,
// so expired / replaced sessions are skipped rather than written to. Sending is synchronous: no
// per-client goroutine is spawned, which bounds allocations under high-frequency broadcasts.
func (s *Server) BroadcastToClients(typ byte, payload []byte) {
	for _, cl := range s.snapshotClients() {
		if err := s.sendToClient(cl, typ, payload); err != nil {
			if errors.Is(err, ErrClientSessionIsClosed) {
				// Normal lifecycle race: the session expired between snapshot and write; nothing to report.
				continue
			}
			s.logger.Printf("error while writing to the client: %s", err)
		}
	}
}

func (s *Server) unAuthenticated(addr *net.UDPAddr) {
	payload := composeRecordBytes(UnAuthenticated, s.protocolVersion, []byte{})
	err := s.sendToAddr(addr, payload)
	if err != nil {
		s.logger.Printf("error while sending UnAuthenticated record to the client: %s", err)
		return
	}
}

// composeRecordBytes composes record bytes, prepend the record header (type & protocol version) to the body
func composeRecordBytes(typ byte, version [2]byte, payload []byte) []byte {
	return append([]byte{typ, version[0], version[1]}, payload...)
}

// parseRecord parses received bytes to the record struct
func parseRecord(rec []byte) (*record, error) {
	if rec[0] != HandshakeClientHelloRecordType {
		if len(rec) < 3 {
			return nil, ErrInvalidRecordType
		}

		return &record{
			Type:       rec[0],
			ProtoMajor: rec[1],
			ProtoMinor: rec[2],
			Body:       rec[3:],
		}, nil
	}

	if len(rec) < 5 {
		return nil, ErrInvalidRecordType
	}

	bodySize := 256*int(rec[3]) + int(rec[4])

	return &record{
		Type:       rec[0],
		ProtoMajor: rec[1],
		ProtoMinor: rec[2],
		Body:       rec[5 : bodySize+5],
		Extra:      rec[bodySize+5:],
	}, nil
}

// WithProtocolVersion sets the server protocol version
func WithProtocolVersion(major, minor uint8) Option {
	return func(s *Server) {
		s.protocolVersion = [2]byte{major, minor}
	}
}

// WithHeartbeatExpiration sets the server heartbeat expiration option
func WithHeartbeatExpiration(t time.Duration) Option {
	return func(s *Server) {
		s.heartbeatExpiration = t
	}
}

// WithMinimumPayloadSize sets the minimum payload size option
func WithMinimumPayloadSize(i int) Option {
	return func(s *Server) {
		s.minimumPayloadSize = i
	}
}

// WithReadBufferSize sets the read buffer size option
func WithReadBufferSize(i int) Option {
	return func(s *Server) {
		s.readBufferSize = i
	}
}

// WithSymmetricCrypto sets the symmetric cryptography implementation
func WithSymmetricCrypto(sc crypto.Symmetric) Option {
	return func(s *Server) {
		s.symmCrypto = sc
	}
}

// WithAsymmetricCrypto sets the asymmetric cryptography implementation
func WithAsymmetricCrypto(ac crypto.Asymmetric) Option {
	return func(s *Server) {
		s.asymmCrypto = ac
	}
}

// WithTranscoder sets the transcoder implementation
func WithTranscoder(t encoding.Transcoder) Option {
	return func(s *Server) {
		s.transcoder = t
	}
}

// WithAuthClient sets the auth client implementation
func WithAuthClient(ac AuthClient) Option {
	return func(s *Server) {
		s.authClient = ac
	}
}

// WithLogger sets the logger
func WithLogger(l *log.Logger) Option {
	return func(s *Server) {
		s.logger = l
	}
}
