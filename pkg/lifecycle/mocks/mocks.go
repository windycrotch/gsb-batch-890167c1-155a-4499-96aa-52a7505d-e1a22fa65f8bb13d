// Package mocks contains in-memory test doubles for the three lifecycle
// collaborators. They record every call so tests can assert the exact
// external side effects of a session, and support fault injection for the
// rollback and heartbeat-failure paths.
package mocks

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/Glimesh/waveguide/pkg/lifecycle"
)

// ErrInjected is returned by a double whenever its configured fault trips.
var ErrInjected = errors.New("mocks: injected fault")

// Call records one external interaction with a double.
type Call struct {
	Method string
	Args   []any
}

// Authenticator accepts every key equal to "good-key-<channelID>" and fails
// everything else unless the fail switch is set, in which case every call
// fails.
type Authenticator struct {
	mu               sync.Mutex
	calls            []Call
	failAuthenticate bool
}

// SetFailAuthenticate toggles the injected fault safely from another
// goroutine while sessions may be authenticating concurrently.
func (a *Authenticator) SetFailAuthenticate(fail bool) {
	a.mu.Lock()
	a.failAuthenticate = fail
	a.mu.Unlock()
}

func (a *Authenticator) Authenticate(_ context.Context, channel lifecycle.ChannelID, key lifecycle.StreamKey) error {
	a.mu.Lock()
	a.calls = append(a.calls, Call{"Authenticate", []any{channel, string(key)}})
	fail := a.failAuthenticate
	a.mu.Unlock()
	if fail {
		return fmt.Errorf("%w: authenticator switched off", ErrInjected)
	}
	want := fmt.Sprintf("good-key-%d", channel)
	if string(key) != want {
		return fmt.Errorf("%w: key %q does not match %q", ErrInjected, string(key), want)
	}
	return nil
}

func (a *Authenticator) Calls() []Call {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Call, len(a.calls))
	copy(out, a.calls)
	return out
}

// BusinessService is an in-memory backend of record.
type BusinessService struct {
	mu sync.Mutex

	nextStreamID  atomic.Uint32
	registrations map[lifecycle.StreamID]lifecycle.ChannelID
	ended         map[lifecycle.StreamID]bool
	metadataCalls []Call

	// Fault switches are guarded by mu; mutate them through the Set*
	// helpers so toggling a fault while a heartbeat goroutine is calling
	// into the double cannot race.
	failRegister bool
	failEnd      bool
	failMetadata bool
	// MetadataFailUntil makes the first N metadata calls fail, then
	// succeed. Zero means metadata always succeeds (unless failMetadata).
	MetadataFailUntil int
	metadataAttempts  int
}

func NewBusinessService() *BusinessService {
	return &BusinessService{
		registrations: make(map[lifecycle.StreamID]lifecycle.ChannelID),
		ended:         make(map[lifecycle.StreamID]bool),
	}
}

func (s *BusinessService) SetFailRegister(fail bool) {
	s.mu.Lock()
	s.failRegister = fail
	s.mu.Unlock()
}

func (s *BusinessService) SetFailEnd(fail bool) {
	s.mu.Lock()
	s.failEnd = fail
	s.mu.Unlock()
}

func (s *BusinessService) SetFailMetadata(fail bool) {
	s.mu.Lock()
	s.failMetadata = fail
	s.mu.Unlock()
}

func (s *BusinessService) RegisterStream(_ context.Context, channel lifecycle.ChannelID) (lifecycle.StreamID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failRegister {
		return 0, fmt.Errorf("%w: register rejected", ErrInjected)
	}
	id := lifecycle.StreamID(s.nextStreamID.Add(1))
	s.registrations[id] = channel
	return id, nil
}

func (s *BusinessService) EndStream(_ context.Context, stream lifecycle.StreamID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failEnd {
		return fmt.Errorf("%w: end rejected", ErrInjected)
	}
	s.ended[stream] = true
	s.callsLocked("EndStream", stream)
	return nil
}

func (s *BusinessService) ReportMetadata(_ context.Context, stream lifecycle.StreamID, md lifecycle.StreamMetadata) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.metadataAttempts++
	s.metadataCalls = append(s.metadataCalls, Call{"ReportMetadata", []any{stream, md}})
	if s.failMetadata || s.metadataAttempts <= s.MetadataFailUntil {
		return fmt.Errorf("%w: metadata backend unavailable (attempt %d)", ErrInjected, s.metadataAttempts)
	}
	return nil
}

func (s *BusinessService) callsLocked(method string, arg any) {
	s.metadataCalls = append(s.metadataCalls, Call{method, []any{arg}})
}

// Registered reports whether a stream ID was ever registered.
func (s *BusinessService) Registered(stream lifecycle.StreamID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.registrations[stream]
	return ok
}

// Ended reports whether EndStream was called for a stream ID.
func (s *BusinessService) Ended(stream lifecycle.StreamID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ended[stream]
}

// MetadataReports counts successful-or-not metadata calls.
func (s *BusinessService) MetadataReports() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.metadataCalls)
}

// Calls returns a snapshot of all recorded calls in order.
func (s *BusinessService) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Call, len(s.metadataCalls))
	copy(out, s.metadataCalls)
	return out
}

// Orchestrator is an in-memory external scheduling system. It separately
// tracks announcements, retractions and heartbeats so tests can prove no
// heartbeat survives a retraction.
type Orchestrator struct {
	mu sync.Mutex

	announced  map[lifecycle.ChannelID]lifecycle.StreamID
	retracted  map[lifecycle.ChannelID]bool
	heartbeats []Call

	failAnnounce  bool
	failRetract   bool
	failHeartbeat bool
	// HeartbeatFailUntil fails the first N heartbeat calls then recovers.
	HeartbeatFailUntil int
	heartbeatAttempts  int
}

func NewOrchestrator() *Orchestrator {
	return &Orchestrator{
		announced: make(map[lifecycle.ChannelID]lifecycle.StreamID),
		retracted: make(map[lifecycle.ChannelID]bool),
	}
}

func (o *Orchestrator) SetFailAnnounce(fail bool) {
	o.mu.Lock()
	o.failAnnounce = fail
	o.mu.Unlock()
}

func (o *Orchestrator) SetFailRetract(fail bool) {
	o.mu.Lock()
	o.failRetract = fail
	o.mu.Unlock()
}

func (o *Orchestrator) SetFailHeartbeat(fail bool) {
	o.mu.Lock()
	o.failHeartbeat = fail
	o.mu.Unlock()
}

func (o *Orchestrator) Announce(_ context.Context, channel lifecycle.ChannelID, stream lifecycle.StreamID) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.failAnnounce {
		return fmt.Errorf("%w: announce rejected", ErrInjected)
	}
	o.announced[channel] = stream
	return nil
}

func (o *Orchestrator) Retract(_ context.Context, channel lifecycle.ChannelID, stream lifecycle.StreamID) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.failRetract {
		return fmt.Errorf("%w: retract rejected", ErrInjected)
	}
	o.retracted[channel] = true
	o.heartbeats = append(o.heartbeats, Call{"Retract", []any{channel, stream}})
	return nil
}

func (o *Orchestrator) Heartbeat(_ context.Context, channel lifecycle.ChannelID) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.heartbeatAttempts++
	o.heartbeats = append(o.heartbeats, Call{"Heartbeat", []any{channel, o.heartbeatAttempts}})
	if o.failHeartbeat || o.heartbeatAttempts <= o.HeartbeatFailUntil {
		return fmt.Errorf("%w: heartbeat rejected (attempt %d)", ErrInjected, o.heartbeatAttempts)
	}
	return nil
}

// Announced returns the stream ID the channel was announced with, plus
// whether an announcement exists.
func (o *Orchestrator) Announced(channel lifecycle.ChannelID) (lifecycle.StreamID, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s, ok := o.announced[channel]
	return s, ok
}

// Retracted reports whether Retract was called for the channel.
func (o *Orchestrator) Retracted(channel lifecycle.ChannelID) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.retracted[channel]
}

// HeartbeatCount returns the total number of heartbeat calls made for a
// channel.
func (o *Orchestrator) HeartbeatCount(channel lifecycle.ChannelID) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, c := range o.heartbeats {
		if c.Method == "Heartbeat" && c.Args[0] == channel {
			n++
		}
	}
	return n
}

// LastHeartbeatAfterRetract is the core leak detector: it returns true if any
// Heartbeat call was recorded after the channel's Retract call.
func (o *Orchestrator) LastHeartbeatAfterRetract(channel lifecycle.ChannelID) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	retractIdx := -1
	for i, c := range o.heartbeats {
		if c.Method == "Retract" && c.Args[0] == channel {
			retractIdx = i
		}
	}
	if retractIdx < 0 {
		return false
	}
	for i, c := range o.heartbeats {
		if c.Method == "Heartbeat" && c.Args[0] == channel && i > retractIdx {
			return true
		}
	}
	return false
}
