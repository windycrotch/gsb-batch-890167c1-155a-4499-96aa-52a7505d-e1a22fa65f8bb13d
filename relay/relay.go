package relay

import (
	"errors"
	"sync"
	"time"
)

var (
	ErrStreamAlreadyExists = errors.New("stream already exists")
	ErrStreamNotExisting   = errors.New("stream does not exist")
)

type RelayConfig struct {
	BufferSize uint
	PacketSize uint
}

type StreamStatistics struct {
	Name    string    `json:"name"`
	URL     string    `json:"url"`
	Clients int       `json:"clients"`
	Created time.Time `json:"created"`
}

// Relay represents a multi-channel stream relay
type Relay struct {
	mutex    sync.Mutex
	channels map[string]*Channel
	config   *RelayConfig
	pool     *BufferPool
}

// NewRelay creates a relay
func NewRelay(config *RelayConfig) *Relay {
	if config.BufferSize == 0 {
		config.BufferSize = 384000 // 1s @ 3Mbits/s
	}
	if config.PacketSize == 0 {
		config.PacketSize = 1316 // default packet size
	}
	return &Relay{
		channels: make(map[string]*Channel),
		config:   config,
		pool:     NewBufferPool(config.PacketSize),
	}
}

func (s *Relay) AcquireBuffer() *Buffer {
	return s.pool.Get()
}

// Publish claims a stream name for publishing
func (s *Relay) Publish(name string) (chan<- *Buffer, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	if _, exists := s.channels[name]; exists {
		return nil, ErrStreamAlreadyExists
	}

	channel := NewChannel(name, s.config.BufferSize/s.config.PacketSize)
	s.channels[name] = channel

	ch := make(chan *Buffer)

	// Setup publisher goroutine
	go func() {
		for {
			buf, ok := <-ch

			// Channel closed, teardown pubsub
			if !ok {
				// Hold the relay mutex for the whole teardown so that
				// no new subscribers or publishers can attach to the
				// dying channel. The channel stays registered until
				// teardown completed, rejecting same-name publishes
				// with ErrStreamAlreadyExists; once this critical
				// section is left, the name can be published again.
				s.mutex.Lock()
				channel.Close()
				delete(s.channels, name)
				s.mutex.Unlock()
				return
			}

			// Publish buf to subscribers
			channel.Pub(buf)
		}
	}()
	return ch, nil
}

type Subscriber struct {
	ch         chan *Buffer
	chanClosed <-chan struct{}
}

var (
	errUpstreamClosed = errors.New("upstream closed")
	errLateSubscriber = errors.New("late subscriber")
)

func (s *Subscriber) Read() (*Buffer, error) {
	// Prioritize the closed signal: once teardown has begun, no stale
	// buffers from the old channel may be delivered and blocked readers
	// must wake up immediately.
	select {
	case <-s.chanClosed:
		return nil, errUpstreamClosed
	default:
	}

	select {
	case <-s.chanClosed:
		return nil, errUpstreamClosed
	case buf, ok := <-s.ch:
		if !ok {
			return nil, errLateSubscriber
		}
		return buf, nil
	}
}

// Subscribe subscribes to a stream by name
func (s *Relay) Subscribe(name string) (*Subscriber, UnsubscribeFunc, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	channel, ok := s.channels[name]
	if !ok {
		return nil, nil, ErrStreamNotExisting
	}
	ch, unsub := channel.Sub()
	return ch, unsub, nil
}

func (s *Relay) GetStatistics() []*StreamStatistics {
	statistics := make([]*StreamStatistics, 0)

	s.mutex.Lock()
	defer s.mutex.Unlock()

	for name, channel := range s.channels {
		stats := channel.Stats()
		statistics = append(statistics, &StreamStatistics{
			Name:    name,
			Clients: stats.clients,
			Created: stats.created,
		})
	}
	return statistics
}

func (s *Relay) ChannelExists(name string) bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	_, exists := s.channels[name]
	return exists
}
