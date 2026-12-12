package webhook

import (
	"sync"
	"time"

	"github.com/gjovanovicst/auth_api/pkg/models"
	"github.com/google/uuid"
)

// deliveryStore is the persistence boundary the webhook service depends on.
// *Repository is the production GORM/PostgreSQL implementation; the acceptance
// tests use an in-memory implementation that honours the same atomic
// claim/compare-and-set contracts, so the concurrency behaviour under test is
// the same state machine the SQL statements enforce.
type deliveryStore interface {
	// Endpoint management.
	CreateEndpoint(ep *models.WebhookEndpoint) error
	GetEndpointByID(id uuid.UUID) (*models.WebhookEndpoint, error)
	ListEndpointsByApp(appID uuid.UUID, page, pageSize int) ([]models.WebhookEndpoint, int64, error)
	ListAllEndpoints(page, pageSize int) ([]models.WebhookEndpoint, int64, error)
	UpdateEndpointActive(id uuid.UUID, isActive bool) error
	SoftDeleteEndpoint(id uuid.UUID) error
	ListEndpointsWithPlaintextSecret() ([]models.WebhookEndpoint, error)
	CountPlaintextEndpoints() (int64, error)
	CountEncryptedEndpoints() (int64, error)
	SetEndpointSecret(id uuid.UUID, encrypted []byte, keyVersion int16) error
	GetActiveEndpointsForEvent(appID uuid.UUID, eventType string) ([]models.WebhookEndpoint, error)

	// Delivery history and audit.
	CreateDelivery(d *models.WebhookDelivery) error
	GetDeliveryByID(id uuid.UUID) (*models.WebhookDelivery, error)
	ListDeliveries(filter DeliveryFilter, page, pageSize int) ([]models.WebhookDelivery, int64, error)
	ListTerminalFailures(endpointID uuid.UUID, limit int) ([]models.WebhookDelivery, error)
	CountTerminalFailures(endpointID uuid.UUID) (int64, error)
	CreateActivityLog(entry *models.ActivityLog) error
	CreateActivityLogs(entries []*models.ActivityLog) error

	// Concurrency-safe queue and claim primitives.
	QueueManualRedelivery(sourceID uuid.UUID, buildAttempt func() *models.WebhookDelivery) (*models.WebhookDelivery, bool, error)
	FindOpenDerivedAttempt(sourceID uuid.UUID) (*models.WebhookDelivery, error)
	SpawnRetryAttempt(sourceID uuid.UUID, next *models.WebhookDelivery) (bool, error)
	ListDueRetryParents(now time.Time, limit int) ([]models.WebhookDelivery, error)
	ListDueQueued(now time.Time, limit int) ([]models.WebhookDelivery, error)
	ClaimQueuedForSend(id uuid.UUID) (bool, error)
	CompleteSend(d *models.WebhookDelivery) (bool, error)
	ResetSendingToQueued(now time.Time) (int64, error)
	AbandonDelivery(id uuid.UUID, reason string) error
}

// coalescer collapses concurrent calls with the same key onto a single
// execution and replays the leader's result to near-duplicate calls that
// arrive within ttl after completion. Followers never run the operation again.
// The in-flight map entry is deleted when the leader finishes; the recent
// entry expires and is pruned, so the structure cannot grow without bound.
// The database claim primitives remain the cross-process/restart guarantee;
// this only makes the reported "rapid repeated clicks" storm cheap and uniform
// inside one API process.
type coalescer[T any] struct {
	mu     sync.Mutex
	calls  map[string]*coalesceCall[T]
	recent map[string]coalesceRecent[T]
}

type coalesceCall[T any] struct {
	done  chan struct{}
	value T
	err   error
}

type coalesceRecent[T any] struct {
	value T
	at    time.Time
}

func newCoalescer[T any]() *coalescer[T] {
	return &coalescer[T]{
		calls:  make(map[string]*coalesceCall[T]),
		recent: make(map[string]coalesceRecent[T]),
	}
}

// Do runs fn once for the key. The boolean reports whether the caller was the
// leader that executed fn; concurrent followers and TTL-window replays get the
// leader's value with leader=false.
func (c *coalescer[T]) Do(key string, ttl time.Duration, fn func() (T, error)) (T, bool, error) {
	c.mu.Lock()
	if call, ok := c.calls[key]; ok {
		c.mu.Unlock()
		<-call.done
		return call.value, false, call.err
	}
	if rec, ok := c.recent[key]; ok {
		if time.Since(rec.at) <= ttl {
			c.mu.Unlock()
			return rec.value, false, nil
		}
		delete(c.recent, key)
	}
	// Prune expired recent entries while holding the lock; the number of keys
	// is bounded by the redelivery keys the process has seen.
	now := time.Now()
	for k, rec := range c.recent {
		if now.Sub(rec.at) > ttl {
			delete(c.recent, k)
		}
	}

	call := &coalesceCall[T]{done: make(chan struct{})}
	c.calls[key] = call
	c.mu.Unlock()

	value, err := fn()
	call.value = value
	call.err = err
	close(call.done)

	c.mu.Lock()
	delete(c.calls, key)
	if err == nil {
		c.recent[key] = coalesceRecent[T]{value: value, at: time.Now()}
	}
	c.mu.Unlock()
	return value, true, err
}

// InflightLen reports the number of currently executing coalesced calls.
func (c *coalescer[T]) InflightLen() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.calls)
}
