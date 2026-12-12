package models

import (
	"time"

	"github.com/google/uuid"
)

// WebhookDelivery represents a single delivery attempt for a webhook event.
// Full response details are stored for debugging and retry purposes.
type WebhookDelivery struct {
	ID           uuid.UUID  `gorm:"type:uuid;default:gen_random_uuid();primaryKey" json:"id"`
	EndpointID   uuid.UUID  `gorm:"type:uuid;not null;index" json:"endpoint_id"`
	AppID        uuid.UUID  `gorm:"type:uuid;not null;index" json:"app_id"`
	EventType    string     `gorm:"not null;index" json:"event_type"`
	Payload      string     `gorm:"type:text;not null" json:"payload"`           // JSON payload sent
	Attempt      int        `gorm:"not null;default:1" json:"attempt"`           // Attempt number (1-based)
	StatusCode   int        `json:"status_code"`                                 // HTTP response code (0 = no response)
	ResponseBody string     `gorm:"type:text" json:"response_body"`              // First 1KB of response
	LatencyMs    int64      `json:"latency_ms"`                                  // Round-trip time in milliseconds
	Success      bool       `gorm:"not null;default:false;index" json:"success"` // true = 2xx response
	ErrorMessage string     `json:"error_message"`                               // Network or timeout error
	NextRetryAt  *time.Time `gorm:"index" json:"next_retry_at"`                  // nil = no more retries
	// DeadLetter marks a delivery that will not be retried again: attempts exhausted,
	// retries disabled, or the payload could not be signed.
	DeadLetter bool `gorm:"column:dead_letter;not null;default:false" json:"dead_letter"`
	// State is the explicit lifecycle state of this attempt row. Every hand-off
	// between queueing and sending is an atomic conditional transition, which is
	// what keeps manual redelivery and the background worker from sending twice.
	State string `gorm:"column:state;type:varchar(16);not null;default:done;index:idx_webhook_deliveries_state" json:"state"`
	// Origin records what queued this attempt: first dispatch, automatic retry
	// or manual redelivery. Audit records carry the same value so operators can
	// tell the two retry sources apart.
	Origin string `gorm:"column:origin;type:varchar(16);not null;default:dispatch" json:"origin"`
	// SourceDeliveryID links a derived attempt (automatic retry or manual
	// redelivery) to the exact attempt row it was produced from. It is the
	// backbone of the per-source idempotency check and of the audit lineage.
	SourceDeliveryID *uuid.UUID `gorm:"column:source_delivery_id;type:uuid;index:idx_webhook_deliveries_source" json:"source_delivery_id,omitempty"`
	CreatedAt        time.Time  `json:"created_at"`

	// Relationship (for preloading, not always needed)
	Endpoint *WebhookEndpoint `gorm:"foreignKey:EndpointID" json:"endpoint,omitempty"`
}

// Delivery lifecycle states.
const (
	// DeliveryStateQueued means the row is persisted and due to be sent (or
	// waiting for its due time). Queued rows are durable: a restart picks them
	// up instead of losing or re-creating them.
	DeliveryStateQueued = "queued"
	// DeliveryStateSending means a sender won the atomic claim and the HTTP
	// exchange is in flight. Rows left here by a crashed process are reset to
	// queued at startup.
	DeliveryStateSending = "sending"
	// DeliveryStateDone means the HTTP exchange finished and the outcome was
	// stored. A done failed row may carry NextRetryAt pointing at the due time
	// of its next derived attempt; a done dead-letter never advances again.
	DeliveryStateDone = "done"
)

// Delivery origins — what caused an attempt row to be queued.
const (
	// DeliveryOriginDispatch is the first attempt produced by an event dispatch.
	DeliveryOriginDispatch = "dispatch"
	// DeliveryOriginRetry is an attempt spawned by the background retry worker.
	DeliveryOriginRetry = "retry"
	// DeliveryOriginManual is an attempt queued by an operator redelivery
	// (single delivery or "retry all failed").
	DeliveryOriginManual = "manual"
)

// TableName specifies the table name for WebhookDelivery
func (WebhookDelivery) TableName() string {
	return "webhook_deliveries"
}
