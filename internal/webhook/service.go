package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gjovanovicst/auth_api/pkg/models"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

const (
	retryWorkerPoll  = 30 * time.Second
	maxResponseBytes = 1024 // Store first 1 KB of response body
	secretPrefix     = "whsec_"

	// redeliverBatchLimit caps how many terminal failures one "retry all" call
	// inspects, and how many attempts it may queue. Both are deliberately small:
	// a bulk redelivery is an operator action, not a replay engine.
	redeliverBatchLimit = 200
	maxBulkRedeliveries = 50

	// retryBatchLimit is the maximum number of due records one worker round
	// advances or sends. It matches the performance contract for a single poll.
	retryBatchLimit = 100
	// sendConcurrency bounds the number of in-flight HTTP attempts per round so
	// 100 records do not spawn 100 unbounded goroutines/connections.
	sendConcurrency = 16

	// auditEventRedelivered is the activity log event type written for every
	// manual redelivery, so operators can trace who replayed what.
	auditEventRedelivered = "WEBHOOK_REDELIVERED"
	// auditEventAutoRetry marks an attempt spawned by the background worker.
	// Together with auditEventRedelivered it lets the audit trail distinguish
	// manual replays from automatic retries and link source to new attempts.
	auditEventAutoRetry = "WEBHOOK_AUTO_RETRY"
	auditSeverity       = "IMPORTANT"

	// redeliveryResultTTL is how long a canonical queue result is reused for
	// duplicate triggers in one process. It only smooths the rapid-click storm;
	// correctness after expiry is guaranteed by the database idempotency
	// transactions and the lineage checks.
	redeliveryResultTTL = 5 * time.Second
)

// Errors returned by the redelivery paths. Handlers map them onto HTTP statuses.
var (
	// ErrDeliveryNotFound means no delivery row carries the requested ID.
	ErrDeliveryNotFound = errors.New("delivery not found")
	// ErrEndpointNotFound means the endpoint the delivery belongs to no longer exists.
	ErrEndpointNotFound = errors.New("webhook endpoint not found")
	// ErrEndpointInactive means the endpoint was deleted or switched off.
	ErrEndpointInactive = errors.New("webhook endpoint is inactive")
)

// httpDoer is the HTTP seam used by attempt sends. *http.Client implements it;
// tests inject a counting round-tripper without touching the network.
type httpDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// RoundReport summarizes one worker round for tests and logs.
type RoundReport struct {
	Spawned int // retry children advanced from elapsed schedules
	Sent    int // queued rows claimed and handed to an HTTP send
	Claimed int // rows won by the atomic claim
}

// Service manages webhook endpoint registration, event dispatching, HMAC signing,
// and the background retry worker.
type Service struct {
	repo   deliveryStore
	cipher *Cipher
	client httpDoer

	stopCh   chan struct{}
	stopOnce sync.Once
	// kickCh coalesces immediate wake-ups (manual queueing, dispatch) so the
	// worker runs a round promptly instead of waiting for the 30s ticker.
	kickCh chan struct{}

	// Per-key coalescing collapses concurrent and near-duplicate calls onto a
	// single queue operation and replays the canonical result within the TTL
	// window. The database claim primitives remain the cross-process/restart
	// guarantee.
	redeliverCalls *coalescer[*QueuedDelivery]
	bulkCalls      *coalescer[*BulkRedeliverResult]

	// roundRunning prevents overlapping poll rounds.
	roundRunning atomic.Bool
}

// NewService creates a new webhook service backed by the GORM repository and
// starts the background retry worker. secretCipher may be nil when
// WEBHOOK_SECRET_ENCRYPTION_KEY is not configured; the service then refuses to
// create or sign endpoints (see EnsureKeyMaterial).
func NewService(repo *Repository, secretCipher *Cipher) *Service {
	s := newService(repo, secretCipher)
	// Recover rows left in "sending" by a process that stopped mid-delivery
	// before the worker starts. Queued rows already survive on their own.
	s.RecoverInterrupted()
	go s.retryWorker()
	return s
}

// newService wires a store without starting the worker. Production uses
// NewService; the acceptance harness builds a Service this way and drives
// ProcessRetriesOnce explicitly for deterministic assertions.
func newService(store deliveryStore, secretCipher *Cipher) *Service {
	return &Service{
		repo:           store,
		cipher:         secretCipher,
		client:         http.DefaultClient,
		stopCh:         make(chan struct{}),
		kickCh:         make(chan struct{}, 1),
		redeliverCalls: newCoalescer[*QueuedDelivery](),
		bulkCalls:      newCoalescer[*BulkRedeliverResult](),
	}
}

// kick asks the worker to run a round soon. The signal is coalesced: a buffered
// one-element channel means many queueing events produce at most one pending
// wake-up.
func (s *Service) kick() {
	select {
	case s.kickCh <- struct{}{}:
	default:
	}
}

// Shutdown signals the background retry worker to stop.
func (s *Service) Shutdown() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
	})
}

// RecoverInterrupted resets attempts claimed but never completed after a
// restart. It is safe to call on every startup and from recovery tests.
func (s *Service) RecoverInterrupted() int64 {
	recovered, err := s.repo.ResetSendingToQueued(time.Now().UTC())
	if err != nil {
		log.Printf("[webhook] failed to recover interrupted deliveries: %v", err)
		return 0
	}
	if recovered > 0 {
		log.Printf("[webhook] re-queued %d delivery attempt(s) interrupted by a previous shutdown", recovered)
	}
	return recovered
}

// ============================================================================
// Endpoint management
// ============================================================================

// RegisterEndpoint creates a new webhook endpoint.
// Returns the created endpoint AND the plaintext secret (shown only once).
// The secret is persisted encrypted; the plaintext is never stored.
func (s *Service) RegisterEndpoint(appID uuid.UUID, eventType, url string, policy RetryPolicy) (*models.WebhookEndpoint, string, error) {
	// Validate event type
	if !isValidEventType(eventType) {
		return nil, "", fmt.Errorf("unsupported event type: %s", eventType)
	}

	policy = policy.WithDefaults()
	if validationErr := ValidateRetryPolicy(policy); validationErr != nil {
		return nil, "", validationErr
	}

	plaintextSecret, err := generateSecret()
	if err != nil {
		return nil, "", err
	}

	encryptedSecret, keyVersion, err := s.cipher.Encrypt(plaintextSecret)
	if err != nil {
		return nil, "", fmt.Errorf("failed to encrypt webhook secret: %w", err)
	}

	ep := &models.WebhookEndpoint{
		AppID:                 appID,
		EventType:             eventType,
		URL:                   url,
		SecretEnc:             encryptedSecret,
		SecretKeyVersion:      keyVersion,
		MaxAttempts:           policy.MaxAttempts,
		RequestTimeoutSeconds: policy.RequestTimeoutSeconds,
		Backoff:               policy.Backoff,
		RetryDisabled:         policy.Disabled,
		IsActive:              true,
	}

	if err := s.repo.CreateEndpoint(ep); err != nil {
		return nil, "", fmt.Errorf("failed to create webhook endpoint: %w", err)
	}

	return ep, plaintextSecret, nil
}

// GetEndpoint returns a single webhook endpoint by ID.
func (s *Service) GetEndpoint(id uuid.UUID) (*models.WebhookEndpoint, error) {
	return s.repo.GetEndpointByID(id)
}

// ListEndpointsByApp returns paginated endpoints for an application.
func (s *Service) ListEndpointsByApp(appID uuid.UUID, page, pageSize int) ([]models.WebhookEndpoint, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}
	return s.repo.ListEndpointsByApp(appID, page, pageSize)
}

// ListAllEndpoints returns paginated endpoints across all apps (admin use).
func (s *Service) ListAllEndpoints(page, pageSize int) ([]models.WebhookEndpoint, int64, error) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}
	return s.repo.ListAllEndpoints(page, pageSize)
}

// SetEndpointActive enables or disables a webhook endpoint.
func (s *Service) SetEndpointActive(id uuid.UUID, isActive bool) error {
	return s.repo.UpdateEndpointActive(id, isActive)
}

// DeleteEndpoint soft-deletes a webhook endpoint.
func (s *Service) DeleteEndpoint(id uuid.UUID) error {
	return s.repo.SoftDeleteEndpoint(id)
}

// RotateEndpointSecret generates a new signing secret for an endpoint, stores it
// encrypted and returns the plaintext exactly once. In-flight deliveries keep using
// the secret loaded when they started.
func (s *Service) RotateEndpointSecret(id uuid.UUID) (*models.WebhookEndpoint, string, error) {
	ep, err := s.repo.GetEndpointByID(id)
	if err != nil {
		return nil, "", err
	}

	plaintextSecret, err := generateSecret()
	if err != nil {
		return nil, "", err
	}

	encryptedSecret, keyVersion, err := s.cipher.Encrypt(plaintextSecret)
	if err != nil {
		return nil, "", fmt.Errorf("failed to encrypt webhook secret: %w", err)
	}

	if err := s.repo.SetEndpointSecret(ep.ID, encryptedSecret, keyVersion); err != nil {
		return nil, "", fmt.Errorf("failed to store rotated webhook secret: %w", err)
	}

	ep.SecretEnc = encryptedSecret
	ep.SecretKeyVersion = keyVersion
	ep.Secret = ""

	return ep, plaintextSecret, nil
}

// BackfillPlaintextSecrets encrypts every legacy plaintext secret and clears the
// plaintext column. It is idempotent and runs once at startup. An installation with
// no legacy rows starts normally without a key; the failure only fires when there is
// actually plaintext to encrypt.
func (s *Service) BackfillPlaintextSecrets() (int, error) {
	endpoints, err := s.repo.ListEndpointsWithPlaintextSecret()
	if err != nil {
		return 0, fmt.Errorf("failed to list webhook endpoints with a plaintext secret: %w", err)
	}
	if len(endpoints) == 0 {
		return 0, nil
	}
	if s.cipher == nil {
		return 0, fmt.Errorf("%w: %d endpoint(s) still store a plaintext secret", ErrEncryptionKeyMissing, len(endpoints))
	}

	migrated := 0
	for i := range endpoints {
		encryptedSecret, keyVersion, encryptErr := s.cipher.Encrypt(endpoints[i].Secret)
		if encryptErr != nil {
			return migrated, fmt.Errorf("failed to encrypt secret of endpoint %s: %w", endpoints[i].ID, encryptErr)
		}
		if storeErr := s.repo.SetEndpointSecret(endpoints[i].ID, encryptedSecret, keyVersion); storeErr != nil {
			return migrated, fmt.Errorf("failed to store encrypted secret for endpoint %s: %w", endpoints[i].ID, storeErr)
		}
		migrated++
	}

	return migrated, nil
}

// EnsureKeyMaterial fails when the encryption key is missing but rows already depend
// on it, or when legacy plaintext secrets are waiting for a backfill. Call it before
// BackfillPlaintextSecrets so a misconfigured instance never serves traffic.
func (s *Service) EnsureKeyMaterial() error {
	encrypted, err := s.repo.CountEncryptedEndpoints()
	if err != nil {
		return fmt.Errorf("failed to count encrypted webhook secrets: %w", err)
	}

	if s.cipher == nil {
		plaintext, countErr := s.repo.CountPlaintextEndpoints()
		if countErr != nil {
			return fmt.Errorf("failed to count plaintext webhook secrets: %w", countErr)
		}
		if encrypted > 0 {
			return fmt.Errorf("%w: %d endpoint(s) store an encrypted secret that cannot be read", ErrEncryptionKeyMissing, encrypted)
		}
		if plaintext > 0 {
			return fmt.Errorf("%w: %d endpoint(s) still store a plaintext secret", ErrEncryptionKeyMissing, plaintext)
		}
	}

	return nil
}

// ============================================================================
// Delivery log queries
// ============================================================================

// ListDeliveriesByEndpoint returns paginated delivery history for an endpoint.
// The EndpointID of the filter is always taken from the argument, so a caller
// cannot widen the query through a query parameter. An AppID already present in
// the filter is kept: it only narrows the result further.
func (s *Service) ListDeliveriesByEndpoint(endpointID uuid.UUID, filter DeliveryFilter, page, pageSize int) ([]models.WebhookDelivery, int64, error) {
	filter.EndpointID = &endpointID
	page, pageSize = normalizePage(page, pageSize)
	return s.repo.ListDeliveries(filter, page, pageSize)
}

// ListDeliveriesByApp returns paginated delivery history across all endpoints for an app.
func (s *Service) ListDeliveriesByApp(appID uuid.UUID, filter DeliveryFilter, page, pageSize int) ([]models.WebhookDelivery, int64, error) {
	filter.AppID = &appID
	page, pageSize = normalizePage(page, pageSize)
	return s.repo.ListDeliveries(filter, page, pageSize)
}

// CountTerminalFailures reports how many attempts of an endpoint will not run again.
func (s *Service) CountTerminalFailures(endpointID uuid.UUID) (int64, error) {
	return s.repo.CountTerminalFailures(endpointID)
}

func normalizePage(page, pageSize int) (int, int) {
	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}
	return page, pageSize
}

// ============================================================================
// Manual redelivery
// ============================================================================

// QueuedDelivery is the result of a manual redelivery: the source attempt that
// was replayed and the fresh attempt that was queued for it.
type QueuedDelivery struct {
	Source        models.WebhookDelivery
	Attempt       models.WebhookDelivery
	AlreadyQueued bool
}

// BulkRedeliverResult summarizes one "retry all failed" call. Queued is the
// number of NEW attempts this call created; AlreadyQueued counts sources that
// already had an open derived attempt from an earlier trigger and were therefore
// not re-queued.
type BulkRedeliverResult struct {
	EndpointID    uuid.UUID
	Queued        int
	AlreadyQueued int
	Total         int
}

// Redeliver re-sends the stored payload of a delivery as a new attempt.
//
// The new attempt starts a fresh retry budget (attempt number 1) so a manual
// replay is not immediately dead-lettered by the budget the original attempt
// already spent. The source row is left as history apart from any pending
// automatic retry schedule the replay supersedes; the audit trail records both
// attempts.
//
// Idempotency has two layers: concurrent identical requests in this process are
// coalesced onto one queue operation, and the database transaction + source-row
// lock + open-derived lookup makes the same guarantee across processes and
// restarts. Every caller receives the same new attempt ID; callers that did not
// win the queue operation get AlreadyQueued = true.
func (s *Service) Redeliver(deliveryID uuid.UUID, actor string) (*QueuedDelivery, error) {
	key := "redeliver:" + deliveryID.String()

	result, leader, err := s.redeliverCalls.Do(key, redeliveryResultTTL, func() (*QueuedDelivery, error) {
		return s.redeliverOnce(deliveryID, actor)
	})
	if err != nil {
		return nil, err
	}
	if !leader {
		// A concurrent duplicate or a repeat click inside the idempotency
		// window shares the canonical attempt; report it as already queued.
		duplicate := *result
		duplicate.AlreadyQueued = true
		return &duplicate, nil
	}
	return result, nil
}

// redeliverOnce performs the actual load/validate/queue/audit sequence.
func (s *Service) redeliverOnce(deliveryID uuid.UUID, actor string) (*QueuedDelivery, error) {
	source, err := s.repo.GetDeliveryByID(deliveryID)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrDeliveryNotFound
		}
		return nil, err
	}

	ep, err := s.activeEndpoint(source.EndpointID)
	if err != nil {
		if errors.Is(err, ErrEndpointNotFound) {
			return nil, ErrEndpointNotFound
		}
		return nil, err
	}

	// A source that is itself still queued or in flight needs no derived attempt.
	if source.State == models.DeliveryStateQueued || source.State == models.DeliveryStateSending {
		return &QueuedDelivery{Source: *source, Attempt: *source, AlreadyQueued: true}, nil
	}

	attempt, alreadyQueued, err := s.repo.QueueManualRedelivery(deliveryID, func() *models.WebhookDelivery {
		fresh := newAttempt(*source)
		return &fresh
	})
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrDeliveryNotFound
		}
		return nil, err
	}

	if !alreadyQueued {
		s.auditRedelivery(*ep, *source, *attempt, actor, false)
		// Wake the worker so the persisted queued attempt is sent promptly.
		s.kick()
	}

	return &QueuedDelivery{Source: *source, Attempt: *attempt, AlreadyQueued: alreadyQueued}, nil
}

// activeEndpoint loads a non-deleted, active endpoint. A missing/soft-deleted
// endpoint is reported as ErrEndpointNotFound so callers map it to 404; an
// existing but disabled endpoint is reported as ErrEndpointInactive (409).
func (s *Service) activeEndpoint(endpointID uuid.UUID) (*models.WebhookEndpoint, error) {
	ep, err := s.repo.GetEndpointByID(endpointID)
	if err != nil || ep == nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrEndpointNotFound
		}
		if err != nil {
			return nil, err
		}
		return nil, ErrEndpointNotFound
	}
	if ep.DeletedAt != nil || !ep.IsActive {
		return nil, ErrEndpointInactive
	}
	return ep, nil
}

// RedeliverAllFailed queues one new attempt for every event of an endpoint whose
// last attempt failed permanently. Attempts of the same event share a payload, so
// only the newest failure per payload is replayed — otherwise one broken event
// with five attempts would produce five deliveries.
//
// Concurrent calls for the same endpoint are coalesced in-process: the first
// call performs the bounded scan and queueing loop, the rest receive the same
// result. The per-source idempotent queue primitive additionally guarantees
// correctness against calls arriving after the coalescing window, against the
// retry worker, and across restarts.
func (s *Service) RedeliverAllFailed(endpointID uuid.UUID, actor string) (*BulkRedeliverResult, error) {
	key := "bulk-redeliver:" + endpointID.String()

	// Concurrent calls and repeat clicks inside the short window share the
	// leader's canonical bulk result, so the whole storm sees the same queued
	// count and only one scan/queue loop runs.
	result, _, err := s.bulkCalls.Do(key, redeliveryResultTTL, func() (*BulkRedeliverResult, error) {
		return s.redeliverAllOnce(endpointID, actor)
	})
	if err != nil {
		return nil, err
	}
	// Return a copy so callers cannot mutate the shared canonical result.
	copied := *result
	return &copied, nil
}

func (s *Service) redeliverAllOnce(endpointID uuid.UUID, actor string) (*BulkRedeliverResult, error) {
	ep, err := s.repo.GetEndpointByID(endpointID)
	if err != nil || ep == nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrEndpointNotFound
		}
		return nil, err
	}
	if ep.DeletedAt != nil || !ep.IsActive {
		return nil, ErrEndpointInactive
	}

	failures, err := s.repo.ListTerminalFailures(endpointID, redeliverBatchLimit)
	if err != nil {
		return nil, err
	}

	result := &BulkRedeliverResult{EndpointID: endpointID, Total: len(failures)}

	// Payloads are hashed for the per-call dedup set so its size stays bounded
	// by redeliverBatchLimit digests regardless of stored payload size. The set
	// is local to this call and is discarded when it returns; cross-request
	// dedup is handled by the database lineage/claim primitives instead of a
	// process-global unbounded map.
	seen := make(map[[sha256.Size]byte]struct{}, len(failures))
	var audits []*models.ActivityLog
	for _, source := range failures {
		if result.Queued >= maxBulkRedeliveries {
			break
		}
		digest := sha256.Sum256([]byte(source.Payload))
		if _, duplicate := seen[digest]; duplicate {
			continue
		}
		seen[digest] = struct{}{}

		attempt, alreadyQueued, queueErr := s.repo.QueueManualRedelivery(source.ID, func() *models.WebhookDelivery {
			fresh := newAttempt(source)
			return &fresh
		})
		if queueErr != nil {
			return result, queueErr
		}
		if alreadyQueued {
			result.AlreadyQueued++
			continue
		}

		audits = append(audits, s.buildRedeliveryAudit(*ep, source, *attempt, actor, true))
		result.Queued++
	}

	// Persist the audit rows in one batch; audit failures never undo a queue.
	if len(audits) > 0 {
		if auditErr := s.repo.CreateActivityLogs(audits); auditErr != nil {
			log.Printf("[webhook] failed to record %d bulk redelivery audit(s) for endpoint %s: %v", len(audits), endpointID, auditErr)
		}
	}

	if result.Queued > 0 {
		s.kick()
	}
	return result, nil
}

// newAttempt builds the durable queued delivery row for a manual replay. The row
// is persisted BEFORE any HTTP send, so a restart cannot lose it and the worker
// picks it up by its due timestamp. It starts a fresh retry budget (attempt 1)
// and links back to the exact source attempt.
func newAttempt(source models.WebhookDelivery) models.WebhookDelivery {
	now := time.Now().UTC()
	return models.WebhookDelivery{
		ID:               uuid.New(),
		EndpointID:       source.EndpointID,
		AppID:            source.AppID,
		EventType:        source.EventType,
		Payload:          source.Payload,
		Attempt:          1,
		State:            models.DeliveryStateQueued,
		Origin:           models.DeliveryOriginManual,
		SourceDeliveryID: &source.ID,
		NextRetryAt:      &now,
	}
}

// buildRedeliveryAudit constructs the activity log entry for a manual replay.
func (s *Service) buildRedeliveryAudit(ep models.WebhookEndpoint, source, attempt models.WebhookDelivery, actor string, bulk bool) *models.ActivityLog {
	if actor == "" {
		actor = "unknown"
	}
	details, err := json.Marshal(map[string]interface{}{
		"endpoint_id":         ep.ID.String(),
		"event_type":          ep.EventType,
		"origin":              models.DeliveryOriginManual,
		"delivery_id":         source.ID.String(),
		"new_delivery_id":     attempt.ID.String(),
		"source_delivery_id":  source.ID.String(),
		"source_attempt":      source.Attempt,
		"redelivered_attempt": attempt.Attempt,
		"bulk":                bulk,
		"actor":               actor,
	})
	if err != nil {
		log.Printf("[webhook] failed to marshal redelivery audit details for delivery %s: %v", source.ID, err)
		details = []byte(`{"audit_marshal_error":true}`)
	}

	entry := &models.ActivityLog{
		AppID:     ep.AppID,
		EventType: auditEventRedelivered,
		Timestamp: time.Now().UTC(),
		Severity:  auditSeverity,
		Details:   details,
	}
	if actorID, parseErr := uuid.Parse(actor); parseErr == nil {
		entry.UserID = actorID
	}
	return entry
}

// auditRedelivery records a WEBHOOK_REDELIVERED activity log entry. Audit
// failures never fail the redelivery itself: the attempt is already durable.
func (s *Service) auditRedelivery(ep models.WebhookEndpoint, source, attempt models.WebhookDelivery, actor string, bulk bool) {
	entry := s.buildRedeliveryAudit(ep, source, attempt, actor, bulk)
	if err := s.repo.CreateActivityLog(entry); err != nil {
		log.Printf("[webhook] failed to record redelivery audit for delivery %s: %v", source.ID, err)
	}
}

// auditAutoRetry records a WEBHOOK_AUTO_RETRY entry linking a worker-spawned
// attempt to the predecessor attempt whose schedule advanced.
func (s *Service) auditAutoRetry(ep models.WebhookEndpoint, source, attempt models.WebhookDelivery) {
	details, err := json.Marshal(map[string]interface{}{
		"endpoint_id":        ep.ID.String(),
		"event_type":         ep.EventType,
		"origin":             models.DeliveryOriginRetry,
		"source_delivery_id": source.ID.String(),
		"delivery_id":        source.ID.String(),
		"new_delivery_id":    attempt.ID.String(),
		"source_attempt":     source.Attempt,
		"new_attempt":        attempt.Attempt,
	})
	if err != nil {
		log.Printf("[webhook] failed to marshal auto-retry audit for delivery %s: %v", source.ID, err)
		return
	}
	entry := &models.ActivityLog{
		AppID:     ep.AppID,
		EventType: auditEventAutoRetry,
		Timestamp: time.Now().UTC(),
		Severity:  auditSeverity,
		Details:   details,
	}
	if err := s.repo.CreateActivityLog(entry); err != nil {
		log.Printf("[webhook] failed to record auto-retry audit for delivery %s: %v", source.ID, err)
	}
}

// ============================================================================
// Event dispatch
// ============================================================================

// Payload is the body sent to webhook consumers.
type Payload struct {
	EventType string          `json:"event_type"`
	AppID     string          `json:"app_id"`
	Timestamp string          `json:"timestamp"`
	Data      json.RawMessage `json:"data"`
}

// Dispatch sends event payloads to all active endpoints registered for (appID, eventType).
// Each delivery is fire-and-forget in a goroutine — the call returns immediately.
func (s *Service) Dispatch(appID uuid.UUID, eventType string, data interface{}) {
	log.Printf("[webhook] Dispatch called: appID=%s eventType=%s", appID, eventType)
	endpoints, err := s.repo.GetActiveEndpointsForEvent(appID, eventType)
	if err != nil {
		log.Printf("[webhook] failed to fetch endpoints for %s/%s: %v", appID, eventType, err)
		return
	}
	if len(endpoints) == 0 {
		log.Printf("[webhook] no active endpoints for %s/%s", appID, eventType)
		return
	}

	dataJSON, err := json.Marshal(data)
	if err != nil {
		log.Printf("[webhook] failed to marshal payload data for %s/%s: %v", appID, eventType, err)
		return
	}

	payload := Payload{
		EventType: eventType,
		AppID:     appID.String(),
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Data:      dataJSON,
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		log.Printf("[webhook] failed to marshal full payload for %s/%s: %v", appID, eventType, err)
		return
	}

	log.Printf("[webhook] dispatching %s/%s to %d endpoint(s)", appID, eventType, len(endpoints))

	for i := range endpoints {
		ep := endpoints[i] // copy for the queue row
		now := time.Now().UTC()
		d := &models.WebhookDelivery{
			ID:          uuid.New(),
			EndpointID:  ep.ID,
			AppID:       appID,
			EventType:   eventType,
			Payload:     string(payloadBytes),
			Attempt:     1,
			State:       models.DeliveryStateQueued,
			Origin:      models.DeliveryOriginDispatch,
			NextRetryAt: &now,
		}
		// Persist the queued attempt BEFORE any send: the row survives a restart
		// and the worker's atomic claim guarantees exactly one sender.
		if err := s.repo.CreateDelivery(d); err != nil {
			log.Printf("[webhook] failed to queue delivery for endpoint %s: %v", ep.ID, err)
			continue
		}
		s.kick()
	}
}

// sendAttempt performs the actual HTTP POST for a row already claimed
// (state = sending) and stores the outcome on that same row. A failure
// schedules the next attempt according to the endpoint's retry policy, or
// marks the delivery as dead-letter when no attempt remains.
func (s *Service) sendAttempt(ep models.WebhookEndpoint, d *models.WebhookDelivery) {
	log.Printf("[webhook] delivering endpoint=%s url=%s attempt=%d", ep.ID, ep.URL, d.Attempt)

	payloadBytes := []byte(d.Payload)
	secret, secretErr := s.endpointSecret(ep)
	if secretErr != nil {
		// Without the key we cannot produce a signature, so retrying would only repeat
		// the same failure. Record it as a dead letter and stop.
		d.ErrorMessage = fmt.Sprintf("cannot sign payload: %v", secretErr)
		d.DeadLetter = true
		d.NextRetryAt = nil
		s.persistDelivery(d, ep)
		log.Printf("[webhook] refusing to deliver endpoint=%s: %v", ep.ID, secretErr)
		return
	}
	sig := signPayload(secret, payloadBytes)

	policy := endpointPolicy(ep)
	ctx, cancel := context.WithTimeout(context.Background(), policy.Timeout())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ep.URL, bytes.NewReader(payloadBytes))
	if err != nil {
		d.ErrorMessage = fmt.Sprintf("failed to build request: %v", err)
		applyRetryPolicy(d, policy)
		s.persistDelivery(d, ep)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Signature", "sha256="+sig)
	req.Header.Set("X-Webhook-Event", ep.EventType)
	req.Header.Set("X-Webhook-App-ID", ep.AppID.String())

	start := time.Now()
	// #nosec G107 -- URL is user-supplied but validated at endpoint creation
	resp, err := s.client.Do(req)
	d.LatencyMs = time.Since(start).Milliseconds()

	if err != nil {
		d.ErrorMessage = fmt.Sprintf("delivery error: %v", err)
		applyRetryPolicy(d, policy)
		s.persistDelivery(d, ep)
		return
	}
	defer resp.Body.Close()

	d.StatusCode = resp.StatusCode
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	d.ResponseBody = string(body)
	d.Success = resp.StatusCode >= 200 && resp.StatusCode < 300

	if d.Success {
		// The claimed row carried its queue due timestamp; a successful terminal
		// outcome must clear it so the row reads as a finished attempt.
		d.NextRetryAt = nil
		d.DeadLetter = false
	} else {
		applyRetryPolicy(d, policy)
	}

	s.persistDelivery(d, ep)
}

// persistDelivery stores the send outcome via the conditional sending -> done
// update. A false return means the row moved on (e.g. recovery re-queued it)
// and this stale outcome must not be written.
func (s *Service) persistDelivery(d *models.WebhookDelivery, ep models.WebhookEndpoint) {
	updated, err := s.repo.CompleteSend(d)
	if err != nil {
		log.Printf("[webhook] failed to persist delivery record for endpoint %s (attempt %d, success=%v): %v", ep.ID, d.Attempt, d.Success, err)
		return
	}
	if !updated {
		log.Printf("[webhook] delivery %s for endpoint %s was no longer in sending state; discarding stale outcome", d.ID, ep.ID)
		return
	}
	log.Printf("[webhook] saved delivery %s for endpoint %s (attempt %d, status=%d, success=%v, dead_letter=%v)",
		d.ID, ep.ID, d.Attempt, d.StatusCode, d.Success, d.DeadLetter)
}

// ============================================================================
// Background retry worker
// ============================================================================

// retryWorker polls the DB every 30s for due work and also wakes immediately when
// a redelivery or dispatch queues something. Rounds never overlap.
func (s *Service) retryWorker() {
	ticker := time.NewTicker(retryWorkerPoll)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.runRound()
		case <-s.kickCh:
			s.runRound()
		}
	}
}

// runRound runs one processing round unless another is already in flight.
func (s *Service) runRound() {
	if !s.roundRunning.CompareAndSwap(false, true) {
		return
	}
	defer s.roundRunning.Store(false)
	s.ProcessRetriesOnce()
}

// ProcessRetriesOnce executes one worker round synchronously:
//
//  1. Advance elapsed retry schedules: a finished failed attempt whose backoff
//     is due atomically claims its schedule and spawns the next attempt row
//     (origin=retry, linked to the predecessor). A manual redelivery that won
//     the same schedule makes the claim miss, so exactly one side advances.
//  2. Claim due queued rows with the atomic queued -> sending transition and
//     send them with a bounded worker pool. The claim is the final exactly-one
//     gate for actual HTTP delivery.
//
// It is exported (within the package) for deterministic acceptance tests.
func (s *Service) ProcessRetriesOnce() RoundReport {
	now := time.Now().UTC()
	var report RoundReport

	// Phase 1: spawn the next attempt for elapsed retry schedules.
	parents, err := s.repo.ListDueRetryParents(now, retryBatchLimit)
	if err != nil {
		log.Printf("[webhook] retry worker: failed to list due retry parents: %v", err)
	}
	for i := range parents {
		parent := parents[i]
		ep, epErr := s.repo.GetEndpointByID(parent.EndpointID)
		if epErr != nil || ep == nil || ep.DeletedAt != nil || !ep.IsActive {
			if abandonErr := s.repo.AbandonDelivery(parent.ID, "endpoint inactive or deleted"); abandonErr != nil {
				log.Printf("[webhook] retry worker: failed to abandon parent %s: %v", parent.ID, abandonErr)
			}
			continue
		}

		next := buildRetryChild(parent)
		spawned, spawnErr := s.repo.SpawnRetryAttempt(parent.ID, next)
		if spawnErr != nil {
			log.Printf("[webhook] retry worker: failed to spawn retry for %s: %v", parent.ID, spawnErr)
			continue
		}
		if !spawned {
			// The schedule was claimed by a concurrent manual redelivery or
			// another poll; that party owns the next attempt.
			continue
		}
		report.Spawned++
		s.auditAutoRetry(*ep, parent, *next)
	}

	// Phase 2: claim and send all due queued rows.
	queued, err := s.repo.ListDueQueued(time.Now().UTC(), retryBatchLimit)
	if err != nil {
		log.Printf("[webhook] retry worker: failed to list due queued deliveries: %v", err)
		return report
	}

	sem := make(chan struct{}, sendConcurrency)
	var wg sync.WaitGroup
	for i := range queued {
		d := queued[i]

		ep, epErr := s.repo.GetEndpointByID(d.EndpointID)
		if epErr != nil || ep == nil || ep.DeletedAt != nil || !ep.IsActive {
			// Endpoint vanished/stopped after the row was queued: terminate the
			// row instead of sending or hot-polling it. It remains visible as a
			// terminal failure and can be replayed once the endpoint is back.
			if abandonErr := s.repo.AbandonDelivery(d.ID, "endpoint inactive or deleted"); abandonErr != nil {
				log.Printf("[webhook] retry worker: failed to abandon queued delivery %s: %v", d.ID, abandonErr)
			}
			continue
		}

		won, claimErr := s.repo.ClaimQueuedForSend(d.ID)
		if claimErr != nil {
			log.Printf("[webhook] retry worker: failed to claim delivery %s: %v", d.ID, claimErr)
			continue
		}
		if !won {
			continue // another sender claimed it first
		}
		report.Claimed++

		wg.Add(1)
		sem <- struct{}{}
		go func(d models.WebhookDelivery, ep models.WebhookEndpoint) {
			defer wg.Done()
			defer func() { <-sem }()
			s.sendAttempt(ep, &d)
		}(d, *ep)
		report.Sent++
	}
	wg.Wait()
	return report
}

// buildRetryChild constructs the next automatic retry attempt for a finished
// failed parent. The child keeps the same payload/routing, increments the
// attempt number (the budget is shared across the automatic chain) and links
// back to the predecessor row. It is queued due immediately because the parent's
// backoff delay already elapsed before the spawn phase ran.
func buildRetryChild(parent models.WebhookDelivery) *models.WebhookDelivery {
	now := time.Now().UTC()
	return &models.WebhookDelivery{
		ID:               uuid.New(),
		EndpointID:       parent.EndpointID,
		AppID:            parent.AppID,
		EventType:        parent.EventType,
		Payload:          parent.Payload,
		Attempt:          parent.Attempt + 1,
		State:            models.DeliveryStateQueued,
		Origin:           models.DeliveryOriginRetry,
		SourceDeliveryID: &parent.ID,
		NextRetryAt:      &now,
	}
}

// ============================================================================
// Helpers
// ============================================================================

// generateSecret returns a new random signing secret with the whsec_ prefix.
func generateSecret() (string, error) {
	rawSecret := make([]byte, 32)
	if _, err := rand.Read(rawSecret); err != nil {
		return "", fmt.Errorf("failed to generate webhook secret: %w", err)
	}
	return secretPrefix + hex.EncodeToString(rawSecret), nil
}

// endpointSecret decrypts the signing secret stored for an endpoint.
func (s *Service) endpointSecret(ep models.WebhookEndpoint) (string, error) {
	if len(ep.SecretEnc) == 0 {
		return "", fmt.Errorf("endpoint %s has no encrypted signing secret", ep.ID)
	}
	return s.cipher.Decrypt(ep.SecretEnc, ep.SecretKeyVersion)
}

// signPayload returns the HMAC-SHA256 hex signature of payload using the endpoint secret.
func signPayload(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// isValidEventType checks whether the given event type is in the supported list.
func isValidEventType(eventType string) bool {
	for _, v := range models.ValidEventTypes {
		if v == eventType {
			return true
		}
	}
	return false
}
