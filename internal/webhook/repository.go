package webhook

import (
	"time"

	"github.com/gjovanovicst/auth_api/pkg/models"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Repository handles all database operations for webhook endpoints and deliveries.
type Repository struct {
	db *gorm.DB
}

// NewRepository creates a new webhook repository.
func NewRepository(db *gorm.DB) *Repository {
	return &Repository{db: db}
}

// ============================================================================
// Endpoint operations
// ============================================================================

// CreateEndpoint persists a new webhook endpoint.
func (r *Repository) CreateEndpoint(ep *models.WebhookEndpoint) error {
	return r.db.Create(ep).Error
}

// GetEndpointByID returns a webhook endpoint by its primary key.
func (r *Repository) GetEndpointByID(id uuid.UUID) (*models.WebhookEndpoint, error) {
	var ep models.WebhookEndpoint
	if err := r.db.Where("id = ? AND deleted_at IS NULL", id).First(&ep).Error; err != nil {
		return nil, err
	}
	return &ep, nil
}

// GetEndpointByAppAndEvent returns the endpoint for a specific (appID, eventType) pair.
func (r *Repository) GetEndpointByAppAndEvent(appID uuid.UUID, eventType string) (*models.WebhookEndpoint, error) {
	var ep models.WebhookEndpoint
	if err := r.db.Where("app_id = ? AND event_type = ? AND deleted_at IS NULL", appID, eventType).First(&ep).Error; err != nil {
		return nil, err
	}
	return &ep, nil
}

// ListEndpointsByApp returns all (non-deleted) webhook endpoints for an application.
func (r *Repository) ListEndpointsByApp(appID uuid.UUID, page, pageSize int) ([]models.WebhookEndpoint, int64, error) {
	var endpoints []models.WebhookEndpoint
	var total int64

	query := r.db.Model(&models.WebhookEndpoint{}).Where("app_id = ? AND deleted_at IS NULL", appID)
	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	offset := (page - 1) * pageSize
	if err := query.Order("created_at DESC").Offset(offset).Limit(pageSize).Find(&endpoints).Error; err != nil {
		return nil, 0, err
	}
	return endpoints, total, nil
}

// ListAllEndpoints returns all non-deleted webhook endpoints (admin use).
func (r *Repository) ListAllEndpoints(page, pageSize int) ([]models.WebhookEndpoint, int64, error) {
	var endpoints []models.WebhookEndpoint
	var total int64

	query := r.db.Model(&models.WebhookEndpoint{}).Where("deleted_at IS NULL")
	if err := query.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	offset := (page - 1) * pageSize
	if err := query.Order("created_at DESC").Offset(offset).Limit(pageSize).Find(&endpoints).Error; err != nil {
		return nil, 0, err
	}
	return endpoints, total, nil
}

// GetActiveEndpointsForEvent returns all active (non-deleted, is_active=true) endpoints
// for a given appID and eventType. Used by the dispatch path.
func (r *Repository) GetActiveEndpointsForEvent(appID uuid.UUID, eventType string) ([]models.WebhookEndpoint, error) {
	var endpoints []models.WebhookEndpoint
	if err := r.db.Where("app_id = ? AND event_type = ? AND is_active = true AND deleted_at IS NULL", appID, eventType).
		Find(&endpoints).Error; err != nil {
		return nil, err
	}
	return endpoints, nil
}

// UpdateEndpointActive sets the is_active flag on an endpoint.
func (r *Repository) UpdateEndpointActive(id uuid.UUID, isActive bool) error {
	return r.db.Model(&models.WebhookEndpoint{}).Where("id = ?", id).Update("is_active", isActive).Error
}

// SoftDeleteEndpoint sets deleted_at on an endpoint.
func (r *Repository) SoftDeleteEndpoint(id uuid.UUID) error {
	now := time.Now().UTC()
	return r.db.Model(&models.WebhookEndpoint{}).Where("id = ?", id).Update("deleted_at", now).Error
}

// ListEndpointsWithPlaintextSecret returns every endpoint whose signing secret has not
// been migrated to encrypted storage yet. Soft-deleted rows are included on purpose: a
// backup of the table must not leak their secrets either.
func (r *Repository) ListEndpointsWithPlaintextSecret() ([]models.WebhookEndpoint, error) {
	var endpoints []models.WebhookEndpoint
	err := r.db.
		Where("secret <> '' AND (secret_enc IS NULL OR length(secret_enc) = 0)").
		Find(&endpoints).Error
	return endpoints, err
}

// CountPlaintextEndpoints returns how many endpoints still store a legacy plaintext secret.
func (r *Repository) CountPlaintextEndpoints() (int64, error) {
	var total int64
	err := r.db.Model(&models.WebhookEndpoint{}).
		Where("secret <> '' AND (secret_enc IS NULL OR length(secret_enc) = 0)").
		Count(&total).Error
	return total, err
}

// CountEncryptedEndpoints returns how many endpoints already store an encrypted secret.
func (r *Repository) CountEncryptedEndpoints() (int64, error) {
	var total int64
	err := r.db.Model(&models.WebhookEndpoint{}).
		Where("secret_enc IS NOT NULL AND length(secret_enc) > 0").
		Count(&total).Error
	return total, err
}

// SetEndpointSecret stores the encrypted secret and clears the legacy plaintext column
// in the same statement, so a row is never left with both representations.
func (r *Repository) SetEndpointSecret(id uuid.UUID, encrypted []byte, keyVersion int16) error {
	return r.db.Model(&models.WebhookEndpoint{}).
		Where("id = ?", id).
		Updates(map[string]interface{}{
			"secret_enc":         encrypted,
			"secret_key_version": keyVersion,
			"secret":             "",
		}).Error
}

// ============================================================================
// Delivery operations
// ============================================================================

// CreateDelivery persists a delivery record.
func (r *Repository) CreateDelivery(d *models.WebhookDelivery) error {
	return r.db.Create(d).Error
}

// GetDeliveryByID returns a single delivery attempt by primary key.
func (r *Repository) GetDeliveryByID(id uuid.UUID) (*models.WebhookDelivery, error) {
	var delivery models.WebhookDelivery
	if err := r.db.First(&delivery, "id = ?", id).Error; err != nil {
		return nil, err
	}
	return &delivery, nil
}

// ListDeliveries returns delivery attempts matching the filter, newest first.
func (r *Repository) ListDeliveries(filter DeliveryFilter, page, pageSize int) ([]models.WebhookDelivery, int64, error) {
	var deliveries []models.WebhookDelivery
	var total int64

	countQuery := filter.apply(r.db.Model(&models.WebhookDelivery{}))
	if err := countQuery.Count(&total).Error; err != nil {
		return nil, 0, err
	}

	offset := (page - 1) * pageSize
	dataQuery := filter.apply(r.db.Model(&models.WebhookDelivery{}))
	if err := dataQuery.Order("created_at DESC").Offset(offset).Limit(pageSize).Find(&deliveries).Error; err != nil {
		return nil, 0, err
	}

	return deliveries, total, nil
}

// ListTerminalFailures returns failed attempts that will not run again: dead letters
// and failures that never got a retry scheduled. Only finished (state = done) rows
// qualify — an attempt that is still queued or in flight is not a terminal failure,
// even though its scheduling columns may momentarily look like one. Results are
// newest first so the caller can keep the latest payload for each event.
func (r *Repository) ListTerminalFailures(endpointID uuid.UUID, limit int) ([]models.WebhookDelivery, error) {
	var deliveries []models.WebhookDelivery
	if err := r.db.
		Where("endpoint_id = ? AND state = ? AND success = ? AND (dead_letter = ? OR next_retry_at IS NULL)",
			endpointID, models.DeliveryStateDone, false, true).
		Order("created_at DESC").
		Limit(limit).
		Find(&deliveries).Error; err != nil {
		return nil, err
	}
	return deliveries, nil
}

// CountTerminalFailures counts the attempts that will not run again for an endpoint.
func (r *Repository) CountTerminalFailures(endpointID uuid.UUID) (int64, error) {
	var total int64
	err := r.db.Model(&models.WebhookDelivery{}).
		Where("endpoint_id = ? AND state = ? AND success = ? AND (dead_letter = ? OR next_retry_at IS NULL)",
			endpointID, models.DeliveryStateDone, false, true).
		Count(&total).Error
	return total, err
}

// CreateActivityLog persists an audit trail entry.
func (r *Repository) CreateActivityLog(entry *models.ActivityLog) error {
	return r.db.Create(entry).Error
}

// GetPendingRetries returns all delivery records where next_retry_at <= now and success = false.
// Used by the background retry worker.
func (r *Repository) GetPendingRetries(now time.Time, limit int) ([]models.WebhookDelivery, error) {
	var deliveries []models.WebhookDelivery
	if err := r.db.
		Where("success = false AND next_retry_at IS NOT NULL AND next_retry_at <= ?", now).
		Order("next_retry_at ASC").
		Limit(limit).
		Find(&deliveries).Error; err != nil {
		return nil, err
	}
	return deliveries, nil
}

// ClearRetrySchedule nullifies next_retry_at (used after all retries exhausted or on success).
func (r *Repository) ClearRetrySchedule(id uuid.UUID) error {
	return r.db.Model(&models.WebhookDelivery{}).Where("id = ?", id).Update("next_retry_at", nil).Error
}

// ============================================================================
// Concurrency-safe queue / claim primitives
//
// Every hand-off between the manual redelivery entry point and the background
// retry worker is a single conditional transition or a short transaction around
// one. Together with the partial unique index
// (uq_webhook_open_derived_source) they guarantee that a source event produces
// at most one in-flight derived attempt even when requests race across
// processes.
// ============================================================================

// supportsRowLock reports whether the dialect accepts SELECT ... FOR UPDATE.
// PostgreSQL and MySQL do; the SQLite driver used by local integration checks
// does not, and SQLite serializes writes itself.
func supportsRowLock(db *gorm.DB) bool {
	switch db.Dialector.Name() {
	case "postgres", "mysql":
		return true
	default:
		return false
	}
}

// ListDueRetryParents returns finished failed attempts whose backoff schedule
// has elapsed and which are allowed to advance to another attempt. Dead
// letters are excluded, so an exhausted budget is never picked up again.
func (r *Repository) ListDueRetryParents(now time.Time, limit int) ([]models.WebhookDelivery, error) {
	var deliveries []models.WebhookDelivery
	err := r.db.
		Where("state = ? AND success = ? AND dead_letter = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?",
			models.DeliveryStateDone, false, false, now).
		Order("next_retry_at ASC").
		Limit(limit).
		Find(&deliveries).Error
	return deliveries, err
}

// ListDueQueued returns persisted queued attempts whose send time has arrived.
func (r *Repository) ListDueQueued(now time.Time, limit int) ([]models.WebhookDelivery, error) {
	var deliveries []models.WebhookDelivery
	err := r.db.
		Where("state = ? AND dead_letter = ? AND next_retry_at IS NOT NULL AND next_retry_at <= ?",
			models.DeliveryStateQueued, false, now).
		Order("next_retry_at ASC").
		Limit(limit).
		Find(&deliveries).Error
	return deliveries, err
}

// ClaimQueuedForSend atomically moves a queued row to sending and clears its
// schedule. It returns true only for the caller that won the transition; all
// other callers get false and must not send.
func (r *Repository) ClaimQueuedForSend(id uuid.UUID) (bool, error) {
	res := r.db.Model(&models.WebhookDelivery{}).
		Where("id = ? AND state = ?", id, models.DeliveryStateQueued).
		Updates(map[string]interface{}{
			"state":         models.DeliveryStateSending,
			"next_retry_at": nil,
		})
	if res.Error != nil {
		return false, res.Error
	}
	return res.RowsAffected == 1, nil
}

// CompleteSend stores the outcome of a claimed send. The update only applies
// while the row is still in the sending state, so a stale sender can never
// overwrite a row that was re-queued after a crash.
func (r *Repository) CompleteSend(d *models.WebhookDelivery) (bool, error) {
	updates := map[string]interface{}{
		"state":         models.DeliveryStateDone,
		"status_code":   d.StatusCode,
		"response_body": d.ResponseBody,
		"latency_ms":    d.LatencyMs,
		"success":       d.Success,
		"error_message": d.ErrorMessage,
		"dead_letter":   d.DeadLetter,
	}
	if d.NextRetryAt != nil {
		updates["next_retry_at"] = *d.NextRetryAt
	} else {
		updates["next_retry_at"] = nil
	}
	res := r.db.Model(&models.WebhookDelivery{}).
		Where("id = ? AND state = ?", d.ID, models.DeliveryStateSending).
		Updates(updates)
	if res.Error != nil {
		return false, res.Error
	}
	return res.RowsAffected == 1, nil
}

// ResetSendingToQueued re-queues rows claimed by a sender that never completed
// (a process stopped mid-delivery). Runs once at startup so a restart neither
// loses nor duplicates queued work. At-least-once delivery applies: a send that
// completed but whose outcome write was lost may be repeated, which is the
// standard webhook delivery guarantee.
func (r *Repository) ResetSendingToQueued(now time.Time) (int64, error) {
	res := r.db.Model(&models.WebhookDelivery{}).
		Where("state = ?", models.DeliveryStateSending).
		Updates(map[string]interface{}{
			"state":         models.DeliveryStateQueued,
			"next_retry_at": now,
		})
	return res.RowsAffected, res.Error
}

// AbandonDelivery terminates a delivery that can no longer make progress
// (endpoint disabled/deleted). The row becomes a terminal failure without a
// schedule, so the worker stops polling it and "retry all failed" can still
// replay it after the endpoint is restored.
func (r *Repository) AbandonDelivery(id uuid.UUID, reason string) error {
	return r.db.Model(&models.WebhookDelivery{}).
		Where("id = ?", id).
		Updates(map[string]interface{}{
			"state":         models.DeliveryStateDone,
			"next_retry_at": nil,
			"error_message": reason,
		}).Error
}

// FindOpenDerivedAttempt returns the newest attempt derived from sourceID that
// still has delivery work ahead: a queued/sending child, or a done child whose
// automatic retry chain still has a schedule. It returns (nil, nil) when no
// such row exists.
func (r *Repository) FindOpenDerivedAttempt(sourceID uuid.UUID) (*models.WebhookDelivery, error) {
	var d models.WebhookDelivery
	err := r.db.
		Where("source_delivery_id = ? AND (state IN ? OR (state = ? AND success = ? AND next_retry_at IS NOT NULL))",
			sourceID,
			[]string{models.DeliveryStateQueued, models.DeliveryStateSending},
			models.DeliveryStateDone, false).
		Order("created_at DESC").
		Limit(1).
		Find(&d).Error
	if err != nil {
		return nil, err
	}
	if d.ID == uuid.Nil {
		return nil, nil
	}
	return &d, nil
}

// QueueManualRedelivery idempotently queues a manual replay for a source
// delivery. The check-and-insert runs in one transaction that locks the source
// row on PostgreSQL/MySQL, so concurrent triggers for the same source serialize:
// the first queues a fresh attempt, the rest observe the open derived attempt
// and receive it with alreadyQueued = true. Any pending automatic retry
// schedule on the source is claimed (cleared) in the same transaction, so the
// retry worker's conditional spawn misses the row.
//
// buildAttempt is invoked only when a new row is actually needed.
func (r *Repository) QueueManualRedelivery(sourceID uuid.UUID, buildAttempt func() *models.WebhookDelivery) (attempt *models.WebhookDelivery, alreadyQueued bool, err error) {
	err = r.db.Transaction(func(tx *gorm.DB) error {
		var source models.WebhookDelivery
		q := tx
		if supportsRowLock(tx) {
			q = q.Clauses(clause.Locking{Strength: "UPDATE"})
		}
		if lockErr := q.First(&source, "id = ?", sourceID).Error; lockErr != nil {
			return lockErr
		}

		existing, findErr := r.findOpenDerivedAttemptTx(tx, sourceID)
		if findErr != nil {
			return findErr
		}
		if existing != nil {
			attempt = existing
			alreadyQueued = true
			return nil
		}

		// Supersede a pending automatic retry on the source. The conditional
		// update also takes the source row lock on dialects that support it,
		// which serializes this transaction against SpawnRetryAttempt.
		if clearErr := tx.Model(&models.WebhookDelivery{}).
			Where("id = ? AND next_retry_at IS NOT NULL", sourceID).
			Update("next_retry_at", nil).Error; clearErr != nil {
			return clearErr
		}

		fresh := buildAttempt()
		if createErr := tx.Create(fresh).Error; createErr != nil {
			return createErr
		}
		attempt = fresh
		return nil
	})
	return attempt, alreadyQueued, err
}

func (r *Repository) findOpenDerivedAttemptTx(tx *gorm.DB, sourceID uuid.UUID) (*models.WebhookDelivery, error) {
	var d models.WebhookDelivery
	err := tx.
		Where("source_delivery_id = ? AND (state IN ? OR (state = ? AND success = ? AND next_retry_at IS NOT NULL))",
			sourceID,
			[]string{models.DeliveryStateQueued, models.DeliveryStateSending},
			models.DeliveryStateDone, false).
		Order("created_at DESC").
		Limit(1).
		Find(&d).Error
	if err != nil {
		return nil, err
	}
	if d.ID == uuid.Nil {
		return nil, nil
	}
	return &d, nil
}

// SpawnRetryAttempt claims the retry schedule of a finished failure and inserts
// the next attempt as a queued row in one transaction. It returns false when
// another party (a manual redelivery or a competing poll) already claimed the
// schedule: in that case no row is inserted and the caller must not send.
func (r *Repository) SpawnRetryAttempt(sourceID uuid.UUID, next *models.WebhookDelivery) (bool, error) {
	spawned := false
	err := r.db.Transaction(func(tx *gorm.DB) error {
		res := tx.Model(&models.WebhookDelivery{}).
			Where("id = ? AND state = ? AND success = ? AND next_retry_at IS NOT NULL",
				sourceID, models.DeliveryStateDone, false).
			Update("next_retry_at", nil)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return nil // schedule already claimed elsewhere
		}
		if err := tx.Create(next).Error; err != nil {
			return err
		}
		spawned = true
		return nil
	})
	return spawned, err
}

// CreateActivityLogs persists several audit entries in one statement so a bulk
// redelivery with many events stays within its latency budget.
func (r *Repository) CreateActivityLogs(entries []*models.ActivityLog) error {
	if len(entries) == 0 {
		return nil
	}
	return r.db.Create(&entries).Error
}
