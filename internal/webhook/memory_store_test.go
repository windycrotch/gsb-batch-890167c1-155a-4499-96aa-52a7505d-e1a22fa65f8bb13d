package webhook

import (
	"sync"
	"time"

	"github.com/gjovanovicst/auth_api/pkg/models"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

// memoryStore is a concurrency-safe in-memory implementation of deliveryStore
// used by the acceptance probes. Its methods honour the same atomic
// compare-and-set / conditional-claim contracts as the GORM repository:
// QueueManualRedelivery and SpawnRetryAttempt are serialised as whole
// transactions, and ClaimQueuedForSend/CompleteSend are state CAS operations.
// That lets the named probes exercise the real Service arbitration under real
// goroutine contention without an external database. The SQL primitives are
// additionally verified against a real database in the maintainer's own
// integration checks.
type memoryStore struct {
	mu          sync.Mutex
	endpoints   map[uuid.UUID]*models.WebhookEndpoint
	deliveries  map[uuid.UUID]*models.WebhookDelivery
	logs        []models.ActivityLog
	activityIDs map[uuid.UUID]struct{}
}

func newMemoryStore() *memoryStore {
	return &memoryStore{
		endpoints:   make(map[uuid.UUID]*models.WebhookEndpoint),
		deliveries:  make(map[uuid.UUID]*models.WebhookDelivery),
		activityIDs: make(map[uuid.UUID]struct{}),
	}
}

func cloneEndpoint(ep *models.WebhookEndpoint) models.WebhookEndpoint {
	if ep == nil {
		return models.WebhookEndpoint{}
	}
	cp := *ep
	if ep.DeletedAt != nil {
		t := *ep.DeletedAt
		cp.DeletedAt = &t
	}
	if ep.SecretEnc != nil {
		cp.SecretEnc = append([]byte(nil), ep.SecretEnc...)
	}
	return cp
}

func cloneDelivery(d *models.WebhookDelivery) models.WebhookDelivery {
	if d == nil {
		return models.WebhookDelivery{}
	}
	cp := *d
	if d.NextRetryAt != nil {
		t := *d.NextRetryAt
		cp.NextRetryAt = &t
	}
	if d.SourceDeliveryID != nil {
		id := *d.SourceDeliveryID
		cp.SourceDeliveryID = &id
	}
	if d.ResponseBody != "" {
		cp.ResponseBody = d.ResponseBody
	}
	return cp
}

// ---- endpoint operations ---------------------------------------------------

func (m *memoryStore) CreateEndpoint(ep *models.WebhookEndpoint) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := cloneEndpoint(ep)
	m.endpoints[ep.ID] = &cp
	return nil
}

func (m *memoryStore) GetEndpointByID(id uuid.UUID) (*models.WebhookEndpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ep, ok := m.endpoints[id]
	if !ok || ep.DeletedAt != nil {
		// Mirror the repository's `deleted_at IS NULL` filter.
		return nil, gorm.ErrRecordNotFound
	}
	cp := cloneEndpoint(ep)
	return &cp, nil
}

func (m *memoryStore) ListEndpointsByApp(appID uuid.UUID, page, pageSize int) ([]models.WebhookEndpoint, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []models.WebhookEndpoint
	for _, ep := range m.endpoints {
		if ep.AppID == appID && ep.DeletedAt == nil {
			out = append(out, cloneEndpoint(ep))
		}
	}
	return out, int64(len(out)), nil
}

func (m *memoryStore) ListAllEndpoints(page, pageSize int) ([]models.WebhookEndpoint, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []models.WebhookEndpoint
	for _, ep := range m.endpoints {
		if ep.DeletedAt == nil {
			out = append(out, cloneEndpoint(ep))
		}
	}
	return out, int64(len(out)), nil
}

func (m *memoryStore) UpdateEndpointActive(id uuid.UUID, isActive bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ep, ok := m.endpoints[id]
	if !ok {
		return gorm.ErrRecordNotFound
	}
	ep.IsActive = isActive
	return nil
}

func (m *memoryStore) SoftDeleteEndpoint(id uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ep, ok := m.endpoints[id]
	if !ok {
		return gorm.ErrRecordNotFound
	}
	now := time.Now().UTC()
	ep.DeletedAt = &now
	return nil
}

func (m *memoryStore) ListEndpointsWithPlaintextSecret() ([]models.WebhookEndpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []models.WebhookEndpoint
	for _, ep := range m.endpoints {
		if ep.Secret != "" && (len(ep.SecretEnc) == 0) {
			out = append(out, cloneEndpoint(ep))
		}
	}
	return out, nil
}

func (m *memoryStore) CountPlaintextEndpoints() (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, ep := range m.endpoints {
		if ep.Secret != "" && len(ep.SecretEnc) == 0 {
			n++
		}
	}
	return n, nil
}

func (m *memoryStore) CountEncryptedEndpoints() (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, ep := range m.endpoints {
		if len(ep.SecretEnc) > 0 {
			n++
		}
	}
	return n, nil
}

func (m *memoryStore) SetEndpointSecret(id uuid.UUID, encrypted []byte, keyVersion int16) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	ep, ok := m.endpoints[id]
	if !ok {
		return gorm.ErrRecordNotFound
	}
	ep.SecretEnc = append([]byte(nil), encrypted...)
	ep.SecretKeyVersion = keyVersion
	ep.Secret = ""
	return nil
}

func (m *memoryStore) GetActiveEndpointsForEvent(appID uuid.UUID, eventType string) ([]models.WebhookEndpoint, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []models.WebhookEndpoint
	for _, ep := range m.endpoints {
		if ep.AppID == appID && ep.EventType == eventType && ep.IsActive && ep.DeletedAt == nil {
			out = append(out, cloneEndpoint(ep))
		}
	}
	return out, nil
}

// ---- delivery operations ---------------------------------------------------

func (m *memoryStore) CreateDelivery(d *models.WebhookDelivery) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d.ID == uuid.Nil {
		d.ID = uuid.New()
	}
	cp := cloneDelivery(d)
	m.deliveries[d.ID] = &cp
	return nil
}

func (m *memoryStore) GetDeliveryByID(id uuid.UUID) (*models.WebhookDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.deliveries[id]
	if !ok {
		return nil, gorm.ErrRecordNotFound
	}
	cp := cloneDelivery(d)
	return &cp, nil
}

func (m *memoryStore) ListDeliveries(_ DeliveryFilter, _, _ int) ([]models.WebhookDelivery, int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]models.WebhookDelivery, 0, len(m.deliveries))
	for _, d := range m.deliveries {
		out = append(out, cloneDelivery(d))
	}
	return out, int64(len(out)), nil
}

func isTerminalFailure(d *models.WebhookDelivery) bool {
	return d.State == models.DeliveryStateDone && !d.Success &&
		(d.DeadLetter || d.NextRetryAt == nil)
}

func (m *memoryStore) ListTerminalFailures(endpointID uuid.UUID, limit int) ([]models.WebhookDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []models.WebhookDelivery
	for _, d := range m.deliveries {
		if d.EndpointID == endpointID && isTerminalFailure(d) {
			out = append(out, cloneDelivery(d))
		}
	}
	// newest first by CreatedAt, tie-break on ID for determinism.
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j].CreatedAt.After(out[i].CreatedAt) ||
				(out[j].CreatedAt.Equal(out[i].CreatedAt) && out[j].ID.String() > out[i].ID.String()) {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *memoryStore) CountTerminalFailures(endpointID uuid.UUID) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, d := range m.deliveries {
		if d.EndpointID == endpointID && isTerminalFailure(d) {
			n++
		}
	}
	return n, nil
}

func (m *memoryStore) CreateActivityLog(entry *models.ActivityLog) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry.ID == uuid.Nil {
		entry.ID = uuid.New()
	}
	m.logs = append(m.logs, *entry)
	m.activityIDs[entry.ID] = struct{}{}
	return nil
}

func (m *memoryStore) CreateActivityLogs(entries []*models.ActivityLog) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range entries {
		if e.ID == uuid.Nil {
			e.ID = uuid.New()
		}
		m.logs = append(m.logs, *e)
		m.activityIDs[e.ID] = struct{}{}
	}
	return nil
}

// ---- queue / claim primitives (atomic, mirroring the SQL statements) --------

func openDerived(d *models.WebhookDelivery, sourceID uuid.UUID) bool {
	if d.SourceDeliveryID == nil || *d.SourceDeliveryID != sourceID {
		return false
	}
	if d.State == models.DeliveryStateQueued || d.State == models.DeliveryStateSending {
		return true
	}
	return d.State == models.DeliveryStateDone && !d.Success && d.NextRetryAt != nil
}

func (m *memoryStore) FindOpenDerivedAttempt(sourceID uuid.UUID) (*models.WebhookDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var best *models.WebhookDelivery
	for _, d := range m.deliveries {
		if openDerived(d, sourceID) {
			if best == nil || d.CreatedAt.After(best.CreatedAt) {
				cp := cloneDelivery(d)
				best = &cp
			}
		}
	}
	return best, nil
}

func (m *memoryStore) QueueManualRedelivery(sourceID uuid.UUID, buildAttempt func() *models.WebhookDelivery) (*models.WebhookDelivery, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	source, ok := m.deliveries[sourceID]
	if !ok {
		return nil, false, gorm.ErrRecordNotFound
	}
	for _, d := range m.deliveries {
		if openDerived(d, sourceID) {
			cp := cloneDelivery(d)
			return &cp, true, nil
		}
	}
	// Claim any pending automatic schedule on the source.
	source.NextRetryAt = nil

	fresh := buildAttempt()
	if fresh.ID == uuid.Nil {
		fresh.ID = uuid.New()
	}
	cp := cloneDelivery(fresh)
	m.deliveries[fresh.ID] = &cp
	out := cloneDelivery(&cp)
	return &out, false, nil
}

func (m *memoryStore) SpawnRetryAttempt(sourceID uuid.UUID, next *models.WebhookDelivery) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	source, ok := m.deliveries[sourceID]
	if !ok {
		return false, gorm.ErrRecordNotFound
	}
	if source.State != models.DeliveryStateDone || source.Success || source.NextRetryAt == nil {
		return false, nil
	}
	source.NextRetryAt = nil
	if next.ID == uuid.Nil {
		next.ID = uuid.New()
	}
	cp := cloneDelivery(next)
	m.deliveries[next.ID] = &cp
	return true, nil
}

func (m *memoryStore) ListDueRetryParents(now time.Time, limit int) ([]models.WebhookDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []models.WebhookDelivery
	for _, d := range m.deliveries {
		if d.State == models.DeliveryStateDone && !d.Success && !d.DeadLetter &&
			d.NextRetryAt != nil && !d.NextRetryAt.After(now) {
			out = append(out, cloneDelivery(d))
		}
	}
	sortDeliveriesByDue(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *memoryStore) ListDueQueued(now time.Time, limit int) ([]models.WebhookDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []models.WebhookDelivery
	for _, d := range m.deliveries {
		if d.State == models.DeliveryStateQueued && !d.DeadLetter &&
			d.NextRetryAt != nil && !d.NextRetryAt.After(now) {
			out = append(out, cloneDelivery(d))
		}
	}
	sortDeliveriesByDue(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func sortDeliveriesByDue(out []models.WebhookDelivery) {
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			ti, tj := out[i].NextRetryAt, out[j].NextRetryAt
			if ti != nil && tj != nil && tj.Before(*ti) {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
}

func (m *memoryStore) ClaimQueuedForSend(id uuid.UUID) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.deliveries[id]
	if !ok {
		return false, gorm.ErrRecordNotFound
	}
	if d.State != models.DeliveryStateQueued {
		return false, nil
	}
	d.State = models.DeliveryStateSending
	d.NextRetryAt = nil
	return true, nil
}

func (m *memoryStore) CompleteSend(d *models.WebhookDelivery) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	stored, ok := m.deliveries[d.ID]
	if !ok {
		return false, gorm.ErrRecordNotFound
	}
	if stored.State != models.DeliveryStateSending {
		return false, nil
	}
	stored.State = models.DeliveryStateDone
	stored.StatusCode = d.StatusCode
	stored.ResponseBody = d.ResponseBody
	stored.LatencyMs = d.LatencyMs
	stored.Success = d.Success
	stored.ErrorMessage = d.ErrorMessage
	stored.DeadLetter = d.DeadLetter
	if d.NextRetryAt != nil {
		t := *d.NextRetryAt
		stored.NextRetryAt = &t
	} else {
		stored.NextRetryAt = nil
	}
	return true, nil
}

func (m *memoryStore) ResetSendingToQueued(now time.Time) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for _, d := range m.deliveries {
		if d.State == models.DeliveryStateSending {
			d.State = models.DeliveryStateQueued
			t := now
			d.NextRetryAt = &t
			n++
		}
	}
	return n, nil
}

func (m *memoryStore) AbandonDelivery(id uuid.UUID, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.deliveries[id]
	if !ok {
		return gorm.ErrRecordNotFound
	}
	d.State = models.DeliveryStateDone
	d.NextRetryAt = nil
	d.ErrorMessage = reason
	return nil
}

// ---- test observation helpers ----------------------------------------------

func (m *memoryStore) snapshot() []models.WebhookDelivery {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]models.WebhookDelivery, 0, len(m.deliveries))
	for _, d := range m.deliveries {
		out = append(out, cloneDelivery(d))
	}
	return out
}

func (m *memoryStore) get(id uuid.UUID) models.WebhookDelivery {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneDelivery(m.deliveries[id])
}

func (m *memoryStore) countByOrigin(origin string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, d := range m.deliveries {
		if d.Origin == origin {
			n++
		}
	}
	return n
}

func (m *memoryStore) countByState(state string, success bool) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, d := range m.deliveries {
		if d.State == state && d.Success == success {
			n++
		}
	}
	return n
}

func (m *memoryStore) childrenOf(sourceID uuid.UUID) []models.WebhookDelivery {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []models.WebhookDelivery
	for _, d := range m.deliveries {
		if d.SourceDeliveryID != nil && *d.SourceDeliveryID == sourceID {
			out = append(out, cloneDelivery(d))
		}
	}
	return out
}

func (m *memoryStore) setNextRetryAt(id uuid.UUID, at time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d, ok := m.deliveries[id]; ok {
		t := at
		d.NextRetryAt = &t
	}
}

func (m *memoryStore) markSending(id uuid.UUID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if d, ok := m.deliveries[id]; ok {
		d.State = models.DeliveryStateSending
		d.NextRetryAt = nil
	}
}

func (m *memoryStore) auditLogs() []models.ActivityLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]models.ActivityLog, len(m.logs))
	copy(out, m.logs)
	return out
}
