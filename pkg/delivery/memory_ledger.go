// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package delivery

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
)

// MemoryLedger is a concurrency-safe in-process Ledger implementation. It is
// used by unit tests and by services that do not configure a durable ledger
// (the production service wires the PostgreSQL adapter instead).
type MemoryLedger struct {
	mu      sync.Mutex
	records map[string]*Delivery

	// OnChange, if non-nil, is invoked after every successful mutating call
	// with the lock released. FileLedger uses it to persist snapshots.
	OnChange func()
}

// NewMemoryLedger creates an empty in-memory ledger.
func NewMemoryLedger() *MemoryLedger {
	return &MemoryLedger{records: make(map[string]*Delivery)}
}

func (l *MemoryLedger) changed() {
	if l.OnChange != nil {
		l.OnChange()
	}
}

// EnsureIntents implements Ledger.
func (l *MemoryLedger) EnsureIntents(_ context.Context, intents []Intent, maxAttempts int) error {
	l.mu.Lock()
	now := time.Now().UTC()
	for _, intent := range intents {
		key := intent.Key.String()
		if _, exists := l.records[key]; exists {
			continue
		}
		d := &Delivery{
			ID:             uuid.NewString(),
			Key:            intent.Key,
			IdempotencyKey: intent.Key.IdempotencyKey(),
			ChannelType:    intent.ChannelType,
			Notification:   intent.Notification,
			Status:         StatusPending,
			MaxAttempts:    maxAttempts,
			NextAttemptAt:  now,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		l.records[key] = d
	}
	l.mu.Unlock()
	l.changed()
	return nil
}

// ClaimDue implements Ledger.
func (l *MemoryLedger) ClaimDue(_ context.Context, now time.Time, limit int, leaseTTL time.Duration) ([]Delivery, error) {
	l.mu.Lock()
	claimed := claimDueLocked(l.records, now, limit, leaseTTL)
	l.mu.Unlock()
	if len(claimed) > 0 {
		l.changed()
	}
	return claimed, nil
}

// MarkSucceeded implements Ledger.
func (l *MemoryLedger) MarkSucceeded(_ context.Context, id, leaseToken string) error {
	l.mu.Lock()
	rec := l.findByIdLocked(id)
	if rec == nil {
		l.mu.Unlock()
		return ErrLeaseLost
	}
	err := markSucceededLocked(rec, leaseToken, time.Now().UTC())
	l.mu.Unlock()
	if err != nil {
		return err
	}
	l.changed()
	return nil
}

// MarkRetry implements Ledger.
func (l *MemoryLedger) MarkRetry(_ context.Context, id, leaseToken string, nextAttemptAt time.Time, lastError string) error {
	l.mu.Lock()
	rec := l.findByIdLocked(id)
	if rec == nil {
		l.mu.Unlock()
		return ErrLeaseLost
	}
	err := markRetryLocked(rec, leaseToken, nextAttemptAt, lastError, time.Now().UTC())
	l.mu.Unlock()
	if err != nil {
		return err
	}
	l.changed()
	return nil
}

// MarkFailed implements Ledger.
func (l *MemoryLedger) MarkFailed(_ context.Context, id, leaseToken, lastError string) (bool, error) {
	l.mu.Lock()
	rec := l.findByIdLocked(id)
	if rec == nil {
		l.mu.Unlock()
		return false, ErrLeaseLost
	}
	won, err := markFailedLocked(rec, leaseToken, lastError, time.Now().UTC())
	l.mu.Unlock()
	if err != nil {
		return false, err
	}
	l.changed()
	return won, nil
}

// MarkFailureReported implements Ledger.
func (l *MemoryLedger) MarkFailureReported(_ context.Context, id, noticeID string) error {
	l.mu.Lock()
	rec := l.findByIdLocked(id)
	if rec == nil {
		l.mu.Unlock()
		return ErrLeaseLost
	}
	rec.FailureReported = true
	rec.FailureNoticeID = noticeID
	rec.UpdatedAt = time.Now().UTC()
	l.mu.Unlock()
	l.changed()
	return nil
}

// ListUnreportedFailures implements Ledger.
func (l *MemoryLedger) ListUnreportedFailures(_ context.Context, limit int) ([]Delivery, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Delivery
	for _, rec := range l.records {
		if rec.Status == StatusFailed && !rec.FailureReported {
			out = append(out, cloneDelivery(rec))
		}
	}
	sortDeliveries(out)
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// RecoverExpiredLeases implements Ledger.
func (l *MemoryLedger) RecoverExpiredLeases(_ context.Context, now time.Time) (int, error) {
	l.mu.Lock()
	count := recoverExpiredLeasesLocked(l.records, now)
	l.mu.Unlock()
	if count > 0 {
		l.changed()
	}
	return count, nil
}

// Stats implements Ledger.
func (l *MemoryLedger) Stats(_ context.Context) (Stats, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return statsLocked(l.records, time.Now().UTC()), nil
}

// List implements Ledger.
func (l *MemoryLedger) List(_ context.Context) ([]Delivery, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]Delivery, 0, len(l.records))
	for _, rec := range l.records {
		out = append(out, cloneDelivery(rec))
	}
	sortDeliveries(out)
	return out, nil
}

// snapshot returns deep-ish copies of all records keyed by identity; used by
// FileLedger persistence. Callers must not hold l.mu.
func (l *MemoryLedger) snapshot() map[string]Delivery {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make(map[string]Delivery, len(l.records))
	for key, rec := range l.records {
		out[key] = cloneDelivery(rec)
	}
	return out
}

// replaceAll replaces all records (used when FileLedger loads its snapshot).
func (l *MemoryLedger) replaceAll(records map[string]Delivery) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = make(map[string]*Delivery, len(records))
	for key, d := range records {
		d := d
		l.records[key] = &d
	}
}

func (l *MemoryLedger) findByIdLocked(id string) *Delivery {
	for _, rec := range l.records {
		if rec.ID == id {
			return rec
		}
	}
	return nil
}

// ---- shared state-machine helpers (also used by FileLedger if needed) ----

func claimDueLocked(records map[string]*Delivery, now time.Time, limit int, leaseTTL time.Duration) []Delivery {
	var due []*Delivery
	for _, rec := range records {
		switch rec.Status {
		case StatusPending, StatusWaiting:
			if !rec.NextAttemptAt.After(now) {
				due = append(due, rec)
			}
		case StatusSending:
			if !rec.LeaseUntil.After(now) {
				due = append(due, rec)
			}
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if due[i].NextAttemptAt.Equal(due[j].NextAttemptAt) {
			return due[i].CreatedAt.Before(due[j].CreatedAt)
		}
		return due[i].NextAttemptAt.Before(due[j].NextAttemptAt)
	})
	if limit > 0 && len(due) > limit {
		due = due[:limit]
	}
	out := make([]Delivery, 0, len(due))
	for _, rec := range due {
		rec.Status = StatusSending
		rec.Attempts++
		rec.LeaseToken = uuid.NewString()
		rec.LeaseUntil = now.Add(leaseTTL)
		rec.UpdatedAt = now
		out = append(out, cloneDelivery(rec))
	}
	return out
}

func assertLeaseOwned(rec *Delivery, leaseToken string) error {
	if rec.Status != StatusSending || rec.LeaseToken != leaseToken {
		return ErrLeaseLost
	}
	return nil
}

func markSucceededLocked(rec *Delivery, leaseToken string, now time.Time) error {
	if err := assertLeaseOwned(rec, leaseToken); err != nil {
		return err
	}
	rec.Status = StatusSucceeded
	rec.LeaseToken = ""
	rec.LeaseUntil = time.Time{}
	rec.LastError = ""
	rec.UpdatedAt = now
	return nil
}

func markRetryLocked(rec *Delivery, leaseToken string, nextAttemptAt time.Time, lastError string, now time.Time) error {
	if err := assertLeaseOwned(rec, leaseToken); err != nil {
		return err
	}
	rec.Status = StatusWaiting
	rec.NextAttemptAt = nextAttemptAt
	rec.LastError = lastError
	rec.LeaseToken = ""
	rec.LeaseUntil = time.Time{}
	rec.UpdatedAt = now
	return nil
}

func markFailedLocked(rec *Delivery, leaseToken, lastError string, now time.Time) (bool, error) {
	if err := assertLeaseOwned(rec, leaseToken); err != nil {
		return false, err
	}
	rec.Status = StatusFailed
	rec.LastError = lastError
	rec.LeaseToken = ""
	rec.LeaseUntil = time.Time{}
	rec.UpdatedAt = now
	return true, nil
}

func recoverExpiredLeasesLocked(records map[string]*Delivery, now time.Time) int {
	count := 0
	for _, rec := range records {
		if rec.Status == StatusSending && !rec.LeaseUntil.After(now) {
			rec.Status = StatusWaiting
			rec.NextAttemptAt = now
			rec.LeaseToken = ""
			rec.LeaseUntil = time.Time{}
			rec.UpdatedAt = now
			count++
		}
	}
	return count
}

func statsLocked(records map[string]*Delivery, now time.Time) Stats {
	stats := Stats{ByStatus: make(map[Status]int)}
	var oldestDue *time.Time
	for _, rec := range records {
		stats.Total++
		stats.ByStatus[rec.Status]++
		if rec.Status == StatusFailed && !rec.FailureReported {
			stats.UnreportedFailures++
		}
		if (rec.Status == StatusPending || rec.Status == StatusWaiting) && !rec.NextAttemptAt.IsZero() {
			t := rec.NextAttemptAt
			if oldestDue == nil || t.Before(*oldestDue) {
				oldestDue = &t
			}
		}
	}
	if oldestDue != nil {
		age := now.Sub(*oldestDue)
		if age > 0 {
			stats.OldestPendingAge = age
		}
	}
	return stats
}

func sortDeliveries(out []Delivery) {
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
}

// cloneDelivery returns a value copy. Notification.CustomFields is a map and is
// shared; the engine never mutates payloads after persistence.
func cloneDelivery(d *Delivery) Delivery {
	cp := *d
	if d.Notification.CustomFields != nil {
		cp.Notification.CustomFields = make(map[string]any, len(d.Notification.CustomFields))
		for k, v := range d.Notification.CustomFields {
			cp.Notification.CustomFields[k] = v
		}
	}
	return cp
}
