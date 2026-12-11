// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package delivery

import (
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/models"
)

// FailureNotice is a recorded user-facing failure prompt.
type FailureNotice struct {
	DeliveryID string    `json:"deliveryId"`
	Key        Key       `json:"key"`
	Title      string    `json:"title"`
	Detail     string    `json:"detail"`
	LastError  string    `json:"lastError"`
	NoticeID   string    `json:"noticeId"`
	CreatedAt  time.Time `json:"createdAt"`
	Internal   bool      `json:"internal"`
}

// PlanningFailureNotice records a failure to evaluate rules for a notification.
type PlanningFailureNotice struct {
	NotificationID string    `json:"notificationId"`
	Title          string    `json:"title"`
	Attempts       int       `json:"attempts"`
	LastError      string    `json:"lastError"`
	CreatedAt      time.Time `json:"createdAt"`
}

// RecordingFailureSink is an in-memory FailureSink that deduplicates failure
// notices by delivery id (mirroring the production idempotent notice insert).
// It is used by unit tests and the standalone verification sample.
type RecordingFailureSink struct {
	mu              sync.Mutex
	DeliveryNotices []FailureNotice
	PlanningNotices []PlanningFailureNotice
}

// NewRecordingFailureSink creates an empty recording sink.
func NewRecordingFailureSink() *RecordingFailureSink {
	return &RecordingFailureSink{}
}

// ReportDeliveryFailure implements FailureSink. It returns the same notice id
// for repeated reports of the same delivery, so a reconciler retry can never
// produce a second prompt for one delivery.
func (s *RecordingFailureSink) ReportDeliveryFailure(_ context.Context, d Delivery, lastError string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	noticeID := "failure-notice-" + d.ID
	for _, n := range s.DeliveryNotices {
		if n.DeliveryID == d.ID {
			return n.NoticeID, nil
		}
	}

	title := "Failed to forward notification \"" + d.Notification.Title + "\""
	detail := "Notification \"" + d.Notification.Title + "\" from " + d.Notification.Timestamp +
		" could not be forwarded to channel " + d.Key.ChannelID + " (" + string(d.ChannelType) +
		") for recipient " + d.Key.Target + " after " + strconv.Itoa(d.Attempts) + " attempts. Last error: " + lastError
	s.DeliveryNotices = append(s.DeliveryNotices, FailureNotice{
		DeliveryID: d.ID,
		Key:        d.Key,
		Title:      title,
		Detail:     detail,
		LastError:  lastError,
		NoticeID:   noticeID,
		CreatedAt:  time.Now().UTC(),
		Internal:   true,
	})
	return noticeID, nil
}

// ReportPlanningFailure implements FailureSink.
func (s *RecordingFailureSink) ReportPlanningFailure(_ context.Context, n models.Notification, attempts int, lastError string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.PlanningNotices = append(s.PlanningNotices, PlanningFailureNotice{
		NotificationID: n.Id,
		Title:          n.Title,
		Attempts:       attempts,
		LastError:      lastError,
		CreatedAt:      time.Now().UTC(),
	})
	return nil
}

// DeliveryNoticeCount returns the number of distinct delivery failure prompts.
func (s *RecordingFailureSink) DeliveryNoticeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.DeliveryNotices)
}

// Notices returns a copy of the recorded delivery failure notices.
func (s *RecordingFailureSink) Notices() []FailureNotice {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]FailureNotice, len(s.DeliveryNotices))
	copy(out, s.DeliveryNotices)
	return out
}

// WaitForCondition polls until cond() returns true or the timeout elapses. It
// is the standard synchronization helper for the asynchronous verification
// scenarios; the returned bool reports whether the condition was met.
func WaitForCondition(timeout, interval time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		if cond() {
			return true
		}
		if !time.Now().Before(deadline) {
			return cond()
		}
		<-ticker.C
	}
}

// WaitForStatus waits until every delivery has one of the wanted terminal
// statuses (or the timeout). It returns the final listing and whether the
// condition was reached.
func WaitForStatus(ctx context.Context, ledger Ledger, timeout, interval time.Duration, wanted ...Status) ([]Delivery, bool) {
	wantedSet := make(map[Status]bool, len(wanted))
	for _, st := range wanted {
		wantedSet[st] = true
	}
	var final []Delivery
	ok := WaitForCondition(timeout, interval, func() bool {
		deliveries, err := ledger.List(ctx)
		if err != nil {
			return false
		}
		final = deliveries
		if len(deliveries) == 0 {
			return false
		}
		for _, d := range deliveries {
			if !wantedSet[d.Status] {
				return false
			}
		}
		return true
	})
	return final, ok
}
