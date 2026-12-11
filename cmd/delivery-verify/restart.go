// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/greenbone/opensight-golang-libraries/pkg/query"
	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/pkg/services/notificationservice"
)

const (
	deliveredLogFile     = "delivered.jsonl"
	notificationsLogFile = "notifications.jsonl"
	failureNoticesFile   = "failure-notices.jsonl"
	downRecipientsFile   = "down-recipients.json"
	channelStateFile     = "channel-state.json"
	phaseDoneFile        = "phase1.done"
)

type channelState struct {
	Healthy bool `json:"healthy"`
}

// ---- small filesystem helpers ----

func mkTempDir(pattern string) (string, error) {
	return os.MkdirTemp("", pattern)
}

func removeAll(dir string) { _ = os.RemoveAll(dir) }

func readJSONFile(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, v)
}

// appendJSONL appends one JSON-encoded record to a JSONL file.
func appendJSONL(path string, record any) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	_, err = f.Write(append(data, '\n'))
	return err
}

func readJSONL[T any](path string) ([]T, error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	defer func() { _ = f.Close() }()
	var out []T
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1024*1024), 10*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var record T
		if err := json.Unmarshal(line, &record); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		out = append(out, record)
	}
	return out, scanner.Err()
}

// ---- file-backed notification repository (also implements the idempotent
// failure-notice store asserted by the service failure sink) ----

type fileNotificationRepo struct {
	dir string
	mu  sync.Mutex

	failureDeliveryIDs map[string]models.Notification
}

func newFileNotificationRepo(dir string) (*fileNotificationRepo, error) {
	repo := &fileNotificationRepo{
		dir:                dir,
		failureDeliveryIDs: make(map[string]models.Notification),
	}
	notices, err := readJSONL[models.Notification](filepath.Join(dir, failureNoticesFile))
	if err != nil {
		return nil, err
	}
	for _, n := range notices {
		if id, ok := n.CustomFields["deliveryId"].(string); ok && id != "" {
			repo.failureDeliveryIDs[id] = n
		}
	}
	return repo, nil
}

// CreateNotification implements notificationservice.NotificationRepository.
func (r *fileNotificationRepo) CreateNotification(_ context.Context, n models.Notification) (models.Notification, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if n.Id == "" {
		n.Id = uuid.NewString()
	}
	if err := appendJSONL(filepath.Join(r.dir, notificationsLogFile), n); err != nil {
		return models.Notification{}, err
	}
	return n, nil
}

// ListNotifications is not needed by the delivery sample.
func (r *fileNotificationRepo) ListNotifications(
	_ context.Context,
	_ query.ResultSelector,
) ([]models.Notification, uint64, error) {
	return nil, 0, nil
}

// CreateDeliveryFailureNotification makes failure prompts idempotent per
// delivery id across reconciler retries and process restarts.
func (r *fileNotificationRepo) CreateDeliveryFailureNotification(
	_ context.Context,
	n models.Notification,
	deliveryID string,
) (models.Notification, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.failureDeliveryIDs[deliveryID]; ok {
		return existing, nil
	}
	if n.Id == "" {
		n.Id = uuid.NewString()
	}
	if n.CustomFields == nil {
		n.CustomFields = map[string]any{}
	}
	n.CustomFields["deliveryId"] = deliveryID
	if err := appendJSONL(filepath.Join(r.dir, failureNoticesFile), n); err != nil {
		return models.Notification{}, err
	}
	r.failureDeliveryIDs[deliveryID] = n
	return n, nil
}

// ---- file-backed deduplicating mail transport with a recipient gate ----

type deliveredRecord struct {
	IdempotencyKey string    `json:"idempotencyKey"`
	Recipient      string    `json:"recipient"`
	Subject        string    `json:"subject"`
	DeliveredAt    time.Time `json:"deliveredAt"`
	Process        string    `json:"process"`
}

type fileMail struct {
	dir     string
	process string

	mu        sync.Mutex
	delivered map[string]deliveredRecord
	down      map[string]bool
	healthy   bool
}

func newFileMail(dir, process string) (*fileMail, error) {
	m := &fileMail{
		dir:       dir,
		process:   process,
		delivered: make(map[string]deliveredRecord),
		down:      make(map[string]bool),
		healthy:   true, // default to healthy when no state file exists
	}
	records, err := readJSONL[deliveredRecord](filepath.Join(dir, deliveredLogFile))
	if err != nil {
		return nil, err
	}
	for _, rec := range records {
		m.delivered[rec.IdempotencyKey] = rec
	}
	if err := readJSONFile(filepath.Join(dir, downRecipientsFile), &m.down); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	var state channelState
	if err := readJSONFile(filepath.Join(dir, channelStateFile), &state); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	} else {
		m.healthy = state.Healthy
	}
	return m, nil
}

// setHealthy flips the global channel availability gate (used by phase2's
// --recover flag before the engine starts).
func (m *fileMail) setHealthy(healthy bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.healthy = healthy
}

// SendMail implements notificationservice.MailService (fallback).
func (m *fileMail) SendMail(
	ctx context.Context,
	_ models.NotificationChannel,
	recipient, subject, _ string,
) error {
	return m.SendMailWithIdempotency(ctx, models.NotificationChannel{}, recipient, subject, "", "")
}

// SendMailWithIdempotency is the key-aware entry used by the service adapter.
func (m *fileMail) SendMailWithIdempotency(
	_ context.Context,
	_ models.NotificationChannel,
	recipient, subject, _ string,
	idempotencyKey string,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if !m.healthy {
		return fmt.Errorf("%w: channel globally unavailable in phase %s", delivery.ErrChannelDown, m.process)
	}
	if m.down[recipient] {
		return fmt.Errorf("%w: recipient %s permanently unavailable", delivery.ErrChannelDown, recipient)
	}
	if idempotencyKey != "" {
		if _, ok := m.delivered[idempotencyKey]; ok {
			return nil // channel-side dedup of a retried/ambiguous delivery
		}
		rec := deliveredRecord{
			IdempotencyKey: idempotencyKey,
			Recipient:      recipient,
			Subject:        subject,
			DeliveredAt:    time.Now().UTC(),
			Process:        m.process,
		}
		if err := appendJSONL(filepath.Join(m.dir, deliveredLogFile), rec); err != nil {
			return err
		}
		m.delivered[idempotencyKey] = rec
	}
	return nil
}

// ---- phase commands ----

const (
	phaseOKCount     = 12
	phaseDoomedCount = 3
)

func phaseRecipient(title string) string { return "user-" + title + "@example.com" }

func phaseActions(n models.Notification) []models.Action {
	return []models.Action{{
		Channel:   models.ChannelReference{ID: deliveryverifyMailChannelID, Type: models.ChannelTypeMail},
		Recipient: phaseRecipient(n.Title),
	}}
}

const deliveryverifyMailChannelID = "mail-channel-1"

func parsePhaseFlags(args []string) (dataDir string, recover bool, err error) {
	fs := flag.NewFlagSet("phase", flag.ContinueOnError)
	dataDirFlag := fs.String("data-dir", "", "directory for the durable ledger and verification artifacts")
	recoverFlag := fs.Bool("recover", false, "phase2 only: mark the channel recovered before resuming")
	if err := fs.Parse(args); err != nil {
		return "", false, err
	}
	if *dataDirFlag == "" {
		return "", false, errors.New("--data-dir is required")
	}
	return *dataDirFlag, *recoverFlag, nil
}

func writeChannelState(dataDir string, healthy bool) error {
	data, _ := json.MarshalIndent(channelState{Healthy: healthy}, "", "  ")
	return os.WriteFile(filepath.Join(dataDir, channelStateFile), data, 0o644)
}

func runRestartPhase1(args []string) error {
	dataDir, _, err := parsePhaseFlags(args)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}

	// Phase 1 models a channel outage: the global gate is down for everyone.
	if err := writeChannelState(dataDir, false); err != nil {
		return err
	}

	// The doomed recipients stay unavailable even after the global recovery.
	down := map[string]bool{}
	for i := range phaseDoomedCount {
		down[phaseRecipient(fmt.Sprintf("doomed-%02d", i))] = true
	}
	downData, _ := json.MarshalIndent(down, "", "  ")
	if err := os.WriteFile(filepath.Join(dataDir, downRecipientsFile), downData, 0o644); err != nil {
		return err
	}

	ledger, err := delivery.NewFileLedger(dataDir)
	if err != nil {
		return err
	}
	repo, err := newFileNotificationRepo(dataDir)
	if err != nil {
		return err
	}
	mail, err := newFileMail(dataDir, "phase1")
	if err != nil {
		return err
	}

	// Phase 1 only needs to persist attempted deliveries and shut down. Use a
	// large attempt budget and calmer backoff so the short setup window can
	// never exhaust a delivery before the simulated restart; all convergence
	// decisions happen in phase 2.
	cfg := delivery.Config{}.WithFastTiming()
	cfg.MaxAttempts = 100
	cfg.PollInterval = 20 * time.Millisecond
	cfg.BaseDelay = 50 * time.Millisecond
	cfg.MaxDelay = 200 * time.Millisecond
	cfg.ReportInterval = 20 * time.Millisecond

	svc := notificationservice.NewNotificationService(
		repo,
		&phaseRuleService{},
		&phaseChannelService{},
		mail,
		nil, nil,
		notificationservice.WithDeliveryLedger(ledger),
		notificationservice.WithDeliveryConfig(cfg),
	)

	ctx := context.Background()
	for i := range phaseOKCount {
		n := phaseNotification(fmt.Sprintf("ok-%02d", i))
		if _, err := svc.CreateNotification(ctx, n); err != nil {
			return err
		}
	}
	for i := range phaseDoomedCount {
		n := phaseNotification(fmt.Sprintf("doomed-%02d", i))
		if _, err := svc.CreateNotification(ctx, n); err != nil {
			return err
		}
	}

	total := phaseOKCount + phaseDoomedCount
	if !delivery.WaitForCondition(8*time.Second, 5*time.Millisecond, func() bool {
		all, lErr := ledger.List(ctx)
		if lErr != nil || len(all) != total {
			return false
		}
		for _, d := range all {
			if d.Attempts < 1 {
				return false
			}
		}
		return true
	}) {
		return errors.New("phase1: backlog was not persisted and attempted in time")
	}

	// Exercise the same bounded graceful shutdown the service uses on SIGINT.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	shutdowner := svc.(notificationservice.Shutdowner)
	if err := shutdowner.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("phase1 shutdown: %w", err)
	}

	done := map[string]any{
		"phase":       1,
		"dataDir":     dataDir,
		"total":       total,
		"okCount":     phaseOKCount,
		"doomedCount": phaseDoomedCount,
		"finishedAt":  time.Now().UTC(),
	}
	doneData, _ := json.MarshalIndent(done, "", "  ")
	if err := os.WriteFile(filepath.Join(dataDir, phaseDoneFile), doneData, 0o644); err != nil {
		return err
	}
	fmt.Printf("phase1 complete: %d deliveries persisted in %s; graceful shutdown done\n", total, dataDir)
	return nil
}

func runRestartPhase2(args []string) error {
	dataDir, recoverChannel, err := parsePhaseFlags(args)
	if err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(dataDir, phaseDoneFile)); err != nil {
		return fmt.Errorf("phase1 marker missing in %s: %w (run restart-phase1 first)", dataDir, err)
	}

	// Simulate the channel recovering between the two processes. The doomed
	// recipient gate (down-recipients.json) remains in effect.
	if recoverChannel {
		if err := writeChannelState(dataDir, true); err != nil {
			return err
		}
	}

	ctx := context.Background()
	ledger, err := delivery.NewFileLedger(dataDir)
	if err != nil {
		return err
	}
	repo, err := newFileNotificationRepo(dataDir)
	if err != nil {
		return err
	}
	mail, err := newFileMail(dataDir, "phase2")
	if err != nil {
		return err
	}
	if recoverChannel {
		mail.setHealthy(true)
	}

	// Phase 2 uses a small total attempt threshold: the recovered group
	// succeeds on its first attempt, while the permanently-gated doomed group
	// reaches terminal failure (and its single notice) within tens of
	// milliseconds. The attempt counter is persisted across processes, so the
	// threshold is compared against the cumulative count from phase 1.
	cfg := delivery.Config{}.WithFastTiming()
	cfg.MaxAttempts = 4
	cfg.ReportInterval = 5 * time.Millisecond

	svc := notificationservice.NewNotificationService(
		repo,
		&phaseRuleService{},
		&phaseChannelService{},
		mail,
		nil, nil,
		notificationservice.WithDeliveryLedger(ledger),
		notificationservice.WithDeliveryConfig(cfg),
	)
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = svc.(notificationservice.Shutdowner).Shutdown(c)
	}()

	final, ok := delivery.WaitForStatus(ctx, ledger, 25*time.Second, 10*time.Millisecond,
		delivery.StatusSucceeded, delivery.StatusFailed)
	if !ok {
		return fmt.Errorf("phase2: ledger did not converge to terminal states: %v", statusMap(final))
	}

	// Wait for the failure-notice reporter to finish persisting prompts and
	// marking rows reported before the sample reads the notice artifacts.
	if !delivery.WaitForCondition(10*time.Second, 10*time.Millisecond, func() bool {
		stats, statsErr := ledger.Stats(ctx)
		return statsErr == nil && stats.UnreportedFailures == 0
	}) {
		return errors.New("phase2: failure notices were not fully reconciled in time")
	}

	delivered, err := readJSONL[deliveredRecord](filepath.Join(dataDir, deliveredLogFile))
	if err != nil {
		return err
	}
	notices, err := readJSONL[models.Notification](filepath.Join(dataDir, failureNoticesFile))
	if err != nil {
		return err
	}

	var succeeded, failed []delivery.Delivery
	for _, d := range final {
		switch d.Status {
		case delivery.StatusSucceeded:
			succeeded = append(succeeded, d)
		case delivery.StatusFailed:
			failed = append(failed, d)
		}
	}

	// Assertions with a structured report.
	r := &report{}
	r.ok(len(succeeded) == phaseOKCount, "phase2: %d recoverable deliveries succeeded (got %d)", phaseOKCount, len(succeeded))
	r.ok(len(failed) == phaseDoomedCount, "phase2: %d doomed deliveries failed terminally (got %d)", phaseDoomedCount, len(failed))

	keyDeliveries := map[string]int{}
	for _, rec := range delivered {
		keyDeliveries[rec.IdempotencyKey]++
	}
	once := true
	for key, count := range keyDeliveries {
		if count != 1 {
			once = false
			r.failf("delivered key %s appears %d times in delivered.log", key, count)
		}
	}
	r.ok(once, "phase2: every delivered idempotency key appears exactly once in delivered.log (%d physical messages)", len(delivered))
	r.ok(len(delivered) == phaseOKCount, "phase2: exactly %d physical deliveries for the recoverable group (got %d)", phaseOKCount, len(delivered))

	noticeDelivery := map[string]int{}
	for _, n := range notices {
		if id, ok := n.CustomFields["deliveryId"].(string); ok && id != "" {
			noticeDelivery[id]++
		}
	}
	r.ok(len(noticeDelivery) == phaseDoomedCount, "phase2: exactly %d distinct failure notices persisted (got %d)", phaseDoomedCount, len(noticeDelivery))
	noDupNotices := true
	for id, count := range noticeDelivery {
		if count != 1 {
			noDupNotices = false
			r.failf("failure notice for delivery %s recorded %d times", id, count)
		}
	}
	r.ok(noDupNotices, "phase2: no duplicated failure notices across restart/reconciliation")

	succeededIDs := map[string]bool{}
	for _, d := range succeeded {
		succeededIDs[d.ID] = true
	}
	noBoth := true
	for id := range noticeDelivery {
		if succeededIDs[id] {
			noBoth = false
		}
	}
	r.ok(noBoth, "phase2: no delivery is both succeeded and failure-noticed")

	reportJSON := map[string]any{
		"phase":                   2,
		"succeeded":               len(succeeded),
		"failed":                  len(failed),
		"physicalDeliveries":      len(delivered),
		"failureNotices":          len(notices),
		"duplicateDeliveryKeys":   countDuplicateKeys(keyDeliveries),
		"duplicateFailureNotices": countDuplicateNoticeCounts(noticeDelivery),
	}
	data, _ := json.MarshalIndent(reportJSON, "", "  ")
	fmt.Println(string(data))

	if len(r.failures) > 0 {
		return fmt.Errorf("phase2 assertions failed: %v", r.failures)
	}
	fmt.Printf("phase2 complete: restarted pipeline converged in %s\n", dataDir)
	return nil
}

func countDuplicateKeys(m map[string]int) int {
	n := 0
	for _, c := range m {
		if c > 1 {
			n++
		}
	}
	return n
}

func countDuplicateNoticeCounts(m map[string]int) int {
	return countDuplicateKeys(m)
}

func statusMap(ds []delivery.Delivery) map[delivery.Status]int {
	m := map[delivery.Status]int{}
	for _, d := range ds {
		m[d.Status]++
	}
	return m
}

func phaseNotification(title string) models.Notification {
	return models.Notification{
		Origin:      models.OriginInternalServiceName,
		OriginClass: "/verification/restart",
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Title:       title,
		Detail:      "restart verification notification " + title,
		Level:       notificationsLevelInfo,
	}
}

const notificationsLevelInfo = "info"

// phaseRuleService is the scripted RuleService for the restart sample.
type phaseRuleService struct{}

func (s *phaseRuleService) ProcessRules(_ context.Context, n models.Notification) ([]models.Action, error) {
	return phaseActions(n), nil
}

// phaseChannelService resolves the fixed mail channel.
type phaseChannelService struct{}

func (s *phaseChannelService) GetNotificationChannelByIdAndType(
	_ context.Context,
	_ string,
	_ models.ChannelType,
) (models.NotificationChannel, error) {
	sender := "alerting@example.com"
	domain := "mail.example.com"
	port := 587
	return models.NotificationChannel{
		Id:                 deliveryverifyMailChannelID,
		ChannelType:        models.ChannelTypeMail,
		ChannelName:        "Restart Verification Mail",
		SenderEmailAddress: &sender,
		Domain:             &domain,
		Port:               &port,
	}, nil
}

// compile-time assertions that the file repo satisfies the service interfaces.
var (
	_ notificationservice.NotificationRepository = (*fileNotificationRepo)(nil)
)
