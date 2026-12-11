// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package notificationservice_test

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/logs"
	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/test/deliveryverify"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() { _ = logs.SetupLogger("disabled") }

// percentile returns the q-th percentile (0..1) of durations using nearest-rank.
func percentile(durations []time.Duration, q float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := make([]time.Duration, len(durations))
	copy(sorted, durations)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * q)
	return sorted[idx]
}

func newServiceNotification(title string) models.Notification {
	return models.Notification{
		Origin:      "backend-service",
		OriginClass: "/test/verification",
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Title:       title,
		Detail:      "verification detail for " + title,
		Level:       "info",
	}
}

func statusSummary(deliveries []delivery.Delivery) map[delivery.Status]int {
	out := make(map[delivery.Status]int)
	for _, d := range deliveries {
		out[d.Status]++
	}
	return out
}

// TestServiceScenario_FailThenRecover_ExactlyOnce exercises the REAL
// NotificationService.CreateNotification -> engine -> ledger -> channel path
// with a channel that fails first and recovers, including a duplicated rule
// action for the same identity and an ambiguous acknowledgement.
func TestServiceScenario_FailThenRecover_ExactlyOnce(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	repo := deliveryverify.NewMemNotificationRepo()
	ledger := delivery.NewMemoryLedger()
	fakeChannel := delivery.NewFakeChannel() // starts down
	mail := deliveryverify.NewIdempotentMail(fakeChannel)
	cfg := delivery.Config{}.WithFastTiming()

	actionsFor := func(n models.Notification) []models.Action {
		actions := deliveryverify.MailActionFor(n)
		if n.OriginResourceID == "duplicate-same-delivery" {
			// Two overlapping rules emit the same identity.
			return []models.Action{actions[0], actions[0]}
		}
		return actions
	}

	svc := deliveryverify.BuildService(repo, ledger, cfg, mail, actionsFor)
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = deliveryverify.Shutdown(shutdownCtx, svc)
	})

	const n = 12
	for i := range n {
		notification := newServiceNotification(fmt.Sprintf("Service Alert %02d", i))
		if i == 0 {
			notification.OriginResourceID = "duplicate-same-delivery"
		}
		created, err := svc.CreateNotification(ctx, notification)
		require.NoError(t, err)
		require.NotEmpty(t, created.Id)
		if i == 0 {
			// Arm the ambiguous fault for this delivery's stable key now that the
			// stored notification id (and therefore the key) is known.
			key := delivery.Key{
				NotificationID: created.Id,
				ChannelID:      deliveryverify.MailChannel().Id,
				Target:         "user-" + created.Id + "@example.com",
			}
			fakeChannel.ArmAmbiguousFailure(key.IdempotencyKey())
		}
	}

	// Duplicate actions collapse to one ledger row per notification.
	require.True(t, delivery.WaitForCondition(5*time.Second, 5*time.Millisecond, func() bool {
		all, err := ledger.List(ctx)
		return err == nil && len(all) == n
	}), "expected %d unique ledger rows", n)

	// Let the outage produce failed attempts.
	require.True(t, delivery.WaitForCondition(3*time.Second, 5*time.Millisecond, func() bool {
		return fakeChannel.TotalPhysicalDeliveries() == 0 && len(fakeChannel.Attempts()) > 0
	}))

	fakeChannel.SetHealthy(true)

	final, ok := delivery.WaitForStatus(ctx, ledger, 10*time.Second, 10*time.Millisecond, delivery.StatusSucceeded)
	require.True(t, ok, "all deliveries succeeded: %v", statusSummary(final))
	require.Len(t, final, n)

	for _, d := range final {
		assert.Equal(t, 1, fakeChannel.DeliveryCount(d.IdempotencyKey),
			"exactly one physical success for %s", d.Key.String())
	}
	assert.Equal(t, n, fakeChannel.TotalPhysicalDeliveries())
	assert.Equal(t, 0, len(repo.InternalFailureNotices()), "no failure prompts on full recovery")
}

// TestServiceScenario_BacklogCreateLatency is the performance contract:
// while a large retry backlog is accumulated against a down channel, a
// concurrent burst of new CreateNotification calls must stay within
// P95 <= 300ms and P99 <= 800ms and must never lose or block ingestion.
func TestServiceScenario_BacklogCreateLatency(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	repo := deliveryverify.NewMemNotificationRepo()
	ledger := delivery.NewMemoryLedger()
	fakeChannel := delivery.NewFakeChannel() // stays down during the measurement
	mail := deliveryverify.NewIdempotentMail(fakeChannel)
	cfg := delivery.Config{}.WithFastTiming()
	cfg.MaxAttempts = 100 // keep backlog deliveries retrying, never terminal

	svc := deliveryverify.BuildService(repo, ledger, cfg, mail, deliveryverify.MailActionFor)
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = deliveryverify.Shutdown(shutdownCtx, svc)
	})

	// Build a substantial retry backlog through the real create path.
	const backlog = 800
	for i := range backlog {
		_, err := svc.CreateNotification(ctx, newServiceNotification(fmt.Sprintf("Backlog %04d", i)))
		require.NoError(t, err)
	}
	require.True(t, delivery.WaitForCondition(20*time.Second, 10*time.Millisecond, func() bool {
		all, err := ledger.List(ctx)
		if err != nil || len(all) < backlog {
			return false
		}
		for _, d := range all {
			if d.Attempts < 1 {
				return false
			}
		}
		return true
	}), "backlog must be durable and actively retrying")

	// Concurrent submission burst with latency measurement around the exact
	// CreateNotification API method used by the HTTP controller.
	const writers = 64
	const perWriter = 25
	const totalNew = writers * perWriter

	var (
		wg        sync.WaitGroup
		startBar  = make(chan struct{})
		latencies = make([]time.Duration, 0, totalNew)
		latMu     sync.Mutex
		errCount  int64
	)
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-startBar
			for j := range perWriter {
				n := newServiceNotification(fmt.Sprintf("Burst %02d-%03d", w, j))
				start := time.Now()
				_, err := svc.CreateNotification(ctx, n)
				elapsed := time.Since(start)
				latMu.Lock()
				latencies = append(latencies, elapsed)
				if err != nil {
					errCount++
				}
				latMu.Unlock()
			}
		}(w)
	}
	close(startBar)
	wg.Wait()

	require.Equal(t, int64(0), errCount, "no create may fail under backlog")
	require.Len(t, latencies, totalNew)

	p95 := percentile(latencies, 0.95)
	p99 := percentile(latencies, 0.99)
	max := percentile(latencies, 1.0)
	t.Logf("CreateNotification under retry backlog: n=%d p50=%v p95=%v p99=%v max=%v",
		len(latencies), percentile(latencies, 0.50), p95, p99, max)

	assert.LessOrEqual(t, p95, 300*time.Millisecond, "P95 create latency must be <= 300ms under backlog")
	assert.LessOrEqual(t, p99, 800*time.Millisecond, "P99 create latency must be <= 800ms under backlog")

	// Every new notification was stored and produced a durable ledger row.
	require.Eventually(t, func() bool {
		stats, err := ledger.Stats(ctx)
		return err == nil && stats.Total == backlog+totalNew
	}, 20*time.Second, 10*time.Millisecond)
	assert.Equal(t, backlog+totalNew, repo.Count(), "all notifications stored, none dropped")

	// After the channel recovers the entire backlog converges exactly once.
	fakeChannel.SetHealthy(true)
	final, ok := delivery.WaitForStatus(ctx, ledger, 30*time.Second, 20*time.Millisecond, delivery.StatusSucceeded)
	require.True(t, ok, "backlog must converge after recovery: %v", statusSummary(final))
	assert.Equal(t, backlog+totalNew, len(final))
	assert.Equal(t, backlog+totalNew, fakeChannel.TotalPhysicalDeliveries())
}

// TestServiceScenario_RestartContinuesAfterShutdown covers scenario 3 through
// two real service generations sharing a file-backed ledger directory, with a
// graceful Shutdown of generation one (the signal path) and recovery in
// generation two. A permanently-failing recipient group converges to exactly
// one internal failure prompt each; the rest succeed exactly once.
func TestServiceScenario_RestartContinuesAfterShutdown(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dir := t.TempDir()

	ledger1, err := delivery.NewFileLedger(dir)
	require.NoError(t, err)

	inner := delivery.NewFakeChannel() // healthy gate controlled via the gate below
	inner.SetHealthy(true)
	gate := &deliveryverify.RecipientGate{
		Down: map[string]bool{
			"user-doomed-00@example.com": true,
			"user-doomed-01@example.com": true,
			"user-doomed-02@example.com": true,
		},
		Inner: deliveryverify.NewIdempotentMail(inner),
	}

	cfg := delivery.Config{}.WithFastTiming()
	cfg.MaxAttempts = 6
	cfg.ReportInterval = 5 * time.Millisecond

	repo1 := deliveryverify.NewMemNotificationRepo()
	actions := func(n models.Notification) []models.Action {
		return []models.Action{{
			Channel:   models.ChannelReference{ID: deliveryverify.MailChannel().Id, Type: models.ChannelTypeMail},
			Recipient: "user-" + n.Title + "@example.com",
		}}
	}

	svc1 := deliveryverify.BuildService(repo1, ledger1, cfg, gate, actions)

	const okCount = 10
	const doomedCount = 3
	for i := range okCount {
		_, err := svc1.CreateNotification(ctx, newServiceNotification(fmt.Sprintf("ok-%02d", i)))
		require.NoError(t, err)
	}
	for i := range doomedCount {
		_, err := svc1.CreateNotification(ctx, newServiceNotification(fmt.Sprintf("doomed-%02d", i)))
		require.NoError(t, err)
	}

	total := okCount + doomedCount
	require.True(t, delivery.WaitForCondition(5*time.Second, 5*time.Millisecond, func() bool {
		all, lErr := ledger1.List(ctx)
		if lErr != nil || len(all) != total {
			return false
		}
		for _, d := range all {
			if d.Attempts < 1 {
				return false
			}
		}
		return true
	}), "generation 1 must persist in-flight retry state")

	// Graceful shutdown within the 10s budget (here bounded to 5s for the test).
	shutdownStart := time.Now()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	require.NoError(t, deliveryverify.Shutdown(shutdownCtx, svc1))
	cancel()
	assert.Less(t, time.Since(shutdownStart), 10*time.Second, "shutdown must finish within the 10s contract")

	// ---- Restart: fresh service over the same durable directory ----
	ledger2, err := delivery.NewFileLedger(dir)
	require.NoError(t, err)
	repo2 := deliveryverify.NewMemNotificationRepo()
	svc2 := deliveryverify.BuildService(repo2, ledger2, cfg, gate, actions)
	t.Cleanup(func() {
		sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer scancel()
		_ = deliveryverify.Shutdown(sctx, svc2)
	})

	final, converged := delivery.WaitForStatus(ctx, ledger2, 20*time.Second, 10*time.Millisecond,
		delivery.StatusSucceeded, delivery.StatusFailed)
	require.True(t, converged, "restarted pipeline must converge: %v", statusSummary(final))

	var succeeded, failed []delivery.Delivery
	for _, d := range final {
		switch d.Status {
		case delivery.StatusSucceeded:
			succeeded = append(succeeded, d)
		case delivery.StatusFailed:
			failed = append(failed, d)
		}
	}
	assert.Len(t, succeeded, okCount)
	assert.Len(t, failed, doomedCount)

	for _, d := range succeeded {
		assert.Equal(t, 1, inner.DeliveryCount(d.IdempotencyKey), "exactly-once after restart: %s", d.Key)
	}
	assert.Equal(t, okCount, inner.TotalPhysicalDeliveries())

	// Wait for the asynchronous failure-notice reporter to reconcile every
	// terminal failure (the ledger status being terminal does not imply the
	// notice insert + failure_reported flag have completed yet).
	require.Eventually(t, func() bool {
		stats, statsErr := ledger2.Stats(ctx)
		return statsErr == nil &&
			stats.ByStatus[delivery.StatusFailed] == doomedCount &&
			stats.UnreportedFailures == 0
	}, 10*time.Second, 10*time.Millisecond)

	// Failure prompts may have been created by either generation's repository;
	// across both there must be exactly one distinct prompt per doomed delivery.
	notices := append(repo1.InternalFailureNotices(), repo2.InternalFailureNotices()...)
	noticeDeliveryIDs := map[string]int{}
	for _, n := range notices {
		if id, ok := n.CustomFields["deliveryId"].(string); ok && id != "" {
			noticeDeliveryIDs[id]++
		}
	}
	assert.Len(t, noticeDeliveryIDs, doomedCount, "one failure prompt per doomed delivery")
	for id, count := range noticeDeliveryIDs {
		assert.Equal(t, 1, count, "failure prompt for delivery %s must not duplicate", id)
	}

	// No delivery may be both succeeded and failure-noticed.
	succeededIDs := map[string]bool{}
	for _, d := range succeeded {
		succeededIDs[d.ID] = true
	}
	for id := range noticeDeliveryIDs {
		assert.False(t, succeededIDs[id], "delivery %s both succeeded and reported failed", id)
	}
}
