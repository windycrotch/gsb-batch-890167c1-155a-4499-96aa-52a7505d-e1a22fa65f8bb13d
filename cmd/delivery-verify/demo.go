// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package main

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/greenbone/opensight-notification-service/test/deliveryverify"
)

func percentileDurations(durations []time.Duration, q float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * q)
	return sorted[idx]
}

func demoNotification(title string) models.Notification {
	return models.Notification{
		Origin:      "backend-service",
		OriginClass: "/verification/demo",
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Title:       title,
		Detail:      "demo detail for " + title,
		Level:       "info",
	}
}

// runDemo executes the three required scenarios in one process and prints a
// structured report. It returns an error when any invariant is violated.
func runDemo() error {
	ctx := context.Background()
	r := &report{}

	fmt.Println("============================================================")
	fmt.Println(" Scenario 1: channel fails first, then recovers (exactly-once)")
	fmt.Println("============================================================")
	runDemoFailRecover(ctx, r)

	fmt.Println()
	fmt.Println("============================================================")
	fmt.Println(" Scenario 2: retry backlog + concurrent create latency")
	fmt.Println("============================================================")
	runDemoBacklogLatency(ctx, r)

	fmt.Println()
	fmt.Println("============================================================")
	fmt.Println(" Scenario 3: graceful shutdown + restart continuation (file ledger)")
	fmt.Println("============================================================")
	runDemoRestart(ctx, r)

	fmt.Println()
	if len(r.failures) > 0 {
		return fmt.Errorf("%d assertion(s) failed:\n - %v", len(r.failures), r.failures)
	}
	fmt.Println("All demo scenarios converged with the required semantics.")
	return nil
}

func runDemoFailRecover(ctx context.Context, r *report) {
	repo := deliveryverify.NewMemNotificationRepo()
	ledger := delivery.NewMemoryLedger()
	channel := delivery.NewFakeChannel() // starts unavailable
	mail := deliveryverify.NewIdempotentMail(channel)
	cfg := delivery.Config{}.WithFastTiming()

	actions := func(n models.Notification) []models.Action {
		acts := deliveryverify.MailActionFor(n)
		if n.OriginResourceID == "duplicate" {
			return []models.Action{acts[0], acts[0]} // two rules, same identity
		}
		return acts
	}
	svc := deliveryverify.BuildService(repo, ledger, cfg, mail, actions)
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = deliveryverify.Shutdown(c, svc)
	}()

	const n = 15
	for i := range n {
		notif := demoNotification(fmt.Sprintf("FailRecover-%02d", i))
		if i == 0 {
			notif.OriginResourceID = "duplicate"
		}
		created, err := svc.CreateNotification(ctx, notif)
		if !r.requireNoError(err, "create notification %d", i) {
			return
		}
		if i == 0 {
			// Arm an ambiguous-ack fault for this delivery's stable key: the
			// first healthy attempt is physically accepted but returns an error,
			// and the retry must converge via channel-side idempotency.
			key := delivery.Key{NotificationID: created.Id, ChannelID: deliveryverify.MailChannel().Id, Target: "user-" + created.Id + "@example.com"}
			channel.ArmAmbiguousFailure(key.IdempotencyKey())
		}
	}

	if !waitFor(5*time.Second, 5*time.Millisecond, func() bool {
		all, err := ledger.List(ctx)
		return err == nil && len(all) == n
	}) {
		r.failf("expected %d ledger rows after collapsing duplicate action", n)
		return
	}
	fmt.Printf("  INFO  ledger rows after duplicate-rule collapse: %d\n", n)

	if !waitFor(3*time.Second, 5*time.Millisecond, func() bool {
		return len(channel.Attempts()) > 0
	}) {
		r.failf("expected failed attempts while channel is down")
		return
	}
	downAttempts := 0
	for _, a := range channel.Attempts() {
		if a.Result == "down" {
			downAttempts++
		}
	}
	fmt.Printf("  INFO  failed attempts during outage: %d\n", downAttempts)

	channel.SetHealthy(true)
	final, ok := delivery.WaitForStatus(ctx, ledger, 10*time.Second, 10*time.Millisecond, delivery.StatusSucceeded)
	r.ok(ok, "all %d deliveries reached status=succeeded", n)
	if !ok {
		return
	}
	exactOnce := true
	for _, d := range final {
		if channel.DeliveryCount(d.IdempotencyKey) != 1 {
			exactOnce = false
			r.failf("delivery %s physically delivered %d times", d.Key, channel.DeliveryCount(d.IdempotencyKey))
		}
	}
	r.ok(exactOnce, "every notification/channel/recipient identity physically delivered exactly once")
	r.ok(channel.TotalPhysicalDeliveries() == n, "channel accepted exactly %d distinct messages (got %d)", n, channel.TotalPhysicalDeliveries())
	r.ok(len(repo.InternalFailureNotices()) == 0, "no failure prompts created on full recovery")
}

func runDemoBacklogLatency(ctx context.Context, r *report) {
	repo := deliveryverify.NewMemNotificationRepo()
	ledger := delivery.NewMemoryLedger()
	channel := delivery.NewFakeChannel() // stays down during measurement
	mail := deliveryverify.NewIdempotentMail(channel)
	cfg := delivery.Config{}.WithFastTiming()
	cfg.MaxAttempts = 100

	svc := deliveryverify.BuildService(repo, ledger, cfg, mail, deliveryverify.MailActionFor)
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = deliveryverify.Shutdown(c, svc)
	}()

	const backlog = 800
	for i := range backlog {
		if _, err := svc.CreateNotification(ctx, demoNotification(fmt.Sprintf("Backlog-%04d", i))); err != nil {
			r.failf("seed backlog create failed: %v", err)
			return
		}
	}
	if !waitFor(20*time.Second, 10*time.Millisecond, func() bool {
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
	}) {
		r.failf("backlog did not reach attempted state")
		return
	}
	fmt.Printf("  INFO  retry backlog seeded: %d deliveries actively retrying against down channel\n", backlog)

	const writers, perWriter = 64, 25
	const totalNew = writers * perWriter
	var (
		wg        sync.WaitGroup
		barrier   = make(chan struct{})
		latencies = make([]time.Duration, 0, totalNew)
		mu        sync.Mutex
		failures  int
	)
	for w := range writers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-barrier
			for j := range perWriter {
				start := time.Now()
				_, err := svc.CreateNotification(ctx, demoNotification(fmt.Sprintf("Burst-%02d-%03d", w, j)))
				elapsed := time.Since(start)
				mu.Lock()
				latencies = append(latencies, elapsed)
				if err != nil {
					failures++
				}
				mu.Unlock()
			}
		}(w)
	}
	close(barrier)
	wg.Wait()

	p50 := percentileDurations(latencies, 0.50)
	p95 := percentileDurations(latencies, 0.95)
	p99 := percentileDurations(latencies, 0.99)
	max := percentileDurations(latencies, 1.0)
	fmt.Printf("  METRIC CreateNotification n=%d p50=%v p95=%v p99=%v max=%v\n",
		len(latencies), p50, p95, p99, max)

	r.ok(failures == 0, "all %d concurrent creates succeeded", totalNew)
	r.ok(p95 <= 300*time.Millisecond, "P95 latency %v <= 300ms", p95)
	r.ok(p99 <= 800*time.Millisecond, "P99 latency %v <= 800ms", p99)

	if !waitFor(20*time.Second, 10*time.Millisecond, func() bool {
		stats, err := ledger.Stats(ctx)
		return err == nil && stats.Total == backlog+totalNew
	}) {
		r.failf("not every concurrent notification produced a durable ledger row")
	}
	r.ok(repo.Count() == backlog+totalNew, "all %d notifications stored (no drop)", backlog+totalNew)

	channel.SetHealthy(true)
	final, ok := delivery.WaitForStatus(ctx, ledger, 30*time.Second, 20*time.Millisecond, delivery.StatusSucceeded)
	r.ok(ok, "entire backlog converges to succeeded after recovery")
	if ok {
		r.ok(len(final) == backlog+totalNew && channel.TotalPhysicalDeliveries() == backlog+totalNew,
			"backlog delivered exactly once each (%d physical)", channel.TotalPhysicalDeliveries())
	}
}

func runDemoRestart(ctx context.Context, r *report) {
	dir, err := mkTempDir("delivery-verify-demo-restart-")
	if !r.requireNoError(err, "create temp data directory") {
		return
	}
	defer removeAll(dir)

	ledger1, err := delivery.NewFileLedger(dir)
	if !r.requireNoError(err, "open file ledger generation 1") {
		return
	}
	inner := delivery.NewFakeChannel()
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

	const okN, doomedN = 10, 3
	for i := range okN {
		if _, err := svc1.CreateNotification(ctx, demoNotification(fmt.Sprintf("ok-%02d", i))); err != nil {
			r.failf("phase1 create ok-%d: %v", i, err)
			return
		}
	}
	for i := range doomedN {
		if _, err := svc1.CreateNotification(ctx, demoNotification(fmt.Sprintf("doomed-%02d", i))); err != nil {
			r.failf("phase1 create doomed-%d: %v", i, err)
			return
		}
	}
	total := okN + doomedN
	if !waitFor(5*time.Second, 5*time.Millisecond, func() bool {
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
	}) {
		r.failf("generation 1 did not persist attempted deliveries")
		return
	}
	shutdownStart := time.Now()
	c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := deliveryverify.Shutdown(c, svc1); err != nil {
		r.failf("generation 1 shutdown: %v", err)
	}
	cancel()
	r.ok(time.Since(shutdownStart) < 10*time.Second, "generation 1 graceful shutdown within 10s (%v)", time.Since(shutdownStart))

	// Simulate a process restart: brand-new service + reopened file ledger.
	ledger2, err := delivery.NewFileLedger(dir)
	if !r.requireNoError(err, "reopen file ledger generation 2") {
		return
	}
	repo2 := deliveryverify.NewMemNotificationRepo()
	svc2 := deliveryverify.BuildService(repo2, ledger2, cfg, gate, actions)
	defer func() {
		c2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel2()
		_ = deliveryverify.Shutdown(c2, svc2)
	}()

	final, ok := delivery.WaitForStatus(ctx, ledger2, 20*time.Second, 10*time.Millisecond,
		delivery.StatusSucceeded, delivery.StatusFailed)
	r.ok(ok, "restarted pipeline reaches terminal convergence")
	if !ok {
		return
	}
	// Let the failure-notice reporter finish before counting prompts.
	reconciled := delivery.WaitForCondition(10*time.Second, 10*time.Millisecond, func() bool {
		stats, statsErr := ledger2.Stats(ctx)
		return statsErr == nil && stats.UnreportedFailures == 0
	})
	r.ok(reconciled, "all terminal failures have reconciled failure notices")
	var succeeded, failed []delivery.Delivery
	for _, d := range final {
		switch d.Status {
		case delivery.StatusSucceeded:
			succeeded = append(succeeded, d)
		case delivery.StatusFailed:
			failed = append(failed, d)
		}
	}
	r.ok(len(succeeded) == okN, "%d recoverable deliveries succeeded after restart (got %d)", okN, len(succeeded))
	r.ok(len(failed) == doomedN, "%d permanently-failing deliveries reached failed (got %d)", doomedN, len(failed))
	r.ok(inner.TotalPhysicalDeliveries() == okN, "recoverable group physically delivered exactly once each (got %d)", inner.TotalPhysicalDeliveries())

	notices := append(repo1.InternalFailureNotices(), repo2.InternalFailureNotices()...)
	ids := map[string]int{}
	for _, n := range notices {
		if id, ok := n.CustomFields["deliveryId"].(string); ok && id != "" {
			ids[id]++
		}
	}
	r.ok(len(ids) == doomedN, "exactly %d distinct failure prompts across both generations (got %d)", doomedN, len(ids))
	noDup := true
	for _, count := range ids {
		if count != 1 {
			noDup = false
		}
	}
	r.ok(noDup, "no failure prompt duplicated across restart/reconciliation")

	succeededIDs := map[string]bool{}
	for _, d := range succeeded {
		succeededIDs[d.ID] = true
	}
	noBoth := true
	for id := range ids {
		if succeededIDs[id] {
			noBoth = false
		}
	}
	r.ok(noBoth, "no delivery is both succeeded and failure-noticed")
}

func waitFor(timeout, interval time.Duration, cond func() bool) bool {
	return delivery.WaitForCondition(timeout, interval, cond)
}
