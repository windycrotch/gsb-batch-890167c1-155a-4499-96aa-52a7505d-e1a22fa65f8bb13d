// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package delivery_test

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/greenbone/opensight-golang-libraries/pkg/logs"
	"github.com/greenbone/opensight-notification-service/pkg/delivery"
	"github.com/greenbone/opensight-notification-service/pkg/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() { _ = logs.SetupLogger("disabled") }

// fastTestConfig returns the millisecond-tuned engine configuration used by
// the local verification scenarios. Attempts stay high enough that a short
// simulated outage never reaches terminal failure.
func fastTestConfig() delivery.Config {
	return delivery.Config{}.WithFastTiming()
}

func testNotification(id, title string) models.Notification {
	return models.Notification{
		Id:          id,
		Origin:      "test-origin",
		OriginClass: "/test/scenario",
		Timestamp:   time.Now().UTC().Format(time.RFC3339Nano),
		Title:       title,
		Detail:      "detail body for " + title,
		Level:       "info",
	}
}

// mailResolver returns a resolver that always resolves a mail channel.
func mailResolver() *delivery.StaticChannelResolver {
	return &delivery.StaticChannelResolver{
		Channel: models.NotificationChannel{
			Id:          "mail-channel-1",
			ChannelType: models.ChannelTypeMail,
			ChannelName: "Test Mail Channel",
		},
	}
}

// scenarioPlanner creates one mail intent per notification addressed to a
// deterministic recipient, plus a duplicate intent for the first
// notification to simulate two overlapping rules matching the same
// notification/channel/recipient identity.
func scenarioPlanner(t *testing.T, duplicateFirst bool) delivery.PlannerFunc {
	t.Helper()
	return func(_ context.Context, n models.Notification) ([]delivery.Intent, error) {
		recipient := "user-" + n.Id + "@example.com"
		intent := delivery.Intent{
			Key: delivery.Key{
				NotificationID: n.Id,
				ChannelID:      "mail-channel-1",
				Target:         recipient,
			},
			ChannelType:  models.ChannelTypeMail,
			Notification: n,
		}
		if duplicateFirst && n.Id == "notif-000" {
			// Two rules produce the exact same logical delivery identity.
			return []delivery.Intent{intent, intent}, nil
		}
		return []delivery.Intent{intent}, nil
	}
}

func shutdownEngine(t *testing.T, engine *delivery.Engine) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = engine.Shutdown(ctx)
}

func statusCounts(deliveries []delivery.Delivery) map[delivery.Status]int {
	out := make(map[delivery.Status]int)
	for _, d := range deliveries {
		out[d.Status]++
	}
	return out
}

// TestScenario_ChannelFailsThenRecovers covers scenario 1:
// the channel is unavailable while deliveries are retried with backoff, then
// recovers. Every logical delivery converges to exactly one successful
// ledger transition and exactly one physical channel delivery — including a
// key whose first healthy attempt is accepted but whose acknowledgement is
// lost (ambiguous failure), and a duplicated rule action for the same
// identity.
func TestScenario_ChannelFailsThenRecovers(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ledger := delivery.NewMemoryLedger()
	channel := delivery.NewFakeChannel() // starts unhealthy
	sink := delivery.NewRecordingFailureSink()

	ambiguousKey := delivery.Key{
		NotificationID: "notif-000",
		ChannelID:      "mail-channel-1",
		Target:         "user-notif-000@example.com",
	}.IdempotencyKey()
	// Arm before start so the fault is injected on the first healthy attempt.
	channel.ArmAmbiguousFailure(ambiguousKey)

	engine := delivery.NewEngine(ledger, scenarioPlanner(t, true), mailResolver(), channel, sink, fastTestConfig())
	engine.Start()
	t.Cleanup(func() { shutdownEngine(t, engine) })

	const n = 20
	for i := range n {
		id := fmt.Sprintf("notif-%03d", i)
		engine.SubmitPlanning(testNotification(id, fmt.Sprintf("Alert %03d", i)))
	}

	// The unique identity collapses the duplicated first intent: exactly n rows.
	require.True(t, delivery.WaitForCondition(3*time.Second, 5*time.Millisecond, func() bool {
		all, err := ledger.List(ctx)
		return err == nil && len(all) == n
	}), "expected exactly %d ledger rows (duplicate action collapsed)", n)

	// Wait until the outage has produced real failed attempts for the ambiguous key.
	require.True(t, delivery.WaitForCondition(3*time.Second, 5*time.Millisecond, func() bool {
		return channel.SendAttemptCount(ambiguousKey) >= 1
	}), "expected failed send attempts while channel is down")

	// Channel recovers.
	channel.SetHealthy(true)

	final, converged := delivery.WaitForStatus(ctx, ledger, 10*time.Second, 10*time.Millisecond, delivery.StatusSucceeded)
	require.True(t, converged, "all deliveries must converge to succeeded; statuses=%v", statusCounts(final))
	require.Len(t, final, n)

	for _, d := range final {
		assert.Equal(t, delivery.StatusSucceeded, d.Status)
		assert.Equal(t, 1, channel.DeliveryCount(d.IdempotencyKey),
			"delivery %s must be physically delivered exactly once", d.Key.String())
	}
	assert.Equal(t, n, channel.TotalPhysicalDeliveries(), "one physical delivery per unique identity")

	// The ambiguous key required at least two transport calls (one lost ack)
	// but the channel-side dedup table still holds exactly one delivery.
	assert.GreaterOrEqual(t, channel.SendAttemptCount(ambiguousKey), 2,
		"ambiguous acknowledgement must trigger a retry")
	assert.Equal(t, 1, channel.DeliveryCount(ambiguousKey))

	// No terminal failures and therefore no failure prompts.
	assert.Equal(t, 0, sink.DeliveryNoticeCount())
	stats, err := ledger.Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, n, stats.ByStatus[delivery.StatusSucceeded])
}

// TestScenario_BacklogConcurrentIngest covers scenario 2 at the engine level:
// a large failing backlog accumulates while the channel is down, and a
// concurrent burst of new planning submissions is accepted without loss and
// without blocking. The strict P95/P99 create-latency assertion against the
// real service.CreateNotification path lives in
// pkg/services/notificationservice/delivery_scenarios_test.go.
func TestScenario_BacklogConcurrentIngest(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	ledger := delivery.NewMemoryLedger()
	channel := delivery.NewFakeChannel() // stays down for this scenario
	sink := delivery.NewRecordingFailureSink()
	cfg := fastTestConfig()
	cfg.MaxAttempts = 100 // avoid terminal exhaustion during the short test

	engine := delivery.NewEngine(ledger, scenarioPlanner(t, false), mailResolver(), channel, sink, cfg)
	engine.Start()
	t.Cleanup(func() { shutdownEngine(t, engine) })

	const backlog = 1000
	for i := range backlog {
		engine.SubmitPlanning(testNotification(fmt.Sprintf("backlog-%05d", i), fmt.Sprintf("Backlog %d", i)))
	}

	// Wait until every backlog row has been claimed and attempted at least once.
	require.True(t, delivery.WaitForCondition(15*time.Second, 10*time.Millisecond, func() bool {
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
	}), "backlog must be persisted and attempted")

	// Concurrent burst of new notifications while the backlog is churning.
	const writers = 32
	const perWriter = 25
	done := make(chan struct{})
	for w := range writers {
		go func(w int) {
			defer func() { done <- struct{}{} }()
			for j := range perWriter {
				id := fmt.Sprintf("burst-%02d-%03d", w, j)
				engine.SubmitPlanning(testNotification(id, fmt.Sprintf("Burst %d-%d", w, j)))
			}
		}(w)
	}
	for range writers {
		<-done
	}

	const total = backlog + writers*perWriter
	require.True(t, delivery.WaitForCondition(15*time.Second, 10*time.Millisecond, func() bool {
		stats, err := ledger.Stats(ctx)
		return err == nil && stats.Total == total
	}), "every submitted notification must produce a durable ledger row (no drop)")

	// All rows keep retrying against the down channel; none must be lost.
	stats, err := ledger.Stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, total, stats.Total)
	assert.Equal(t, 0, stats.ByStatus[delivery.StatusSucceeded], "channel still down")
	assert.Equal(t, 0, stats.ByStatus[delivery.StatusFailed], "high attempt budget prevents exhaustion")
}

// TestScenario_RestartContinuesWithFileLedger covers scenario 3 at the core
// level using a real file-backed ledger and two engine generations over the
// same directory (the same durability boundary a process restart uses).
// A subset of deliveries keeps failing forever and converges to exactly one
// failure notice after the restart; the rest succeed after recovery.
func TestScenario_RestartContinuesWithFileLedger(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dir := t.TempDir()

	// ---- Generation 1: channel down, submit work, let failures persist ----
	ledger1, err := delivery.NewFileLedger(dir)
	require.NoError(t, err)
	channel := delivery.NewFakeChannel() // down; shared across generations via the test
	sink := delivery.NewRecordingFailureSink()
	cfg := fastTestConfig()
	cfg.MaxAttempts = 5
	cfg.ReportInterval = 5 * time.Millisecond

	planner := delivery.PlannerFunc(func(_ context.Context, n models.Notification) ([]delivery.Intent, error) {
		// ids starting with "doomed-" target a channel that stays down forever.
		return []delivery.Intent{{
			Key:          delivery.Key{NotificationID: n.Id, ChannelID: "mail-channel-1", Target: "user-" + n.Id + "@example.com"},
			ChannelType:  models.ChannelTypeMail,
			Notification: n,
		}}, nil
	})

	engine1 := delivery.NewEngine(ledger1, planner, mailResolver(), channel, sink, cfg)
	engine1.Start()

	const recoverable = 12
	const doomed = 3
	for i := range recoverable {
		engine1.SubmitPlanning(testNotification(fmt.Sprintf("ok-%02d", i), fmt.Sprintf("Recoverable %d", i)))
	}
	for i := range doomed {
		engine1.SubmitPlanning(testNotification(fmt.Sprintf("doomed-%02d", i), fmt.Sprintf("Doomed %d", i)))
	}

	total := recoverable + doomed
	require.True(t, delivery.WaitForCondition(5*time.Second, 5*time.Millisecond, func() bool {
		all, err := ledger1.List(ctx)
		if err != nil || len(all) != total {
			return false
		}
		for _, d := range all {
			if d.Attempts < 1 {
				return false
			}
		}
		return true
	}), "generation 1 must persist attempted deliveries")

	// Graceful shutdown of generation 1 (same code path as the signal handler).
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	require.NoError(t, engine1.Shutdown(shutdownCtx))
	cancel()

	// The snapshot file must exist and contain the rows.
	snapshotPath := filepath.Join(dir, "delivery-ledger.json")
	require.FileExists(t, snapshotPath)

	// ---- Generation 2: reopen the same durable directory, channel recovers ----
	ledger2, err := delivery.NewFileLedger(dir)
	require.NoError(t, err)
	channel.SetHealthy(true) // channel is back for the recoverable group; doomed keys...
	// The single shared channel is healthy for everyone; to keep the doomed
	// group failing, arm their keys with a permanent error via a dedicated
	// gate wrapper instead. Replace the sender with a gated channel below.
	_ = channel

	// Use a gate that fails the doomed identities permanently but allows the
	// recoverable ones, simulating a channel config that never comes back for
	// those destinations.
	gated := &gatedChannel{
		okChannel: channel,
		permanentlyDown: map[string]bool{
			"mail-channel-1|doomed-00|user-doomed-00@example.com": true,
			"mail-channel-1|doomed-01|user-doomed-01@example.com": true,
			"mail-channel-1|doomed-02|user-doomed-02@example.com": true,
		},
	}
	// Note: Key.String uses NUL separators; build keys the same way.
	gated.permanentlyDown = map[string]bool{
		(delivery.Key{NotificationID: "doomed-00", ChannelID: "mail-channel-1", Target: "user-doomed-00@example.com"}).String(): true,
		(delivery.Key{NotificationID: "doomed-01", ChannelID: "mail-channel-1", Target: "user-doomed-01@example.com"}).String(): true,
		(delivery.Key{NotificationID: "doomed-02", ChannelID: "mail-channel-1", Target: "user-doomed-02@example.com"}).String(): true,
	}

	sink2 := delivery.NewRecordingFailureSink()
	engine2 := delivery.NewEngine(ledger2, planner, mailResolver(), gated, sink2, cfg)
	engine2.Start()
	t.Cleanup(func() { shutdownEngine(t, engine2) })

	// Recoverable rows succeed; doomed rows exhaust and produce failure notices.
	final, converged := delivery.WaitForStatus(ctx, ledger2, 15*time.Second, 10*time.Millisecond,
		delivery.StatusSucceeded, delivery.StatusFailed)
	require.True(t, converged, "all rows must reach a terminal state after restart; statuses=%v", statusCounts(final))

	var succeeded, failed []delivery.Delivery
	for _, d := range final {
		switch d.Status {
		case delivery.StatusSucceeded:
			succeeded = append(succeeded, d)
		case delivery.StatusFailed:
			failed = append(failed, d)
		}
	}
	assert.Len(t, succeeded, recoverable)
	assert.Len(t, failed, doomed)

	for _, d := range succeeded {
		assert.Equal(t, 1, channel.DeliveryCount(d.IdempotencyKey), "recoverable delivery exactly once: %s", d.Key)
	}
	// Exactly one failure notice per doomed delivery, even across the restart.
	require.Eventually(t, func() bool {
		return sink2.DeliveryNoticeCount() == doomed
	}, 5*time.Second, 10*time.Millisecond)
	notices := sink2.Notices()
	noticeByDelivery := map[string]int{}
	for _, n := range notices {
		noticeByDelivery[n.DeliveryID]++
		assert.True(t, n.Internal, "failure prompt must be marked internal")
	}
	assert.Len(t, noticeByDelivery, doomed)
	for _, d := range failed {
		assert.Equal(t, 1, noticeByDelivery[d.ID], "exactly one failure notice for %s", d.Key)
		// The doomed delivery must never have been physically delivered.
		assert.Equal(t, 0, channel.DeliveryCount(d.IdempotencyKey))
	}

	// No delivery is both successful and the subject of a failure notice.
	succeededIDs := map[string]bool{}
	for _, d := range succeeded {
		succeededIDs[d.ID] = true
	}
	for _, n := range notices {
		assert.False(t, succeededIDs[n.DeliveryID], "delivery %s must not be both succeeded and failed-noticed", n.DeliveryID)
	}
}

// gatedChannel wraps a FakeChannel and permanently fails a configured set of
// identity strings while delegating everything else.
type gatedChannel struct {
	okChannel       *delivery.FakeChannel
	permanentlyDown map[string]bool
}

func (g *gatedChannel) Send(ctx context.Context, msg delivery.Message) error {
	if g.permanentlyDown[msg.Key.String()] {
		return fmt.Errorf("%w: permanently gated destination", delivery.ErrChannelDown)
	}
	return g.okChannel.Send(ctx, msg)
}

// TestLedger_LeaseCAS ensures a stale lease token cannot transition a row that
// another worker has re-claimed.
func TestLedger_LeaseCAS(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	ledger := delivery.NewMemoryLedger()

	intents := []delivery.Intent{{
		Key:          delivery.Key{NotificationID: "n1", ChannelID: "c1", Target: "a@example.com"},
		ChannelType:  models.ChannelTypeMail,
		Notification: testNotification("n1", "t"),
	}}
	require.NoError(t, ledger.EnsureIntents(ctx, intents, 3))

	now := time.Now()
	claimed, err := ledger.ClaimDue(ctx, now, 10, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	d := claimed[0]
	require.Equal(t, 1, d.Attempts)
	oldToken := d.LeaseToken
	require.NotEmpty(t, oldToken)

	// Simulate lease expiry and re-claim by another worker.
	expired := now.Add(2 * time.Minute)
	recovered, err := ledger.RecoverExpiredLeases(ctx, expired)
	require.NoError(t, err)
	assert.Equal(t, 1, recovered)
	reclaimed, err := ledger.ClaimDue(ctx, expired, 10, time.Minute)
	require.NoError(t, err)
	require.Len(t, reclaimed, 1)
	assert.Equal(t, 2, reclaimed[0].Attempts)
	newToken := reclaimed[0].LeaseToken
	assert.NotEqual(t, oldToken, newToken)

	// The old owner's CAS transition must fail with ErrLeaseLost.
	err = ledger.MarkSucceeded(ctx, d.ID, oldToken)
	assert.ErrorIs(t, err, delivery.ErrLeaseLost)

	// The new owner can still record success exactly once.
	require.NoError(t, ledger.MarkSucceeded(ctx, d.ID, newToken))
	all, err := ledger.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)
	assert.Equal(t, delivery.StatusSucceeded, all[0].Status)

	// A second success transition is impossible (row is no longer sending).
	err = ledger.MarkSucceeded(ctx, d.ID, newToken)
	assert.ErrorIs(t, err, delivery.ErrLeaseLost)
}
