package service

import "sync/atomic"

// PackageMetrics is the observable counters of the trigger -> dedup -> execute
// -> cleanup chain. The verification sample and tests read a Snapshot to prove
// the exact number of accepted/coalesced triggers, command executions and
// token-scoped cleanups. Counters are updated on the real call path (never
// hard-coded), so they are evidence of the actual chain behaviour.
type PackageMetrics struct {
	triggersTotal         atomic.Int64
	acceptedTotal         atomic.Int64
	coalescedTotal        atomic.Int64
	enqueueFailuresTotal  atomic.Int64
	processStartedTotal   atomic.Int64
	processSucceededTotal atomic.Int64
	processFailedTotal    atomic.Int64
	executorInvocations   atomic.Int64
	executorFailures      atomic.Int64
	originWrites          atomic.Int64
	originReadyChecks     atomic.Int64
	originReadyFailures   atomic.Int64
	originCleanupsOwned   atomic.Int64
	originCleanupsForeign atomic.Int64
	lockReleases          atomic.Int64
	heartbeatRenewals     atomic.Int64
}

// MetricsSnapshot is an immutable point-in-time copy of the counters.
type MetricsSnapshot struct {
	TriggersTotal         int64
	AcceptedTotal         int64
	CoalescedTotal        int64
	EnqueueFailuresTotal  int64
	ProcessStartedTotal   int64
	ProcessSucceededTotal int64
	ProcessFailedTotal    int64
	ExecutorInvocations   int64
	ExecutorFailures      int64
	OriginWrites          int64
	OriginReadyChecks     int64
	OriginReadyFailures   int64
	OriginCleanupsOwned   int64
	OriginCleanupsForeign int64
	LockReleases          int64
	HeartbeatRenewals     int64
}

// NewPackageMetrics creates a zeroed metrics registry.
func NewPackageMetrics() *PackageMetrics {
	return &PackageMetrics{}
}

// Snapshot returns a consistent-enough copy of all counters.
func (m *PackageMetrics) Snapshot() MetricsSnapshot {
	if m == nil {
		return MetricsSnapshot{}
	}

	return MetricsSnapshot{
		TriggersTotal:         m.triggersTotal.Load(),
		AcceptedTotal:         m.acceptedTotal.Load(),
		CoalescedTotal:        m.coalescedTotal.Load(),
		EnqueueFailuresTotal:  m.enqueueFailuresTotal.Load(),
		ProcessStartedTotal:   m.processStartedTotal.Load(),
		ProcessSucceededTotal: m.processSucceededTotal.Load(),
		ProcessFailedTotal:    m.processFailedTotal.Load(),
		ExecutorInvocations:   m.executorInvocations.Load(),
		ExecutorFailures:      m.executorFailures.Load(),
		OriginWrites:          m.originWrites.Load(),
		OriginReadyChecks:     m.originReadyChecks.Load(),
		OriginReadyFailures:   m.originReadyFailures.Load(),
		OriginCleanupsOwned:   m.originCleanupsOwned.Load(),
		OriginCleanupsForeign: m.originCleanupsForeign.Load(),
		LockReleases:          m.lockReleases.Load(),
		HeartbeatRenewals:     m.heartbeatRenewals.Load(),
	}
}

func (m *PackageMetrics) incTriggers()         { m.triggersTotal.Add(1) }
func (m *PackageMetrics) incAccepted()         { m.acceptedTotal.Add(1) }
func (m *PackageMetrics) incCoalesced()        { m.coalescedTotal.Add(1) }
func (m *PackageMetrics) incEnqueueFailure()   { m.enqueueFailuresTotal.Add(1) }
func (m *PackageMetrics) incProcessStarted()   { m.processStartedTotal.Add(1) }
func (m *PackageMetrics) incProcessSucceeded() { m.processSucceededTotal.Add(1) }
func (m *PackageMetrics) incProcessFailed()    { m.processFailedTotal.Add(1) }
func (m *PackageMetrics) incExecutor()         { m.executorInvocations.Add(1) }
func (m *PackageMetrics) incExecutorFailure()  { m.executorFailures.Add(1) }
func (m *PackageMetrics) incOriginWrite()      { m.originWrites.Add(1) }
func (m *PackageMetrics) incOriginReadyCheck() { m.originReadyChecks.Add(1) }
func (m *PackageMetrics) incOriginReadyFailure() {
	m.originReadyFailures.Add(1)
}
func (m *PackageMetrics) incOriginCleanupOwned()   { m.originCleanupsOwned.Add(1) }
func (m *PackageMetrics) incOriginCleanupForeign() { m.originCleanupsForeign.Add(1) }
func (m *PackageMetrics) incLockRelease()          { m.lockReleases.Add(1) }
func (m *PackageMetrics) incHeartbeat()            { m.heartbeatRenewals.Add(1) }
