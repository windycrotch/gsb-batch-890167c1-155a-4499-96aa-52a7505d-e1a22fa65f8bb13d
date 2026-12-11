package reconciler

import "time"

// TestSetReliabilityTiming overrides the package-level ingest stream timing
// knobs for tests. It is intended only for use from the external test package
// via reconciler.Test* helpers; production wiring comes from Config.
func TestSetReliabilityTiming(reap, orphan, block, baseDelay time.Duration) {
	if reap > 0 {
		ingestStreamReapInterval = reap
	}
	if orphan > 0 {
		ingestStreamOrphanMinIdle = orphan
	}
	if block > 0 {
		ingestStreamReadBlock = block
	}
	if baseDelay > 0 {
		ingestStreamRetryBaseDelay = baseDelay
	}
}

// TestReliabilityTimingSnapshot returns the current timing values so tests can
// restore them after overriding.
func TestReliabilityTimingSnapshot() (reap, orphan, block, baseDelay time.Duration) {
	return ingestStreamReapInterval, ingestStreamOrphanMinIdle, ingestStreamReadBlock, ingestStreamRetryBaseDelay
}
