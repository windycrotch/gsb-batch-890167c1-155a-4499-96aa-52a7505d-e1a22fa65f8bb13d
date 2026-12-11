package internal

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestRoundTrackerWaitBlocksUntilRoundEnds verifies shutdown waits for an
// in-flight round to finish before the process is allowed to exit.
func TestRoundTrackerWaitBlocksUntilRoundEnds(t *testing.T) {
	var rt roundTracker

	require.True(t, rt.begin())

	go func() {
		time.Sleep(100 * time.Millisecond)
		rt.end()
	}()

	start := time.Now()
	rt.wait()
	require.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond)
}

// TestRoundTrackerWaitReturnsImmediatelyWhenIdle verifies shutdown is not
// delayed when no round is running.
func TestRoundTrackerWaitReturnsImmediatelyWhenIdle(t *testing.T) {
	var rt roundTracker

	start := time.Now()
	rt.wait()
	require.Less(t, time.Since(start), 50*time.Millisecond)
}

// TestRoundTrackerStopPreventsNewRounds verifies that once shutdown has been
// requested, no further round can begin.
func TestRoundTrackerStopPreventsNewRounds(t *testing.T) {
	var rt roundTracker

	require.True(t, rt.begin())
	rt.end()

	rt.stop()
	require.False(t, rt.begin(), "no new round may begin after shutdown was requested")
}

// TestRoundTrackerWaitCoversInFlightRoundAtStop verifies the stop+wait
// sequence used by waitForShutdown: a round already running when shutdown is
// requested is waited on.
func TestRoundTrackerWaitCoversInFlightRoundAtStop(t *testing.T) {
	var rt roundTracker

	require.True(t, rt.begin())

	rt.stop()

	go func() {
		time.Sleep(100 * time.Millisecond)
		rt.end()
	}()

	start := time.Now()
	rt.wait()
	require.GreaterOrEqual(t, time.Since(start), 100*time.Millisecond)
}
