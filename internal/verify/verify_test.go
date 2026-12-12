package verify_test

import (
	"context"
	"testing"

	"github.com/dionysia-dev/dionysia/internal/verify"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAcceptanceScenarios runs the exact repeatable acceptance sample as a
// Go test: 20-in-200ms single execution, 50-concurrency latency thresholds,
// failure recovery and the token cleanup boundary (memory + miniredis).
// It uses the real HTTP router, queue, runner and helper subprocess.
func TestAcceptanceScenarios(t *testing.T) {
	if testing.Short() {
		t.Skip("acceptance scenarios build/run the real helper process; skip in -short mode")
	}

	report, err := verify.Run(context.Background(), verify.DefaultOptions())
	require.NoError(t, err, "verification harness must construct and run")

	for _, scenario := range report.Scenarios {
		t.Run(scenario.Name, func(t *testing.T) {
			for _, check := range scenario.Checks {
				assert.Truef(t, check.OK, "check %q failed: %s", check.Name, check.Detail)
			}
		})
	}

	assert.True(t, report.OK, "all acceptance scenarios must pass; see report for details")
}
