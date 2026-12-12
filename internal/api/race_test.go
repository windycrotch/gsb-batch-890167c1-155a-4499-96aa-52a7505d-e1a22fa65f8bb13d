//go:build race

package api

// raceEnabled is true when the binary was built with the race detector. The
// latency budget measures wall-clock P95/P99, which the detector's
// instrumentation inflates far past any production number, so the budget test
// skips under race and leaves correctness to the race-clean behavior tests.
const raceEnabled = true
