//go:build !race

package auth

// raceEnabled reports whether the tests run with the race detector, which slows down every
// signature verification enough to make wall clock latency thresholds meaningless.
const raceEnabled = false
