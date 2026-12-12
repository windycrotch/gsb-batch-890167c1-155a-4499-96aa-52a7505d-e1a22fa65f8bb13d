//go:build !race

package api

// raceEnabled is false in ordinary builds; see race_test.go for the race-build
// value and why the latency budget test skips under the detector.
const raceEnabled = false
