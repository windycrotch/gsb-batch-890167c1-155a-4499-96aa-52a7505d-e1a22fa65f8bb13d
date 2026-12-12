package server

import "time"

// confirmPollInterval is how long the daemon waits between power-state reads
// while confirming a wait=true action. The bmc package defaults to 15s
// (mirroring power-control for physical hardware); the daemon polls faster so
// fast/local and simulated BMCs converge promptly without weakening the
// confirmation deadline, which stays governed by TransitionOptions.Timeout.
const confirmPollInterval = 200 * time.Millisecond
