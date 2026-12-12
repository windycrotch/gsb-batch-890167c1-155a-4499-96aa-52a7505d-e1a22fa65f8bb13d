package betterauth

import "sync"

// laneStripeCount is fixed so the coordinator allocates once at server
// construction and never grows with request volume.
const laneStripeCount = 64

// laneStripe pads each mutex to a cache line so concurrent work on different
// tokens does not bounce the same line between cores.
type laneStripe struct {
	mu sync.Mutex
	_  [56]byte
}

// sessionLanes serializes session lifecycle transitions (refresh rotation
// and sign-out revocation) that target the same session token while letting
// requests for different tokens proceed independently.
//
// The coordinator is sharded instead of keyed by an unbounded map: a flood of
// requests carrying distinct or malformed tokens cannot grow resident memory,
// which is part of the concurrent transition performance budget. Requests for
// the same token always hash to the same stripe, so their transitions are
// strictly ordered.
type sessionLanes struct {
	stripes [laneStripeCount]laneStripe
}

func newSessionLanes() *sessionLanes {
	return &sessionLanes{}
}

// lock acquires the lane for the supplied token hash and returns its release
// function. An empty hash means the request carries no usable session cookie;
// such requests have no session state to race on and skip the lane.
func (lanes *sessionLanes) lock(hash string) func() {
	if hash == "" {
		return noopRelease
	}
	stripe := &lanes.stripes[laneIndex(hash)]
	stripe.mu.Lock()
	return stripe.mu.Unlock
}

func noopRelease() {}

// laneIndex is an allocation-free FNV-1a over the token hash. Token hashes are
// SHA-256 digests with high entropy, so distribution across stripes is even.
func laneIndex(hash string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	result := uint64(offset64)
	for index := 0; index < len(hash); index++ {
		result ^= uint64(hash[index])
		result *= prime64
	}
	return result % laneStripeCount
}
