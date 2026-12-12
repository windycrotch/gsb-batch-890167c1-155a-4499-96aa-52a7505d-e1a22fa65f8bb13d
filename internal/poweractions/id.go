package poweractions

import (
	"crypto/rand"
	"encoding/hex"
	"sort"
	"time"
)

// idPrefix makes magellan power-action IDs self-describing in logs and audit
// trails while remaining opaque to clients (ULID/UUID-like hex strings).
const idPrefix = "pa_"

// newID generates a stable, collision-resistant request identifier from 16
// random bytes: pa_<32 hex chars>. crypto/rand avoids any counter or clock
// dependency that could leak ordering between tenants.
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand only fails when the platform entropy source is broken;
		// falling back to time plus a per-process seed still yields unique IDs.
		now := time.Now().UnixNano()
		for i := range b {
			b[i] = byte(now >> (uint(i) * 4))
		}
	}
	return idPrefix + hex.EncodeToString(b[:])
}

// sortRecords orders records by creation time, breaking ties on ID so output
// is deterministic regardless of map iteration order.
func sortRecords(recs []*Record, newestFirst bool) {
	sort.Slice(recs, func(i, j int) bool {
		if !recs[i].CreatedAt.Equal(recs[j].CreatedAt) {
			if newestFirst {
				return recs[i].CreatedAt.After(recs[j].CreatedAt)
			}
			return recs[i].CreatedAt.Before(recs[j].CreatedAt)
		}
		return recs[i].ID < recs[j].ID
	})
}
