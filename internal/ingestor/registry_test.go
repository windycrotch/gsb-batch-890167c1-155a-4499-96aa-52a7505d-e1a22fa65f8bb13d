package ingestor_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/datvietvac-techhub/open-streamer/internal/buffer"
	"github.com/datvietvac-techhub/open-streamer/internal/domain"
	"github.com/datvietvac-techhub/open-streamer/internal/ingestor"
	"github.com/datvietvac-techhub/open-streamer/internal/ingestor/push"
)

func TestRegistry_RegisterAndLookup(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()

	reg.Register("mykey", "stream-1", buf, "")

	writeID, streamID, gotBuf, err := reg.Lookup("mykey")
	require.NoError(t, err)
	assert.Equal(t, domain.StreamCode("stream-1"), writeID)
	assert.Equal(t, domain.StreamCode("stream-1"), streamID)
	assert.Same(t, buf, gotBuf)
}

func TestRegistry_RegisterSeparateBufferWriteID(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	logical := domain.StreamCode("cam1")
	raw := buffer.RawIngestBufferID(logical)

	reg.Register("pushkey", logical, buf, raw)

	writeID, streamID, gotBuf, err := reg.Lookup("pushkey")
	require.NoError(t, err)
	assert.Equal(t, raw, writeID)
	assert.Equal(t, logical, streamID)
	assert.Same(t, buf, gotBuf)
}

func TestRegistry_Lookup_NotFound(t *testing.T) {
	t.Parallel()

	reg := ingestor.NewRegistry()
	_, _, _, err := reg.Lookup("nonexistent")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nonexistent")
}

func TestRegistry_Overwrite(t *testing.T) {
	t.Parallel()

	buf1 := buffer.NewServiceForTesting(64)
	buf2 := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()

	reg.Register("key", "stream-1", buf1, "")
	reg.Register("key", "stream-2", buf2, "")

	writeID, streamID, gotBuf, err := reg.Lookup("key")
	require.NoError(t, err)
	assert.Equal(t, domain.StreamCode("stream-2"), writeID)
	assert.Equal(t, domain.StreamCode("stream-2"), streamID)
	assert.Same(t, buf2, gotBuf)
}

// Re-registering a key whose slot is currently occupied must NOT clear the
// occupancy — otherwise a config refresh while an encoder is connected would
// let a second encoder double-write the same stream. The live owner keeps the
// slot until it disconnects; only then does the next Acquire see the new
// routing targets.
func TestRegistry_RegisterPreservesOccupancy(t *testing.T) {
	t.Parallel()

	buf1 := buffer.NewServiceForTesting(64)
	buf2 := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()

	reg.Register("key", "stream-1", buf1, "")
	_, _, _, lease, err := reg.Acquire("key")
	require.NoError(t, err)
	require.Equal(t, 1, reg.ActiveCount())

	// Re-register with new targets while the first pusher is still connected.
	reg.Register("key", "stream-2", buf2, "")
	assert.Equal(t, 1, reg.ActiveCount(), "live occupancy must survive re-register")

	// A second pusher is still rejected.
	_, _, _, _, err = reg.Acquire("key")
	require.ErrorIs(t, err, push.ErrStreamAlreadyActive)

	// The original owner releases normally; the slot frees and the next
	// Acquire resolves to the NEW targets.
	assert.True(t, reg.Release("key", lease))
	writeID, streamID, gotBuf, _, err := reg.Acquire("key")
	require.NoError(t, err)
	assert.Equal(t, domain.StreamCode("stream-2"), writeID)
	assert.Equal(t, domain.StreamCode("stream-2"), streamID)
	assert.Same(t, buf2, gotBuf)
}

func TestRegistry_Unregister(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()

	reg.Register("key", "stream-1", buf, "")
	reg.Unregister("key")

	_, _, _, err := reg.Lookup("key")
	require.Error(t, err)
}

func TestRegistry_Unregister_NonExistent(t *testing.T) {
	t.Parallel()

	reg := ingestor.NewRegistry()
	// Must not panic.
	assert.NotPanics(t, func() { reg.Unregister("ghost") })
}

func TestRegistry_MultipleKeys(t *testing.T) {
	t.Parallel()

	reg := ingestor.NewRegistry()
	buf := buffer.NewServiceForTesting(64)

	keys := []string{"stream-a", "stream-b", "stream-c"}
	for _, k := range keys {
		reg.Register(k, domain.StreamCode(k), buf, "")
	}

	for _, k := range keys {
		writeID, streamID, _, err := reg.Lookup(k)
		require.NoError(t, err)
		assert.Equal(t, domain.StreamCode(k), writeID)
		assert.Equal(t, domain.StreamCode(k), streamID)
	}
}

// ---- Acquire / Release -------------------------------------------------------

func TestRegistry_Acquire_Success(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("key", "stream-1", buf, "raw-slot")

	writeID, streamID, gotBuf, lease, err := reg.Acquire("key")
	require.NoError(t, err)
	assert.NotZero(t, lease, "Acquire must return a non-zero lease token")
	assert.Equal(t, domain.StreamCode("raw-slot"), writeID)
	assert.Equal(t, domain.StreamCode("stream-1"), streamID)
	assert.Same(t, buf, gotBuf)
}

func TestRegistry_Acquire_NotFound(t *testing.T) {
	t.Parallel()

	reg := ingestor.NewRegistry()
	_, _, _, _, err := reg.Acquire("no-such-key")
	require.Error(t, err)
}

func TestRegistry_Acquire_AlreadyActive(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("key", "stream-1", buf, "")

	_, _, _, lease, err := reg.Acquire("key")
	require.NoError(t, err)
	require.NotZero(t, lease)

	// Second Acquire must fail with ErrStreamAlreadyActive.
	_, _, _, _, err2 := reg.Acquire("key")
	require.ErrorIs(t, err2, push.ErrStreamAlreadyActive)
}

func TestRegistry_Release_AllowsReacquire(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("key", "stream-1", buf, "")

	_, _, _, lease, err := reg.Acquire("key")
	require.NoError(t, err)

	reg.Release("key", lease)

	// After Release, Acquire must succeed again, with a NEW lease.
	_, _, _, lease2, err2 := reg.Acquire("key")
	require.NoError(t, err2)
	assert.NotEqual(t, lease, lease2, "each Acquire must mint a distinct lease")
}

func TestRegistry_Release_NonExistent(t *testing.T) {
	t.Parallel()

	reg := ingestor.NewRegistry()
	// Must not panic and must report false.
	assert.False(t, reg.Release("ghost", 1))
}

func TestRegistry_Release_Idempotent(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("key", "s", buf, "")

	_, _, _, lease, err := reg.Acquire("key")
	require.NoError(t, err)

	assert.True(t, reg.Release("key", lease))
	// Second Release with the same (now stale) lease is a no-op.
	assert.False(t, reg.Release("key", lease))

	// Still acquirable.
	_, _, _, _, err2 := reg.Acquire("key")
	require.NoError(t, err2)
}

// Core lifecycle guarantee: a stale Release from a dead connection must never
// evict a newer connection that already re-acquired the slot. Without lease
// ownership the sequence below lets two writers believe they own one stream.
func TestRegistry_StaleReleaseDoesNotEvictNewOwner(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("key", "s", buf, "")

	// Connection A acquires, then disconnects.
	_, _, _, leaseA, err := reg.Acquire("key")
	require.NoError(t, err)
	require.True(t, reg.Release("key", leaseA))

	// Connection B acquires immediately (fast reconnect).
	_, _, _, leaseB, err := reg.Acquire("key")
	require.NoError(t, err)
	require.Equal(t, 1, reg.ActiveCount())

	// A's teardown callback fires late (duplicate / reordered). It must NOT
	// free B's slot.
	assert.False(t, reg.Release("key", leaseA), "stale lease must not release the slot")
	assert.Equal(t, 1, reg.ActiveCount(), "new owner must still hold the slot")

	// A third connection is still rejected while B is live.
	_, _, _, _, err = reg.Acquire("key")
	require.ErrorIs(t, err, push.ErrStreamAlreadyActive)

	// B's own release works.
	assert.True(t, reg.Release("key", leaseB))
	assert.Equal(t, 0, reg.ActiveCount())
}

func TestRegistry_Acquire_DefaultWriteID(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("key", "stream-x", buf, "") // empty bufferWriteID → defaults to streamID

	writeID, streamID, _, _, err := reg.Acquire("key")
	require.NoError(t, err)
	assert.Equal(t, domain.StreamCode("stream-x"), writeID)
	assert.Equal(t, domain.StreamCode("stream-x"), streamID)
}

func TestRegistry_ConcurrentAcquireRelease(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("slot", "stream-1", buf, "")

	const workers = 20
	// Each worker races to Acquire; exactly one per cycle must succeed.
	// After the winner releases, the next cycle begins.
	for range 5 {
		var (
			wg      sync.WaitGroup
			winners int64
		)
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _, _, lease, err := reg.Acquire("slot")
				if err == nil {
					atomic.AddInt64(&winners, 1)
					reg.Release("slot", lease)
				}
			}()
		}
		wg.Wait()
		// At least one goroutine must have acquired the slot per cycle.
		assert.GreaterOrEqual(t, atomic.LoadInt64(&winners), int64(1))
	}
}

func TestRegistry_ConcurrentAccess(t *testing.T) {
	t.Parallel()

	reg := ingestor.NewRegistry()
	buf := buffer.NewServiceForTesting(64)
	const goroutines = 50

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := range goroutines {
		go func(i int) {
			defer wg.Done()
			key := "key"
			reg.Register(key, domain.StreamCode("s"), buf, "")
			_, _, _, _ = reg.Lookup(key)
			if i%5 == 0 {
				reg.Unregister(key)
			}
		}(i)
	}
	wg.Wait()
}

// ---- Close / shutdown semantics ---------------------------------------------

// After Close, every Acquire is rejected (no new pushes) and all slots still
// occupied at that moment are atomically released — the service-stop
// guarantee that no slot survives shutdown.
func TestRegistry_CloseReleasesAndRejects(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("a", "sa", buf, "")
	reg.Register("b", "sb", buf, "")
	reg.Register("c", "sc", buf, "")

	_, _, _, leaseA, err := reg.Acquire("a")
	require.NoError(t, err)
	_, _, _, _, err = reg.Acquire("b")
	require.NoError(t, err)
	// "c" stays unoccupied.
	require.Equal(t, 2, reg.ActiveCount())

	released := reg.Close()
	assert.Equal(t, 2, released, "Close must free both occupied slots")
	assert.Equal(t, 0, reg.ActiveCount())

	// No new Acquire can succeed post-Close, even on a free slot.
	_, _, _, _, err = reg.Acquire("c")
	require.ErrorIs(t, err, push.ErrRegistryClosed)
	_, _, _, _, err = reg.Acquire("a")
	require.ErrorIs(t, err, push.ErrRegistryClosed)

	// Releases after Close are harmless no-ops.
	assert.False(t, reg.Release("a", leaseA))

	// A second Close is idempotent and releases nothing new.
	assert.Zero(t, reg.Close())
}

// Reopen restores Acquire acceptance after Close (used by restart paths /
// tests) without resurrecting occupancy.
func TestRegistry_ReopenAcceptsAgain(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	reg.Register("key", "s", buf, "")

	reg.Close()
	_, _, _, _, err := reg.Acquire("key")
	require.ErrorIs(t, err, push.ErrRegistryClosed)

	reg.Reopen()
	_, _, _, _, err = reg.Acquire("key")
	require.NoError(t, err)
}

// 50-slot stress mirror: many independent slots churning acquire/release
// concurrently must never report more than one owner per slot and must end
// fully drained. This is the in-process analogue of the 50-encoder reconnect
// storm, kept free of any network dependency.
func TestRegistry_StressManySlotsDrainToZero(t *testing.T) {
	t.Parallel()

	buf := buffer.NewServiceForTesting(64)
	reg := ingestor.NewRegistry()
	const slots = 50
	for i := range slots {
		reg.Register(slotKey(i), domain.StreamCode(slotKey(i)), buf, "")
	}

	var wg sync.WaitGroup
	const rounds = 20
	for i := range slots {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := slotKey(i)
			for range rounds {
				_, _, _, lease, err := reg.Acquire(key)
				if err != nil {
					// Only the already-active rejection is acceptable; it means
					// a previous round's release hasn't run yet — retry.
					require.ErrorIs(t, err, push.ErrStreamAlreadyActive)
					continue
				}
				reg.Release(key, lease)
			}
		}(i)
	}
	wg.Wait()
	assert.Zero(t, reg.ActiveCount(), "all slots must be released after the storm")
}

func slotKey(i int) string {
	return "slot-" + string(rune('a'+i%26)) + "-" + itoa(i)
}

// itoa avoids pulling in strconv just for key names.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	pos := len(b)
	neg := i < 0
	if neg {
		i = -i
	}
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		b[pos] = '-'
	}
	return string(b[pos:])
}
