package ipam

import (
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// failingCreateStorage is a memory storage that fails to create a prefix for a
// configurable set of cidrs. It is used to verify that a failed child prefix
// write does not leave an occupation behind in the parent.
type failingCreateStorage struct {
	Storage
	lock      sync.Mutex
	failCidrs map[string]bool
	// failOnceCidrs fail the first create attempt only.
	failOnceCidrs map[string]bool
}

func newFailingCreateStorage(ctx context.Context) *failingCreateStorage {
	return &failingCreateStorage{
		Storage:       NewMemory(ctx),
		failCidrs:     map[string]bool{},
		failOnceCidrs: map[string]bool{},
	}
}

func (s *failingCreateStorage) Name() string { return "memory-failing-create" }

func (s *failingCreateStorage) CreatePrefix(ctx context.Context, prefix Prefix, namespace string) (Prefix, error) {
	s.lock.Lock()
	fail := s.failCidrs[prefix.Cidr]
	if s.failOnceCidrs[prefix.Cidr] {
		delete(s.failOnceCidrs, prefix.Cidr)
		fail = true
	}
	s.lock.Unlock()
	if fail {
		return Prefix{}, errors.New("injected create failure")
	}
	return s.Storage.CreatePrefix(ctx, prefix, namespace)
}

func (s *failingCreateStorage) FailCidr(cidr string, once bool) {
	s.lock.Lock()
	defer s.lock.Unlock()
	if once {
		s.failOnceCidrs[cidr] = true
		return
	}
	s.failCidrs[cidr] = true
}

// childPrefixesFromStorage returns the cidrs of all prefixes whose parent is
// parentCidr, as stored in the backend.
func childPrefixesFromStorage(t *testing.T, storage Storage, namespace, parentCidr string) []string {
	t.Helper()
	prefixes, err := storage.ReadAllPrefixes(context.Background(), namespace)
	require.NoError(t, err)
	var result []string
	for _, p := range prefixes {
		if p.ParentCidr == parentCidr {
			result = append(result, p.Cidr)
		}
	}
	sort.Strings(result)
	return result
}

func TestIpamer_AcquireChildPrefixFailedCreateLeavesNoReservation(t *testing.T) {
	ctx := t.Context()

	// This test uses a dedicated memory backend, so no external storage is
	// required.
	storage := newFailingCreateStorage(ctx)
	ipam := &ipamer{storage: storage}

	parent, err := ipam.NewPrefix(ctx, "192.168.0.0/24")
	require.NoError(t, err)

	// Let exactly the child prefix that would be allocated fail to be created.
	storage.FailCidr("192.168.0.0/26", true)
	_, err = ipam.AcquireChildPrefix(ctx, parent.Cidr, 26)
	require.Error(t, err)

	afterFailure, err := ipam.PrefixFrom(ctx, parent.Cidr)
	require.NoError(t, err)
	require.Equal(t, uint64(0), afterFailure.Usage().AcquiredPrefixes)
	require.False(t, afterFailure.isParent)
	require.Empty(t, afterFailure.availableChildPrefixes)
	require.Empty(t, childPrefixesFromStorage(t, storage, defaultNamespace, parent.Cidr))

	// The same request must now succeed and produce the same prefix that
	// failed before.
	child, err := ipam.AcquireChildPrefix(ctx, parent.Cidr, 26)
	require.NoError(t, err)
	require.Equal(t, "192.168.0.0/26", child.Cidr)

	afterRetry, err := ipam.PrefixFrom(ctx, parent.Cidr)
	require.NoError(t, err)
	require.Equal(t, uint64(1), afterRetry.Usage().AcquiredPrefixes)
	require.Equal(t, []string{"192.168.0.0/26"}, childPrefixesFromStorage(t, storage, defaultNamespace, parent.Cidr))
}

func TestIpamer_ReleaseChildPrefixReallocatesAddressSpace(t *testing.T) {
	ctx := t.Context()

	testWithBackends(t, func(t *testing.T, ipam *ipamer) {
		parent, err := ipam.NewPrefix(ctx, "192.168.0.0/24")
		require.NoError(t, err)

		first, err := ipam.AcquireChildPrefix(ctx, parent.Cidr, 26)
		require.NoError(t, err)

		err = ipam.ReleaseChildPrefix(ctx, first)
		require.NoError(t, err)

		released, err := ipam.PrefixFrom(ctx, parent.Cidr)
		require.NoError(t, err)
		require.Equal(t, uint64(0), released.Usage().AcquiredPrefixes)

		second, err := ipam.AcquireChildPrefix(ctx, parent.Cidr, 26)
		require.NoError(t, err)
		require.Equal(t, first.Cidr, second.Cidr, "released address space must be reusable")
	})
}

func TestIpamer_ReleaseChildPrefixCountImmediatelyDecreases(t *testing.T) {
	ctx := t.Context()

	testWithBackends(t, func(t *testing.T, ipam *ipamer) {
		parent, err := ipam.NewPrefix(ctx, "10.0.0.0/16")
		require.NoError(t, err)

		var children []*Prefix
		for range 5 {
			child, err := ipam.AcquireChildPrefix(ctx, parent.Cidr, 24)
			require.NoError(t, err)
			children = append(children, child)
		}

		current, err := ipam.PrefixFrom(ctx, parent.Cidr)
		require.NoError(t, err)
		require.Equal(t, uint64(5), current.Usage().AcquiredPrefixes)

		// Release while keeping a stale copy of the child at hand.
		stale := *children[2]
		err = ipam.ReleaseChildPrefix(ctx, &stale)
		require.NoError(t, err)

		current, err = ipam.PrefixFrom(ctx, parent.Cidr)
		require.NoError(t, err)
		require.Equal(t, uint64(4), current.Usage().AcquiredPrefixes)
		require.Len(t, childPrefixesFromStorage(t, ipam.storage, defaultNamespace, parent.Cidr), 4)
	})
}

func TestIpamer_DeletePrefixDeletesChildConsistently(t *testing.T) {
	ctx := t.Context()

	testWithBackends(t, func(t *testing.T, ipam *ipamer) {
		parent, err := ipam.NewPrefix(ctx, "10.10.0.0/24")
		require.NoError(t, err)

		child, err := ipam.AcquireChildPrefix(ctx, parent.Cidr, 26)
		require.NoError(t, err)

		_, err = ipam.DeletePrefix(ctx, child.Cidr)
		require.NoError(t, err)

		current, err := ipam.PrefixFrom(ctx, parent.Cidr)
		require.NoError(t, err)
		require.Equal(t, uint64(0), current.Usage().AcquiredPrefixes)
		require.False(t, current.isParent)
		require.Empty(t, childPrefixesFromStorage(t, ipam.storage, defaultNamespace, parent.Cidr))

		// The address space is available again.
		reacquired, err := ipam.AcquireChildPrefix(ctx, parent.Cidr, 26)
		require.NoError(t, err)
		require.Equal(t, child.Cidr, reacquired.Cidr)
	})
}

func TestIpamer_DeleteParentWithChildrenNotPossible(t *testing.T) {
	ctx := t.Context()

	testWithBackends(t, func(t *testing.T, ipam *ipamer) {
		parent, err := ipam.NewPrefix(ctx, "10.11.0.0/24")
		require.NoError(t, err)

		_, err = ipam.AcquireChildPrefix(ctx, parent.Cidr, 26)
		require.NoError(t, err)

		_, err = ipam.DeletePrefix(ctx, parent.Cidr)
		require.Error(t, err)

		current, err := ipam.PrefixFrom(ctx, parent.Cidr)
		require.NoError(t, err)
		require.Equal(t, uint64(1), current.Usage().AcquiredPrefixes)
	})
}

func TestIpamer_UsageMatchesListedChildren(t *testing.T) {
	ctx := t.Context()

	testWithBackends(t, func(t *testing.T, ipam *ipamer) {
		parent, err := ipam.NewPrefix(ctx, "10.20.0.0/16")
		require.NoError(t, err)

		var children []*Prefix
		for range 10 {
			child, err := ipam.AcquireChildPrefix(ctx, parent.Cidr, 24)
			require.NoError(t, err)
			children = append(children, child)
		}
		for _, child := range children[:4] {
			require.NoError(t, ipam.ReleaseChildPrefix(ctx, child))
		}

		usagePrefix, err := ipam.PrefixFrom(ctx, parent.Cidr)
		require.NoError(t, err)

		cidrs, err := ipam.ReadAllPrefixCidrs(ctx)
		require.NoError(t, err)
		listedChildren := 0
		for _, cidr := range cidrs {
			p, err := ipam.PrefixFrom(ctx, cidr)
			require.NoError(t, err)
			if p.ParentCidr == parent.Cidr {
				listedChildren++
			}
		}

		require.Equal(t, usagePrefix.Usage().AcquiredPrefixes, uint64(listedChildren))
		require.Equal(t, 6, listedChildren)
	})
}

func TestIpamer_ChildPrefixNamespacesAreIsolated(t *testing.T) {
	ctx := t.Context()

	testWithBackends(t, func(t *testing.T, ipam *ipamer) {
		const (
			namespace = "child-isolation"
			cidr      = "10.30.0.0/16"
		)
		require.NoError(t, ipam.CreateNamespace(ctx, namespace))
		t.Cleanup(func() {
			nsCtx := NewContextWithNamespace(ctx, namespace)
			// Children first, a parent with children cannot be deleted.
			for range 2 {
				prefixes, err := ipam.ReadAllPrefixCidrs(nsCtx)
				require.NoError(t, err)
				for _, c := range prefixes {
					_, _ = ipam.DeletePrefix(nsCtx, c)
				}
			}
			_ = ipam.DeleteNamespace(ctx, namespace)
		})

		nsCtx := NewContextWithNamespace(ctx, namespace)

		rootParent, err := ipam.NewPrefix(ctx, cidr)
		require.NoError(t, err)
		nsParent, err := ipam.NewPrefix(nsCtx, cidr)
		require.NoError(t, err)
		require.Equal(t, rootParent.Cidr, nsParent.Cidr)

		rootChild, err := ipam.AcquireChildPrefix(ctx, cidr, 24)
		require.NoError(t, err)
		require.Equal(t, "10.30.0.0/24", rootChild.Cidr)
		require.Equal(t, uint64(1), acquiredPrefixesFromUsage(t, ipam, ctx, cidr))

		// The namespace parent has no children yet, the identical cidr in the
		// root namespace must not leak into it.
		require.Equal(t, uint64(0), acquiredPrefixesFromUsage(t, ipam, nsCtx, cidr))

		nsChild, err := ipam.AcquireChildPrefix(nsCtx, cidr, 24)
		require.NoError(t, err)
		require.Equal(t, rootChild.Cidr, nsChild.Cidr)

		require.NoError(t, ipam.ReleaseChildPrefix(nsCtx, nsChild))
		require.Equal(t, uint64(0), acquiredPrefixesFromUsage(t, ipam, nsCtx, cidr))
		require.Equal(t, uint64(1), acquiredPrefixesFromUsage(t, ipam, ctx, cidr))
	})
}

func TestIpamer_ConcurrentChildPrefixAcquireRelease(t *testing.T) {
	ctx := t.Context()

	testWithBackends(t, func(t *testing.T, ipam *ipamer) {
		parent, err := ipam.NewPrefix(ctx, "10.40.0.0/8")
		require.NoError(t, err)

		const iterations = 200
		latencies := make([]time.Duration, 0, 2*iterations)
		var (
			lock         sync.Mutex
			allocated    []*Prefix
			allocatedSet = map[string]bool{}
		)

		var (
			acquireGroup sync.WaitGroup
			acquireErrs  = make(chan error, iterations)
		)
		for range iterations {
			acquireGroup.Add(1)
			go func() {
				defer acquireGroup.Done()
				start := time.Now()
				child, err := ipam.AcquireChildPrefix(ctx, parent.Cidr, 24)
				elapsed := time.Since(start)

				lock.Lock()
				latencies = append(latencies, elapsed)
				if err == nil {
					allocated = append(allocated, child)
				}
				lock.Unlock()

				if err != nil {
					acquireErrs <- err
				}
			}()
		}
		acquireGroup.Wait()
		close(acquireErrs)
		for err := range acquireErrs {
			require.NoError(t, err)
		}

		require.Len(t, allocated, iterations)
		for _, child := range allocated {
			require.False(t, allocatedSet[child.Cidr], "duplicate child prefix %s allocated", child.Cidr)
			allocatedSet[child.Cidr] = true
		}

		current, err := ipam.PrefixFrom(ctx, parent.Cidr)
		require.NoError(t, err)
		require.Equal(t, uint64(iterations), current.Usage().AcquiredPrefixes)
		require.Len(t, childPrefixesFromStorage(t, ipam.storage, defaultNamespace, parent.Cidr), iterations)

		var (
			releaseGroup sync.WaitGroup
			releaseErrs  = make(chan error, iterations)
		)
		for _, child := range allocated {
			releaseGroup.Add(1)
			go func(child *Prefix) {
				defer releaseGroup.Done()
				start := time.Now()
				err := ipam.ReleaseChildPrefix(ctx, child)
				elapsed := time.Since(start)

				lock.Lock()
				latencies = append(latencies, elapsed)
				lock.Unlock()

				if err != nil {
					releaseErrs <- err
				}
			}(child)
		}
		releaseGroup.Wait()
		close(releaseErrs)
		for err := range releaseErrs {
			require.NoError(t, err)
		}

		current, err = ipam.PrefixFrom(ctx, parent.Cidr)
		require.NoError(t, err)
		require.Equal(t, uint64(0), current.Usage().AcquiredPrefixes)
		require.False(t, current.isParent)
		require.Empty(t, childPrefixesFromStorage(t, ipam.storage, defaultNamespace, parent.Cidr))

		sort.Slice(latencies, func(a, b int) bool { return latencies[a] < latencies[b] })
		p95 := latencies[(len(latencies)*95)/100]
		p99 := latencies[(len(latencies)*99)/100]
		require.LessOrEqual(t, p95, 200*time.Millisecond, "p95 latency too high: %s", p95)
		require.LessOrEqual(t, p99, 500*time.Millisecond, "p99 latency too high: %s", p99)
	})
}

// acquiredPrefixesFromUsage reads a prefix and returns the acquired child
// prefix count of its usage report.
func acquiredPrefixesFromUsage(t *testing.T, ipam Ipamer, ctx context.Context, cidr string) uint64 {
	t.Helper()
	p, err := ipam.PrefixFrom(ctx, cidr)
	require.NoError(t, err)
	return p.Usage().AcquiredPrefixes
}
