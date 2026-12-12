package coordinator

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

func TestMemberKey_OrderIndependent(t *testing.T) {
	a := []types.UID{"uid-1", "uid-2", "uid-3"}
	b := []types.UID{"uid-3", "uid-1", "uid-2"}

	if got, want := MemberKey(a, ""), MemberKey(b, ""); got != want {
		t.Errorf("MemberKey must be order-independent:\n got=%q\nwant=%q", got, want)
	}
}

func TestMemberKey_DifferentSetsDiffer(t *testing.T) {
	if MemberKey([]types.UID{"uid-1", "uid-2"}, "") ==
		MemberKey([]types.UID{"uid-1", "uid-3"}, "") {
		t.Error("different member sets must produce different keys")
	}
}

func TestMemberKey_GroupIDFallback(t *testing.T) {
	// Same members but an explicit group ID must not collide with a key built
	// from members alone when the caller chooses to distinguish them.
	k1 := MemberKey([]types.UID{"uid-1"}, "")
	k2 := MemberKey([]types.UID{"uid-1"}, "grp-1")
	if k1 == k2 {
		t.Error("groupID fallback must participate in the key")
	}
	// But the same (members, groupID) pair must stay stable.
	if got, want := MemberKey([]types.UID{"uid-1"}, "grp-1"), k2; got != want {
		t.Errorf("MemberKey not stable: got %q want %q", got, want)
	}
}

func TestGroupCoordinator_SameKeySerializes(t *testing.T) {
	g := New()

	const iterations = 200
	var wg sync.WaitGroup
	concurrent := make(chan struct{}, 8)
	var inside int32
	var maxInside int32

	for i := 0; i < iterations; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			concurrent <- struct{}{}
			defer func() { <-concurrent }()

			unlock := g.Lock("group-a")
			cur := atomic.AddInt32(&inside, 1)
			for {
				peak := atomic.LoadInt32(&maxInside)
				if cur <= peak || atomic.CompareAndSwapInt32(&maxInside, peak, cur) {
					break
				}
			}
			time.Sleep(time.Microsecond)
			atomic.AddInt32(&inside, -1)
			unlock()
		}()
	}
	wg.Wait()

	if maxInside != 1 {
		t.Errorf("same-key lock must be exclusive: max concurrent holders = %d, want 1", maxInside)
	}
}

func TestGroupCoordinator_DifferentKeysRunConcurrently(t *testing.T) {
	g := New()

	unlockA := g.Lock("group-a")
	acquired := make(chan struct{})
	go func() {
		unlockB := g.Lock("group-b")
		close(acquired)
		unlockB()
	}()

	select {
	case <-acquired:
	case <-time.After(2 * time.Second):
		t.Fatal("different group keys must not block each other")
	}
	unlockA()
}

func TestGroupCoordinator_KeyEvictedAfterRelease(t *testing.T) {
	g := New()
	unlock := g.Lock("ephemeral")
	unlock()

	g.mu.Lock()
	_, present := g.locks["ephemeral"]
	g.mu.Unlock()
	if present {
		t.Error("unreferenced lock entries must be evicted to keep the map bounded")
	}
}

func TestGroupCoordinator_KeyRetainedWhileReferenced(t *testing.T) {
	g := New()
	unlock1 := g.Lock("shared")

	done := make(chan struct{})
	go func() {
		unlock2 := g.Lock("shared")
		unlock2()
		close(done)
	}()
	// Hold the first lock long enough for the second goroutine to register its
	// reference while waiting.
	time.Sleep(20 * time.Millisecond)
	g.mu.Lock()
	entry, present := g.locks["shared"]
	refs := 0
	if present {
		refs = entry.ref
	}
	g.mu.Unlock()
	if !present || refs < 2 {
		t.Errorf("waiting holder must keep the key alive: present=%v refs=%d", present, refs)
	}
	unlock1()
	<-done

	g.mu.Lock()
	_, present = g.locks["shared"]
	g.mu.Unlock()
	if present {
		t.Error("key must be evicted once all holders release")
	}
}
