package service

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guohuiyuan/music-lib/model"
)

func songItems(source string, count int) SearchItems {
	songs := make([]model.Song, count)
	for i := range songs {
		songs[i] = model.Song{
			ID:     fmt.Sprintf("%s-%d", source, i),
			Name:   fmt.Sprintf("%s song %d", source, i),
			Source: source,
		}
	}
	return SearchItems{Songs: songs}
}

func TestAggregateReturnsFastSourcesWithoutWaitingForSlowOnes(t *testing.T) {
	release := make(chan struct{})
	defer close(release)

	runs := []SourceRun{
		{Source: "fast", Run: func(ctx context.Context) (SearchItems, error) {
			return songItems("fast", 2), nil
		}},
		{Source: "slow", Run: func(ctx context.Context) (SearchItems, error) {
			select {
			case <-release:
				return songItems("slow", 3), nil
			case <-ctx.Done():
				return SearchItems{}, ctx.Err()
			}
		}},
	}

	start := time.Now()
	result := Aggregate(context.Background(), runs, AggregateOptions{
		Budget:                 time.Second,
		GraceAfterFirstSuccess: 150 * time.Millisecond,
	})
	elapsed := time.Since(start)

	if elapsed > 600*time.Millisecond {
		t.Fatalf("aggregate took %s, expected to be bounded by the grace period", elapsed)
	}
	if len(result.Items.Songs) != 2 {
		t.Fatalf("expected only fast source songs, got %d", len(result.Items.Songs))
	}
	if result.Reports[0].Status != SourceStatusSuccess {
		t.Fatalf("fast source status = %s", result.Reports[0].Status)
	}
	if result.Reports[1].Status != SourceStatusTimeout {
		t.Fatalf("slow source status = %s, want timeout", result.Reports[1].Status)
	}
	if !result.Partial {
		t.Fatal("expected partial result")
	}
}

func TestAggregateReportsFailuresWithoutFailingWholeSearch(t *testing.T) {
	runs := []SourceRun{
		{Source: "ok", Run: func(ctx context.Context) (SearchItems, error) {
			return songItems("ok", 1), nil
		}},
		{Source: "boom", Run: func(ctx context.Context) (SearchItems, error) {
			return SearchItems{}, errors.New("upstream 500")
		}},
		{Source: "panic", Run: func(ctx context.Context) (SearchItems, error) {
			panic("unexpected nil map")
		}},
		{Source: "unsupported", Run: nil},
	}

	result := Aggregate(context.Background(), runs, AggregateOptions{Budget: time.Second})
	if len(result.Items.Songs) != 1 || result.Items.Songs[0].Source != "ok" {
		t.Fatalf("successful source result lost: %+v", result.Items.Songs)
	}

	wantStatus := []SourceStatus{
		SourceStatusSuccess,
		SourceStatusFailed,
		SourceStatusFailed,
		SourceStatusUnsupported,
	}
	for i, want := range wantStatus {
		if result.Reports[i].Status != want {
			t.Errorf("report %d status = %s, want %s", i, result.Reports[i].Status, want)
		}
	}
	if !result.Partial {
		t.Fatal("expected partial result")
	}
}

func TestAggregateResponseNeverMixesRequests(t *testing.T) {
	// Simulate two overlapping requests for different keywords against the
	// same source and ensure each response carries only its own items.
	slowFirst := make(chan struct{})
	var firstDone atomic.Bool

	source := func(ctx context.Context) (SearchItems, error) {
		if !firstDone.CompareAndSwap(false, true) {
			return SongItemsNamed("second"), nil
		}
		<-slowFirst
		return SongItemsNamed("first"), nil
	}

	firstResult := make(chan AggregateResult, 1)
	go func() {
		firstResult <- Aggregate(context.Background(), []SourceRun{{Source: "s", Run: source}}, AggregateOptions{Budget: time.Second})
	}()

	// Wait until the first call has grabbed the source, then run the second
	// to completion before releasing the first.
	for !firstDone.Load() {
		time.Sleep(time.Millisecond)
	}
	second := Aggregate(context.Background(), []SourceRun{{Source: "s", Run: source}}, AggregateOptions{Budget: time.Second})
	close(slowFirst)
	first := <-firstResult

	if got := second.Items.Songs[0].Name; got != "second" {
		t.Fatalf("second response mixed content: %q", got)
	}
	if got := first.Items.Songs[0].Name; got != "first" {
		t.Fatalf("first response mixed content: %q", got)
	}
}

// SongItemsNamed is a tiny helper for the request-isolation test.
func SongItemsNamed(name string) SearchItems {
	return SearchItems{Songs: []model.Song{{ID: name, Name: name, Source: "s"}}}
}

func TestAggregateStopsWaitingWhenCallerDisconnects(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	runs := []SourceRun{
		{Source: "cooperative", Run: func(runCtx context.Context) (SearchItems, error) {
			<-runCtx.Done()
			return SearchItems{}, runCtx.Err()
		}},
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	result := Aggregate(ctx, runs, AggregateOptions{
		Budget:                 5 * time.Second,
		GraceAfterFirstSuccess: 5 * time.Second,
	})
	elapsed := time.Since(start)

	if elapsed > time.Second {
		t.Fatalf("aggregate ignored cancellation for %s", elapsed)
	}
	if result.Reports[0].Status != SourceStatusCanceled {
		t.Fatalf("status = %s, want canceled", result.Reports[0].Status)
	}
}

func TestAggregateHonorsHardBudgetEvenWithoutSuccess(t *testing.T) {
	runs := []SourceRun{
		{Source: "stuck", Run: func(ctx context.Context) (SearchItems, error) {
			<-ctx.Done()
			return SearchItems{}, ctx.Err()
		}},
	}
	start := time.Now()
	result := Aggregate(context.Background(), runs, AggregateOptions{Budget: 120 * time.Millisecond})
	elapsed := time.Since(start)

	if elapsed > 800*time.Millisecond {
		t.Fatalf("budget not enforced, took %s", elapsed)
	}
	if result.Reports[0].Status != SourceStatusTimeout {
		t.Fatalf("status = %s, want timeout", result.Reports[0].Status)
	}
}

func TestAggregateConcurrentSearchesAreRaceFree(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			source := fmt.Sprintf("s%d", i)
			runs := []SourceRun{
				{Source: source, Run: func(ctx context.Context) (SearchItems, error) {
					return songItems(source, 3), nil
				}},
			}
			result := Aggregate(context.Background(), runs, AggregateOptions{Budget: time.Second})
			if len(result.Items.Songs) != 3 {
				t.Errorf("request %d got %d songs", i, len(result.Items.Songs))
			}
			for _, song := range result.Items.Songs {
				if song.Source != source {
					t.Errorf("request %d got foreign song from %s", i, song.Source)
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestSearchSessionSupersedesPreviousRequest(t *testing.T) {
	registry := NewSearchSessionRegistry()
	first, finishFirst := registry.Begin(context.Background(), "client-1")
	defer finishFirst()

	second, finishSecond := registry.Begin(context.Background(), "client-1")
	defer finishSecond()

	select {
	case <-first.Ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("previous session was not canceled")
	}
	if !first.WasSuperseded() {
		t.Fatal("previous session should be marked superseded")
	}
	select {
	case <-second.Ctx.Done():
		t.Fatal("newest session must stay alive")
	default:
	}
}

func TestSearchSessionDoesNotGroupAnonymousRequests(t *testing.T) {
	registry := NewSearchSessionRegistry()
	first, finishFirst := registry.Begin(context.Background(), "")
	defer finishFirst()
	second, finishSecond := registry.Begin(context.Background(), "")
	defer finishSecond()

	select {
	case <-first.Ctx.Done():
		t.Fatal("anonymous requests must not cancel each other")
	default:
	}
	select {
	case <-second.Ctx.Done():
		t.Fatal("anonymous requests must not cancel each other")
	default:
	}
}

func TestSearchSessionFinishCancelsOwnContextAndCleansUp(t *testing.T) {
	registry := NewSearchSessionRegistry()
	session, finish := registry.Begin(context.Background(), "client-2")
	finish()

	select {
	case <-session.Ctx.Done():
	default:
		t.Fatal("finish should cancel the session context")
	}

	registry.mu.Lock()
	remaining := len(registry.sessions)
	registry.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("registry leaked %d sessions", remaining)
	}
}

// TestAggregateAbandonedRequestsDoNotLeakGoroutines checks that requests whose
// callers went away (client disconnect or supersede) release every worker: no
// goroutine may stay parked in the slot queue or the outcome channel.
func TestAggregateAbandonedRequestsDoNotLeakGoroutines(t *testing.T) {
	baseline := runtime.NumGoroutine()

	const requests = 200
	var wg sync.WaitGroup
	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			cancel() // already-abandoned request
			runs := []SourceRun{
				{Source: "a", Run: func(runCtx context.Context) (SearchItems, error) {
					<-runCtx.Done()
					return SearchItems{}, runCtx.Err()
				}},
				{Source: "b", Run: func(runCtx context.Context) (SearchItems, error) {
					<-runCtx.Done()
					return SearchItems{}, runCtx.Err()
				}},
			}
			Aggregate(ctx, runs, AggregateOptions{Budget: 200 * time.Millisecond})
		}()
	}
	wg.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.GC()
		if runtime.NumGoroutine() <= baseline+20 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines grew from %d to %d after %d abandoned requests",
				baseline, runtime.NumGoroutine(), requests)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
