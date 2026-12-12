package jobs

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
)

func jsonMarshal(v any) ([]byte, error) { return json.Marshal(v) }

// seedJobs writes sampleJobs jobs, each with stepsPerJob step records, under a
// single sprout. Returns the store and its directory.
func seedJobs(tb testing.TB, sampleJobs, stepsPerJob int) (*Store, string) {
	tb.Helper()
	dir := tb.TempDir()
	store := NewStoreWithDir(dir)
	sproutDir := filepath.Join(dir, "sprout-bench")
	if err := os.MkdirAll(sproutDir, 0o700); err != nil {
		tb.Fatal(err)
	}
	base := time.Now().Add(-time.Hour)
	for j := 0; j < sampleJobs; j++ {
		jid := fmt.Sprintf("job-%04d", j)
		f, err := os.Create(filepath.Join(sproutDir, jid+".jsonl"))
		if err != nil {
			tb.Fatal(err)
		}
		var buf []byte
		for s := 0; s < stepsPerJob; s++ {
			step := cook.StepCompletion{
				ID:               cook.StepID(fmt.Sprintf("step-%02d", s)),
				CompletionStatus: cook.StepCompleted,
				Started:          base.Add(time.Duration(j) * time.Second),
				Duration:         time.Second,
			}
			b, _ := jsonMarshal(step)
			buf = append(buf, b...)
			buf = append(buf, '\n')
		}
		if _, err := f.Write(buf); err != nil {
			tb.Fatal(err)
		}
		f.Close()
	}
	return store, dir
}

// TestListAllJobsPerformance guards the list-query latency budget at the
// documented sample scale: 200 jobs with 50 steps each. P95 must be under
// 150ms and P99 under 300ms.
func TestListAllJobsPerformance(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping performance test in -short mode")
	}
	const jobCount, stepCount, iterations = 200, 50, 60
	store, _ := seedJobs(t, jobCount, stepCount)

	// Warm the OS file cache and validate correctness once.
	first, err := store.ListAllJobs(0)
	if err != nil {
		t.Fatal(err)
	}
	if len(first) != jobCount {
		t.Fatalf("listed %d jobs, want %d", len(first), jobCount)
	}
	for _, s := range first {
		if s.Total != stepCount {
			t.Fatalf("job %s total = %d, want %d", s.JID, s.Total, stepCount)
		}
	}

	samples := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		start := time.Now()
		if _, err := store.ListAllJobs(0); err != nil {
			t.Fatal(err)
		}
		samples = append(samples, time.Since(start))
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	p95 := samples[len(samples)*95/100]
	p99 := samples[len(samples)*99/100]
	t.Logf("ListAllJobs over %d jobs x %d steps: p50=%v p95=%v p99=%v max=%v",
		jobCount, stepCount, samples[len(samples)/2], p95, p99, samples[len(samples)-1])
	if p95 > 150*time.Millisecond {
		t.Errorf("p95 = %v, want <= 150ms", p95)
	}
	if p99 > 300*time.Millisecond {
		t.Errorf("p99 = %v, want <= 300ms", p99)
	}
}

func BenchmarkListAllJobs_200x50(b *testing.B) {
	store, _ := seedJobs(b, 200, 50)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := store.ListAllJobs(0); err != nil {
			b.Fatal(err)
		}
	}
}
