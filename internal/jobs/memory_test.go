package jobs

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
)

// heapAlloc returns the live heap size after a forced GC.
func heapAlloc() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// TestMixedCancelAndStepWritesMemoryAndTempFiles exercises the documented
// resource boundary: after 200 interleaved cancel and step-write operations,
// resident heap growth stays under 32MB and the job directory holds no
// temporary files.
func TestMixedCancelAndStepWritesMemoryAndTempFiles(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping resource-boundary test in -short mode")
	}
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	setCancelDispatcher(t, nil)

	// Seed 200 jobs, 50 steps each.
	const jobCount, stepCount = 200, 50
	sproutDir := filepath.Join(dir, "sprout-mix")
	if err := os.MkdirAll(sproutDir, 0o700); err != nil {
		t.Fatal(err)
	}
	for j := 0; j < jobCount; j++ {
		f, err := os.Create(filepath.Join(sproutDir, fmt.Sprintf("mix-%03d.jsonl", j)))
		if err != nil {
			t.Fatal(err)
		}
		for s := 0; s < stepCount; s++ {
			step := cook.StepCompletion{
				ID:               cook.StepID(fmt.Sprintf("step-%02d", s)),
				CompletionStatus: cook.StepNotStarted,
				Started:          time.Now(),
			}
			b, _ := jsonMarshal(step)
			f.Write(append(b, '\n'))
		}
		f.Close()
	}

	// Let the first pass settle (file caches, allocations) before measuring.
	if _, err := store.ListAllJobs(0); err != nil {
		t.Fatal(err)
	}
	before := heapAlloc()

	// 200 interleaved operations: alternate cancels and step writes.
	for i := 0; i < 200; i++ {
		jid := fmt.Sprintf("mix-%03d", i%jobCount)
		if i%2 == 0 {
			if _, err := store.CancelJob(jid); err != nil {
				t.Fatalf("cancel %s: %v", jid, err)
			}
		} else {
			// Append a step record directly to the job's log (simulating the
			// listener write path).
			jobFile := filepath.Join(sproutDir, jid+".jsonl")
			f, err := os.OpenFile(jobFile, os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			step := cook.StepCompletion{ID: "step-00", CompletionStatus: cook.StepCompleted, Started: time.Now()}
			b, _ := jsonMarshal(step)
			f.Write(append(b, '\n'))
			f.Close()
		}
		if _, err := store.ListAllJobs(0); err != nil {
			t.Fatal(err)
		}
	}

	after := heapAlloc()
	var growth int64
	if after > before {
		growth = int64(after - before)
	}
	t.Logf("heap growth after 200 mixed ops: %.1f MB (before=%.1f MB after=%.1f MB)",
		float64(growth)/(1<<20), float64(before)/(1<<20), float64(after)/(1<<20))
	if growth > 32<<20 {
		t.Errorf("heap grew by %.1f MB, want <= 32MB", float64(growth)/(1<<20))
	}

	// No temporary files left behind anywhere in the job tree.
	err := filepath.Walk(dir, func(path string, info os.FileInfo, werr error) error {
		if werr != nil {
			return werr
		}
		if info.IsDir() {
			return nil
		}
		name := info.Name()
		if strings.Contains(name, ".tmp") || strings.HasSuffix(name, "~") {
			t.Errorf("leftover temporary file: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
