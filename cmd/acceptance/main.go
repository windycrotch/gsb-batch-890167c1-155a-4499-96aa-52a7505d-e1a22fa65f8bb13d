// Command acceptance runs the repeatable local acceptance sample for the
// draft→sent idempotency guarantees. It requires no AWS credentials and no
// external services: it drives the real internal/sendtx state machine with an
// in-memory transactional store and a fake SES provider.
//
// Run from the repository root:
//
//	go run ./cmd/acceptance
//	make acceptance
//	bash script/acceptance.sh
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"
)

func main() {
	cfg := Config{}
	flag.StringVar(&cfg.OutPath, "out", filepath.Join("doc", "acceptance-report.md"),
		"write the markdown report here (empty string = stdout only)")
	flag.IntVar(&cfg.Concurrency, "concurrency", 200, "number of concurrent send requests in the benchmark")
	flag.IntVar(&cfg.HotRequests, "hot", 40, "number of concurrent requests targeting one draft")
	flag.IntVar(&cfg.BulkDrafts, "bulk", 160, "number of distinct drafts in the benchmark")
	opLatency := flag.Float64("op-latency-ms", 1.0, "emulated per-storage-call latency in ms")
	sesLatency := flag.Float64("ses-latency-ms", 5.0, "emulated SES send latency in ms")
	flag.Parse()

	cfg.StoreOpLatency = time.Duration(*opLatency * float64(time.Millisecond))
	cfg.SESLatency = time.Duration(*sesLatency * float64(time.Millisecond))

	if cfg.HotRequests+cfg.BulkDrafts != cfg.Concurrency {
		fmt.Fprintf(os.Stderr, "invalid configuration: -hot(%d) + -bulk(%d) must equal -concurrency(%d)\n",
			cfg.HotRequests, cfg.BulkDrafts, cfg.Concurrency)
		os.Exit(2)
	}

	report := Report{
		StartedAt: time.Now().UTC(),
		GoVersion: runtime.Version(),
		OSArch:    runtime.GOOS + "/" + runtime.GOARCH,
		CPUCount:  runtime.NumCPU(),
		Config: []string{
			fmt.Sprintf("benchmark: %d concurrent requests, %d on one hot draft, %d distinct drafts",
				cfg.Concurrency, cfg.HotRequests, cfg.BulkDrafts),
			fmt.Sprintf("emulated latency: storage op=%s, SES=%s", cfg.StoreOpLatency, cfg.SESLatency),
			"conflict retry policy: max 3 retries, backoff clamped to [10ms, 50ms]",
			"store: in-memory transactional emulator with DynamoDB conditional semantics",
			"mailer: fake SES counting accepted sends per draft",
		},
	}

	fmt.Println("=== mailbox draft→sent acceptance sample ===")
	report.addSection(sectionConcurrentAppend(cfg))
	report.addSection(sectionPersistenceRecovery(cfg))
	report.addSection(sectionDuplicateContention(cfg))
	report.addSection(sectionPerformanceBenchmark(cfg))

	report.Passed = report.allChecksPass()
	markdown := report.RenderMarkdown()

	if cfg.OutPath != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.OutPath), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "create report directory: %v\n", err)
			os.Exit(2)
		}
		if err := os.WriteFile(cfg.OutPath, []byte(markdown), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write report: %v\n", err)
			os.Exit(2)
		}
		fmt.Printf("report written to %s\n", cfg.OutPath)
	}

	// Console summary of every check.
	for _, s := range report.Sections {
		fmt.Printf("\n## %s\n", s.Title)
		for _, c := range s.Checks {
			mark := "PASS"
			if !c.Pass {
				mark = "FAIL"
			}
			fmt.Printf("  [%s] %s — %s\n", mark, c.Name, c.Detail)
		}
	}

	if report.Passed {
		fmt.Println("\nACCEPTANCE RESULT: PASS")
		return
	}
	fmt.Println("\nACCEPTANCE RESULT: FAIL")
	os.Exit(1)
}
