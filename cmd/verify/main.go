// Command verify runs the repeatable acceptance scenarios for the idempotent
// packaging trigger. It boots the real HTTP API, the real in-process queue
// workers, the dedup lock, the token-guarded origin store and a real
// pack-helper process as the packaging command, then asserts the concurrency,
// latency, failure-recovery and cleanup-boundary guarantees from the task.
//
// Usage:
//
//	go run ./cmd/verify
//	go run ./cmd/verify -requests 500 -concurrency 50
//	go run ./cmd/verify -helper-bin .verify-bin/pack-helper.exe -keep
//
// Exit code 0 means every acceptance check passed; non-zero means a check
// failed (or the harness could not start).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/dionysia-dev/dionysia/internal/verify"
)

func main() {
	opts := verify.DefaultOptions()

	flag.StringVar(&opts.HelperBin, "helper-bin", os.Getenv("PACK_HELPER_BIN"),
		"path to a prebuilt pack-helper binary (default: build ./cmd/pack-helper)")
	flag.StringVar(&opts.TempDir, "temp-dir", os.Getenv("VERIFY_TEMP_DIR"),
		"parent directory for temporary artifacts")
	flag.BoolVar(&opts.KeepArtifacts, "keep", false, "keep the temporary artifact directory")
	flag.IntVar(&opts.BurstN, "burst", opts.BurstN, "number of concurrent triggers in the burst scenario")
	flag.DurationVar(&opts.BurstWindow, "burst-window", opts.BurstWindow, "maximum trigger arrival spread")
	flag.DurationVar(&opts.CallMaxLatency, "call-max-latency", opts.CallMaxLatency, "per-call latency limit for the burst")
	flag.DurationVar(&opts.JobSleep, "job-sleep", opts.JobSleep, "simulated packaging duration for the burst helper")
	flag.IntVar(&opts.Concurrency, "concurrency", opts.Concurrency, "client concurrency for the latency scenario")
	flag.IntVar(&opts.LatencyRequests, "requests", opts.LatencyRequests, "number of requests in the latency scenario")
	flag.DurationVar(&opts.P95Limit, "p95-limit", opts.P95Limit, "P95 latency limit")
	flag.DurationVar(&opts.P99Limit, "p99-limit", opts.P99Limit, "P99 latency limit")
	flag.IntVar(&opts.QueueWorkers, "workers", opts.QueueWorkers, "in-process queue worker count")
	flag.BoolVar(&opts.Verbose, "verbose", false, "print runner logs")

	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	report, err := verify.Run(ctx, opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "verification harness error: %v\n", err)
		os.Exit(2)
	}

	verify.PrintReport(os.Stdout, report)

	if !report.OK {
		os.Exit(1)
	}
}
