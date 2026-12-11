// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

// Command delivery-verify is a repeatable, dependency-free local verification
// sample for the convergent outbound-delivery semantics of the notification
// service. It exercises the REAL notificationservice.CreateNotification path
// and the durable delivery engine with scriptable channels and file-backed
// ledgers.
//
// Subcommands:
//
//	demo                  run all three scenarios in-process and print a report
//	restart-phase1        create backlog in <data-dir> while the channel is down
//	restart-phase2        resume from <data-dir> after a real process restart
//
// The accompanying scripts/verify-delivery.sh builds this binary, runs the Go
// scenario tests and orchestrates the two-process restart.
package main

import (
	"fmt"
	"os"

	"github.com/greenbone/opensight-golang-libraries/pkg/logs"
)

func main() {
	// The sample's own PASS/FAIL report is the observable output; silence the
	// engine's structured logs so the verification transcript stays readable.
	_ = logs.SetupLogger("disabled")

	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}

	var err error
	switch os.Args[1] {
	case "demo", "all":
		err = runDemo()
	case "restart-phase1":
		err = runRestartPhase1(os.Args[2:])
	case "restart-phase2":
		err = runRestartPhase2(os.Args[2:])
	case "-h", "--help", "help":
		usage()
	default:
		usage()
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "VERIFICATION FAILED: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("VERIFICATION PASSED")
}

func usage() {
	fmt.Print(`delivery-verify - convergent delivery verification sample

Usage:
  delivery-verify demo                     run fail->recover, backlog latency and in-process restart scenarios
  delivery-verify restart-phase1 --data D  persist a failing backlog into D and shut down gracefully
  delivery-verify restart-phase2 --data D   resume the ledger in D after a process restart and assert convergence

`)
}

// reportFailure accumulates scenario failures without stopping the whole run.
type report struct {
	failures []string
}

func (r *report) failf(format string, args ...any) {
	r.failures = append(r.failures, fmt.Sprintf(format, args...))
}

func (r *report) ok(condition bool, format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	if condition {
		fmt.Printf("  PASS  %s\n", msg)
	} else {
		fmt.Printf("  FAIL  %s\n", msg)
		r.failf("%s", msg)
	}
}

func (r *report) requireNoError(err error, format string, args ...any) bool {
	msg := fmt.Sprintf(format, args...)
	if err != nil {
		fmt.Printf("  FAIL  %s: %v\n", msg, err)
		r.failf("%s: %v", msg, err)
		return false
	}
	fmt.Printf("  PASS  %s\n", msg)
	return true
}
