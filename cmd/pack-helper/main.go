// Command pack-helper is the stand-in for the real gpac packaging command in
// the repeatable verification sample. It is a genuine external process driven
// through the same PackageExecutor -> exec.Command chain as production:
//
//   - every invocation appends one line to -counter (the sample counts lines
//     to prove exactly-one execution under the 20x burst);
//   - -sleep keeps the process alive for the simulated packaging duration so
//     the dedup window is observable;
//   - -fail makes the process exit non-zero after recording the invocation,
//     reproducing a packaging-command failure with no retry.
//
// It uses only the Go standard library and is built on demand by the verify
// harness (or via `go build ./cmd/pack-helper`).
package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	counterPath := flag.String("counter", "", "path of the invocation log file (required)")
	inputID := flag.String("input", "", "input id being packaged")
	runID := flag.String("run", "", "run id (fencing token)")
	sleep := flag.Duration("sleep", 0, "simulated packaging duration")
	fail := flag.Bool("fail", false, "exit with status 1 after recording")
	flag.Parse()

	if *counterPath == "" {
		fmt.Fprintln(os.Stderr, "pack-helper: -counter is required")
		os.Exit(2)
	}

	if err := recordInvocation(*counterPath, *inputID, *runID, *fail); err != nil {
		fmt.Fprintf(os.Stderr, "pack-helper: record invocation: %v\n", err)
		os.Exit(2)
	}

	if *sleep > 0 {
		time.Sleep(*sleep)
	}

	if *fail {
		fmt.Fprintf(os.Stderr, "pack-helper: simulated packaging failure for input=%s run=%s\n", *inputID, *runID)
		os.Exit(1)
	}
}

// recordInvocation appends a single JSON-ish line. O_APPEND writes from
// separate processes are atomic for small writes on the platforms the sample
// targets; the sample additionally counts via the executor metrics.
func recordInvocation(path, inputID, runID string, fail bool) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	_, err = fmt.Fprintf(f, "%s\tinput=%s\trun=%s\tfail=%v\n",
		time.Now().UTC().Format(time.RFC3339Nano), inputID, runID, fail)

	return err
}
