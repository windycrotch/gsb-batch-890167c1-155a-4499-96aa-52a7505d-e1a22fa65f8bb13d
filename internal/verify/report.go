package verify

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// PrintReport writes a human-readable acceptance report to w. It is used by
// `go run ./cmd/verify` and can be captured in CI logs.
func PrintReport(w io.Writer, report *Report) {
	line := strings.Repeat("=", 78)
	thin := strings.Repeat("-", 78)

	fmt.Fprintln(w, line)
	fmt.Fprintln(w, "Dionysia packaging trigger - idempotency & cleanup verification")
	if report.GoVersion != "" {
		fmt.Fprintf(w, "Go: %s\n", report.GoVersion)
	}

	if report.HelperBin != "" {
		fmt.Fprintf(w, "Packaging command (real helper process): %s\n", report.HelperBin)
	}

	fmt.Fprintln(w, line)

	for _, sc := range report.Scenarios {
		status := "PASS"
		if !sc.OK {
			status = "FAIL"
		}

		fmt.Fprintf(w, "\n[%s] %s  (%s)\n", status, sc.Title, sc.Duration.Round(time.Millisecond))
		fmt.Fprintln(w, thin)

		// Deterministic check order is already insertion order.
		for _, c := range sc.Checks {
			mark := "PASS"
			if !c.OK {
				mark = "FAIL"
			}

			fmt.Fprintf(w, "  [%s] %-52s %s\n", mark, truncate(c.Name, 52), c.Detail)
		}

		if len(sc.Stats) > 0 {
			keys := make([]string, 0, len(sc.Stats))
			for k := range sc.Stats {
				keys = append(keys, k)
			}

			sort.Strings(keys)

			fmt.Fprintln(w, "  -- metrics --")

			for _, k := range keys {
				fmt.Fprintf(w, "       %-30s %s\n", k, sc.Stats[k])
			}
		}
	}

	fmt.Fprintln(w, line)

	if report.OK {
		fmt.Fprintln(w, "RESULT: ALL ACCEPTANCE SCENARIOS PASSED")
	} else {
		fmt.Fprintln(w, "RESULT: VERIFICATION FAILED (see [FAIL] checks above)")
	}

	fmt.Fprintln(w, line)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}

	return s[:n-1] + "…"
}
