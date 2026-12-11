package runner

import (
	"testing"
)

func TestProcessCleanupForRunnerReflectsBoundary(t *testing.T) {
	defaultRunner := defaultCommandRunner{}
	cases := []struct {
		name   string
		runner CommandRunner
		want   string
	}{
		{"default host runner owns a tree boundary", defaultRunner, processCleanupTreeTerminated},
		{"pointer default runner owns a tree boundary", &defaultRunner, processCleanupTreeTerminated},
		{"docker client delegates cleanup", dockerCommandRunner{}, processCleanupUnknown},
		{"injected runner makes no claim", &stdoutCommandRunner{}, processCleanupUnknown},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if got := processCleanupForRunner(test.runner); got != test.want {
				t.Fatalf("processCleanupForRunner(%T) = %q, want %q", test.runner, got, test.want)
			}
		})
	}
	if processCleanupTreeTerminated == processCleanupUnknown {
		t.Fatal("tree-terminated and unknown cleanup statuses must be distinct")
	}
}
