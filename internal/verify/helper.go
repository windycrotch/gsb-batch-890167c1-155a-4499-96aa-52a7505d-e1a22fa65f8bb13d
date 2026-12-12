package verify

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dionysia-dev/dionysia/internal/service"
)

// HelperExecutor runs the standalone pack-helper process as the packaging
// command. It implements service.PackageExecutor and is invoked by the real
// PackageRunner lifecycle, exactly like the production GPACPackageExecutor
// invokes gpac.
type HelperExecutor struct {
	bin         string
	counterPath string
	sleepNanos  atomic.Int64
	fail        atomic.Bool
}

// NewHelperExecutor creates a helper executor writing invocation records to
// counterPath.
func NewHelperExecutor(bin, counterPath string, sleep time.Duration) *HelperExecutor {
	h := &HelperExecutor{bin: bin, counterPath: counterPath}
	h.sleepNanos.Store(int64(sleep))

	return h
}

// SetSleep changes the simulated packaging duration for subsequent runs.
func (h *HelperExecutor) SetSleep(d time.Duration) { h.sleepNanos.Store(int64(d)) }

// SetFail toggles whether the helper process exits non-zero.
func (h *HelperExecutor) SetFail(fail bool) { h.fail.Store(fail) }

// Execute implements service.PackageExecutor by spawning the real helper
// process and waiting for it.
func (h *HelperExecutor) Execute(ctx context.Context, payload service.StreamPayload) error {
	sleep := time.Duration(h.sleepNanos.Load())

	args := []string{
		"-counter", h.counterPath,
		"-input", payload.ID.String(),
		"-run", payload.RunID,
	}

	if sleep > 0 {
		args = append(args, "-sleep", sleep.String())
	}

	if h.fail.Load() {
		args = append(args, "-fail")
	}

	cmd := exec.CommandContext(ctx, h.bin, args...)

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return fmt.Errorf("packaging helper process failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}

	return nil
}

// EnsureHelperBinary returns the path to a usable pack-helper binary, building
// ./cmd/pack-helper from the repository root when explicitBin is empty.
func EnsureHelperBinary(explicitBin, artifactDir string) (string, error) {
	if explicitBin != "" {
		info, statErr := os.Stat(explicitBin)
		if statErr == nil && !info.IsDir() {
			return explicitBin, nil
		}

		return "", fmt.Errorf("configured helper binary %q is not usable: %w", explicitBin, statErr)
	}

	root, err := FindRepoRoot()
	if err != nil {
		return "", err
	}

	suffix := ""
	if runtime.GOOS == "windows" {
		suffix = ".exe"
	}

	binPath := filepath.Join(artifactDir, "pack-helper"+suffix)

	build := exec.Command("go", "build", "-o", binPath, "./cmd/pack-helper")
	build.Dir = root

	var output bytes.Buffer
	build.Stdout = &output
	build.Stderr = &output

	if err := build.Run(); err != nil {
		return "", fmt.Errorf("build pack-helper from %s: %w\n%s", root, err, output.String())
	}

	return binPath, nil
}

// FindRepoRoot walks up from the current working directory until it finds the
// dionysia go.mod. Works for `go run ./cmd/verify` (cwd=repo root) and
// `go test ./internal/verify` (cwd=internal/verify). As a fallback it uses the
// compiled location of this source file, so a built verify binary started from
// another directory still finds the module to build pack-helper from.
func FindRepoRoot() (string, error) {
	if wd, err := os.Getwd(); err == nil {
		if root, err := findRepoRootFrom(wd); err == nil {
			return root, nil
		}
	}

	if _, file, _, ok := runtime.Caller(0); ok {
		if root, err := findRepoRootFrom(filepath.Dir(file)); err == nil {
			return root, nil
		}
	}

	return "", fmt.Errorf("could not locate dionysia repository root (cwd=%s)", mustWorkingDir())
}

func mustWorkingDir() string {
	if wd, err := os.Getwd(); err == nil {
		return wd
	}

	return "unknown"
}

func findRepoRootFrom(start string) (string, error) {
	dir := start

	for {
		data, err := os.ReadFile(filepath.Join(dir, "go.mod"))
		if err == nil && bytes.Contains(data, []byte("module github.com/dionysia-dev/dionysia")) {
			return dir, nil
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod with the dionysia module not found from %s", start)
		}

		dir = parent
	}
}

// CountHelperCalls counts the invocation records appended by pack-helper.
// Each process invocation appends exactly one line.
func CountHelperCalls(counterPath string) (int, error) {
	data, err := os.ReadFile(counterPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}

		return 0, err
	}

	count := 0
	for _, line := range bytes.Split(data, []byte("\n")) {
		if len(bytes.TrimSpace(line)) > 0 {
			count++
		}
	}

	return count, nil
}

func goVersion() string {
	out, err := exec.Command("go", "version").Output()
	if err != nil {
		return runtime.Version()
	}

	return strings.TrimSpace(string(out))
}
