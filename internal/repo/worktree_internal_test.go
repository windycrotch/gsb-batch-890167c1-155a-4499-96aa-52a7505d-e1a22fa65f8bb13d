package repo

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeGitRunner is a minimal GitRunner implemented inside the internal test so the test
// package does not have to import internal/testutil/doubles (which itself imports repo).
type fakeGitRunner struct {
	outputs map[string]string
	runErrs map[string]error
	runFunc func(dir string, args ...string) error
	outFunc func(dir string, args ...string) string
}

func newFakeGitRunner() *fakeGitRunner {
	return &fakeGitRunner{
		outputs: make(map[string]string),
		runErrs: make(map[string]error),
	}
}

func (f *fakeGitRunner) withOutput(args []string, output string) *fakeGitRunner {
	f.outputs[strings.Join(args, " ")] = output
	return f
}

func (f *fakeGitRunner) withRemoteHEAD(branch string) *fakeGitRunner {
	ref := "refs/remotes/origin/" + branch
	return f.
		withOutput([]string{"symbolic-ref", "refs/remotes/origin/HEAD"}, ref).
		withOutput([]string{"rev-parse", "--verify", ref}, "abc123")
}

func (f *fakeGitRunner) withRunError(args []string, err error) *fakeGitRunner {
	f.runErrs[strings.Join(args, " ")] = err
	return f
}

func (f *fakeGitRunner) Run(_ string, args ...string) error {
	if f.runFunc != nil {
		return f.runFunc("", args...)
	}
	if err, ok := f.runErrs[strings.Join(args, " ")]; ok {
		return err
	}
	return nil
}

func (f *fakeGitRunner) Output(dir string, args ...string) string {
	if f.outFunc != nil {
		return f.outFunc(dir, args...)
	}
	return f.outputs[strings.Join(args, " ")]
}

func (f *fakeGitRunner) Clone(_, _ string) error { return nil }

func candidateForProgress(repoPath, worktreePath string) WorktreeCandidate {
	return WorktreeCandidate{
		Repo:     filepath.Base(repoPath),
		RepoPath: repoPath,
		Worktree: Worktree{Path: worktreePath, Branch: "feat/done"},
		Reason:   WorktreeReasonMerged,
	}
}

func TestWorktreeProgressStore(t *testing.T) {
	t.Parallel()

	t.Run("should start fresh when the progress file is missing", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()

		// when
		store, err := newWorktreeProgressStore(root, filepath.Join(root, worktreeProgressFileName))

		// then
		require.NoError(t, err)
		assert.False(t, store.IsCompleted("repo|wt"))
		assert.False(t, store.IsSkipped("repo|wt"))
	})

	t.Run("should persist and reload completed and skipped keys", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		path := filepath.Join(root, worktreeProgressFileName)
		store, err := newWorktreeProgressStore(root, path)
		require.NoError(t, err)

		// when
		require.NoError(t, store.MarkCompleted("repo|wt-a"))
		require.NoError(t, store.MarkSkipped("repo|wt-b"))
		reloaded, err := newWorktreeProgressStore(root, path)

		// then
		require.NoError(t, err)
		assert.True(t, reloaded.IsCompleted("repo|wt-a"))
		assert.True(t, reloaded.IsSkipped("repo|wt-b"))
		assert.False(t, reloaded.IsCompleted("repo|wt-b"))
	})

	t.Run("should survive a corrupt progress file by reporting ErrProgressCorrupt", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		path := filepath.Join(root, worktreeProgressFileName)
		require.NoError(t, os.WriteFile(path, []byte("{not valid json"), 0o600))

		// when
		_, err := newWorktreeProgressStore(root, path)

		// then
		require.ErrorIs(t, err, ErrProgressCorrupt)
	})

	t.Run("should reject a progress file written for another scan root", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		other := t.TempDir()
		path := filepath.Join(root, worktreeProgressFileName)
		store, err := newWorktreeProgressStore(other, path)
		require.NoError(t, err)
		require.NoError(t, store.MarkCompleted("repo|wt"))

		// when
		_, err = newWorktreeProgressStore(root, path)

		// then
		require.ErrorIs(t, err, ErrProgressCorrupt)
	})

	t.Run("should reject an unknown progress version", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		path := filepath.Join(root, worktreeProgressFileName)
		require.NoError(t, os.WriteFile(path, []byte(`{"version":99,"root_dir":"`+root+`"}`), 0o600))

		// when
		_, err := newWorktreeProgressStore(root, path)

		// then
		require.ErrorIs(t, err, ErrProgressCorrupt)
	})

	t.Run("should remove the progress file on cleanup", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		path := filepath.Join(root, worktreeProgressFileName)
		store, err := newWorktreeProgressStore(root, path)
		require.NoError(t, err)
		require.NoError(t, store.MarkCompleted("repo|wt"))

		// when
		require.NoError(t, store.Remove())

		// then
		_, statErr := os.Stat(path)
		assert.True(t, os.IsNotExist(statErr))
	})

	t.Run("should treat removing a missing progress file as success", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		store, err := newWorktreeProgressStore(root, filepath.Join(root, worktreeProgressFileName))
		require.NoError(t, err)

		// when / then
		assert.NoError(t, store.Remove())
	})
}

func TestProcessWorktreeRemovalsResume(t *testing.T) {
	t.Parallel()

	newRemovable := func() []WorktreeCandidate {
		return []WorktreeCandidate{
			candidateForProgress("/root/repo", "/root/repo-wt-a"),
			candidateForProgress("/root/repo", "/root/repo-wt-b"),
			candidateForProgress("/root/repo", "/root/repo-wt-c"),
		}
	}

	t.Run("should skip completed candidates without prompting or removing again", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		progressPath := filepath.Join(root, "progress.json")
		store, err := newWorktreeProgressStore(root, progressPath)
		require.NoError(t, err)
		first := newRemovable()
		require.NoError(t, store.MarkCompleted(worktreeProgressKey(first[0])))

		runner := newFakeGitRunner().
			withRunError([]string{"worktree", "remove", "/root/repo-wt-a"}, errors.New("must not run again"))
		var buf bytes.Buffer
		cfg := WorktreePruneConfig{RootDir: root, AssumeYes: true, Runner: runner, Output: &buf}

		// when
		removed, kept, failed := ProcessWorktreeRemovals(context.Background(), newRemovable(), cfg, NewLogger(&buf), store)

		// then
		assert.Equal(t, 2, removed)
		assert.Zero(t, kept)
		assert.Zero(t, failed)
		assert.Contains(t, buf.String(), "already removed in a previous run")
	})

	t.Run("should not prompt again for a candidate declined in a previous run", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		progressPath := filepath.Join(root, "progress.json")
		store, err := newWorktreeProgressStore(root, progressPath)
		require.NoError(t, err)
		first := newRemovable()
		require.NoError(t, store.MarkSkipped(worktreeProgressKey(first[1])))

		runner := newFakeGitRunner()
		var buf bytes.Buffer
		cfg := WorktreePruneConfig{RootDir: root, AssumeYes: true, Runner: runner, Output: &buf}

		// when
		removed, kept, failed := ProcessWorktreeRemovals(context.Background(), newRemovable(), cfg, NewLogger(&buf), store)

		// then
		assert.Equal(t, 2, removed)
		assert.Equal(t, 1, kept)
		assert.Zero(t, failed)
		assert.Contains(t, buf.String(), "kept in a previous run")
	})

	t.Run("should retry candidates whose earlier removal failed", func(t *testing.T) {
		t.Parallel()
		// given the first run fails on wt-b; it must not be recorded as completed
		root := t.TempDir()
		progressPath := filepath.Join(root, "progress.json")
		store, err := newWorktreeProgressStore(root, progressPath)
		require.NoError(t, err)

		failing := newFakeGitRunner().
			withRunError([]string{"worktree", "remove", "/root/repo-wt-b"}, errors.New("git refused"))
		var firstBuf bytes.Buffer
		cfg := WorktreePruneConfig{RootDir: root, AssumeYes: true, Runner: failing, Output: &firstBuf}
		removed, _, failed := ProcessWorktreeRemovals(context.Background(), newRemovable(), cfg, NewLogger(&firstBuf), store)
		require.Equal(t, 2, removed)
		require.Equal(t, 1, failed)

		// when the rerun uses a runner that always succeeds
		var secondBuf bytes.Buffer
		cfg.Runner = newFakeGitRunner()
		removed, kept, failed := ProcessWorktreeRemovals(context.Background(), newRemovable(), cfg, NewLogger(&secondBuf), store)

		// then: wt-a is skipped as completed, wt-b is retried and removed
		assert.Equal(t, 1, removed)
		assert.Zero(t, kept)
		assert.Zero(t, failed)
		assert.True(t, store.IsCompleted(worktreeProgressKey(newRemovable()[1])))
	})

	t.Run("should stop processing when the context is cancelled", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		progressPath := filepath.Join(root, "progress.json")
		store, err := newWorktreeProgressStore(root, progressPath)
		require.NoError(t, err)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		runner := newFakeGitRunner()
		var buf bytes.Buffer
		cfg := WorktreePruneConfig{RootDir: root, AssumeYes: true, Runner: runner, Output: &buf}

		// when
		removed, kept, failed := ProcessWorktreeRemovals(ctx, newRemovable(), cfg, NewLogger(&buf), store)

		// then
		assert.Zero(t, removed)
		assert.Zero(t, kept)
		assert.Zero(t, failed)
		assert.Contains(t, buf.String(), "interrupted")
	})
}

func TestRunWorktreePruneProgressLifecycle(t *testing.T) {
	t.Parallel()

	porcelainFor := func(root string) string {
		return "worktree " + root + "/repo-a\nHEAD abc123\nbranch refs/heads/main\n\n" +
			"worktree " + root + "/repo-a-wt-1\nHEAD def456\nbranch refs/heads/feat/one\n\n" +
			"worktree " + root + "/repo-a-wt-2\nHEAD ghi789\nbranch refs/heads/feat/two\n"
	}

	configuredRunner := func(root string) *fakeGitRunner {
		return newFakeGitRunner().
			withOutput([]string{"worktree", "list", "--porcelain"}, porcelainFor(root)).
			withRemoteHEAD("main").
			withOutput([]string{"branch", "--merged", "main"}, "* main\n+ feat/one\n+ feat/two")
	}

	t.Run("should delete the progress file after a fully successful run", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		createTestGitRepo(t, root+"/repo-a")
		progressPath := filepath.Join(root, "progress.json")
		var buf bytes.Buffer
		cfg := WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: configuredRunner(root),
			Output: &buf, ProgressPath: progressPath,
		}

		// when
		require.NoError(t, RunWorktreePrune(cfg))

		// then
		_, err := os.Stat(progressPath)
		assert.True(t, os.IsNotExist(err))
		assert.Contains(t, buf.String(), "removed=2")
	})

	t.Run("should keep the progress file and resume when a run had failures", func(t *testing.T) {
		t.Parallel()
		// given the first run fails on one worktree
		root := t.TempDir()
		createTestGitRepo(t, root+"/repo-a")
		progressPath := filepath.Join(root, "progress.json")
		var firstBuf bytes.Buffer
		first := WorktreePruneConfig{
			RootDir: root, AssumeYes: true,
			Runner: configuredRunner(root).
				withRunError([]string{"worktree", "remove", root + "/repo-a-wt-2"}, errors.New("git refused")),
			Output: &firstBuf, ProgressPath: progressPath,
		}
		require.NoError(t, RunWorktreePrune(first))
		require.FileExists(t, progressPath)

		// when rerunning with a healthy runner
		var secondBuf bytes.Buffer
		second := WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: configuredRunner(root),
			Output: &secondBuf, ProgressPath: progressPath,
		}
		require.NoError(t, RunWorktreePrune(second))

		// then the successful worktree is not removed twice and the failed one is retried
		assert.Contains(t, firstBuf.String(), "failed=1")
		assert.Contains(t, secondBuf.String(), "already removed in a previous run")
		assert.Contains(t, secondBuf.String(), "removed worktree")
		assert.Contains(t, secondBuf.String(), "failed=0")
		_, err := os.Stat(progressPath)
		assert.True(t, os.IsNotExist(err))
	})

	t.Run("should start a fresh run instead of crashing on a corrupt progress file", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		createTestGitRepo(t, root+"/repo-a")
		progressPath := filepath.Join(root, "progress.json")
		require.NoError(t, os.WriteFile(progressPath, []byte("not-json"), 0o600))
		var buf bytes.Buffer
		cfg := WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: configuredRunner(root),
			Output: &buf, ProgressPath: progressPath,
		}

		// when
		require.NoError(t, RunWorktreePrune(cfg))

		// then
		assert.Contains(t, buf.String(), "ignoring unusable progress file")
		assert.Contains(t, buf.String(), "removed=2")
		_, err := os.Stat(progressPath)
		assert.True(t, os.IsNotExist(err))
	})

	t.Run("should never write progress during dry-run", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		createTestGitRepo(t, root+"/repo-a")
		progressPath := filepath.Join(root, "progress.json")
		runner := configuredRunner(root)
		var buf bytes.Buffer
		cfg := WorktreePruneConfig{
			RootDir: root, DryRun: true, Runner: runner,
			Output: &buf, ProgressPath: progressPath,
		}

		// when
		require.NoError(t, RunWorktreePrune(cfg))

		// then
		_, err := os.Stat(progressPath)
		assert.True(t, os.IsNotExist(err))
		assert.Contains(t, buf.String(), "would remove worktree")
	})
}

func TestScanWorktreesProgress(t *testing.T) {
	t.Parallel()

	t.Run("should report progress for every repository and finish all of them", func(t *testing.T) {
		t.Parallel()
		// given
		root := t.TempDir()
		const repoCount = 30
		repos := make([]string, repoCount)
		runner := newFakeGitRunner().
			withOutput([]string{"worktree", "list", "--porcelain"}, "")
		for i := range repos {
			repos[i] = filepath.Join(root, "repo-"+strconv.Itoa(i))
		}

		var mu sync.Mutex
		var reports []int
		// when
		candidates, err := ScanWorktreesProgress(context.Background(), repos, root, runner, func(done, total int) {
			mu.Lock()
			defer mu.Unlock()
			assert.Equal(t, repoCount, total)
			reports = append(reports, done)
		})

		// then every repository produced exactly one progress report covering every value
		// from 1 to the total. Parallel workers do not guarantee arrival order, so the
		// reports are sorted before checking the sequence rather than assumed ordered.
		require.NoError(t, err)
		assert.Empty(t, candidates)
		require.Len(t, reports, repoCount)
		sort.Ints(reports)
		for i, done := range reports {
			assert.Equal(t, i+1, done)
		}
	})

	t.Run("should stop dispatching repositories when the context is cancelled", func(t *testing.T) {
		t.Parallel()
		// given a runner that blocks until the test releases it
		root := t.TempDir()
		const repoCount = 8
		repos := make([]string, repoCount)
		for i := range repos {
			repos[i] = filepath.Join(root, "repo-"+strconv.Itoa(i))
		}
		release := make(chan struct{})
		started := make(chan struct{}, repoCount)
		runner := newFakeGitRunner()
		runner.outFunc = func(_ string, _ ...string) string {
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
			return ""
		}
		ctx, cancel := context.WithCancel(context.Background())

		var wg sync.WaitGroup
		wg.Add(1)
		var scanErr error
		go func() {
			defer wg.Done()
			_, scanErr = ScanWorktreesProgress(ctx, repos, root, runner, nil)
		}()
		<-started
		cancel()
		close(release)
		wg.Wait()

		// then
		assert.ErrorIs(t, scanErr, context.Canceled)
	})
}

func TestWorktreePrunePerformance(t *testing.T) {
	// Wall-clock budgets from the cleanup requirement. Not parallel: the bounds apply
	// to the whole machine, not to a single goroutine.

	const (
		repoCount         = 200
		candidatesPerRepo = 3
	)

	stubFor := func(root string) *fakeGitRunner {
		records := []string{"worktree " + root + "/repo\nHEAD aaa\nbranch refs/heads/main"}
		branches := make([]string, 0, candidatesPerRepo)
		for i := 0; i < candidatesPerRepo; i++ {
			branch := "feat/" + strconv.Itoa(i)
			branches = append(branches, "+ "+branch)
			records = append(records,
				"worktree "+root+"/repo-wt-"+strconv.Itoa(i)+"\nHEAD bbb\nbranch refs/heads/"+branch)
		}
		return newFakeGitRunner().
			withOutput([]string{"worktree", "list", "--porcelain"}, strings.Join(records, "\n\n")+"\n").
			withRemoteHEAD("main").
			withOutput([]string{"branch", "--merged", "main"}, "* main\n"+strings.Join(branches, "\n"))
	}

	reposUnder := func(root string) []string {
		repos := make([]string, repoCount)
		for i := range repos {
			repos[i] = filepath.Join(root, "repo-"+strconv.Itoa(i))
		}
		return repos
	}

	t.Run("should emit the first scan progress within 2 seconds for 200 repositories", func(t *testing.T) {
		// given 200 repositories, three candidates each, answered instantly by a stub
		root := t.TempDir()
		runner := stubFor(root)
		repos := reposUnder(root)
		first := make(chan struct{})
		var once sync.Once

		// when
		start := time.Now()
		candidates, err := ScanWorktreesProgress(context.Background(), repos, root, runner, func(done, total int) {
			once.Do(func() {
				assert.Equal(t, repoCount, total)
				close(first)
			})
		})
		firstProgress := time.Since(start)

		// then
		require.NoError(t, err)
		require.Len(t, candidates, repoCount*(candidatesPerRepo+1))
		select {
		case <-first:
		default:
			t.Fatal("first progress callback was never invoked")
		}
		assert.Less(t, firstProgress, 2*time.Second)
	})

	t.Run("should keep the dry-run P95 under 8 seconds across repeated runs", func(t *testing.T) {
		// given one discoverable repository; the stub makes every scan answer identically
		root := t.TempDir()
		createTestGitRepo(t, filepath.Join(root, "repo-0"))
		const runs = 20
		durations := make([]time.Duration, runs)

		// when
		for i := 0; i < runs; i++ {
			var buf bytes.Buffer
			cfg := WorktreePruneConfig{
				RootDir: root, DryRun: true, Runner: stubFor(root), Output: &buf,
				ProgressPath: filepath.Join(t.TempDir(), "progress.json"),
			}
			start := time.Now()
			require.NoError(t, RunWorktreePrune(cfg))
			durations[i] = time.Since(start)
			assert.Contains(t, buf.String(), "would remove worktree")
		}

		// then
		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
		p95 := durations[(runs*95)/100-1]
		assert.Less(t, p95, 8*time.Second)
	})

	t.Run("should persist each removal within 300 milliseconds of the decision", func(t *testing.T) {
		// given
		root := t.TempDir()
		progressPath := filepath.Join(root, "progress.json")
		store, err := newWorktreeProgressStore(root, progressPath)
		require.NoError(t, err)
		cfg := WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: newFakeGitRunner(), Output: io.Discard,
		}
		candidates := make([]WorktreeCandidate, 25)
		for i := range candidates {
			candidates[i] = candidateForProgress(root+"/repo", root+"/repo-wt-"+strconv.Itoa(i))
		}

		// when: measure the wall time from entering each removal to its persisted state
		maxObserved := time.Duration(0)
		for _, c := range candidates {
			start := time.Now()
			removed, _, failed := ProcessWorktreeRemovals(
				context.Background(), []WorktreeCandidate{c}, cfg, NewLogger(io.Discard), store,
			)
			elapsed := time.Since(start)
			require.Equal(t, 1, removed)
			require.Zero(t, failed)
			require.True(t, store.IsCompleted(worktreeProgressKey(c)))
			if elapsed > maxObserved {
				maxObserved = elapsed
			}
		}

		// then
		assert.Less(t, maxObserved, 300*time.Millisecond)
	})
}

// createTestGitRepo mirrors the external test package's createGitRepo helper so internal
// tests can create a directory the repository scanner will discover.
func createTestGitRepo(t *testing.T, path string) {
	t.Helper()
	// nosemgrep: go.lang.correctness.permissions.file_permission.incorrect-default-permission
	require.NoError(t, os.MkdirAll(filepath.Join(path, ".git"), 0o700))
}
