package repo_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rios0rios0/dev-toolkit/internal/repo"
)

// gitBinary resolves the git CLI for the end-to-end fixtures. The tests only build local
// repositories and worktrees, so they need no remote and no credentials.
func gitBinary(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("git")
	require.NoError(t, err)
	return path
}

// runGit executes git inside dir with an isolated, identity-providing environment.
func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command(gitBinary(t), args...)
	cmd.Dir = dir
	home := t.TempDir()
	cmd.Env = append(os.Environ(),
		"HOME="+home,
		"GIT_CONFIG_GLOBAL="+filepath.Join(home, ".gitconfig"),
		"GIT_AUTHOR_NAME=Test",
		"GIT_AUTHOR_EMAIL=test@example.com",
		"GIT_COMMITTER_NAME=Test",
		"GIT_COMMITTER_EMAIL=test@example.com",
	)
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "git %s failed: %s", strings.Join(args, " "), string(out))
	return string(out)
}

// initMainRepo creates a real repository on main with one file committed, so worktree
// branches can be created and merged against a genuine history.
func initMainRepo(t *testing.T, path string) {
	t.Helper()
	require.NoError(t, os.MkdirAll(path, 0o700))
	runGit(t, path, "init", "--initial-branch=main")
	require.NoError(t, os.WriteFile(filepath.Join(path, "README.md"), []byte("# repo\n"), 0o600))
	runGit(t, path, "add", "README.md")
	runGit(t, path, "commit", "-m", "initial commit")
}

func worktreePathExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// firstRemovedPath extracts the worktree= field from the first "removed worktree" log
// line, identifying which candidate the interrupted run deleted before stopping.
func firstRemovedPath(logOutput string) string {
	for _, line := range strings.Split(logOutput, "\n") {
		if !strings.Contains(line, "removed worktree") {
			continue
		}
		const marker = "worktree="
		idx := strings.Index(line, marker)
		if idx < 0 {
			continue
		}
		rest := line[idx+len(marker):]
		if end := strings.Index(rest, " "); end >= 0 {
			return strings.Trim(rest[:end], "\"")
		}
		return strings.Trim(rest, "\"")
	}
	return ""
}

// worktreeFixturePaths records the on-disk locations the fixture created, so tests can
// assert existence without rebuilding any path themselves.
type worktreeFixturePaths struct {
	mainRepo string
	outside  string
}

// buildWorktreeFixture creates one repository exercising every classification. A bare
// repository under a hidden sibling directory acts as the purely local "origin": pushes
// and a pruning fetch need no network or credentials, and deleting a branch there is what
// makes the local branch report [gone].
//
//   - wt-merged:   branch merged into main            -> removable (merged)
//   - wt-gone:     branch tracking a deleted upstream -> removable (upstream gone)
//   - wt-orphaned: worktree directory outside root    -> removable (outside root)
//   - wt-locked:   locked worktree                    -> protected
//   - wt-detached: detached HEAD worktree             -> protected
//   - wt-dirty:    uncommitted changes                -> protected
//   - wt-unpushed: commits ahead of its upstream      -> protected
//   - wt-active:   in-root branch, no removal rule    -> kept (active)
func buildWorktreeFixture(t *testing.T, root string) worktreeFixturePaths {
	t.Helper()
	mainRepo := filepath.Join(root, "repo-a")
	initMainRepo(t, mainRepo)

	// A local bare repository stands in for origin, entirely offline. It lives outside
	// the scan root so the repository scanner never mistakes it for a workspace repo.
	remoteParent := t.TempDir()
	remote := filepath.Join(remoteParent, "origin.git")
	runGit(t, remoteParent, "init", "--bare", remote)
	runGit(t, mainRepo, "remote", "add", "origin", remote)
	runGit(t, mainRepo, "push", "-q", "origin", "main")

	// Merged branch: committed on a side branch, then merged into main.
	runGit(t, mainRepo, "checkout", "-q", "-b", "feat/merged")
	require.NoError(t, os.WriteFile(filepath.Join(mainRepo, "merged.txt"), []byte("m\n"), 0o600))
	runGit(t, mainRepo, "add", "merged.txt")
	runGit(t, mainRepo, "commit", "-q", "-m", "merged work")
	runGit(t, mainRepo, "checkout", "-q", "main")
	runGit(t, mainRepo, "merge", "--no-ff", "feat/merged", "-q", "-m", "merge merged branch")

	// Gone branch: pushed to the local bare origin, then deleted there and pruned.
	runGit(t, mainRepo, "checkout", "-q", "-b", "feat/gone")
	require.NoError(t, os.WriteFile(filepath.Join(mainRepo, "gone.txt"), []byte("g\n"), 0o600))
	runGit(t, mainRepo, "add", "gone.txt")
	runGit(t, mainRepo, "commit", "-q", "-m", "gone work")
	runGit(t, mainRepo, "push", "-q", "-u", "origin", "feat/gone")
	runGit(t, mainRepo, "checkout", "-q", "main")
	runGit(t, remote, "update-ref", "-d", "refs/heads/feat/gone")
	runGit(t, mainRepo, "fetch", "-q", "--prune", "origin")

	// Unpushed branch: pushed once to establish an upstream, then a local commit makes
	// the worktree ahead of it.
	runGit(t, mainRepo, "checkout", "-q", "-b", "feat/unpushed")
	runGit(t, mainRepo, "push", "-q", "-u", "origin", "feat/unpushed")
	runGit(t, mainRepo, "checkout", "-q", "main")

	// Protected and active branches without an upstream. The active branch carries a
	// commit that is not merged into main, so no removal rule matches and it is kept.
	for _, branch := range []string{"feat/locked", "feat/dirty"} {
		runGit(t, mainRepo, "branch", branch)
	}
	runGit(t, mainRepo, "checkout", "-q", "-b", "feat/active")
	require.NoError(t, os.WriteFile(filepath.Join(mainRepo, "active.txt"), []byte("active\n"), 0o600))
	runGit(t, mainRepo, "add", "active.txt")
	runGit(t, mainRepo, "commit", "-q", "-m", "active unmerged work")
	runGit(t, mainRepo, "checkout", "-q", "main")

	runGit(t, mainRepo, "worktree", "add", "-q", filepath.Join(root, "repo-a-wt-merged"), "feat/merged")
	runGit(t, mainRepo, "worktree", "add", "-q", filepath.Join(root, "repo-a-wt-gone"), "feat/gone")
	runGit(t, mainRepo, "worktree", "add", "-q", filepath.Join(root, "repo-a-wt-locked"), "feat/locked")
	runGit(t, mainRepo, "worktree", "lock", filepath.Join(root, "repo-a-wt-locked"))
	runGit(t, mainRepo, "worktree", "add", "-q", "--detach", filepath.Join(root, "repo-a-wt-detached"))
	runGit(t, mainRepo, "worktree", "add", "-q", filepath.Join(root, "repo-a-wt-dirty"), "feat/dirty")
	require.NoError(t, os.WriteFile(filepath.Join(root, "repo-a-wt-dirty", "uncommitted.txt"), []byte("dirty\n"), 0o600))
	runGit(t, mainRepo, "worktree", "add", "-q", filepath.Join(root, "repo-a-wt-unpushed"), "feat/unpushed")
	require.NoError(t, os.WriteFile(filepath.Join(root, "repo-a-wt-unpushed", "ahead.txt"), []byte("ahead\n"), 0o600))
	runGit(t, filepath.Join(root, "repo-a-wt-unpushed"), "add", "ahead.txt")
	runGit(t, filepath.Join(root, "repo-a-wt-unpushed"), "commit", "-q", "-m", "unpushed work")
	runGit(t, mainRepo, "worktree", "add", "-q", filepath.Join(root, "repo-a-wt-active"), "feat/active")
	runGit(t, mainRepo, "checkout", "-q", "main")

	// An orphaned worktree lives outside the scan root.
	outside := t.TempDir()
	runGit(t, mainRepo, "branch", "feat/orphan")
	runGit(t, mainRepo, "worktree", "add", "-q", filepath.Join(outside, "wt-orphan"), "feat/orphan")

	return worktreeFixturePaths{mainRepo: mainRepo, outside: outside}
}

func TestWorktreePruneEndToEnd(t *testing.T) {
	// Real git repository and worktree fixtures; no remote or credentials involved.

	t.Run("should remove only disposable worktrees and keep every protected one", func(t *testing.T) {
		// given
		root := t.TempDir()
		fixture := buildWorktreeFixture(t, root)
		var buf bytes.Buffer
		cfg := repo.WorktreePruneConfig{
			RootDir: root, AssumeYes: true,
			Runner: &repo.DefaultGitRunner{}, Output: &buf,
			ProgressPath: filepath.Join(root, "progress.json"),
		}

		// when
		require.NoError(t, repo.RunWorktreePrune(cfg))
		output := buf.String()

		// then the disposable worktrees are gone, including the one outside the root ...
		assert.False(t, worktreePathExists(filepath.Join(root, "repo-a-wt-merged")))
		assert.False(t, worktreePathExists(filepath.Join(root, "repo-a-wt-gone")))
		assert.False(t, worktreePathExists(filepath.Join(fixture.outside, "wt-orphan")))
		// ... while every protected worktree still exists, across the rerun requirement.
		for _, name := range []string{"repo-a-wt-locked", "repo-a-wt-detached", "repo-a-wt-dirty", "repo-a-wt-unpushed", "repo-a-wt-active"} {
			assert.True(t, worktreePathExists(filepath.Join(root, name)), "protected worktree %s must survive", name)
		}
		assert.Contains(t, output, repo.WorktreeKeepLocked)
		assert.Contains(t, output, repo.WorktreeKeepDetached)
		assert.Contains(t, output, repo.WorktreeKeepDirty)
		assert.Contains(t, output, repo.WorktreeKeepUnpushed)
		assert.Contains(t, output, "scan progress")
	})

	t.Run("should keep protected worktrees present through repeated prune runs", func(t *testing.T) {
		// given
		root := t.TempDir()
		buildWorktreeFixture(t, root)
		run := func() {
			var buf bytes.Buffer
			cfg := repo.WorktreePruneConfig{
				RootDir: root, AssumeYes: true,
				Runner: &repo.DefaultGitRunner{}, Output: &buf,
				ProgressPath: filepath.Join(root, "progress.json"),
			}
			require.NoError(t, repo.RunWorktreePrune(cfg))
		}

		// when
		run()
		run()

		// then every protected worktree is still there after two full runs
		for _, name := range []string{"repo-a-wt-locked", "repo-a-wt-detached", "repo-a-wt-dirty", "repo-a-wt-unpushed", "repo-a-wt-active"} {
			assert.True(t, worktreePathExists(filepath.Join(root, name)), "protected worktree %s must survive reruns", name)
		}
	})

	t.Run("should resume from progress without re-asking or re-deleting handled worktrees", func(t *testing.T) {
		// given a first run cancelled right after the first removal lands and its progress
		// is persisted, so the rerun has a completed candidate to skip and pending ones.
		root := t.TempDir()
		fixture := buildWorktreeFixture(t, root)
		progressPath := filepath.Join(root, "progress.json")
		ctx, cancel := context.WithCancel(context.Background())
		var removals int32
		runner := &cancelAfterFirstRemove{inner: &repo.DefaultGitRunner{}, cancel: cancel, count: &removals}

		var firstBuf bytes.Buffer
		firstErr := repo.RunWorktreePrune(repo.WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: runner, Output: &firstBuf,
			Context: ctx, ProgressPath: progressPath,
		})
		require.NoError(t, firstErr)
		require.FileExists(t, progressPath)
		firstOutput := firstBuf.String()
		assert.Contains(t, firstOutput, "interrupted")
		assert.Contains(t, firstOutput, "removed worktree")
		require.Equal(t, int32(1), removals)
		// Remember which worktree the interrupted run removed first.
		firstRemoved := firstRemovedPath(firstOutput)
		require.NotEmpty(t, firstRemoved)

		// when rerunning to completion, counting every git mutation
		var secondRemovals int32
		counting := &cancelAfterFirstRemove{
			inner:  &repo.DefaultGitRunner{},
			cancel: func() {},
			count:  &secondRemovals,
		}
		var secondBuf bytes.Buffer
		require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
			RootDir: root, AssumeYes: true, Runner: counting, Output: &secondBuf,
			ProgressPath: progressPath,
		}))

		// then the first worktree is never removed a second time: the rerun only removes
		// candidates still present, and the completed one stays absent from the list.
		assert.NotContains(t, secondBuf.String(), firstRemoved+"\n")
		finalList := runGit(t, fixture.mainRepo, "worktree", "list", "--porcelain")
		assert.NotContains(t, finalList, firstRemoved)
		for _, name := range []string{"repo-a-wt-locked", "repo-a-wt-detached", "repo-a-wt-dirty", "repo-a-wt-unpushed", "repo-a-wt-active"} {
			assert.True(t, worktreePathExists(filepath.Join(root, name)), "protected worktree %s must survive", name)
		}
		for _, name := range []string{"repo-a-wt-merged", "repo-a-wt-gone"} {
			assert.NotContains(t, finalList, filepath.Join(root, name))
		}
		_, err := os.Stat(progressPath)
		assert.True(t, os.IsNotExist(err))
	})

	t.Run("should not delete anything or write progress during dry-run", func(t *testing.T) {
		// given
		root := t.TempDir()
		buildWorktreeFixture(t, root)
		progressPath := filepath.Join(root, "progress.json")
		var buf bytes.Buffer

		// when
		require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
			RootDir: root, DryRun: true, Runner: &repo.DefaultGitRunner{}, Output: &buf,
			ProgressPath: progressPath,
		}))

		// then every worktree still exists and no progress file was written
		for _, name := range []string{"repo-a-wt-merged", "repo-a-wt-gone", "repo-a-wt-locked", "repo-a-wt-dirty", "repo-a-wt-unpushed"} {
			assert.True(t, worktreePathExists(filepath.Join(root, name)))
		}
		_, err := os.Stat(progressPath)
		assert.True(t, os.IsNotExist(err))
		assert.Contains(t, buf.String(), "would remove worktree")
	})

	t.Run("should only warn and keep worktrees under non-interactive input", func(t *testing.T) {
		// given
		root := t.TempDir()
		buildWorktreeFixture(t, root)
		var buf bytes.Buffer

		// when: a pipe on stdin means the input is not a terminal
		require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
			RootDir: root, Runner: &repo.DefaultGitRunner{}, Output: &buf,
			Input:        strings.NewReader(""),
			ProgressPath: filepath.Join(root, "progress.json"),
		}))

		// then nothing disposable was removed and the warning explains why
		assert.True(t, worktreePathExists(filepath.Join(root, "repo-a-wt-merged")))
		assert.Contains(t, buf.String(), "non-interactive")
	})
}

// TestWorktreePruneRemovalFailureRetry proves the progress file never records a removal
// git refused: the failed candidate stays pending and a later run retries it.
func TestWorktreePruneRemovalFailureRetry(t *testing.T) {
	// given two genuinely disposable, merged worktrees
	root := t.TempDir()
	mainRepo := filepath.Join(root, "repo-a")
	initMainRepo(t, mainRepo)

	makeMerged := func(branch, fileName string) {
		runGit(t, mainRepo, "checkout", "-q", "-b", branch)
		require.NoError(t, os.WriteFile(filepath.Join(mainRepo, fileName), []byte("m\n"), 0o600))
		runGit(t, mainRepo, "add", fileName)
		runGit(t, mainRepo, "commit", "-q", "-m", "merged work "+branch)
		runGit(t, mainRepo, "checkout", "-q", "main")
		runGit(t, mainRepo, "merge", "--no-ff", branch, "-q", "-m", "merge "+branch)
	}
	makeMerged("feat/one", "one.txt")
	makeMerged("feat/two", "two.txt")
	wtOne := filepath.Join(root, "repo-a-wt-one")
	wtTwo := filepath.Join(root, "repo-a-wt-two")
	runGit(t, mainRepo, "worktree", "add", "-q", wtOne, "feat/one")
	runGit(t, mainRepo, "worktree", "add", "-q", wtTwo, "feat/two")

	progressPath := filepath.Join(root, "progress.json")

	// when the first run refuses the removal of wt-two but lets wt-one succeed
	failing := &failingRemoveRunner{inner: &repo.DefaultGitRunner{}, target: wtTwo}
	var firstBuf bytes.Buffer
	require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
		RootDir: root, AssumeYes: true, Runner: failing, Output: &firstBuf,
		ProgressPath: progressPath,
	}))

	// then wt-one is gone and recorded, wt-two still exists and is never marked completed
	assert.False(t, worktreePathExists(wtOne))
	assert.True(t, worktreePathExists(wtTwo))
	require.FileExists(t, progressPath)
	assert.Contains(t, firstBuf.String(), "could not remove worktree")
	assert.Contains(t, firstBuf.String(), "failed=1")
	raw, err := os.ReadFile(progressPath)
	require.NoError(t, err)
	progressText := string(raw)
	// Assert on the worktree directory names: JSON escapes Windows backslashes, so the
	// raw path separator must not be matched literally.
	assert.Contains(t, progressText, "repo-a-wt-one")
	assert.NotContains(t, progressText, "repo-a-wt-two")

	// when the run is retried with a runner that lets git proceed
	var secondBuf bytes.Buffer
	require.NoError(t, repo.RunWorktreePrune(repo.WorktreePruneConfig{
		RootDir: root, AssumeYes: true, Runner: &repo.DefaultGitRunner{}, Output: &secondBuf,
		ProgressPath: progressPath,
	}))

	// then the previously failed wt-two is retried successfully, wt-one (already gone and
	// therefore absent from the fresh scan) is never removed a second time, and the
	// progress file is cleared once nothing remains pending
	assert.False(t, worktreePathExists(wtTwo))
	assert.Contains(t, secondBuf.String(), "removed worktree")
	assert.Contains(t, secondBuf.String(), "failed=0")
	assert.Equal(t, 1, strings.Count(secondBuf.String(), "removed worktree"))
	_, err = os.Stat(progressPath)
	assert.True(t, os.IsNotExist(err))
}

// failingRemoveRunner wraps the real runner and makes one specific `worktree remove
// <target>` call fail, reproducing git refusing a removal without mutating the fixture.
type failingRemoveRunner struct {
	inner  repo.GitRunner
	target string
}

func (r *failingRemoveRunner) Run(dir string, args ...string) error {
	if len(args) == 3 && args[0] == "worktree" && args[1] == "remove" &&
		filepath.Clean(args[2]) == filepath.Clean(r.target) {
		return errors.New("fatal: working tree contains modified files")
	}
	return r.inner.Run(dir, args...)
}

func (r *failingRemoveRunner) Output(dir string, args ...string) string {
	return r.inner.Output(dir, args...)
}

func (r *failingRemoveRunner) Clone(url, target string) error {
	return r.inner.Clone(url, target)
}

// cancelAfterFirstRemove wraps the real runner to cancel the run as soon as the first
// successful `worktree remove` returns, simulating Ctrl+C after one candidate landed.
type cancelAfterFirstRemove struct {
	inner  repo.GitRunner
	cancel context.CancelFunc
	count  *int32
}

func (r *cancelAfterFirstRemove) Run(dir string, args ...string) error {
	err := r.inner.Run(dir, args...)
	if err == nil && len(args) >= 2 && args[0] == "worktree" && args[1] == "remove" {
		*r.count++
		r.cancel()
	}
	return err
}

func (r *cancelAfterFirstRemove) Output(dir string, args ...string) string {
	return r.inner.Output(dir, args...)
}

func (r *cancelAfterFirstRemove) Clone(url, target string) error {
	return r.inner.Clone(url, target)
}
