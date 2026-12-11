package internal

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// writeWorkingFile creates a file inside a working directory tree so tests can
// verify the tree is (or is not) removed by cleanup.
func writeWorkingFile(t *testing.T, dir string) {
	t.Helper()

	require.NoError(t, os.MkdirAll(filepath.Join(dir, "github.com", "example", "repo"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "github.com", "example", "repo", "repo.bundle"), []byte("bundle"), 0o600))
}

// TestCleanupWorkingDirRemovesDefaultWorkingDir covers the common case: the
// round's working tree under <backupDir>/.working is removed when the round
// ends, whatever the round's outcome.
func TestCleanupWorkingDirRemovesDefaultWorkingDir(t *testing.T) {
	backupDir := t.TempDir()
	workingDir := filepath.Join(backupDir, workingDIRName)

	writeWorkingFile(t, workingDir)

	cleanupWorkingDir(workingDir, backupDir)

	require.NoDirExists(t, workingDir)
	require.DirExists(t, backupDir)
}

// TestCleanupWorkingDirRemovesDefaultWorkingDirWhenUnset verifies cleanup also
// works when no explicit working directory was resolved (empty argument).
func TestCleanupWorkingDirRemovesDefaultWorkingDirWhenUnset(t *testing.T) {
	backupDir := t.TempDir()

	writeWorkingFile(t, filepath.Join(backupDir, workingDIRName))

	cleanupWorkingDir("", backupDir)

	require.NoDirExists(t, filepath.Join(backupDir, workingDIRName))
}

// TestCleanupWorkingDirRemovesCustomDirInsideBackupDir checks that a
// GIT_WORKING_DIR pointing inside the backup directory is removed along with
// the default .working tree.
func TestCleanupWorkingDirRemovesCustomDirInsideBackupDir(t *testing.T) {
	backupDir := t.TempDir()
	customWorking := filepath.Join(backupDir, "staging")

	writeWorkingFile(t, customWorking)
	writeWorkingFile(t, filepath.Join(backupDir, workingDIRName))

	cleanupWorkingDir(customWorking, backupDir)

	require.NoDirExists(t, customWorking)
	require.NoDirExists(t, filepath.Join(backupDir, workingDIRName))
}

// TestCleanupWorkingDirRefusesOutsideDirButStillCleans pins the safety
// behaviour: a working directory configured outside the backup directory must
// not be deleted, but the refusal must not abort the rest of the round's
// cleanup - the real working tree under the backup directory is still removed.
func TestCleanupWorkingDirRefusesOutsideDirButStillCleans(t *testing.T) {
	backupDir := t.TempDir()
	outsideDir := t.TempDir()
	customWorking := filepath.Join(outsideDir, "working")

	writeWorkingFile(t, customWorking)
	writeWorkingFile(t, filepath.Join(backupDir, workingDIRName))

	cleanupWorkingDir(customWorking, backupDir)

	// the outside directory is untouched
	require.DirExists(t, customWorking)
	require.FileExists(t, filepath.Join(customWorking, "github.com", "example", "repo", "repo.bundle"))
	// the rest of the cleanup still ran
	require.NoDirExists(t, filepath.Join(backupDir, workingDIRName))
}

// TestCleanupWorkingDirRefusesBackupDirItself ensures a misconfigured working
// directory equal to the backup directory is never deleted.
func TestCleanupWorkingDirRefusesBackupDirItself(t *testing.T) {
	backupDir := t.TempDir()

	require.NoError(t, os.WriteFile(filepath.Join(backupDir, "keep.bundle"), []byte("bundle"), 0o600))
	writeWorkingFile(t, filepath.Join(backupDir, workingDIRName))

	cleanupWorkingDir(backupDir, backupDir)

	require.DirExists(t, backupDir)
	require.FileExists(t, filepath.Join(backupDir, "keep.bundle"))
	// the default working tree inside it is still cleaned
	require.NoDirExists(t, filepath.Join(backupDir, workingDIRName))
}

// TestCleanupWorkingDirRepeatedRoundsLeaveNoResidue simulates consecutive
// rounds and asserts no working-directory residue accumulates.
func TestCleanupWorkingDirRepeatedRoundsLeaveNoResidue(t *testing.T) {
	backupDir := t.TempDir()

	for range 20 {
		workingDir := filepath.Join(backupDir, workingDIRName)
		writeWorkingFile(t, workingDir)

		cleanupWorkingDir(workingDir, backupDir)
	}

	entries, err := os.ReadDir(backupDir)
	require.NoError(t, err)
	require.Empty(t, entries, "backup directory should contain no working-directory residue")
}
