package worker

import (
	"io/ioutil"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/alfg/openencoder/api/helpers"
)

// generationMarker records which execution generation owns a job directory.
const generationMarker = ".openencoder-attempt"

// jobDir returns the per-job temporary working directory
// (<workDir>/<guid>/). The layout is created by helpers.CreateLocalSourcePath:
//
//	<workDir>/<guid>/src/<source basename>
//	<workDir>/<guid>/dst/<encoded output>
func jobDir(workDir, guid string) string {
	return helpers.GetTmpPath(workDir, guid)
}

// CleanupJobDir removes the job's temporary working directory. It is
// idempotent and safe to call when the directory does not exist. Every
// terminal path (completed/cancelled/failed) calls this so no temp files are
// left behind.
func CleanupJobDir(workDir, guid string) error {
	return os.RemoveAll(jobDir(workDir, guid))
}

// PrepareJobDir removes any leftover directory from a previous generation
// (for example after a crashed run or a restart) and then creates the fresh
// src/dst tree and stamps the new generation marker. This is the
// "clean old directory before starting" guarantee.
func PrepareJobDir(workDir, guid, source string, attempt int64) (string, error) {
	if err := CleanupJobDir(workDir, guid); err != nil {
		return "", err
	}
	localSource := helpers.CreateLocalSourcePath(workDir, source, guid)
	marker := filepath.Join(jobDir(workDir, guid), generationMarker)
	// OpenFile is used instead of os.WriteFile (Go 1.16+) so the module's
	// declared go 1.14 toolchain and the Docker builder can compile it.
	mf, err := os.OpenFile(marker, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		// Marker is an optimization for cross-generation cleanup races; the
		// pipeline can still run without it.
		log.Warn("failed to write generation marker: ", err)
		return localSource, nil
	}
	if _, err := mf.WriteString(strconv.FormatInt(attempt, 10)); err != nil {
		log.Warn("failed to write generation marker: ", err)
	}
	_ = mf.Close()
	return localSource, nil
}

// CleanupJobDirForGeneration removes the job directory unless a newer
// generation has already claimed it (marker attempt greater than ours). This
// prevents an old stream's deferred cleanup from deleting the fresh working
// tree of a restarted generation that reused the same GUID.
func CleanupJobDirForGeneration(workDir, guid string, attempt int64) error {
	dir := jobDir(workDir, guid)
	if raw, err := ioutil.ReadFile(filepath.Join(dir, generationMarker)); err == nil {
		if marked, parseErr := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); parseErr == nil && marked > attempt {
			log.Infof("keeping job dir guid=%s for newer attempt=%d (current=%d)", guid, marked, attempt)
			return nil
		}
	}
	return os.RemoveAll(dir)
}
