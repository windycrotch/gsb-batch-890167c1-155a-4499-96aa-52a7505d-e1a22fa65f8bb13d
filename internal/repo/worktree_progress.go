package repo

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

const (
	// worktreeProgressFileName is the resume state file, written next to the scanned
	// repositories and removed once a prune run finishes without failures.
	worktreeProgressFileName = ".dev-worktree-prune-progress.json"
	// worktreeProgressVersion lets future layouts refuse older files instead of
	// misreading them.
	worktreeProgressVersion = 1
)

// ErrProgressCorrupt reports a progress file that cannot be used. Callers treat it as
// "start a fresh run" rather than crashing.
var ErrProgressCorrupt = errors.New("worktree prune progress file is corrupt")

// worktreeProgressDocument is the on-disk JSON layout of a prune run's progress.
type worktreeProgressDocument struct {
	Version   int      `json:"version"`
	RootDir   string   `json:"root_dir"`
	Completed []string `json:"completed"`
	Skipped   []string `json:"skipped"`
}

// worktreeProgressStore remembers which removal candidates have already been dealt with,
// so an interrupted prune run resumes without asking about or deleting anything twice.
// A candidate is only marked completed after its git removal succeeded and the state was
// persisted, so the file never claims work that did not happen.
type worktreeProgressStore struct {
	path      string
	rootDir   string
	mu        sync.Mutex
	completed map[string]struct{}
	skipped   map[string]struct{}
}

// defaultWorktreeProgressPath places the progress file under the scan root. It is a plain
// file, so the .git-directory repository scanners never pick it up as a repository.
func defaultWorktreeProgressPath(rootDir string) string {
	return filepath.Join(rootDir, worktreeProgressFileName)
}

// newWorktreeProgressStore opens the progress file at path. A missing file starts a fresh
// run; a corrupt file, an unknown version, or a file written for another scan root is
// reported through [ErrProgressCorrupt] so the caller can restart from scratch.
func newWorktreeProgressStore(rootDir, path string) (*worktreeProgressStore, error) {
	store := &worktreeProgressStore{
		path:      path,
		rootDir:   filepath.Clean(rootDir),
		completed: make(map[string]struct{}),
		skipped:   make(map[string]struct{}),
	}

	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return store, nil
	}
	if err != nil {
		return nil, err
	}

	var doc worktreeProgressDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrProgressCorrupt, err)
	}
	if doc.Version != worktreeProgressVersion {
		return nil, fmt.Errorf("%w: unknown version %d", ErrProgressCorrupt, doc.Version)
	}
	if filepath.Clean(doc.RootDir) != store.rootDir {
		return nil, fmt.Errorf("%w: scan root %q does not match %q", ErrProgressCorrupt, doc.RootDir, rootDir)
	}

	for _, key := range doc.Completed {
		store.completed[key] = struct{}{}
	}
	for _, key := range doc.Skipped {
		store.skipped[key] = struct{}{}
	}
	return store, nil
}

// IsCompleted reports whether the candidate was removed in an earlier run.
func (s *worktreeProgressStore) IsCompleted(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.completed[key]
	return ok
}

// IsSkipped reports whether the user declined the candidate in an earlier run.
func (s *worktreeProgressStore) IsSkipped(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.skipped[key]
	return ok
}

// MarkCompleted records a successfully removed worktree and persists immediately, so an
// interruption right after a removal still finds it recorded on the next run.
func (s *worktreeProgressStore) MarkCompleted(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.completed[key]; ok {
		return nil
	}
	s.completed[key] = struct{}{}
	return s.persistLocked()
}

// MarkSkipped records a removal the user declined, so the same candidate is not asked
// again until the progress file is cleaned up and a fresh round starts.
func (s *worktreeProgressStore) MarkSkipped(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.skipped[key]; ok {
		return nil
	}
	s.skipped[key] = struct{}{}
	return s.persistLocked()
}

// Path reports where the progress file lives.
func (s *worktreeProgressStore) Path() string {
	return s.path
}

// Remove deletes the progress file once every candidate has been handled. A missing file
// is not an error: a run that never persisted anything has nothing to clean up.
func (s *worktreeProgressStore) Remove() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := os.Remove(s.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// persistLocked writes the whole document atomically: a temp file in the same directory
// followed by a rename, so a crash mid-write leaves either the previous document or the
// new one, never a truncated file.
func (s *worktreeProgressStore) persistLocked() error {
	doc := worktreeProgressDocument{
		Version: worktreeProgressVersion,
		RootDir: s.rootDir,
	}
	doc.Completed = sortedKeys(s.completed)
	doc.Skipped = sortedKeys(s.skipped)
	return writeJSONAtomic(s.path, doc)
}

func sortedKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for key := range set {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// writeJSONAtomic marshals doc and replaces path through a same-directory temp file.
func writeJSONAtomic(path string, doc any) error {
	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
