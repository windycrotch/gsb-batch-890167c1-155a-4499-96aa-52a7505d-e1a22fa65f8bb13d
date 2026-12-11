// SPDX-FileCopyrightText: 2026 Greenbone AG <https://greenbone.net>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

package delivery

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// ledgerSnapshotFile is the name of the durable snapshot inside the data dir.
const ledgerSnapshotFile = "delivery-ledger.json"

// FileLedger is a durable Ledger backed by an atomic JSON snapshot in a
// directory. Every state transition synchronously persists the full snapshot
// (temp file + rename), so a new process opening the same directory resumes
// exactly where the previous process stopped. It is intended for the
// repeatable local verification samples and small-scale deployments; the
// production service uses the PostgreSQL adapter.
type FileLedger struct {
	*MemoryLedger

	path    string
	writeMu sync.Mutex
}

// NewFileLedger opens (or creates) a file-backed ledger in dir. If a snapshot
// exists it is loaded; rows left in StatusSending by a killed process are
// NOT automatically reset here — call RecoverExpiredLeases (the Engine does
// this on Start) to reclaim them.
func NewFileLedger(dir string) (*FileLedger, error) {
	if dir == "" {
		return nil, fmt.Errorf("file ledger directory must not be empty")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create ledger directory %q: %w", dir, err)
	}

	ml := NewMemoryLedger()
	fl := &FileLedger{
		MemoryLedger: ml,
		path:         filepath.Join(dir, ledgerSnapshotFile),
	}

	if err := fl.load(); err != nil {
		return nil, err
	}
	// Persist after every mutation, after the memory lock has been released.
	ml.OnChange = fl.persist
	return fl, nil
}

// Path returns the snapshot file path (useful for verification scripts).
func (l *FileLedger) Path() string { return l.path }

func (l *FileLedger) load() error {
	data, err := os.ReadFile(l.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("read ledger snapshot %q: %w", l.path, err)
	}
	var records map[string]Delivery
	if err := json.Unmarshal(data, &records); err != nil {
		return fmt.Errorf("parse ledger snapshot %q: %w", l.path, err)
	}
	l.replaceAll(records)
	return nil
}

// persist writes the current snapshot atomically. It is invoked from
// MemoryLedger.OnChange without the memory lock held.
func (l *FileLedger) persist() {
	l.writeMu.Lock()
	defer l.writeMu.Unlock()

	snapshot := l.snapshot()
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		// Persistence failure must not corrupt in-memory convergence; the
		// caller's logger (engine) observes state via returned errors only for
		// the store calls themselves. Here we surface via a best-effort stderr
		// marker so verification runs never silently lose durability.
		fmt.Fprintf(os.Stderr, "delivery file ledger: marshal snapshot failed: %v\n", err)
		return
	}

	tmp := l.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "delivery file ledger: write snapshot failed: %v\n", err)
		return
	}
	if err := os.Rename(tmp, l.path); err != nil {
		fmt.Fprintf(os.Stderr, "delivery file ledger: rename snapshot failed: %v\n", err)
		return
	}
}

// PersistNow forces a snapshot write (normally not needed; mutations persist
// synchronously). It is useful after externally constructed state.
func (l *FileLedger) PersistNow() error {
	l.writeMu.Lock()
	defer l.writeMu.Unlock()
	snapshot := l.snapshot()
	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	tmp := l.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, l.path)
}
