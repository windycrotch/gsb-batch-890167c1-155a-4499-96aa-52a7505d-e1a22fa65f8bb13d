// Package secrets stores per-tenant secret values in JSON files under the
// data directory: <dataDir>/env/<tenantID>.json.
//
// A central server keeps "${NAME}" references inside tenants/<id>.json;
// tenant.FileStore resolves them through Store.Values while loading a
// config. List endpoints report only names (Names), never values.
package secrets

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"unicode/utf8"
)

// MaxValueBytes caps the size of a single secret value.
const MaxValueBytes = 64 * 1024

// ErrNotUTF8 is returned when a secret value is not valid UTF-8.
var ErrNotUTF8 = errors.New("secret value must be valid UTF-8")

var (
	// tenantIDRe mirrors tenant.ValidTenantID: ids are produced by the
	// project slug and must never contain path separators.
	tenantIDRe = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)
	// nameRe mirrors envref.NameRe for the ${NAME} reference grammar.
	nameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
)

// Store is the file-backed secret store rooted at one data directory.
type Store struct {
	dataDir string
}

// New returns a Store backed by <dataDir>/env.
func New(dataDir string) *Store {
	return &Store{dataDir: dataDir}
}

// path returns the secret file for a tenant.
func (s *Store) path(tenantID string) string {
	return filepath.Join(s.dataDir, "env", tenantID+".json")
}

func checkTenantID(tenantID string) error {
	if !tenantIDRe.MatchString(tenantID) {
		return fmt.Errorf("invalid tenant id %q", tenantID)
	}
	return nil
}

// load reads the tenant's secret map. A missing file means no secrets.
func (s *Store) load(tenantID string) (map[string]string, error) {
	if err := checkTenantID(tenantID); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.path(tenantID))
	if errors.Is(err, os.ErrNotExist) {
		return map[string]string{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read secrets file: %w", err)
	}
	var vals map[string]string
	if err := json.Unmarshal(data, &vals); err != nil {
		return nil, fmt.Errorf("parse secrets file %s: %w", s.path(tenantID), err)
	}
	if vals == nil {
		vals = map[string]string{}
	}
	return vals, nil
}

// save atomically replaces the tenant's secret file with vals, owner-only
// permissions. The temp file lives in the same directory so the rename is
// atomic on both POSIX and Windows.
func (s *Store) save(tenantID string, vals map[string]string) error {
	target := s.path(tenantID)
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create secrets directory: %w", err)
	}
	data, err := json.MarshalIndent(vals, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal secrets: %w", err)
	}
	data = append(data, '\n')

	tmp, err := os.CreateTemp(dir, ".secrets-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary secrets file: %w", err)
	}
	tmpName := tmp.Name()
	// Remove the temp file on every failure path; after a successful rename
	// the name no longer exists and Remove is a no-op.
	defer os.Remove(tmpName)

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("restrict secrets file permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write secrets file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close secrets file: %w", err)
	}
	if err := os.Rename(tmpName, target); err != nil {
		return fmt.Errorf("replace secrets file: %w", err)
	}
	return nil
}

// Names returns the sorted secret names configured for a tenant.
func (s *Store) Names(tenantID string) ([]string, error) {
	vals, err := s.load(tenantID)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(vals))
	for name := range vals {
		names = append(names, name)
	}
	slices.Sort(names)
	return names, nil
}

// Values returns a copy of the tenant's secret values. Unknown or missing
// tenants yield an empty map and no error.
func (s *Store) Values(tenantID string) (map[string]string, error) {
	vals, err := s.load(tenantID)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(vals))
	for name, value := range vals {
		out[name] = value
	}
	return out, nil
}

// Set creates or updates one secret for a tenant.
func (s *Store) Set(tenantID, name, value string) error {
	if err := checkTenantID(tenantID); err != nil {
		return err
	}
	if !nameRe.MatchString(name) {
		return fmt.Errorf("invalid secret name %q (letters, digits and _, not starting with a digit)", name)
	}
	if !utf8.ValidString(value) {
		return ErrNotUTF8
	}
	if len(value) > MaxValueBytes {
		return fmt.Errorf("secret value exceeds %d bytes", MaxValueBytes)
	}
	vals, err := s.load(tenantID)
	if err != nil {
		return err
	}
	vals[name] = value
	return s.save(tenantID, vals)
}

// Unset removes one secret. Removing a missing secret or a tenant without a
// secrets file is a no-op success. When the last secret is removed the file
// is deleted.
func (s *Store) Unset(tenantID, name string) error {
	if err := checkTenantID(tenantID); err != nil {
		return err
	}
	if !nameRe.MatchString(name) {
		return fmt.Errorf("invalid secret name %q", name)
	}
	vals, err := s.load(tenantID)
	if err != nil {
		return err
	}
	if _, ok := vals[name]; !ok {
		return nil
	}
	delete(vals, name)
	if len(vals) == 0 {
		if err := os.Remove(s.path(tenantID)); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove secrets file: %w", err)
		}
		return nil
	}
	return s.save(tenantID, vals)
}

// Remove deletes the tenant's entire secrets file. It is idempotent and is
// used by tenant purge.
func (s *Store) Remove(tenantID string) error {
	if err := checkTenantID(tenantID); err != nil {
		return err
	}
	if err := os.Remove(s.path(tenantID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove secrets: %w", err)
	}
	return nil
}
