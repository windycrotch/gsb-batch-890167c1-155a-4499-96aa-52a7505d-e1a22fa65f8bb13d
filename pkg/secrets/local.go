package secrets

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// localFile is the on-disk shape of the local backend. Every value is stored
// as a base64-encoded AES-256-GCM blob so the file never contains plaintext
// credentials.
type localFile struct {
	// Version allows future on-disk format changes.
	Version int `json:"version"`
	// Entries maps secret ID to base64(sealed value).
	Entries map[string]string `json:"entries"`
}

const localFileVersion = 1

// LocalSecretStore persists credentials in an encrypted JSON file. A single
// in-process instance serializes reads and writes; each mutation rewrites the
// whole file atomically (write to a temp file, then rename).
type LocalSecretStore struct {
	mu      sync.Mutex
	key     []byte
	path    string
	entries map[string]string // secret ID -> sealed blob (raw bytes)
	loaded  bool
}

// NewLocalSecretStore opens (or, when create is true, initializes) the
// encrypted store at path. The key is the hex string produced by
// GenerateMasterKey. With create=false a missing file is an error; with
// create=true an empty store is prepared and written on the first mutation.
func NewLocalSecretStore(masterKey, path string, create bool) (*LocalSecretStore, error) {
	raw, err := decodeMasterKey(masterKey)
	if err != nil {
		return nil, err
	}
	if path == "" {
		return nil, fmt.Errorf("local secrets file path is required")
	}
	store := &LocalSecretStore{
		key:     raw,
		path:    path,
		entries: map[string]string{},
	}
	if err := store.load(create); err != nil {
		return nil, err
	}
	return store, nil
}

// decodeMasterKey validates an externally supplied hex key.
func decodeMasterKey(masterKey string) ([]byte, error) {
	if masterKey == "" {
		return nil, fmt.Errorf("MASTER_KEY environment variable not set")
	}
	raw, err := base64.StdEncoding.DecodeString(masterKey)
	if err == nil && len(raw) == 32 {
		return raw, nil
	}
	decoded, err := hex.DecodeString(masterKey)
	if err != nil {
		return nil, fmt.Errorf("MASTER_KEY is not valid hex: %w", err)
	}
	if len(decoded) != 32 {
		return nil, fmt.Errorf("MASTER_KEY must decode to 32 bytes, got %d", len(decoded))
	}
	return decoded, nil
}

// load reads the file into memory, honoring the create flag for a missing
// store.
func (s *LocalSecretStore) load(create bool) error {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			if !create {
				return &fileError{op: "open", path: s.path, err: fmt.Errorf("file does not exist")}
			}
			s.loaded = true
			return nil
		}
		return &fileError{op: "read", path: s.path, err: err}
	}

	var file localFile
	if err := json.Unmarshal(data, &file); err != nil {
		return &fileError{op: "parse", path: s.path, err: err}
	}
	if file.Version != localFileVersion {
		return &fileError{op: "parse", path: s.path,
			err: fmt.Errorf("unsupported store format version %d", file.Version)}
	}
	s.entries = make(map[string]string, len(file.Entries))
	for id, encoded := range file.Entries {
		blob, err := base64.StdEncoding.DecodeString(encoded)
		if err != nil {
			return &fileError{op: "decode", path: s.path, err: fmt.Errorf("entry %q: %w", id, err)}
		}
		s.entries[id] = string(blob)
	}
	s.loaded = true
	return nil
}

// flush seals every entry and atomically rewrites the file.
func (s *LocalSecretStore) flush() error {
	file := localFile{Version: localFileVersion, Entries: make(map[string]string, len(s.entries))}
	for id, blob := range s.entries {
		file.Entries[id] = base64.StdEncoding.EncodeToString([]byte(blob))
	}
	data, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return &fileError{op: "encode", path: s.path, err: err}
	}
	dir := filepath.Dir(s.path)
	if dir == "" {
		dir = "."
	}
	tmp, err := os.CreateTemp(dir, filepath.Base(s.path)+".tmp-*")
	if err != nil {
		return &fileError{op: "write", path: s.path, err: err}
	}
	tmpName := tmp.Name()
	defer func() { _ = os.Remove(tmpName) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return &fileError{op: "write", path: s.path, err: err}
	}
	if err := tmp.Close(); err != nil {
		return &fileError{op: "write", path: s.path, err: err}
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return &fileError{op: "write", path: s.path, err: err}
	}
	return nil
}

// GetSecretByID decrypts and returns the entry for id.
func (s *LocalSecretStore) GetSecretByID(id string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	blob, ok := s.entries[id]
	if !ok {
		return "", &fileError{op: "get", path: s.path, err: fmt.Errorf("%w: %q", ErrSecretNotFound, id)}
	}
	plaintext, err := open(s.key, []byte(blob))
	if err != nil {
		return "", &fileError{op: "decrypt", path: s.path, err: err}
	}
	return string(plaintext), nil
}

// StoreSecretByID seals value under id and rewrites the file.
func (s *LocalSecretStore) StoreSecretByID(id, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	blob, err := seal(s.key, []byte(value))
	if err != nil {
		return &fileError{op: "encrypt", path: s.path, err: err}
	}
	s.entries[id] = string(blob)
	return s.flush()
}

// ListSecrets decrypts every entry and returns it as an ID-to-value map.
func (s *LocalSecretStore) ListSecrets() (map[string]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.entries))
	for id, blob := range s.entries {
		plaintext, err := open(s.key, []byte(blob))
		if err != nil {
			return nil, &fileError{op: "decrypt", path: s.path, err: err}
		}
		out[id] = string(plaintext)
	}
	return out, nil
}

// ListIDs returns the stored secret IDs in sorted order without decrypting
// values, mirroring the IDs-only semantics of `magellan secrets list`.
func (s *LocalSecretStore) ListIDs() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0, len(s.entries))
	for id := range s.entries {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids, nil
}

// RemoveSecretByID deletes id and rewrites the file. A missing ID is not an
// error.
func (s *LocalSecretStore) RemoveSecretByID(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.entries[id]; !ok {
		return nil
	}
	delete(s.entries, id)
	return s.flush()
}

// Close satisfies io.Closer. The local store holds no external resources.
func (s *LocalSecretStore) Close() error { return nil }
