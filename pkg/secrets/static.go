package secrets

import "encoding/json"

// StaticStore is an in-memory SecretStore holding a single credential pair.
// It backs the --username/--password flag path and per-call credential
// overrides, which never touch disk. Every secret ID resolves to the same
// JSON-encoded credential, including DEFAULT_KEY, so default lookup works
// without extra configuration.
//
// The fields are exported because callers build and adjust a store directly
// (e.g. overriding a username for one invocation); a StaticStore is treated as
// local, single-goroutine configuration rather than shared state.
type StaticStore struct {
	Username string
	Password string
}

// NewStaticStore builds a StaticStore for the given credential pair.
func NewStaticStore(username, password string) *StaticStore {
	return &StaticStore{Username: username, Password: password}
}

// credential marshals the current pair as the canonical JSON document.
func (s *StaticStore) credential() string {
	data, _ := json.Marshal(struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}{Username: s.Username, Password: s.Password})
	return string(data)
}

// GetSecretByID always returns the configured credential pair.
func (s *StaticStore) GetSecretByID(id string) (string, error) {
	return s.credential(), nil
}

// StoreSecretByID is unsupported: invocation-local credentials must never be
// persisted through a store that callers may assume is durable.
func (s *StaticStore) StoreSecretByID(id, value string) error {
	return ErrStaticStoreReadOnly
}

// ListSecrets returns the single DEFAULT_KEY entry.
func (s *StaticStore) ListSecrets() (map[string]string, error) {
	return map[string]string{DEFAULT_KEY: s.credential()}, nil
}

// RemoveSecretByID is unsupported on a static store.
func (s *StaticStore) RemoveSecretByID(id string) error {
	return ErrStaticStoreReadOnly
}
