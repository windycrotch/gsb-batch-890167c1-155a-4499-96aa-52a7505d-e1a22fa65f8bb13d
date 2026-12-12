// Package secrets abstracts where magellan stores BMC credentials. Two backends
// are supported out of the box:
//
//   - LocalSecretStore: an encrypted JSON file on disk, protected by a
//     MASTER_KEY environment variable (AES-256-GCM).
//   - BaoSecretStore: a KV v2 secrets engine on OpenBao or HashiCorp Vault,
//     reached over HTTP(S).
//
// StaticStore is an in-memory adapter for credentials supplied directly
// (e.g. via --username/--password).
package secrets

import (
	"errors"
	"sort"
)

// DEFAULT_KEY is the literal secret ID holding the fallback credentials used
// when no entry exists for a specific BMC URI.
const DEFAULT_KEY = "default"

// ErrSecretNotFound reports that the store has no entry for a given ID.
var ErrSecretNotFound = errors.New("secret not found")

// SecretStore is the storage contract every credentials backend implements.
// Values are opaque strings; callers normally store JSON-encoded
// bmc.BMCCredentials documents. Implementations must be safe for concurrent
// use.
type SecretStore interface {
	// GetSecretByID returns the stored value for id, or an error when no
	// entry exists.
	GetSecretByID(id string) (string, error)
	// StoreSecretByID writes value under id, creating or replacing it.
	StoreSecretByID(id, value string) error
	// ListSecrets returns a map of every stored ID to its value.
	ListSecrets() (map[string]string, error)
	// RemoveSecretByID deletes the entry for id; removing a missing ID is
	// not an error.
	RemoveSecretByID(id string) error
}

// listIDs returns the sorted keys of a secret map, shared by the backends.
func listIDs(secrets map[string]string) []string {
	ids := make([]string, 0, len(secrets))
	for id := range secrets {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}
