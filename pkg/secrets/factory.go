package secrets

import "encoding/hex"

// OpenStore opens the local encrypted store at path using MASTER_KEY from the
// environment, creating it on first write. It is the convenience constructor
// used by CLI commands that already know they target the local backend.
func OpenStore(path string) (SecretStore, error) {
	key, err := loadMasterKey()
	if err != nil {
		return nil, err
	}
	return NewLocalSecretStore(hex.EncodeToString(key), path, true)
}

// NewStore builds the store described by cfg, dispatching on cfg.Backend.
func NewStore(cfg StoreConfig) (SecretStore, error) {
	switch cfg.Backend {
	case "", BackendLocal:
		key, err := loadMasterKey()
		if err != nil {
			return nil, err
		}
		return NewLocalSecretStore(hex.EncodeToString(key), cfg.LocalFile, true)
	case BackendBao, BackendVault:
		return NewBaoSecretStore(cfg)
	default:
		return nil, &UnknownBackendError{Backend: string(cfg.Backend)}
	}
}
