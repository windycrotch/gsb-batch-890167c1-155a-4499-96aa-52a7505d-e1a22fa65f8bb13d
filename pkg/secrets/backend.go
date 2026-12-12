package secrets

// Backend selects where credentials are persisted. It implements
// pflag.Value so the --secrets-backend flag can validate its argument.
type Backend string

const (
	// BackendLocal stores credentials in an encrypted JSON file.
	BackendLocal Backend = "local"
	// BackendBao stores credentials in an OpenBao KV v2 engine.
	BackendBao Backend = "bao"
	// BackendVault stores credentials in a HashiCorp Vault KV v2 engine.
	BackendVault Backend = "vault"
)

// BackendHelpMap drives shell completion and --help output for
// --secrets-backend.
var BackendHelpMap = map[string]string{
	string(BackendLocal): "Encrypted JSON file on disk (requires MASTER_KEY)",
	string(BackendBao):   "OpenBao KV v2 secrets engine (requires BAO_ADDR and BAO_TOKEN or AppRole env vars)",
	string(BackendVault): "HashiCorp Vault KV v2 secrets engine (requires VAULT_ADDR and VAULT_TOKEN or AppRole env vars)",
}

// String implements pflag.Value.
func (b Backend) String() string { return string(b) }

// Set implements pflag.Value, rejecting unknown backends.
func (b *Backend) Set(value string) error {
	switch Backend(value) {
	case BackendLocal, BackendBao, BackendVault:
		*b = Backend(value)
		return nil
	default:
		return &UnknownBackendError{Backend: value}
	}
}

// Type implements pflag.Value; the flag reports type "Backend".
func (b Backend) Type() string { return "Backend" }

// UnknownBackendError is returned when a backend name is not recognized.
type UnknownBackendError struct{ Backend string }

func (e *UnknownBackendError) Error() string {
	return "unknown secrets backend " + e.Backend + " (known: local, bao, vault)"
}

// StoreConfig configures NewStore. Only the fields relevant to the selected
// Backend are honored.
type StoreConfig struct {
	// Backend selects local, bao, or vault.
	Backend Backend
	// LocalFile is the path of the encrypted JSON file for the local backend.
	LocalFile string
	// CACert is an optional CA bundle path for remote backends.
	CACert string
	// InsecureTLS disables certificate verification for remote backends.
	InsecureTLS bool
}
