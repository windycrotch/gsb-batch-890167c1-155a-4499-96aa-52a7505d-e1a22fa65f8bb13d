package secrets

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGenerateMasterKeyIs32BytesHex(t *testing.T) {
	key, err := GenerateMasterKey()
	if err != nil {
		t.Fatalf("GenerateMasterKey: %v", err)
	}
	if len(key) != 64 { // 32 bytes encoded as hex
		t.Fatalf("hex key length = %d, want 64", len(key))
	}
}

func TestLocalStoreRoundTrip(t *testing.T) {
	key, err := GenerateMasterKey()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("MASTER_KEY", key)
	path := filepath.Join(t.TempDir(), "secrets.json")

	store, err := NewLocalSecretStore(key, path, true)
	if err != nil {
		t.Fatalf("NewLocalSecretStore: %v", err)
	}
	const value = `{"username":"alice","password":"s3cret"}`
	if err := store.StoreSecretByID("https://bmc-1", value); err != nil {
		t.Fatalf("StoreSecretByID: %v", err)
	}
	got, err := store.GetSecretByID("https://bmc-1")
	if err != nil {
		t.Fatalf("GetSecretByID: %v", err)
	}
	if got != value {
		t.Fatalf("round trip = %q, want %q", got, value)
	}

	// The on-disk file must never contain the plaintext password.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) == "" || strings.Contains(string(raw), "s3cret") {
		t.Fatal("plaintext credential leaked into the secrets file")
	}

	ids, err := store.ListIDs()
	if err != nil || len(ids) != 1 || ids[0] != "https://bmc-1" {
		t.Fatalf("ListIDs = %v, %v", ids, err)
	}

	// Reopen with the same key: data is durable and decryptable.
	reopened, err := NewLocalSecretStore(key, path, false)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	got2, err := reopened.GetSecretByID("https://bmc-1")
	if err != nil || got2 != value {
		t.Fatalf("reopened read = %q, %v", got2, err)
	}

	// A wrong key fails decryption rather than returning data.
	other, _ := GenerateMasterKey()
	locked, err := NewLocalSecretStore(other, path, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := locked.GetSecretByID("https://bmc-1"); err == nil {
		t.Fatal("decryption with a different key must fail")
	}

	if err := store.RemoveSecretByID("https://bmc-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.GetSecretByID("https://bmc-1"); !errors.Is(err, ErrSecretNotFound) {
		t.Fatalf("missing entry error = %v, want ErrSecretNotFound", err)
	}
}

func TestLocalStoreRequiresMasterKey(t *testing.T) {
	t.Setenv("MASTER_KEY", "")
	if _, err := OpenStore(filepath.Join(t.TempDir(), "s.json")); err == nil {
		t.Fatal("OpenStore without MASTER_KEY must error")
	}
}

func TestStaticStoreIsReadOnlyAndConstant(t *testing.T) {
	store := NewStaticStore("user", "pass")
	val, err := store.GetSecretByID("anything")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(val, `"user"`) || !strings.Contains(val, `"pass"`) {
		t.Fatalf("unexpected static value: %q", val)
	}
	if err := store.StoreSecretByID("x", "y"); err == nil {
		t.Fatal("static store writes must be rejected")
	}
	if err := store.RemoveSecretByID("x"); err == nil {
		t.Fatal("static store removes must be rejected")
	}
}
