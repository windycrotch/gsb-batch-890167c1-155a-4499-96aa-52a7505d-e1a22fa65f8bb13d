package secrets

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestStoreSetNamesValuesAndUnset(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)

	// Missing file reads as empty, not an error.
	names, err := s.Names("shop")
	if err != nil || len(names) != 0 {
		t.Fatalf("Names on missing file: names=%v err=%v", names, err)
	}
	vals, err := s.Values("shop")
	if err != nil || len(vals) != 0 {
		t.Fatalf("Values on missing file: vals=%v err=%v", vals, err)
	}

	if err := s.Set("shop", "STRIPE_KEY", "sk_live_1"); err != nil {
		t.Fatal(err)
	}
	if err := s.Set("shop", "DB_URL", "postgres://localhost/app"); err != nil {
		t.Fatal(err)
	}

	names, err = s.Names("shop")
	if err != nil || len(names) != 2 || names[0] != "DB_URL" || names[1] != "STRIPE_KEY" {
		t.Fatalf("Names = %v, err=%v", names, err)
	}
	vals, err = s.Values("shop")
	if err != nil || vals["STRIPE_KEY"] != "sk_live_1" || vals["DB_URL"] != "postgres://localhost/app" {
		t.Fatalf("Values = %v, err=%v", vals, err)
	}
	// Returned map is a copy.
	vals["STRIPE_KEY"] = "mutated"
	again, _ := s.Values("shop")
	if again["STRIPE_KEY"] != "sk_live_1" {
		t.Fatal("Values must return a copy")
	}

	// The file lives at env/<id>.json. POSIX permissions are owner-only;
	// Windows does not model the Unix permission bits in os.FileMode.
	path := filepath.Join(dir, "env", "shop.json")
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("secret file permissions too open: %v", info.Mode().Perm())
	}

	if err := s.Unset("shop", "STRIPE_KEY"); err != nil {
		t.Fatal(err)
	}
	names, _ = s.Names("shop")
	if len(names) != 1 || names[0] != "DB_URL" {
		t.Fatalf("after unset Names = %v", names)
	}
	// Unsetting the last key removes the file; further unsets are no-ops.
	if err := s.Unset("shop", "DB_URL"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("secret file should be removed, stat err=%v", err)
	}
	if err := s.Unset("shop", "DB_URL"); err != nil {
		t.Fatalf("idempotent unset failed: %v", err)
	}
}

func TestStoreRemoveIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	s := New(dir)
	if err := s.Set("blog", "A", "v"); err != nil {
		t.Fatal(err)
	}
	if err := s.Remove("blog"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "env", "blog.json")); !os.IsNotExist(err) {
		t.Fatal("Remove did not delete the secret file")
	}
	if err := s.Remove("blog"); err != nil {
		t.Fatalf("Remove must be idempotent: %v", err)
	}
}

func TestStoreRejectsInvalidInput(t *testing.T) {
	s := New(t.TempDir())
	if err := s.Set("../evil", "A", "v"); err == nil {
		t.Fatal("path-traversal tenant id accepted")
	}
	if err := s.Set("shop", "1BAD", "v"); err == nil {
		t.Fatal("digit-leading secret name accepted")
	}
	if err := s.Set("shop", "BAD-NAME", "v"); err == nil {
		t.Fatal("hyphenated secret name accepted")
	}
	if err := s.Set("shop", "GOOD", "bad\xffutf8"); !errors.Is(err, ErrNotUTF8) {
		t.Fatalf("expected ErrNotUTF8, got %v", err)
	}
	if err := s.Set("shop", "GOOD", string(make([]byte, MaxValueBytes+1))); err == nil {
		t.Fatal("oversized secret accepted")
	}
	// Nothing was written by the rejected calls.
	if names, err := s.Names("shop"); err != nil || len(names) != 0 {
		t.Fatalf("rejected writes persisted: names=%v err=%v", names, err)
	}
}
