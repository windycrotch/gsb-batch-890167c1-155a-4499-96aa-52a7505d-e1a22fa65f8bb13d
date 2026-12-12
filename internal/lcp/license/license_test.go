package license

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestRevokeLicenseTreatsStatusNotFoundAsSoftFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPatch {
			t.Fatalf("unexpected method: %s", r.Method)
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	svc := NewService("", "", "", server.URL, "", "", "")
	if err := svc.RevokeLicense(context.Background(), "lic-1"); err != nil {
		t.Fatalf("expected 404 to be tolerated, got %v", err)
	}
}

func TestRevokeLicenseStillFailsForServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer server.Close()

	svc := NewService("", "", "", server.URL, "", "", "")
	if err := svc.RevokeLicense(context.Background(), "lic-1"); err == nil {
		t.Fatal("expected server error to fail")
	}
}

func TestRevokeLicenseFailsForUnreachableStatusService(t *testing.T) {
	// A closed server yields a connection error immediately; the wrapper must
	// surface it so the use case can roll the claim back instead of assuming
	// success.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	url := server.URL
	server.Close()

	svc := NewService("", "", "", url, "", "", "")
	if err := svc.RevokeLicense(context.Background(), "lic-1"); err == nil {
		t.Fatal("expected unreachable status service to fail")
	}
}

func TestRevokeLicenseHonoursContextDeadline(t *testing.T) {
	block := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-block
	}))
	defer server.Close()
	defer close(block)

	svc := NewService("", "", "", server.URL, "", "", "")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := svc.RevokeLicense(ctx, "lic-1")
	if err == nil {
		t.Fatal("expected deadline to abort the status call")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("status call took too long: %s", elapsed)
	}
}
