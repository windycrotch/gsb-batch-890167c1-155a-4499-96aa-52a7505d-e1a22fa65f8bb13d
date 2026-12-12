package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/amirhdev/ebook-lcp-server/internal/domain/lcp"
	usecaseLicense "github.com/amirhdev/ebook-lcp-server/internal/usecase/lcp/license"
)

// lifecycleUsecase is a minimal LicenseUsecase whose GetByID returns whatever
// is stored, so the REST layer's derivation logic can be exercised directly.
type lifecycleUsecase struct {
	lic *lcp.License
}

func (u *lifecycleUsecase) Create(context.Context, *lcp.LicenseInput) (*lcp.License, error) {
	return nil, nil
}

func (u *lifecycleUsecase) GetByID(_ context.Context, id string) (*lcp.License, error) {
	if u.lic != nil && u.lic.ID == id {
		return u.lic, nil
	}
	return nil, nil
}

func (u *lifecycleUsecase) GetByPublication(context.Context, *string) ([]*lcp.License, error) {
	if u.lic == nil {
		return nil, nil
	}
	return []*lcp.License{u.lic}, nil
}

func (u *lifecycleUsecase) UpdateEndDate(context.Context, string, *time.Time) (*lcp.License, error) {
	return u.lic, nil
}

func (u *lifecycleUsecase) Revoke(context.Context, string) error {
	return nil
}

func statusDocFor(t *testing.T, lic *lcp.License) LicenseStatusDocumentResponse {
	t.Helper()
	handler := LicenseStatusDocument(&lifecycleUsecase{lic: lic})
	req := httptest.NewRequest(http.MethodGet, "/licenses/"+lic.ID+"/status", nil)
	req.Host = "example.test"
	req.Header.Set("X-Forwarded-Proto", "http")
	rec := httptest.NewRecorder()
	handler(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var doc LicenseStatusDocumentResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode status document: %v", err)
	}
	return doc
}

func TestStatusDocumentReportsRevokedAndHidesLicenseLink(t *testing.T) {
	doc := statusDocFor(t, &lcp.License{ID: "lic-1", Status: lcp.StatusRevoked})
	if doc.Status != "cancelled" {
		t.Fatalf("expected cancelled status, got %q", doc.Status)
	}
	for _, link := range doc.Links {
		if link.Rel == "license" {
			t.Fatal("revoked license must not expose a download link")
		}
	}
	if len(doc.Events) == 0 || doc.Events[0].Type != "cancel" {
		t.Fatalf("expected a cancel event, got %#v", doc.Events)
	}
}

func TestStatusDocumentReportsExpired(t *testing.T) {
	past := time.Now().Add(-time.Hour)
	doc := statusDocFor(t, &lcp.License{ID: "lic-1", Status: lcp.StatusReady, EndDate: &past})
	if doc.Status != "expired" {
		t.Fatalf("expected expired status, got %q", doc.Status)
	}
	for _, link := range doc.Links {
		if link.Rel == "license" {
			t.Fatal("expired license must not expose a download link")
		}
	}
}

func TestStatusDocumentReportsReadyWithLicenseLink(t *testing.T) {
	doc := statusDocFor(t, &lcp.License{ID: "lic-1", Status: lcp.StatusReady})
	if doc.Status != "ready" {
		t.Fatalf("expected ready status, got %q", doc.Status)
	}
	found := false
	for _, link := range doc.Links {
		if link.Rel == "license" {
			found = true
		}
	}
	if !found {
		t.Fatal("usable license should expose a download link")
	}
}

func TestDownloadHandlerRejectsRevokedLicense(t *testing.T) {
	lic := &lcp.License{ID: "lic-1", Status: lcp.StatusRevoked, LCPL: `{"id":"lic-1"}`}
	handler := NewLicenseDownloadHandler(&lifecycleUsecase{lic: lic}, noopLCPLProvider{})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/licenses/lic-1.lcpl", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for revoked license, got %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), `"id"`) {
		t.Fatal("revoked download must not leak the license document")
	}
}

func TestDownloadHandlerRejectsExpiredLicense(t *testing.T) {
	past := time.Now().Add(-time.Hour)
	lic := &lcp.License{ID: "lic-1", Status: lcp.StatusReady, EndDate: &past, LCPL: `{"id":"lic-1"}`}
	handler := NewLicenseDownloadHandler(&lifecycleUsecase{lic: lic}, noopLCPLProvider{})

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/licenses/lic-1.lcpl", nil))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for expired license, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestAdminListDistinguishesRevokedExpiredReady(t *testing.T) {
	past := time.Now().Add(-time.Hour)
	future := time.Now().Add(time.Hour)
	repo := &fakeAdminLicenseUsecase{licenses: []*lcp.License{
		{ID: "ready", Status: lcp.StatusReady, EndDate: &future},
		{ID: "expired", Status: lcp.StatusReady, EndDate: &past},
		{ID: "revoked", Status: lcp.StatusRevoked, EndDate: &future},
	}}
	handler := NewAdminLicensesHandler(repo)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/admin/licenses", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status %d: %s", rec.Code, rec.Body.String())
	}

	var payload struct {
		Licenses []adminLicenseResponse `json:"licenses"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("decode: %v", err)
	}
	got := map[string]string{}
	for _, item := range payload.Licenses {
		got[item.ID] = item.EffectiveStatus
	}
	if got["ready"] != lcp.StatusReady {
		t.Fatalf("expected ready, got %q", got["ready"])
	}
	if got["expired"] != lcp.StatusExpired {
		t.Fatalf("expected expired, got %q", got["expired"])
	}
	if got["revoked"] != lcp.StatusRevoked {
		t.Fatalf("expected revoked, got %q", got["revoked"])
	}
}

type erroringRevokeUsecase struct {
	lifecycleUsecase
	err error
}

func (u *erroringRevokeUsecase) Revoke(context.Context, string) error { return u.err }

func TestAdminRevokeMapsErrorsToStatusCodes(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want int
	}{
		{"not found", usecaseLicense.ErrLicenseNotFound, http.StatusNotFound},
		{"unreachable status service", fmt.Errorf("%w: boom", usecaseLicense.ErrRevocationFailed), http.StatusServiceUnavailable},
		{"generic", fmt.Errorf("nope"), http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler := NewAdminLicensesHandler(&erroringRevokeUsecase{err: tc.err})
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/admin/licenses/lic-1/revoke", nil))
			if rec.Code != tc.want {
				t.Fatalf("expected %d, got %d: %s", tc.want, rec.Code, rec.Body.String())
			}
		})
	}
}
