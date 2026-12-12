package rest

import (
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/amirhdev/ebook-lcp-server/internal/domain/lcp"
	usecaseLicense "github.com/amirhdev/ebook-lcp-server/internal/usecase/lcp/license"
)

type UpdatedField struct {
	License string `json:"license"`
	Status  string `json:"status"`
}

type LicenseStatusLink struct {
	Rel  string `json:"rel"`
	Href string `json:"href"`
	Type string `json:"type,omitempty"`
}

type LicenseStatusDocumentResponse struct {
	ID      string               `json:"id"`
	Status  string               `json:"status"`
	Message string               `json:"message,omitempty"`
	Updated UpdatedField         `json:"updated"`
	Links   []LicenseStatusLink  `json:"links"`
	Events  []LicenseStatusEvent `json:"events,omitempty"`
}

// LicenseStatusEvent mirrors the Readium LSP status document event shape so
// readers can react to a cancellation instead of continuing to use a cached
// license.
type LicenseStatusEvent struct {
	Type      string    `json:"type"`
	Name      string    `json:"name"`
	Timestamp time.Time `json:"timestamp"`
}

func LicenseStatusDocument(licenses usecaseLicense.LicenseUsecase) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
			return
		}

		licenseID := strings.TrimPrefix(r.URL.Path, "/licenses/")
		licenseID = strings.TrimPrefix(licenseID, "api/v1/licenses/")
		licenseID = strings.TrimSuffix(licenseID, "/status")
		licenseID = strings.Trim(licenseID, "/")

		if licenseID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "license id is required"})
			return
		}

		lic, err := licenses.GetByID(r.Context(), licenseID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if lic == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "license not found"})
			return
		}

		scheme := "https"
		if forwarded := r.Header.Get("X-Forwarded-Proto"); forwarded != "" {
			scheme = forwarded
		}

		host := r.Host
		self := scheme + "://" + host + "/licenses/" + lic.ID + "/status"
		licenseLink := scheme + "://" + host + "/licenses/" + lic.ID + ".lcpl"

		effective := lic.EffectiveStatus(time.Now())
		wireStatus := lspStatus(effective)
		doc := LicenseStatusDocumentResponse{
			ID:      lic.ID,
			Status:  wireStatus,
			Message: statusMessage(effective),
			Updated: UpdatedField{
				License: lic.ID,
				Status:  wireStatus,
			},
			Links: []LicenseStatusLink{
				{
					Rel:  "self",
					Href: self,
					Type: "application/vnd.readium.license.status.v1.0+json",
				},
			},
		}

		// Only expose the license download while the license is usable. For
		// revoked/expired licenses the license link is withheld so a reader
		// cannot fetch and re-import the document.
		if effective == lcp.StatusReady {
			doc.Links = append(doc.Links, LicenseStatusLink{
				Rel:  "license",
				Href: licenseLink,
				Type: "application/vnd.readium.lcp.license.v1.0+json",
			})
		}

		if effective == lcp.StatusRevoked {
			ts := time.Now().UTC()
			if lic.CreatedAt != (time.Time{}) {
				ts = lic.CreatedAt.UTC()
			}
			doc.Events = []LicenseStatusEvent{
				{Type: "cancel", Name: "cancel", Timestamp: ts},
			}
		}

		w.Header().Set("Content-Type", "application/vnd.readium.license.status.v1.0+json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(doc)
	}
}

func statusMessage(status string) string {
	switch status {
	case lcp.StatusRevoked:
		return "License has been revoked."
	case lcp.StatusRevoking:
		return "License revocation is in progress."
	case lcp.StatusExpired:
		return "License has expired."
	default:
		return "License is ready."
	}
}

// lspStatus maps an internal effective status onto the Readium License Status
// Document vocabulary. Revocation is reported as "cancelled", which is the
// terminal state an LSP-compliant reader recognises as unusable.
func lspStatus(effective string) string {
	switch effective {
	case lcp.StatusRevoked:
		return "cancelled"
	case lcp.StatusRevoking:
		return "revoked"
	case lcp.StatusExpired:
		return "expired"
	default:
		return "ready"
	}
}
