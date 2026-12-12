package lcp

import "time"

// License lifecycle statuses.
//
// A license is created "ready". Revocation is terminal: once a license is
// "revoked" no later change (including an end-date update) can make it usable
// again. "revoking" is a short-lived claim state used to serialise a
// revocation with the external status service so that duplicate revocations
// do not write the terminal state twice. "expired" is a derived, non-stored
// status: it is reported when a ready license's end date is in the past.
const (
	StatusReady    = "ready"
	StatusRevoking = "revoking"
	StatusRevoked  = "revoked"
	StatusExpired  = "expired"
)

// License captures access information for a publication.
type License struct {
	ID             string     `db:"id" json:"id"`
	TenantID       string     `db:"tenant_id" json:"tenantId,omitempty"`
	PublicationID  string     `db:"publication_id" json:"publication_id"`
	UserID         string     `db:"user_id" json:"user_id"`
	Passphrase     string     `db:"passphrase" json:"passphrase"`
	Hint           string     `db:"hint" json:"hint"`
	PublicationURL string     `db:"publication_url" json:"publication_url"`
	RightPrint     *int       `db:"right_print" json:"right_print"`
	RightCopy      *int       `db:"right_copy" json:"right_copy"`
	StartDate      *time.Time `db:"start_date" json:"start_date"`
	EndDate        *time.Time `db:"end_date" json:"end_date"`
	Status         string     `db:"status" json:"status"`
	// StatusUpdatedAt records when the current status was set. It is only
	// meaningful for the transient "revoking" claim, where it bounds how long
	// a crashed process's claim may block other revocations.
	StatusUpdatedAt *time.Time `db:"status_updated_at" json:"status_updated_at,omitempty"`
	CreatedAt       time.Time  `db:"created_at" json:"created_at"`
	LCPL            string     `db:"lcpl" json:"-"`
}

// NormalizedStatus returns the stored status with the empty value treated as
// "ready". Derived states such as "expired" are never returned here.
func (l *License) NormalizedStatus() string {
	if l == nil {
		return ""
	}
	if l.Status == "" {
		return StatusReady
	}
	return l.Status
}

// IsRevoked reports whether the license has reached the terminal revoked state.
func (l *License) IsRevoked() bool {
	return l.NormalizedStatus() == StatusRevoked
}

// EffectiveStatus resolves the status a reader/admin should observe at the
// given instant. Revocation always wins over expiry; an end date at or before
// now marks a non-revoked license as expired. A license that is being revoked
// is reported as "revoking" and is not usable.
func (l *License) EffectiveStatus(now time.Time) string {
	if l == nil {
		return ""
	}
	switch l.NormalizedStatus() {
	case StatusRevoked:
		return StatusRevoked
	case StatusRevoking:
		return StatusRevoking
	}
	if l.EndDate != nil && !l.EndDate.After(now) {
		return StatusExpired
	}
	return StatusReady
}

// Usable reports whether the license grants access at the given instant.
func (l *License) Usable(now time.Time) bool {
	return l.EffectiveStatus(now) == StatusReady
}

// LicenseInput is the input contract for creating a license.
type LicenseInput struct {
	PublicationID string     `json:"publication_id"`
	UserID        string     `json:"user_id"`
	Passphrase    string     `json:"passphrase"`
	Hint          string     `json:"hint"`
	RightPrint    *int       `json:"right_print"`
	RightCopy     *int       `json:"right_copy"`
	StartDate     *time.Time `json:"start_date"`
	EndDate       *time.Time `json:"end_date"`
}
