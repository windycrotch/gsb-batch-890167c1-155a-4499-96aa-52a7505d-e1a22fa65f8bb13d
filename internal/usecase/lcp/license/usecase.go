package license

import (
	"context"
	"fmt"
	"sync"
	"time"

	auditservice "github.com/amirhdev/ebook-lcp-server/internal/audit"
	userdomain "github.com/amirhdev/ebook-lcp-server/internal/domain"
	"github.com/amirhdev/ebook-lcp-server/internal/domain/lcp"
	lcpencrypt "github.com/amirhdev/ebook-lcp-server/internal/lcp/encrypt"
	lcplicense "github.com/amirhdev/ebook-lcp-server/internal/lcp/license"
	"github.com/amirhdev/ebook-lcp-server/internal/observability"
	"github.com/amirhdev/ebook-lcp-server/internal/pkg/id"
	"github.com/amirhdev/ebook-lcp-server/internal/tenant"
	"github.com/amirhdev/ebook-lcp-server/internal/webhook"
)

// ErrLicenseNotFound is returned when a license does not exist (or belongs to
// another tenant).
var ErrLicenseNotFound = fmt.Errorf("license not found")

// ErrRevocationFailed wraps failures from the external status service so
// callers can distinguish "the license is not usable" from "we could not reach
// the authority that must record the terminal state".
var ErrRevocationFailed = fmt.Errorf("license revocation failed")

// Tunables. They are package variables so tests can shrink the latencies.
var (
	// revokeExternalTimeout bounds the call to the external status service so a
	// hanging authority cannot stall the admin request past the SLO.
	revokeExternalTimeout = 2 * time.Second
	// revokeClaimLease lets a later revocation take over a claim left behind by
	// a crashed process instead of leaving the license permanently unusable.
	revokeClaimLease = 5 * time.Second
	// revokePollInterval is how often a concurrent duplicate revocation checks
	// whether the in-flight claim has resolved.
	revokePollInterval = 5 * time.Millisecond
)

type LicenseUsecase interface {
	Create(ctx context.Context, input *lcp.LicenseInput) (*lcp.License, error)
	GetByID(ctx context.Context, id string) (*lcp.License, error)
	GetByPublication(ctx context.Context, publicationID *string) ([]*lcp.License, error)
	UpdateEndDate(ctx context.Context, id string, endDate *time.Time) (*lcp.License, error)
	Revoke(ctx context.Context, id string) error
}

type lcpService interface {
	GenerateLicense(ctx context.Context, license *lcp.License) error
	RevokeLicense(ctx context.Context, id string) error
}

type licenseUsecase struct {
	repo    lcp.LicenseRepository
	pubs    lcp.PublicationRepository
	users   userdomain.UserRepository
	enc     lcpencrypt.Encrypter
	lcp     lcpService
	baseURL string
	hooks   webhook.Publisher
	audit   auditservice.Recorder
	now     func() time.Time

	// inflight coalesces concurrent revocations of the same license inside this
	// process, so a burst of duplicate requests performs a single external write
	// and a single audit record, and every caller observes the same result.
	inflightMu sync.Mutex
	inflight   map[string]*revokeCall
}

type revokeCall struct {
	done chan struct{}
	err  error
}

func NewLicenseUsecase(repo lcp.LicenseRepository, pubs lcp.PublicationRepository, users userdomain.UserRepository, enc lcpencrypt.Encrypter, lcp *lcplicense.Service, baseURL string, hooks webhook.Publisher, audit auditservice.Recorder) LicenseUsecase {
	if hooks == nil {
		hooks = webhook.NopPublisher{}
	}
	return &licenseUsecase{repo: repo, pubs: pubs, users: users, enc: enc, lcp: lcp, baseURL: baseURL, hooks: hooks, audit: audit, now: time.Now, inflight: map[string]*revokeCall{}}
}

func (u *licenseUsecase) clock() time.Time {
	if u.now != nil {
		return u.now()
	}
	return time.Now()
}

func (u *licenseUsecase) Create(ctx context.Context, input *lcp.LicenseInput) (*lcp.License, error) {
	if input == nil || input.PublicationID == "" || input.UserID == "" || input.Passphrase == "" {
		return nil, fmt.Errorf("publicationID, userID, and passphrase are required")
	}
	if input.StartDate != nil && input.EndDate != nil && input.EndDate.Before(*input.StartDate) {
		return nil, fmt.Errorf("endDate must be after startDate")
	}
	if u.pubs != nil {
		if pub, err := u.pubs.FindByID(ctx, input.PublicationID); err == nil && pub != nil {
			if input.RightPrint == nil {
				input.RightPrint = pub.RightPrint
			}
			if input.RightCopy == nil {
				input.RightCopy = pub.RightCopy
			}
		} else {
			if err := u.pubs.Save(ctx, &lcp.Publication{
				ID:           input.PublicationID,
				Title:        input.PublicationID,
				Status:       "active",
				EncryptedURI: u.baseURL + "/publications/" + input.PublicationID + "/content",
				CreatedAt:    time.Now(),
				UpdatedAt:    time.Now(),
			}); err != nil {
				return nil, err
			}
		}
	}
	if u.users != nil {
		if err := u.users.Ensure(ctx, &userdomain.User{
			ID:    input.UserID,
			Email: input.UserID + "@local",
			Name:  input.UserID,
		}); err != nil {
			return nil, err
		}
	}

	license := &lcp.License{
		ID:             id.New(),
		TenantID:       tenant.IDFromContext(ctx),
		PublicationID:  input.PublicationID,
		UserID:         input.UserID,
		Passphrase:     input.Passphrase,
		Hint:           input.Hint,
		PublicationURL: u.baseURL + "/publications/" + input.PublicationID + "/content",
		RightPrint:     input.RightPrint,
		RightCopy:      input.RightCopy,
		StartDate:      input.StartDate,
		EndDate:        input.EndDate,
		Status:         lcp.StatusReady,
		CreatedAt:      time.Now(),
	}

	err := u.lcp.GenerateLicense(ctx, license)
	if err == lcplicense.ErrContentNotFound && u.enc != nil && u.pubs != nil {
		if pub, findErr := u.pubs.FindByID(ctx, input.PublicationID); findErr == nil && pub != nil && pub.FilePath != "" {
			if _, encErr := u.enc.Encrypt(pub.FilePath, pub.ID, pub.Title); encErr == nil {
				err = u.lcp.GenerateLicense(ctx, license)
			} else {
				err = encErr
			}
		}
	}
	if err != nil {
		observability.IncLicensesFailed()
		return nil, err
	}
	if license.ID == "" {
		license.ID = id.New()
	}

	// Save license to database
	err = u.repo.Save(ctx, license)
	if err != nil {
		observability.IncLicensesFailed()
		return nil, err
	}
	observability.IncLicensesOK()
	if u.hooks != nil {
		_ = u.hooks.Publish(ctx, webhook.Event{
			Type:      webhook.EventLicenseCreated,
			CreatedAt: time.Now(),
			Data: map[string]string{
				"id":            license.ID,
				"publicationID": license.PublicationID,
				"userID":        license.UserID,
			},
		})
	}
	if u.audit != nil {
		_ = u.audit.Record(ctx, "license.created", "license", license.ID)
	}

	return license, nil
}

func (u *licenseUsecase) GetByID(ctx context.Context, id string) (*lcp.License, error) {
	lic, err := u.repo.FindByID(ctx, id)
	if err != nil || lic == nil {
		return lic, err
	}
	if lic.TenantID != "" && lic.TenantID != tenant.IDFromContext(ctx) {
		return nil, nil
	}
	return lic, nil
}

func (u *licenseUsecase) GetByPublication(ctx context.Context, publicationID *string) ([]*lcp.License, error) {
	licenses, err := u.repo.FindByPublication(ctx, publicationID)
	if err != nil {
		return nil, err
	}
	tenantID := tenant.IDFromContext(ctx)
	filtered := make([]*lcp.License, 0, len(licenses))
	for _, lic := range licenses {
		if lic.TenantID == "" || lic.TenantID == tenantID {
			filtered = append(filtered, lic)
		}
	}
	return filtered, nil
}

// Revoke moves a license to the terminal "revoked" state. It is safe to call
// repeatedly and concurrently:
//
//   - concurrent duplicate revocations inside this process are coalesced so a
//     burst performs a single terminal write to the external status service and
//     a single audit record, and every caller observes the same outcome;
//   - the external service is given a bounded budget (revokeExternalTimeout);
//     if it cannot be reached the claim is rolled back so the license never
//     ends up both revoked and usable, and a clear error is returned inside the
//     2s SLO;
//   - a revocation that loses the race to an already-revoked license is a
//     no-op success.
func (u *licenseUsecase) Revoke(ctx context.Context, id string) error {
	if id == "" {
		return ErrLicenseNotFound
	}
	return u.coalesceRevoke(ctx, id)
}

// coalesceRevoke ensures at most one in-flight revocation per license in this
// process. Callers that join an existing call wait for its result rather than
// each driving the external service.
func (u *licenseUsecase) coalesceRevoke(ctx context.Context, id string) error {
	u.inflightMu.Lock()
	if u.inflight == nil {
		u.inflight = map[string]*revokeCall{}
	}
	if existing, ok := u.inflight[id]; ok {
		u.inflightMu.Unlock()
		select {
		case <-existing.done:
			return existing.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	call := &revokeCall{done: make(chan struct{})}
	u.inflight[id] = call
	u.inflightMu.Unlock()

	call.err = u.revokeOnce(ctx, id)

	u.inflightMu.Lock()
	delete(u.inflight, id)
	u.inflightMu.Unlock()
	close(call.done)
	return call.err
}

func (u *licenseUsecase) revokeOnce(ctx context.Context, id string) error {
	deadline := time.Now().Add(revokeExternalTimeout)

	// First, confirm the license exists and is visible to this tenant without
	// taking the repository's write lock.
	lic, err := u.GetByID(ctx, id)
	if err != nil {
		return err
	}
	if lic == nil {
		return ErrLicenseNotFound
	}
	if lic.IsRevoked() {
		return nil
	}

	// Try to claim the revocation. Only the goroutine that flips the license
	// into "revoking" talks to the external service; a racing process's
	// duplicate waits for that claim to resolve.
	for {
		if lic.IsRevoked() {
			return nil
		}
		claimTime := u.clock()
		claimed, changed, claimErr := u.repo.UpdateAtomic(ctx, id, func(current *lcp.License) (bool, error) {
			switch current.NormalizedStatus() {
			case lcp.StatusRevoked:
				return false, nil
			case lcp.StatusRevoking:
				if current.StatusUpdatedAt != nil && claimTime.Sub(*current.StatusUpdatedAt) < revokeClaimLease {
					return false, nil
				}
			}
			current.Status = lcp.StatusRevoking
			current.StatusUpdatedAt = &claimTime
			return true, nil
		})
		if claimErr != nil {
			return claimErr
		}
		if claimed == nil {
			return ErrLicenseNotFound
		}
		if changed {
			return u.finishRevocation(ctx, id, claimed, claimTime, deadline)
		}
		if claimed.IsRevoked() {
			return nil
		}
		// Another goroutine (or another process) holds a live claim. Wait for it
		// to resolve, bounded by the same budget the owner uses, so duplicate
		// revocations do not pile up latency.
		if !u.clock().Before(deadline) {
			return fmt.Errorf("%w: timed out waiting for in-flight revocation of %s", ErrRevocationFailed, id)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(revokePollInterval):
		}
		lic, err = u.GetByID(ctx, id)
		if err != nil {
			return err
		}
		if lic == nil {
			return ErrLicenseNotFound
		}
	}
}

// finishRevocation drives the claimed license to its terminal state. On
// external failure the claim is released so the license returns to "ready"
// rather than being left unusable.
func (u *licenseUsecase) finishRevocation(ctx context.Context, id string, claimed *lcp.License, claimTime time.Time, deadline time.Time) error {
	budget := time.Until(deadline)
	if budget <= 0 {
		budget = revokeExternalTimeout
	}
	callCtx, cancel := context.WithTimeout(ctx, budget)
	revokeErr := u.lcp.RevokeLicense(callCtx, id)
	cancel()

	if revokeErr != nil {
		// Release the claim even if the caller's context was cancelled, so the
		// license is not left stuck in "revoking" until the lease expires.
		releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		_, _, _ = u.repo.UpdateAtomic(releaseCtx, id, func(current *lcp.License) (bool, error) {
			if current.NormalizedStatus() != lcp.StatusRevoking {
				return false, nil
			}
			if current.StatusUpdatedAt == nil || !current.StatusUpdatedAt.Equal(claimTime) {
				return false, nil
			}
			current.Status = lcp.StatusReady
			current.StatusUpdatedAt = nil
			return true, nil
		})
		releaseCancel()
		return fmt.Errorf("%w: %v", ErrRevocationFailed, revokeErr)
	}

	finishedAt := u.clock()
	final, changed, err := u.repo.UpdateAtomic(context.WithoutCancel(ctx), id, func(current *lcp.License) (bool, error) {
		if current.IsRevoked() {
			return false, nil
		}
		current.Status = lcp.StatusRevoked
		current.StatusUpdatedAt = &finishedAt
		return true, nil
	})
	if err != nil {
		return err
	}
	if final == nil {
		return ErrLicenseNotFound
	}
	if !changed {
		// A concurrent revocation already recorded the terminal state; do not
		// emit a second, potentially contradictory audit trail.
		return nil
	}

	if u.hooks != nil {
		_ = u.hooks.Publish(ctx, webhook.Event{
			Type:      webhook.EventLicenseRevoked,
			CreatedAt: finishedAt,
			Data:      map[string]string{"id": id},
		})
	}
	if u.audit != nil {
		_ = u.audit.Record(ctx, "license.revoked", "license", id)
	}
	return nil
}

// UpdateEndDate changes only the loan expiry. It deliberately never touches
// Status, so it cannot re-activate a revoked license, and a concurrent
// revocation is never overwritten by the end-date write.
func (u *licenseUsecase) UpdateEndDate(ctx context.Context, id string, endDate *time.Time) (*lcp.License, error) {
	if endDate != nil && endDate.IsZero() {
		endDate = nil
	}

	lic, err := u.GetByID(ctx, id)
	if err != nil {
		return nil, err
	}
	if lic == nil {
		return nil, ErrLicenseNotFound
	}
	if lic.StartDate != nil && endDate != nil && endDate.Before(*lic.StartDate) {
		return nil, fmt.Errorf("endDate must be after startDate")
	}
	// A revoked license keeps its status: only EndDate is written below, so the
	// terminal "revoked" state survives any number of end-date changes.

	final, changed, err := u.repo.UpdateAtomic(ctx, id, func(current *lcp.License) (bool, error) {
		if current.StartDate != nil && endDate != nil && endDate.Before(*current.StartDate) {
			return false, fmt.Errorf("endDate must be after startDate")
		}
		if sameTime(current.EndDate, endDate) {
			return false, nil
		}
		current.EndDate = endDate
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if final == nil {
		return nil, ErrLicenseNotFound
	}
	if changed && u.audit != nil {
		_ = u.audit.Record(ctx, "license.extended", "license", id)
	}
	return final, nil
}

func sameTime(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}
