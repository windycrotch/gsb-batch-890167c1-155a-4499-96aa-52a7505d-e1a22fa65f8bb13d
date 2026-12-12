// internal/usecase/lcp/license/usecase_test.go
package license

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/amirhdev/ebook-lcp-server/internal/auth"
	userdomain "github.com/amirhdev/ebook-lcp-server/internal/domain"
	domain "github.com/amirhdev/ebook-lcp-server/internal/domain/lcp"
	"github.com/amirhdev/ebook-lcp-server/internal/webhook"
)

// fakeLicenseRepo is a mutex-guarded in-memory repository that implements the
// atomic update primitive, so concurrency tests exercise the same
// serialisation contract the real repositories provide.
type fakeLicenseRepo struct {
	mu   sync.Mutex
	dead map[string]*domain.License
}

func newFakeLicenseRepo(licenses ...*domain.License) *fakeLicenseRepo {
	repo := &fakeLicenseRepo{dead: map[string]*domain.License{}}
	for _, lic := range licenses {
		repo.dead[lic.ID] = cloneFake(lic)
	}
	return repo
}

func cloneFake(lic *domain.License) *domain.License {
	if lic == nil {
		return nil
	}
	c := *lic
	if lic.RightPrint != nil {
		v := *lic.RightPrint
		c.RightPrint = &v
	}
	if lic.RightCopy != nil {
		v := *lic.RightCopy
		c.RightCopy = &v
	}
	if lic.StartDate != nil {
		v := *lic.StartDate
		c.StartDate = &v
	}
	if lic.EndDate != nil {
		v := *lic.EndDate
		c.EndDate = &v
	}
	if lic.StatusUpdatedAt != nil {
		v := *lic.StatusUpdatedAt
		c.StatusUpdatedAt = &v
	}
	return &c
}

func (r *fakeLicenseRepo) Save(_ context.Context, lic *domain.License) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.dead[lic.ID] = cloneFake(lic)
	return nil
}

func (r *fakeLicenseRepo) FindByID(_ context.Context, id string) (*domain.License, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return cloneFake(r.dead[id]), nil
}

func (r *fakeLicenseRepo) FindByPublication(_ context.Context, publicationID *string) ([]*domain.License, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*domain.License
	for _, lic := range r.dead {
		if publicationID == nil || lic.PublicationID == *publicationID {
			out = append(out, cloneFake(lic))
		}
	}
	return out, nil
}

func (r *fakeLicenseRepo) Delete(_ context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.dead, id)
	return nil
}

func (r *fakeLicenseRepo) UpdateAtomic(_ context.Context, id string, mutate func(*domain.License) (bool, error)) (*domain.License, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	current, ok := r.dead[id]
	if !ok {
		return nil, false, nil
	}
	working := cloneFake(current)
	changed, err := mutate(working)
	if err != nil {
		return cloneFake(current), false, err
	}
	if !changed {
		return cloneFake(current), false, nil
	}
	r.dead[id] = working
	return cloneFake(working), true, nil
}

// saved is kept for the legacy single-license assertions.
func (r *fakeLicenseRepo) saved() *domain.License {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, lic := range r.dead {
		return cloneFake(lic)
	}
	return nil
}

type fakePublicationRepo struct {
	pub *domain.Publication
}

func (r *fakePublicationRepo) Save(_ context.Context, pub *domain.Publication) error {
	r.pub = pub
	return nil
}

func (r *fakePublicationRepo) FindAll(_ context.Context) ([]*domain.Publication, error) {
	if r.pub == nil {
		return nil, nil
	}
	return []*domain.Publication{r.pub}, nil
}

func (r *fakePublicationRepo) FindByID(_ context.Context, id string) (*domain.Publication, error) {
	if r.pub != nil && r.pub.ID == id {
		return r.pub, nil
	}
	return nil, nil
}

type fakeUserRepo struct{}

func (r *fakeUserRepo) Ensure(_ context.Context, _ *userdomain.User) error {
	return nil
}

func TestCreateRejectsInvalidInput(t *testing.T) {
	uc := &licenseUsecase{}

	_, err := uc.Create(context.Background(), nil)
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestGetByIDAndPublication(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{
		ID:            "lic1",
		PublicationID: "pub1",
	})

	uc := &licenseUsecase{
		repo: repo,
	}

	lic, err := uc.GetByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("GetByID failed: %v", err)
	}
	if lic == nil {
		t.Fatal("expected license")
	}

	pubID := "pub1"

	list, err := uc.GetByPublication(context.Background(), &pubID)
	if err != nil {
		t.Fatalf("GetByPublication failed: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("expected 1 license, got %d", len(list))
	}
}

type fakeLCPService struct {
	mu        sync.Mutex
	generated *domain.License
	revoked   []string
	revokeErr error
	onRevoke  func()
}

func (s *fakeLCPService) GenerateLicense(_ context.Context, lic *domain.License) error {
	s.generated = lic
	lic.LCPL = "fake-lcpl"
	return nil
}

func (s *fakeLCPService) RevokeLicense(_ context.Context, id string) error {
	if s.onRevoke != nil {
		s.onRevoke()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.revokeErr != nil {
		return s.revokeErr
	}
	s.revoked = append(s.revoked, id)
	return nil
}

func (s *fakeLCPService) revokeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.revoked)
}

type fakeWebhookPublisher struct {
	mu     sync.Mutex
	events []webhook.Event
}

func (p *fakeWebhookPublisher) Publish(_ context.Context, event webhook.Event) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, event)
	return nil
}

func (p *fakeWebhookPublisher) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.events)
}

type fakeAuditRecorder struct {
	mu      sync.Mutex
	actions []string
}

func (a *fakeAuditRecorder) Record(_ context.Context, action, _, _ string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.actions = append(a.actions, action)
	return nil
}

func (a *fakeAuditRecorder) count(action string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for _, got := range a.actions {
		if got == action {
			n++
		}
	}
	return n
}

func TestCreateGeneratesAndSavesLicense(t *testing.T) {
	printRight := 10
	copyRight := 5

	licenseRepo := newFakeLicenseRepo()
	pubRepo := &fakePublicationRepo{
		pub: &domain.Publication{
			ID:         "pub1",
			Title:      "Book",
			Status:     "active",
			RightPrint: &printRight,
			RightCopy:  &copyRight,
		},
	}
	lcpSvc := &fakeLCPService{}
	hooks := &fakeWebhookPublisher{}

	uc := &licenseUsecase{
		repo:    licenseRepo,
		pubs:    pubRepo,
		users:   &fakeUserRepo{},
		lcp:     lcpSvc,
		baseURL: "http://localhost",
		hooks:   hooks,
	}

	lic, err := uc.Create(context.Background(), &domain.LicenseInput{
		PublicationID: "pub1",
		UserID:        "user1",
		Passphrase:    "secret",
	})
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	if lic.ID == "" {
		t.Fatal("expected license ID")
	}
	if lic.PublicationURL != "http://localhost/publications/pub1/content" {
		t.Fatalf("unexpected publication URL: %s", lic.PublicationURL)
	}
	if lic.RightPrint == nil || *lic.RightPrint != printRight {
		t.Fatal("expected right print inherited from publication")
	}
	if lic.RightCopy == nil || *lic.RightCopy != copyRight {
		t.Fatal("expected right copy inherited from publication")
	}
	if licenseRepo.saved() == nil {
		t.Fatal("expected license to be saved")
	}
	if lcpSvc.generated == nil {
		t.Fatal("expected LCP service to generate license")
	}
	if hooks.count() != 1 || hooks.events[0].Type != webhook.EventLicenseCreated {
		t.Fatal("expected license.created webhook")
	}
}

func TestRevokeRevokesAndRetainsLicense(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusReady})
	lcpSvc := &fakeLCPService{}
	hooks := &fakeWebhookPublisher{}
	audit := &fakeAuditRecorder{}

	uc := &licenseUsecase{
		repo:  repo,
		lcp:   lcpSvc,
		hooks: hooks,
		audit: audit,
	}

	err := uc.Revoke(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}

	if lcpSvc.revokeCount() != 1 {
		t.Fatalf("expected one external revocation, got %d", lcpSvc.revokeCount())
	}
	if got := repo.saved(); got == nil || got.Status != domain.StatusRevoked {
		t.Fatalf("expected license to be retained as revoked, got %#v", got)
	}
	if hooks.count() != 1 || hooks.events[0].Type != webhook.EventLicenseRevoked {
		t.Fatal("expected license.revoked webhook")
	}
	if audit.count("license.revoked") != 1 {
		t.Fatalf("expected one revocation audit entry, got %d", audit.count("license.revoked"))
	}
}

func TestUpdateEndDatePersistsLoanExtension(t *testing.T) {
	start := mustParseTime(t, "2026-05-01T00:00:00Z")
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", StartDate: &start, Status: domain.StatusReady})
	uc := &licenseUsecase{repo: repo}
	end := mustParseTime(t, "2026-05-31T00:00:00Z")

	lic, err := uc.UpdateEndDate(context.Background(), "lic1", &end)
	if err != nil {
		t.Fatalf("UpdateEndDate failed: %v", err)
	}
	if lic.EndDate == nil || !lic.EndDate.Equal(end) {
		t.Fatal("expected updated end date")
	}
}

func mustParseTime(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func TestGetByIDHidesOtherTenant(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", TenantID: "tenant-b"})
	uc := &licenseUsecase{repo: repo}
	ctx := auth.WithClaims(context.Background(), &auth.Claims{TenantID: "tenant-a"})

	lic, err := uc.GetByID(ctx, "lic1")
	if err != nil {
		t.Fatalf("GetByID failed: %v", err)
	}
	if lic != nil {
		t.Fatal("expected license from another tenant to be hidden")
	}
}

func TestRevokeIsIdempotent(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusReady})
	lcpSvc := &fakeLCPService{}
	audit := &fakeAuditRecorder{}
	uc := &licenseUsecase{repo: repo, lcp: lcpSvc, audit: audit}

	for i := 0; i < 3; i++ {
		if err := uc.Revoke(context.Background(), "lic1"); err != nil {
			t.Fatalf("Revoke #%d failed: %v", i, err)
		}
	}
	if lcpSvc.revokeCount() != 1 {
		t.Fatalf("expected the external service to be written once, got %d", lcpSvc.revokeCount())
	}
	if audit.count("license.revoked") != 1 {
		t.Fatalf("expected a single audit entry, got %d", audit.count("license.revoked"))
	}
	if got := repo.saved(); got.Status != domain.StatusRevoked {
		t.Fatalf("expected revoked, got %q", got.Status)
	}
}

func TestConcurrentRevokeConverges(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusReady})
	lcpSvc := &fakeLCPService{}
	audit := &fakeAuditRecorder{}
	uc := &licenseUsecase{repo: repo, lcp: lcpSvc, audit: audit}

	const workers = 32
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- uc.Revoke(context.Background(), "lic1")
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent Revoke failed: %v", err)
		}
	}
	if lcpSvc.revokeCount() != 1 {
		t.Fatalf("expected a single external write under concurrency, got %d", lcpSvc.revokeCount())
	}
	if audit.count("license.revoked") != 1 {
		t.Fatalf("expected a single audit entry under concurrency, got %d", audit.count("license.revoked"))
	}
	if got := repo.saved(); got.Status != domain.StatusRevoked {
		t.Fatalf("expected revoked, got %q", got.Status)
	}
}

func TestRevokeFailsCleanlyWhenExternalServiceUnreachable(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusReady})
	lcpSvc := &fakeLCPService{revokeErr: context.DeadlineExceeded}
	audit := &fakeAuditRecorder{}
	uc := &licenseUsecase{repo: repo, lcp: lcpSvc, audit: audit}

	err := uc.Revoke(context.Background(), "lic1")
	if err == nil {
		t.Fatal("expected an error when the status service is unreachable")
	}
	if got := repo.saved(); got.Status != domain.StatusReady {
		t.Fatalf("expected the license to remain usable after a failed revocation, got %q", got.Status)
	}
	if audit.count("license.revoked") != 0 {
		t.Fatal("expected no revocation audit entry for a failed revocation")
	}

	// A later successful attempt must still be able to revoke.
	lcpSvc.revokeErr = nil
	if err := uc.Revoke(context.Background(), "lic1"); err != nil {
		t.Fatalf("retry after failure should succeed: %v", err)
	}
	if got := repo.saved(); got.Status != domain.StatusRevoked {
		t.Fatalf("expected revoked after retry, got %q", got.Status)
	}
}

func TestRevokedLicenseStaysRevokedAfterEndDateChange(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusRevoked})
	uc := &licenseUsecase{repo: repo}

	future := time.Now().Add(72 * time.Hour)
	lic, err := uc.UpdateEndDate(context.Background(), "lic1", &future)
	if err != nil {
		t.Fatalf("UpdateEndDate failed: %v", err)
	}
	if lic.Status != domain.StatusRevoked {
		t.Fatalf("expected revoked status to survive end-date change, got %q", lic.Status)
	}
	if lic.Usable(time.Now()) {
		t.Fatal("revoked license must never become usable again")
	}
}

func TestRevokeWinsOverConcurrentEndDateChange(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusReady})
	lcpSvc := &fakeLCPService{}
	uc := &licenseUsecase{repo: repo, lcp: lcpSvc}

	future := time.Now().Add(48 * time.Hour)
	// Force interleaving: the end-date update lands while the external revoke
	// is in flight, i.e. after the license has been claimed.
	lcpSvc.onRevoke = func() {
		if _, err := uc.UpdateEndDate(context.Background(), "lic1", &future); err != nil {
			t.Errorf("UpdateEndDate during revoke failed: %v", err)
		}
	}

	if err := uc.Revoke(context.Background(), "lic1"); err != nil {
		t.Fatalf("Revoke failed: %v", err)
	}
	got := repo.saved()
	if got.Status != domain.StatusRevoked {
		t.Fatalf("revocation must win over a concurrent end-date change, got %q", got.Status)
	}
	if got.EndDate == nil || !got.EndDate.Equal(future) {
		t.Fatalf("expected end date to be recorded, got %#v", got.EndDate)
	}
	if got.Usable(time.Now()) {
		t.Fatal("revoked license must not be usable")
	}
}

func TestEndDateInPastMarksExpiredThenUsableAgainWhenExtended(t *testing.T) {
	past := time.Now().Add(-time.Hour)
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusReady, EndDate: &past})
	uc := &licenseUsecase{repo: repo}

	lic, err := uc.GetByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("GetByID failed: %v", err)
	}
	if got := lic.EffectiveStatus(time.Now()); got != domain.StatusExpired {
		t.Fatalf("expected expired, got %q", got)
	}
	if lic.Usable(time.Now()) {
		t.Fatal("expired license must not be usable")
	}

	future := time.Now().Add(48 * time.Hour)
	updated, err := uc.UpdateEndDate(context.Background(), "lic1", &future)
	if err != nil {
		t.Fatalf("UpdateEndDate failed: %v", err)
	}
	if !updated.Usable(time.Now()) {
		t.Fatal("a non-revoked license should become usable again after extension")
	}
}

func TestStaleRevokingClaimIsTakenOverAfterLease(t *testing.T) {
	oldLease := revokeClaimLease
	revokeClaimLease = 20 * time.Millisecond
	defer func() { revokeClaimLease = oldLease }()

	stale := time.Now().Add(-time.Hour)
	repo := newFakeLicenseRepo(&domain.License{
		ID:              "lic1",
		Status:          domain.StatusRevoking,
		StatusUpdatedAt: &stale,
	})
	lcpSvc := &fakeLCPService{}
	audit := &fakeAuditRecorder{}
	uc := &licenseUsecase{repo: repo, lcp: lcpSvc, audit: audit}

	if err := uc.Revoke(context.Background(), "lic1"); err != nil {
		t.Fatalf("Revoke over a stale claim failed: %v", err)
	}
	if got := repo.saved(); got.Status != domain.StatusRevoked {
		t.Fatalf("expected stale claim to be taken over and revoked, got %q", got.Status)
	}
	if lcpSvc.revokeCount() != 1 {
		t.Fatalf("expected one external write, got %d", lcpSvc.revokeCount())
	}
}

// TestCoalescedRevokeSharesOneExternalCall proves that a burst of duplicate
// revocations for the same license performs exactly one external write and one
// audit entry, and that every caller observes the shared outcome rather than
// each driving the external service.
func TestCoalescedRevokeSharesOneExternalCall(t *testing.T) {
	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusReady})
	lcpSvc := &fakeLCPService{}
	// Hold the external call open briefly so duplicates pile up behind it.
	release := make(chan struct{})
	lcpSvc.onRevoke = func() {
		<-release
	}
	audit := &fakeAuditRecorder{}
	uc := &licenseUsecase{repo: repo, lcp: lcpSvc, audit: audit}

	const workers = 50
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- uc.Revoke(context.Background(), "lic1")
		}()
	}

	// Give the goroutines time to join the in-flight call, then release it.
	time.Sleep(50 * time.Millisecond)
	close(release)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("coalesced revoke failed: %v", err)
		}
	}
	if lcpSvc.revokeCount() != 1 {
		t.Fatalf("expected exactly one external write, got %d", lcpSvc.revokeCount())
	}
	if audit.count("license.revoked") != 1 {
		t.Fatalf("expected exactly one audit entry, got %d", audit.count("license.revoked"))
	}
}

// TestRevokeReturnsWithinBudgetWhenExternalHangs verifies the 2s external budget
// by shrinking it and using a service call that blocks until its context is
// cancelled. The revocation must fail fast, leave the license usable, and not
// spin past the budget.
func TestRevokeReturnsWithinBudgetWhenExternalHangs(t *testing.T) {
	oldTimeout := revokeExternalTimeout
	revokeExternalTimeout = 120 * time.Millisecond
	defer func() { revokeExternalTimeout = oldTimeout }()

	repo := newFakeLicenseRepo(&domain.License{ID: "lic1", Status: domain.StatusReady})
	audit := &fakeAuditRecorder{}
	blocking := &blockingLCPService{}
	uc := &licenseUsecase{repo: repo, lcp: blocking, audit: audit}

	start := time.Now()
	err := uc.Revoke(context.Background(), "lic1")
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected a failure when the external service hangs")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("revoke exceeded the 2s budget: %s", elapsed)
	}
	if got := repo.saved(); got.Status != domain.StatusReady {
		t.Fatalf("license must remain usable after a timed-out revocation, got %q", got.Status)
	}
	if audit.count("license.revoked") != 0 {
		t.Fatal("no audit entry may be written for a failed revocation")
	}
}

type blockingLCPService struct{}

func (s *blockingLCPService) GenerateLicense(context.Context, *domain.License) error { return nil }

func (s *blockingLCPService) RevokeLicense(ctx context.Context, _ string) error {
	<-ctx.Done()
	return ctx.Err()
}
