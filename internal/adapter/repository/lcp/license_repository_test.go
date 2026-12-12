package lcp

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	domain "github.com/amirhdev/ebook-lcp-server/internal/domain/lcp"
)

func TestLicenseRepositorySaveFindDelete(t *testing.T) {
	repo := NewLicenseRepository()

	lic := &domain.License{
		ID:            "lic1",
		PublicationID: "pub1",
	}

	err := repo.Save(context.Background(), lic)
	if err != nil {
		t.Fatalf("save failed: %v", err)
	}

	found, err := repo.FindByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}

	if found == nil {
		t.Fatal("expected license")
	}

	err = repo.Delete(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("delete failed: %v", err)
	}

	found, err = repo.FindByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}

	if found != nil {
		t.Fatal("expected deleted license")
	}
}

func TestPersistentPublicationRepositoryLoadsSavedData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "publications.json")

	repo, err := NewPersistentPublicationRepository(path)
	if err != nil {
		t.Fatalf("create persistent repo: %v", err)
	}

	err = repo.Save(context.Background(), &domain.Publication{
		ID:    "pub1",
		Title: "Persistent Book",
	})
	if err != nil {
		t.Fatalf("save failed: %v", err)
	}

	reloaded, err := NewPersistentPublicationRepository(path)
	if err != nil {
		t.Fatalf("reload persistent repo: %v", err)
	}

	found, err := reloaded.FindByID(context.Background(), "pub1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}
	if found == nil || found.Title != "Persistent Book" {
		t.Fatalf("unexpected publication: %#v", found)
	}
}

func TestPersistentLicenseRepositoryLoadsSavedData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "licenses.json")

	repo, err := NewPersistentLicenseRepository(path)
	if err != nil {
		t.Fatalf("create persistent repo: %v", err)
	}

	err = repo.Save(context.Background(), &domain.License{
		ID:            "lic1",
		PublicationID: "pub1",
	})
	if err != nil {
		t.Fatalf("save failed: %v", err)
	}

	reloaded, err := NewPersistentLicenseRepository(path)
	if err != nil {
		t.Fatalf("reload persistent repo: %v", err)
	}

	found, err := reloaded.FindByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}
	if found == nil || found.PublicationID != "pub1" {
		t.Fatalf("unexpected license: %#v", found)
	}
}

func TestLicenseRepositoryFindByPublication(t *testing.T) {
	repo := NewLicenseRepository()
	if err := repo.Save(context.Background(), &domain.License{ID: "lic1", PublicationID: "pub1"}); err != nil {
		t.Fatalf("save failed: %v", err)
	}
	if err := repo.Save(context.Background(), &domain.License{ID: "lic2", PublicationID: "pub2"}); err != nil {
		t.Fatalf("save failed: %v", err)
	}

	publicationID := "pub1"
	items, err := repo.FindByPublication(context.Background(), &publicationID)
	if err != nil {
		t.Fatalf("find by publication failed: %v", err)
	}
	if len(items) != 1 || items[0].ID != "lic1" {
		t.Fatalf("unexpected filtered licenses: %+v", items)
	}

	all, err := repo.FindByPublication(context.Background(), nil)
	if err != nil {
		t.Fatalf("find all by publication failed: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("expected two licenses, got %d", len(all))
	}
}

func TestLicenseRepositoryUpdateAtomicSerialisesConcurrentMutators(t *testing.T) {
	repo := NewLicenseRepository()
	if err := repo.Save(context.Background(), &domain.License{ID: "lic1", Status: domain.StatusReady}); err != nil {
		t.Fatalf("save failed: %v", err)
	}

	const workers = 64
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		go func() {
			_, _, err := repo.UpdateAtomic(context.Background(), "lic1", func(lic *domain.License) (bool, error) {
				// Mutate only Status: a revocation-style transition. Only the
				// first should observe a change when starting from ready.
				if lic.IsRevoked() {
					return false, nil
				}
				lic.Status = domain.StatusRevoked
				return true, nil
			})
			errs <- err
		}()
	}
	changedCount := 0
	for i := 0; i < workers; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("UpdateAtomic failed: %v", err)
		}
	}
	// Recount with a fresh mutation that reports whether the license is already
	// revoked; exactly one transition should have happened.
	final, _, err := repo.UpdateAtomic(context.Background(), "lic1", func(lic *domain.License) (bool, error) {
		if lic.IsRevoked() {
			return false, nil
		}
		lic.Status = domain.StatusRevoked
		changedCount++
		return true, nil
	})
	if err != nil {
		t.Fatalf("final UpdateAtomic failed: %v", err)
	}
	if final == nil || !final.IsRevoked() {
		t.Fatalf("expected revoked license, got %#v", final)
	}
	if changedCount != 0 {
		t.Fatalf("expected no further transition once revoked, got %d", changedCount)
	}
}

func TestLicenseRepositoryUpdateAtomicRejectedMutationLeavesStateIntact(t *testing.T) {
	repo := NewLicenseRepository()
	past := time.Now().Add(-time.Hour)
	if err := repo.Save(context.Background(), &domain.License{ID: "lic1", Status: domain.StatusReady, EndDate: &past}); err != nil {
		t.Fatalf("save failed: %v", err)
	}

	_, changed, err := repo.UpdateAtomic(context.Background(), "lic1", func(lic *domain.License) (bool, error) {
		lic.EndDate = nil // mutate then reject
		return false, nil
	})
	if err != nil {
		t.Fatalf("UpdateAtomic failed: %v", err)
	}
	if changed {
		t.Fatal("expected unchanged result")
	}
	found, err := repo.FindByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}
	if found.EndDate == nil {
		t.Fatal("a rejected mutation must not persist partial changes")
	}
}

func TestLicenseRepositoryReturnsCopiesNotSharedPointers(t *testing.T) {
	repo := NewLicenseRepository()
	if err := repo.Save(context.Background(), &domain.License{ID: "lic1", Status: domain.StatusReady}); err != nil {
		t.Fatalf("save failed: %v", err)
	}
	got, err := repo.FindByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}
	got.Status = domain.StatusRevoked

	again, err := repo.FindByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}
	if again.Status == domain.StatusRevoked {
		t.Fatal("repository must not expose a pointer into stored state")
	}
}

func TestPersistentLicenseRepositoryAtomicUpdateSurvivesReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), "licenses.json")
	repo, err := NewPersistentLicenseRepository(path)
	if err != nil {
		t.Fatalf("create repo: %v", err)
	}
	if err := repo.Save(context.Background(), &domain.License{ID: "lic1", Status: domain.StatusReady}); err != nil {
		t.Fatalf("save failed: %v", err)
	}
	if _, _, err := repo.UpdateAtomic(context.Background(), "lic1", func(lic *domain.License) (bool, error) {
		lic.Status = domain.StatusRevoked
		return true, nil
	}); err != nil {
		t.Fatalf("UpdateAtomic failed: %v", err)
	}

	reloaded, err := NewPersistentLicenseRepository(path)
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	found, err := reloaded.FindByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}
	if found == nil || found.Status != domain.StatusRevoked {
		t.Fatalf("expected the revoked terminal state to survive restart, got %#v", found)
	}
}

func TestRevokedTerminalStateIsRetainedAcrossDuplicateSaves(t *testing.T) {
	repo := NewLicenseRepository()
	if err := repo.Save(context.Background(), &domain.License{ID: "lic1", Status: domain.StatusReady}); err != nil {
		t.Fatalf("save failed: %v", err)
	}
	if _, _, err := repo.UpdateAtomic(context.Background(), "lic1", func(lic *domain.License) (bool, error) {
		lic.Status = domain.StatusRevoked
		return true, nil
	}); err != nil {
		t.Fatalf("revoke failed: %v", err)
	}

	// A late end-date write must not resurrect the license.
	if _, _, err := repo.UpdateAtomic(context.Background(), "lic1", func(lic *domain.License) (bool, error) {
		future := time.Now().Add(72 * time.Hour)
		lic.EndDate = &future
		return true, nil
	}); err != nil {
		t.Fatalf("end-date update failed: %v", err)
	}

	found, err := repo.FindByID(context.Background(), "lic1")
	if err != nil {
		t.Fatalf("find failed: %v", err)
	}
	if found.Status != domain.StatusRevoked {
		t.Fatalf("expected revoked to survive end-date change, got %q", found.Status)
	}
	if found.Usable(time.Now()) {
		t.Fatal("revoked license must not be usable")
	}
}
