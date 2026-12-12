package lcp

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/amirhdev/ebook-lcp-server/internal/domain/lcp"
)

type LicenseRepository interface {
	Save(ctx context.Context, license *lcp.License) error
	FindByID(ctx context.Context, id string) (*lcp.License, error)
	FindByPublication(ctx context.Context, publicationID *string) ([]*lcp.License, error)
	Delete(ctx context.Context, id string) error
	UpdateAtomic(ctx context.Context, id string, mutate func(*lcp.License) (bool, error)) (*lcp.License, bool, error)
}

type licenseRepository struct {
	mu       sync.RWMutex
	licenses []*lcp.License
	path     string
}

func NewLicenseRepository() LicenseRepository {
	return &licenseRepository{}
}

func NewPersistentLicenseRepository(path string) (LicenseRepository, error) {
	repo := &licenseRepository{path: path}
	if err := repo.load(); err != nil {
		return nil, err
	}
	return repo, nil
}

func (r *licenseRepository) Save(ctx context.Context, license *lcp.License) error {
	if license == nil {
		return fmt.Errorf("license is required")
	}
	if license.Status == "" {
		license.Status = lcp.StatusReady
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	stored := cloneLicense(license)
	replaced := false
	for i, existing := range r.licenses {
		if existing.ID == stored.ID {
			r.licenses[i] = stored
			replaced = true
			break
		}
	}
	if !replaced {
		r.licenses = append(r.licenses, stored)
	}
	return r.persistLocked()
}

func (r *licenseRepository) FindByID(ctx context.Context, id string) (*lcp.License, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	for _, lic := range r.licenses {
		if lic.ID == id {
			return cloneLicense(lic), nil
		}
	}
	return nil, nil
}

func (r *licenseRepository) FindByPublication(ctx context.Context, publicationID *string) ([]*lcp.License, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	var result []*lcp.License
	for _, lic := range r.licenses {
		if publicationID == nil || lic.PublicationID == *publicationID {
			result = append(result, cloneLicense(lic))
		}
	}
	return result, nil
}

func (r *licenseRepository) Delete(ctx context.Context, id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	filtered := r.licenses[:0]
	for _, lic := range r.licenses {
		if lic.ID != id {
			filtered = append(filtered, lic)
		}
	}
	r.licenses = filtered
	return r.persistLocked()
}

func (r *licenseRepository) UpdateAtomic(ctx context.Context, id string, mutate func(*lcp.License) (bool, error)) (*lcp.License, bool, error) {
	if mutate == nil {
		return nil, false, fmt.Errorf("mutate function is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	for i, existing := range r.licenses {
		if existing.ID != id {
			continue
		}
		// mutate operates on a private copy so that a rejected mutation never
		// leaks a partial change back into the stored slice.
		working := cloneLicense(existing)
		changed, err := mutate(working)
		if err != nil {
			return cloneLicense(existing), false, err
		}
		if !changed {
			return cloneLicense(existing), false, nil
		}
		if working.Status == "" {
			working.Status = lcp.StatusReady
		}
		previous := r.licenses[i]
		r.licenses[i] = working
		if err := r.persistLocked(); err != nil {
			// Roll memory back so it never diverges from what is on disk when
			// persistence fails.
			r.licenses[i] = previous
			return cloneLicense(previous), false, err
		}
		return cloneLicense(working), true, nil
	}
	return nil, false, nil
}

func (r *licenseRepository) load() error {
	if r.path == "" {
		return nil
	}
	data, err := os.ReadFile(r.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	return json.Unmarshal(data, &r.licenses)
}

func (r *licenseRepository) persistLocked() error {
	if r.path == "" {
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(r.path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(r.licenses, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(r.path, data, 0o600)
}

// cloneLicense deep-copies the pointer-bearing fields so callers cannot mutate
// stored state through a returned reference.
func cloneLicense(lic *lcp.License) *lcp.License {
	if lic == nil {
		return nil
	}
	copied := *lic
	if lic.RightPrint != nil {
		v := *lic.RightPrint
		copied.RightPrint = &v
	}
	if lic.RightCopy != nil {
		v := *lic.RightCopy
		copied.RightCopy = &v
	}
	if lic.StartDate != nil {
		v := *lic.StartDate
		copied.StartDate = &v
	}
	if lic.EndDate != nil {
		v := *lic.EndDate
		copied.EndDate = &v
	}
	return &copied
}

// writeFileAtomic writes via a temp file + rename so a crash cannot leave a
// truncated JSON document that would fail to reload on restart.
func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer func() {
		_ = os.Remove(tmpName)
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, perm); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
