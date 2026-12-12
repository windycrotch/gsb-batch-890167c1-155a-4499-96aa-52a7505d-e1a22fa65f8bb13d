package lcp

import "context"

// PublicationRepository describes the persistence operations for publications.
type PublicationRepository interface {
	Save(ctx context.Context, pub *Publication) error
	FindAll(ctx context.Context) ([]*Publication, error)
	FindByID(ctx context.Context, id string) (*Publication, error)
}

// LicenseRepository describes the persistence operations for licenses.
//
// UpdateAtomic applies mutate to the current stored license under a single
// serialised critical section (a write lock for the in-memory repositories, a
// row lock inside a transaction for PostgreSQL). mutate reports whether it
// changed anything; when it does, the new state is persisted before the call
// returns. The returned bool reports whether a change was persisted, and the
// returned license is nil when the id does not exist. This is the primitive
// that keeps revocation and end-date updates from clobbering one another,
// because each caller only mutates the fields it owns.
type LicenseRepository interface {
	Save(ctx context.Context, license *License) error
	FindByID(ctx context.Context, id string) (*License, error)
	FindByPublication(ctx context.Context, publicationID *string) ([]*License, error)
	Delete(ctx context.Context, id string) error
	UpdateAtomic(ctx context.Context, id string, mutate func(*License) (bool, error)) (*License, bool, error)
}
