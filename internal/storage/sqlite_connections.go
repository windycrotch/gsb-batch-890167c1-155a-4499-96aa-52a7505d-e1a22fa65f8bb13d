package storage

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
)

// rowScanner abstracts *sql.Row and *sql.Rows so one mapping function
// serves single-row and multi-row queries without duplicating the column
// list or the unseal logic.
type rowScanner interface {
	Scan(dest ...any) error
}

// CreateConnection records one IdP config, sealing the OIDC secret first.
//
// WHY sealing happens here and not in the caller: the storage boundary is
// the last place plaintext may legally exist. Callers hand over the
// plaintext secret in OIDC.ClientSecretEncrypted (a courier field despite
// its name); only ciphertext ever reaches the database file.
func (s *SQLiteStore) CreateConnection(ctx context.Context, c connection.Connection) error {
	var samlMetadata, oidcIssuer, oidcClientID string
	// Empty (not nil) so the NOT NULL column never receives NULL for
	// connections without a sealable secret, e.g. secret-less clients.
	sealed := []byte{}
	if c.SAML != nil {
		samlMetadata = c.SAML.MetadataXML
	}
	if c.OIDC != nil {
		oidcIssuer = c.OIDC.IssuerURL
		oidcClientID = c.OIDC.ClientID
		if c.OIDC.ClientSecretEncrypted != "" {
			var err error
			sealed, err = s.box.Seal([]byte(c.OIDC.ClientSecretEncrypted))
			if err != nil {
				return fmt.Errorf("storage: create connection %q: %w", c.ID, err)
			}
		}
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO connections(id, tenant_id, type, status, status_epoch, saml_metadata,
		 oidc_issuer, oidc_client_id, oidc_secret_sealed,
		 attr_email, attr_name, attr_groups, created_at)
		 VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		c.ID, c.TenantID, string(c.Type), string(c.Status), c.Epoch, samlMetadata,
		oidcIssuer, oidcClientID, sealed,
		c.AttributeMap.EmailClaim, c.AttributeMap.NameClaim, c.AttributeMap.GroupsClaim,
		c.CreatedAt.Unix())
	if err != nil {
		return fmt.Errorf("storage: create connection %q: %w", c.ID, err)
	}
	return nil
}

// connectionFromRow maps one result row to a Connection, unsealing the OIDC
// secret for in-memory use. Plaintext exists only in the returned struct,
// never in logs or on disk.
func (s *SQLiteStore) connectionFromRow(row rowScanner) (connection.Connection, error) {
	var c connection.Connection
	var connType, status string
	var samlMetadata, oidcIssuer, oidcClientID string
	var sealed []byte
	var created int64
	err := row.Scan(&c.ID, &c.TenantID, &connType, &status, &c.Epoch, &samlMetadata,
		&oidcIssuer, &oidcClientID, &sealed, &c.AttributeMap.EmailClaim,
		&c.AttributeMap.NameClaim, &c.AttributeMap.GroupsClaim, &created)
	if err != nil {
		return connection.Connection{}, err
	}
	c.Type = connection.ConnectionType(connType)
	c.Status = connection.ConnectionStatus(status)
	c.CreatedAt = time.Unix(created, 0).UTC()
	if samlMetadata != "" {
		c.SAML = &connection.SAMLConnectionConfig{MetadataXML: samlMetadata}
	}
	if oidcIssuer != "" {
		c.OIDC = &connection.OIDCConnectionConfig{
			IssuerURL: oidcIssuer,
			ClientID:  oidcClientID,
		}
		if len(sealed) > 0 {
			plain, err := s.box.Unseal(sealed)
			if err != nil {
				return connection.Connection{}, fmt.Errorf("storage: unseal connection %q: %w", c.ID, err)
			}
			c.OIDC.ClientSecretEncrypted = string(plain)
		}
	}
	return c, nil
}

const connectionColumns = `id, tenant_id, type, status, status_epoch, saml_metadata, oidc_issuer,
	oidc_client_id, oidc_secret_sealed, attr_email, attr_name, attr_groups, created_at`

// GetConnection fetches one IdP config by ID.
func (s *SQLiteStore) GetConnection(ctx context.Context, id string) (connection.Connection, error) {
	c, err := s.connectionFromRow(s.db.QueryRowContext(ctx,
		`SELECT `+connectionColumns+` FROM connections WHERE id = ?`, id))
	if err == sql.ErrNoRows {
		return connection.Connection{}, flow.ErrNotFound
	}
	if err != nil {
		return connection.Connection{}, fmt.Errorf("storage: get connection %q: %w", id, err)
	}
	return c, nil
}

// ListConnectionsByTenant enumerates one tenant's IdP configs and no one else's.
func (s *SQLiteStore) ListConnectionsByTenant(ctx context.Context, tenantID string) ([]connection.Connection, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+connectionColumns+` FROM connections WHERE tenant_id = ? ORDER BY id`, tenantID)
	if err != nil {
		return nil, fmt.Errorf("storage: list connections: %w", err)
	}
	defer rows.Close()
	var connections []connection.Connection
	for rows.Next() {
		c, err := s.connectionFromRow(rows)
		if err != nil {
			return nil, fmt.Errorf("storage: list connections: %w", err)
		}
		connections = append(connections, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: list connections: %w", err)
	}
	return connections, nil
}

// DeleteConnection removes one IdP config.
func (s *SQLiteStore) DeleteConnection(ctx context.Context, id string) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	result, err := s.db.ExecContext(ctx, `DELETE FROM connections WHERE id = ?`, id)
	if err != nil {
		return fmt.Errorf("storage: delete connection %q: %w", id, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("storage: delete connection %q: %w", id, err)
	}
	if affected == 0 {
		return flow.ErrNotFound
	}
	return nil
}

// UpdateConnectionStatus sets one connection's status to a fixed target and
// advances its epoch in the same statement. It is the unconditional form used
// by callers that have already decided the target (the CLI's own read-modify-
// write, and tests); the admin API uses TransitionConnectionStatus so a
// concurrent pair of callers cannot lose an update. Only active and disabled
// are legal targets: untested is the creation state and must never be
// re-entered.
//
// WHY the epoch bump rides the same UPDATE: a concurrent reader must never
// observe the new status with the old epoch. A no-op (target equals current)
// writes nothing, so repeated calls leave no side effect.
func (s *SQLiteStore) UpdateConnectionStatus(ctx context.Context, id string, status connection.ConnectionStatus) error {
	switch status {
	case connection.ConnectionStatusActive, connection.ConnectionStatusDisabled:
	default:
		return fmt.Errorf("storage: update connection %q status: status must be %q or %q",
			id, connection.ConnectionStatusActive, connection.ConnectionStatusDisabled)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	result, err := s.db.ExecContext(ctx,
		`UPDATE connections SET status = ?, status_epoch = status_epoch + 1
		 WHERE id = ? AND status <> ?`,
		string(status), id, string(status))
	if err != nil {
		return fmt.Errorf("storage: update connection %q status: %w", id, err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("storage: update connection %q status: %w", id, err)
	}
	if affected > 0 {
		return nil
	}
	// No row changed: either the connection does not exist, or it is already
	// in the requested status. One read distinguishes the two; reporting a
	// missing connection as success would be a lie.
	if _, err := s.GetConnection(ctx, id); err != nil {
		return err
	}
	return nil
}

// TransitionConnectionStatus applies one lifecycle transition atomically and
// returns the persisted result.
//
// WHY a serialized read-modify-write instead of read-then-update: activate and
// disable may be invoked concurrently and repeatedly, and the stored status
// must always equal the outcome of the operation that actually committed last
// — never a lost update. Holding the store's write lock across the read, the
// domain transition, and the write means two callers cannot both decide their
// move from the same stale status and then clobber each other. An idempotent
// request (target equals current) performs no write and no epoch bump, so
// repeating a call has no side effect beyond dropping the cached adapter.
//
// The status write and the epoch bump stay in one statement (see
// UpdateConnectionStatus) so a concurrent reader never sees a new status with
// an old fence.
func (s *SQLiteStore) TransitionConnectionStatus(ctx context.Context, id string,
	transition func(connection.Connection) (connection.Connection, error)) (connection.Connection, error) {
	if transition == nil {
		return connection.Connection{}, fmt.Errorf("storage: transition connection %q: nil transition", id)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return connection.Connection{}, fmt.Errorf("storage: transition connection %q: %w", id, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	conn, err := s.connectionFromRow(tx.QueryRowContext(ctx,
		`SELECT `+connectionColumns+` FROM connections WHERE id = ?`, id))
	if err == sql.ErrNoRows {
		return connection.Connection{}, flow.ErrNotFound
	}
	if err != nil {
		return connection.Connection{}, fmt.Errorf("storage: transition connection %q: %w", id, err)
	}
	next, err := transition(conn)
	if err != nil {
		return connection.Connection{}, err
	}
	if next.Status != conn.Status {
		if _, err := tx.ExecContext(ctx,
			`UPDATE connections SET status = ?, status_epoch = status_epoch + 1 WHERE id = ?`,
			string(next.Status), id); err != nil {
			return connection.Connection{}, fmt.Errorf("storage: transition connection %q: %w", id, err)
		}
		next.Epoch = conn.Epoch + 1
	}
	if err := tx.Commit(); err != nil {
		return connection.Connection{}, fmt.Errorf("storage: transition connection %q: %w", id, err)
	}
	committed = true
	return next, nil
}
