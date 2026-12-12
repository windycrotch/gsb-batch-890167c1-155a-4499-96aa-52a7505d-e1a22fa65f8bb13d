package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"keyway/internal/flow"
)

// IssueCode stores one single-use code carrying its verified Identity.
//
// WHY the insert is guarded by the connection's persisted state: a login can
// reach this point after its connection was disabled, and issuing the code
// then would hand the application a redeemable grant from a connection that
// must no longer serve users. The guard is folded into the INSERT —
// SELECT ... WHERE EXISTS (active AND epoch) — so the status/epoch check and
// the write are one atomic statement; there is no window between "is it
// still the active generation?" and "write the code" for a disable to slip
// through. Codes minted without a connection binding (tests, tooling) skip
// the guard, since they carry nothing to re-check.
func (s *SQLiteStore) IssueCode(ctx context.Context, c flow.AuthCode) error {
	identityJSON, err := json.Marshal(c.Identity)
	if err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if c.ConnectionID == "" {
		_, err = s.db.ExecContext(ctx,
			`INSERT INTO auth_codes(code, tenant_id, connection_id, connection_epoch,
			 identity_json, redirect_uri, expires_at, created_at)
			 VALUES(?, ?, ?, ?, ?, ?, ?, ?)`,
			c.Code, c.TenantID, c.ConnectionID, c.ConnectionEpoch, string(identityJSON), c.RedirectURI,
			c.ExpiresAt.Unix(), c.CreatedAt.Unix())
		if err != nil {
			return fmt.Errorf("storage: issue code: %w", err)
		}
		return nil
	}
	result, err := s.db.ExecContext(ctx,
		`INSERT INTO auth_codes(code, tenant_id, connection_id, connection_epoch,
		 identity_json, redirect_uri, expires_at, created_at)
		 SELECT ?, ?, ?, ?, ?, ?, ?, ?
		 WHERE EXISTS (SELECT 1 FROM connections WHERE id = ? AND status = 'active' AND status_epoch = ?)`,
		c.Code, c.TenantID, c.ConnectionID, c.ConnectionEpoch, string(identityJSON), c.RedirectURI,
		c.ExpiresAt.Unix(), c.CreatedAt.Unix(), c.ConnectionID, c.ConnectionEpoch)
	if err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	issued, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("storage: issue code: %w", err)
	}
	if issued == 0 {
		return flow.ErrConnectionNotActive
	}
	return nil
}

// ConsumeCode atomically redeems one code: a single DELETE with a RETURNING
// clause enforces exactly-once redemption and the expiry window in one
// statement, correct at any pool size. Unknown, expired, or already-consumed
// codes all report ErrNotFound, revealing nothing about which case applied.
func (s *SQLiteStore) ConsumeCode(ctx context.Context, code string, nowUnix int64) (flow.AuthCode, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	var c flow.AuthCode
	var identityJSON string
	var expires, created int64
	err := s.db.QueryRowContext(ctx,
		`DELETE FROM auth_codes WHERE code = ? AND expires_at > ?
		 RETURNING code, tenant_id, connection_id, connection_epoch,
		 identity_json, redirect_uri, expires_at, created_at`,
		code, nowUnix).
		Scan(&c.Code, &c.TenantID, &c.ConnectionID, &c.ConnectionEpoch,
			&identityJSON, &c.RedirectURI, &expires, &created)
	if err == sql.ErrNoRows {
		return flow.AuthCode{}, flow.ErrNotFound
	}
	if err != nil {
		return flow.AuthCode{}, fmt.Errorf("storage: consume code: %w", err)
	}
	if err := json.Unmarshal([]byte(identityJSON), &c.Identity); err != nil {
		return flow.AuthCode{}, fmt.Errorf("storage: consume code: %w", err)
	}
	c.ExpiresAt = time.Unix(expires, 0).UTC()
	c.CreatedAt = time.Unix(created, 0).UTC()
	return c, nil
}
