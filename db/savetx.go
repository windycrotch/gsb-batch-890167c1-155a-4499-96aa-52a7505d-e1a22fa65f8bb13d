/*
	Copyright (C) 2024 - 2025  Pagefault Games

	This program is free software: you can redistribute it and/or modify
	it under the terms of the GNU Affero General Public License as published by
	the Free Software Foundation, either version 3 of the License, or
	(at your option) any later version.

	This program is distributed in the hope that it will be useful,
	but WITHOUT ANY WARRANTY; without even the implied warranty of
	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
	GNU Affero General Public License for more details.

	You should have received a copy of the GNU Affero General Public License
	along with this program.  If not, see <http://www.gnu.org/licenses/>.
*/

package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/pagefaultgames/rogueserver/defs"
)

// ErrSessionSuperseded is returned when a client session attempts to write save
// data for an account whose write ownership belongs to a different client
// session. Nothing is modified when this error is returned.
var ErrSessionSuperseded = errors.New("session out of date: not active")

// ErrSaveConflict is returned when a save transaction could not obtain the
// account write lock in time. This happens when several client sessions
// contend for the same account at once; it is reported as a rejection rather
// than an internal error so the client can decide whether to retry.
var ErrSaveConflict = errors.New("save conflict: timed out waiting for another writer")

// saveTransactionTimeout bounds how long a save transaction may hold or wait
// for the account lock. It keeps contending clients from hanging: requests
// rejected by the ownership check return in milliseconds, and a pathological
// lock wait is turned into ErrSaveConflict well before any client deadline.
const saveTransactionTimeout = 1500 * time.Millisecond

// SaveTx is a handle to a single account-scoped database transaction.
//
// A transaction started through RunSaveTransaction holds the account's write
// lock for its whole lifetime, so every read/validate/write sequence performed
// through it is atomic with respect to other save writers for the same
// account. The zero value is not usable; obtain one from the callback passed to
// RunSaveTransaction.
type SaveTx struct {
	ctx  context.Context
	tx   *sql.Tx
	uuid []byte
}

// RunSaveTransaction runs fn inside a database transaction that holds the write
// lock for the account identified by uuid.
//
// Ownership handling:
//   - If the account has no client session registered, clientSessionId becomes
//     the owner.
//   - If the account is already owned by clientSessionId, the transaction
//     proceeds.
//   - Otherwise ErrSessionSuperseded is returned and no data is modified.
//
// All writes performed by fn are committed together. If fn (or anything before
// or after it) fails, the transaction is rolled back and no intermediate state
// is left behind.
func (s *store) RunSaveTransaction(uuid []byte, clientSessionId string, fn func(*SaveTx) error) error {
	if clientSessionId == "" {
		return fmt.Errorf("missing clientSessionId")
	}

	// The system save cannot be committed atomically with a database
	// transaction when it lives in S3. Refuse the whole combined save rather
	// than applying only the session half.
	if os.Getenv("S3_SYSTEM_BUCKET_NAME") != "" {
		return ErrS3UnsupportedInTransaction
	}

	ctx, cancel := context.WithTimeout(context.Background(), saveTransactionTimeout)
	defer cancel()

	tx, err := handle.BeginTx(ctx, nil)
	if err != nil {
		return wrapSaveErr(err)
	}

	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	// Serialize all save transactions for this account on its row in the
	// accounts table. Every writer takes this lock first, so the ownership
	// check below sees a consistent owner and concurrent writers queue
	// briefly instead of racing on the activeClientSessions row.
	var locked []byte
	err = tx.QueryRowContext(ctx, "SELECT uuid FROM accounts WHERE uuid = ? FOR UPDATE", uuid).Scan(&locked)
	if err != nil {
		return wrapSaveErr(err)
	}

	var owner sql.NullString
	err = tx.QueryRowContext(ctx, "SELECT clientSessionId FROM activeClientSessions WHERE uuid = ? FOR UPDATE", uuid).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.ExecContext(ctx, "INSERT INTO activeClientSessions (uuid, clientSessionId) VALUES (?, ?)", uuid, clientSessionId)
		if err != nil {
			return wrapSaveErr(err)
		}
		owner = sql.NullString{String: clientSessionId, Valid: true}
	} else if err != nil {
		return wrapSaveErr(err)
	}

	if owner.Valid && owner.String != "" && owner.String != clientSessionId {
		return ErrSessionSuperseded
	}

	if !owner.Valid || owner.String == "" {
		// Legacy row with an empty owner: claim it now that we hold the
		// account lock.
		_, err = tx.ExecContext(ctx, "UPDATE activeClientSessions SET clientSessionId = ? WHERE uuid = ?", clientSessionId, uuid)
		if err != nil {
			return wrapSaveErr(err)
		}
	}

	st := &SaveTx{ctx: ctx, tx: tx, uuid: uuid}
	if err := fn(st); err != nil {
		return err
	}

	if err := tx.Commit(); err != nil {
		return wrapSaveErr(err)
	}

	committed = true
	return nil
}

// wrapSaveErr converts a lock wait timeout or context deadline into
// ErrSaveConflict so callers can reject the request instead of reporting an
// internal server error.
func wrapSaveErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return ErrSaveConflict
	}

	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		switch mysqlErr.Number {
		case 1205, // ER_LOCK_WAIT_TIMEOUT
			1213: // ER_LOCK_DEADLOCK
			return ErrSaveConflict
		}
	}

	return err
}

// ReadSystemSaveData returns the stored system save data, if any. The row is
// locked for the remainder of the transaction.
func (t *SaveTx) ReadSystemSaveData(uuid []byte) (defs.SystemSaveData, error) {
	system, found, err := t.SystemSave()
	if err != nil {
		return defs.SystemSaveData{}, err
	}
	if !found {
		return defs.SystemSaveData{}, sql.ErrNoRows
	}

	return system, nil
}

// SystemSave reads the account's system save data inside the transaction,
// reporting whether a row exists. The row is locked for the remainder of the
// transaction.
func (t *SaveTx) SystemSave() (defs.SystemSaveData, bool, error) {
	var data []byte
	var system defs.SystemSaveData

	err := t.tx.QueryRowContext(t.ctx, "SELECT data FROM systemSaveData WHERE uuid = ? FOR UPDATE", t.uuid).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return system, false, nil
	}
	if err != nil {
		return system, false, err
	}

	if err := decodeSave(data, &system); err != nil {
		return system, false, err
	}

	return system, true, nil
}

// StoreSystemSaveData writes system save data inside the transaction.
func (t *SaveTx) StoreSystemSaveData(uuid []byte, data defs.SystemSaveData) error {
	return storeSystemSaveData(t.tx, uuid, data)
}

// ErrS3UnsupportedInTransaction is returned when a transactional save is
// attempted while the system save is configured to live in S3. The two
// backends cannot participate in a single atomic commit, so the combined save
// is refused rather than silently applied in halves.
var ErrS3UnsupportedInTransaction = errors.New("system save storage in S3 is incompatible with atomic combined saves")

// StoreSystemSaveDataS3 is not supported inside a database transaction.
func (t *SaveTx) StoreSystemSaveDataS3(uuid []byte, data defs.SystemSaveData) error {
	return ErrS3UnsupportedInTransaction
}

// StoreSessionSaveData writes session save data inside the transaction.
func (t *SaveTx) StoreSessionSaveData(uuid []byte, data defs.SessionSaveData, slot int) error {
	return storeSessionSaveData(t.tx, uuid, data, slot)
}

// SessionSave reads the save data for the given slot inside the transaction,
// reporting whether a row exists. The row is locked for the remainder of the
// transaction.
func (t *SaveTx) SessionSave(slot int) (defs.SessionSaveData, bool, error) {
	var data []byte
	var session defs.SessionSaveData

	err := t.tx.QueryRowContext(t.ctx, "SELECT data FROM sessionSaveData WHERE uuid = ? AND slot = ? FOR UPDATE", t.uuid, slot).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return session, false, nil
	}
	if err != nil {
		return session, false, err
	}

	if err := decodeSave(data, &session); err != nil {
		return session, false, err
	}

	return session, true, nil
}

// ReadSessionSaveData returns the save data for the given slot, if any, inside
// the transaction. It returns sql.ErrNoRows when no save exists for the slot.
func (t *SaveTx) ReadSessionSaveData(uuid []byte, slot int) (defs.SessionSaveData, error) {
	session, found, err := t.SessionSave(slot)
	if err != nil {
		return defs.SessionSaveData{}, err
	}
	if !found {
		return defs.SessionSaveData{}, sql.ErrNoRows
	}

	return session, nil
}

// DeleteSessionSaveData deletes the save data for the given slot inside the
// transaction.
func (t *SaveTx) DeleteSessionSaveData(uuid []byte, slot int) error {
	_, err := t.tx.ExecContext(t.ctx, "DELETE FROM sessionSaveData WHERE uuid = ? AND slot = ?", uuid, slot)
	return err
}

// DeleteSystemSaveData deletes the account's system save data inside the
// transaction.
func (t *SaveTx) DeleteSystemSaveData(uuid []byte) error {
	_, err := t.tx.ExecContext(t.ctx, "DELETE FROM systemSaveData WHERE uuid = ?", uuid)
	return err
}

// UpdateAccountStats writes account statistics inside the transaction.
func (t *SaveTx) UpdateAccountStats(uuid []byte, stats defs.GameStats, voucherCounts map[string]int) error {
	return updateAccountStats(t.tx, uuid, stats, voucherCounts)
}

// UpdateAccountLastActivity touches the account's last activity timestamp
// inside the transaction.
func (t *SaveTx) UpdateAccountLastActivity(uuid []byte) error {
	return updateAccountLastActivity(t.tx, uuid)
}

// SetAccountBanned updates the account's banned flag inside the transaction.
func (t *SaveTx) SetAccountBanned(uuid []byte, banned bool) error {
	return setAccountBanned(t.tx, uuid, banned)
}

// FetchTrainerIds returns the account's trainer and secret IDs inside the
// transaction.
func (t *SaveTx) FetchTrainerIds(uuid []byte) (int, int, error) {
	var trainerId, secretId int
	err := t.tx.QueryRowContext(t.ctx, "SELECT trainerId, secretId FROM accounts WHERE uuid = ?", uuid).Scan(&trainerId, &secretId)
	if err != nil {
		return 0, 0, err
	}

	return trainerId, secretId, nil
}

// UpdateTrainerIds stores the account's trainer and secret IDs inside the
// transaction.
func (t *SaveTx) UpdateTrainerIds(trainerId, secretId int, uuid []byte) error {
	_, err := t.tx.ExecContext(t.ctx, "UPDATE accounts SET trainerId = ?, secretId = ? WHERE uuid = ?", trainerId, secretId, uuid)
	return err
}

// TryAddSeedCompletion records a daily seed completion inside the transaction,
// reporting whether the record was newly added.
func (t *SaveTx) TryAddSeedCompletion(uuid []byte, seed string, mode int) (bool, error) {
	var count int
	err := t.tx.QueryRowContext(t.ctx, "SELECT COUNT(*) FROM dailyRunCompletions WHERE uuid = ? AND seed = ?", uuid, seed).Scan(&count)
	if err != nil {
		return false, err
	} else if count > 0 {
		return false, nil
	}

	_, err = t.tx.ExecContext(t.ctx, "INSERT INTO dailyRunCompletions (uuid, seed, mode, timestamp) VALUES (?, ?, ?, UTC_TIMESTAMP())", uuid, seed, mode)
	if err != nil {
		return false, err
	}

	return true, nil
}

// AddOrUpdateAccountDailyRun records the account's daily run score and wave
// inside the transaction.
func (t *SaveTx) AddOrUpdateAccountDailyRun(uuid []byte, score int, wave int) error {
	return addOrUpdateAccountDailyRun(t.tx, uuid, score, wave)
}

// compile-time assertions that SaveTx can back the savedata package's store
// interfaces.
var (
	_ interface {
		UpdateAccountLastActivity(uuid []byte) error
		TryAddSeedCompletion(uuid []byte, seed string, mode int) (bool, error)
		DeleteSessionSaveData(uuid []byte, slot int) error
		AddOrUpdateAccountDailyRun(uuid []byte, score int, wave int) error
		SetAccountBanned(uuid []byte, banned bool) error
	} = (*SaveTx)(nil)

	_ interface {
		UpdateAccountStats(uuid []byte, stats defs.GameStats, voucherCounts map[string]int) error
		StoreSystemSaveData(uuid []byte, data defs.SystemSaveData) error
		StoreSystemSaveDataS3(uuid []byte, data defs.SystemSaveData) error
		StoreSessionSaveData(uuid []byte, data defs.SessionSaveData, slot int) error
	} = (*SaveTx)(nil)
)
