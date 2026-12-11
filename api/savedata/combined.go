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

package savedata

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/pagefaultgames/rogueserver/defs"
)

// CombinedStore is the interface required to apply a combined system + session
// save as one unit. It is implemented by the save transaction handle in the db
// package, which scopes every read and write to a single transaction that also
// holds the account's write ownership.
type CombinedStore interface {
	SaveTxSystemStore
	SaveTxSessionStore
}

type SaveTxSystemStore interface {
	UpdateAccountLastActivity(uuid []byte) error
	UpdateAccountStats(uuid []byte, stats defs.GameStats, voucherCounts map[string]int) error
	StoreSystemSaveData(uuid []byte, data defs.SystemSaveData) error
	StoreSystemSaveDataS3(uuid []byte, data defs.SystemSaveData) error
	SystemSave() (defs.SystemSaveData, bool, error)
	FetchTrainerIds(uuid []byte) (trainerId, secretId int, err error)
	UpdateTrainerIds(trainerId, secretId int, uuid []byte) error
}

type SaveTxSessionStore interface {
	SessionSave(slot int) (defs.SessionSaveData, bool, error)
	StoreSessionSaveData(uuid []byte, data defs.SessionSaveData, slot int) error
	DeleteSessionSaveData(uuid []byte, slot int) error
}

// CombinedSaveRequest describes a combined save operation.
type CombinedSaveRequest struct {
	UUID        []byte
	System      defs.SystemSaveData
	Session     defs.SessionSaveData
	SessionSlot int
}

// SaveCombined validates and applies a system save and a session save as a
// single atomic unit.
//
// All reads, validations and writes happen through the supplied store, which
// must be a transaction handle: either both saves take effect, or neither
// does. Validation failures abort before anything is written, so a retry of the
// same payload can succeed once the underlying conflict is resolved.
func SaveCombined(store CombinedStore, req CombinedSaveRequest) error {
	if req.SessionSlot < 0 || req.SessionSlot >= defs.SessionSlotCount {
		return fmt.Errorf("slot id %d out of range", req.SessionSlot)
	}

	if req.System.TrainerId == 0 && req.System.SecretId == 0 {
		return ErrInvalidSystemData
	}

	if err := store.UpdateAccountLastActivity(req.UUID); err != nil {
		return fmt.Errorf("failed to update account last activity: %w", err)
	}

	if err := validateCombinedSystem(store, req.UUID, req.System); err != nil {
		return err
	}

	if err := validateCombinedSession(store, req.UUID, req.SessionSlot, req.Session); err != nil {
		return err
	}

	if err := storeSystemSave(store, req.UUID, req.System); err != nil {
		return err
	}

	if err := store.StoreSessionSaveData(req.UUID, req.Session, req.SessionSlot); err != nil {
		return fmt.Errorf("failed to store session save data: %w", err)
	}

	return nil
}

func validateCombinedSystem(store SaveTxSystemStore, uuid []byte, system defs.SystemSaveData) error {
	storedTrainerId, storedSecretId, err := store.FetchTrainerIds(uuid)
	if err != nil {
		return err
	}

	if storedTrainerId > 0 || storedSecretId > 0 {
		if system.TrainerId != storedTrainerId || system.SecretId != storedSecretId {
			return ErrIdMismatch
		}
	} else if err := store.UpdateTrainerIds(system.TrainerId, system.SecretId, uuid); err != nil {
		return err
	}

	oldSystem, found, err := store.SystemSave()
	if err != nil {
		return fmt.Errorf("failed to retrieve system save data: %w", err)
	}
	if !found {
		return nil
	}

	if err := ValidatePlaytime(system, oldSystem); err != nil {
		return err
	}

	return ValidateSystemVersion(system, oldSystem)
}

func validateCombinedSession(store SaveTxSessionStore, uuid []byte, slot int, session defs.SessionSaveData) error {
	existing, found, err := store.SessionSave(slot)
	if err != nil {
		return fmt.Errorf("failed to retrieve session save data: %w", err)
	}
	if !found {
		return nil
	}

	return ValidateWave(existing, session)
}

// SaveSystem validates and stores system save data alone, inside the caller's
// transaction.
func SaveSystem(store SaveTxSystemStore, uuid []byte, system defs.SystemSaveData) error {
	if system.TrainerId == 0 && system.SecretId == 0 {
		return ErrInvalidSystemData
	}

	if err := store.UpdateAccountLastActivity(uuid); err != nil {
		return fmt.Errorf("failed to update account last activity: %w", err)
	}

	if err := validateCombinedSystem(store, uuid, system); err != nil {
		return err
	}

	return storeSystemSave(store, uuid, system)
}

// SaveSession validates and stores session save data alone, inside the
// caller's transaction. Waves within the same seed may only advance.
func SaveSession(store SaveTxSessionStore, uuid []byte, slot int, session defs.SessionSaveData) error {
	if slot < 0 || slot >= defs.SessionSlotCount {
		return fmt.Errorf("slot id %d out of range", slot)
	}

	if err := validateCombinedSession(store, uuid, slot, session); err != nil {
		return err
	}

	return store.StoreSessionSaveData(uuid, session, slot)
}

func storeSystemSave(store SaveTxSystemStore, uuid []byte, data defs.SystemSaveData) error {
	if err := store.UpdateAccountStats(uuid, data.GameStats, data.VoucherCounts); err != nil {
		return fmt.Errorf("failed to update account stats: %w", err)
	}

	var err error
	if s3Enabled() {
		err = store.StoreSystemSaveDataS3(uuid, data)
	} else {
		err = store.StoreSystemSaveData(uuid, data)
	}
	if err != nil {
		return fmt.Errorf("failed to store system save data: %w", err)
	}

	return nil
}

// IsSaveNotExist reports whether err indicates that a save row was absent when
// one was expected.
func IsSaveNotExist(err error) bool {
	return errors.Is(err, ErrSaveNotExist) || errors.Is(err, sql.ErrNoRows)
}
