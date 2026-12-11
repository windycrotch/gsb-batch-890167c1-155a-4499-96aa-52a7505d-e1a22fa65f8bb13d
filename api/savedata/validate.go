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
	"errors"
	"fmt"

	"github.com/pagefaultgames/rogueserver/defs"
)

var (
	// ErrNoPlaytime is issued when playtime is missing from the save data,
	// indicating corruption or save tampering.
	ErrNoPlaytime = errors.New("no playtime found")

	// ErrIdMismatch is issued when the trainer or secret ID does not match the
	// database, indicating corruption or save tampering.
	ErrIdMismatch = errors.New("session out of date: stored trainer or secret ID does not match")

	// ErrGreaterPlaytime is issued when the playtime in the client save is
	// lower than the server save, indicating an outdated save.
	ErrGreaterPlaytime = errors.New("session out of date: existing playtime is greater")

	// ErrVersionTooLow is issued when the client save version is lower than the
	// minimum game version, indicating outdated client code.
	ErrVersionTooLow = errors.New("session out of date: save version below minimum game version")

	// ErrExistingVersionGreater is issued when the client save version is lower
	// than the existing save version, indicating outdated client code.
	ErrExistingVersionGreater = errors.New("session out of date: existing version is greater")

	// ErrVersionCompare is issued when version comparison fails, indicating a
	// missing or malformed version string in the save data.
	ErrVersionCompare = errors.New("failed to compare versions")

	// ErrMigratorsDesynced is issued when migrator validation fails.
	ErrMigratorsDesynced = errors.New("session out of date: migrators desynced")

	// ErrWaveRegression is issued when a session save is older, within the same
	// seed, than the save already stored for its slot.
	ErrWaveRegression = errors.New("session out of date: existing wave index is greater")

	// ErrInvalidSystemData is issued when a system save is missing its trainer
	// and secret IDs.
	ErrInvalidSystemData = errors.New("invalid system data")
)

// MinGameVersion is the minimum save version accepted by the server.
const MinGameVersion = "1.12.0.10"

// ValidatePlaytime ensures the client is sending a save with at least the
// playtime of the existing save. A missing playtime is treated as corrupt.
func ValidatePlaytime(systemData, oldSystem defs.SystemSaveData) error {
	playtime, ok := systemData.GameStats.(map[string]any)["playTime"].(float64)
	if !ok {
		return ErrNoPlaytime
	}

	oldPlaytime, ok := oldSystem.GameStats.(map[string]any)["playTime"].(float64)
	if !ok {
		return ErrNoPlaytime
	}

	if playtime < oldPlaytime {
		return ErrGreaterPlaytime
	}

	return nil
}

// ValidateSystemVersion checks the game version and applied migrators of a
// client save against the server save. It is a no-op on beta builds, where
// version checks are intentionally disabled.
func ValidateSystemVersion(systemData, oldSystem defs.SystemSaveData) error {
	if defs.IsBeta {
		return nil
	}

	minVerCmp, err := CompareGameVersion(MinGameVersion, systemData.GameVersion)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrVersionCompare, err)
	}
	if minVerCmp > 0 {
		return ErrVersionTooLow
	}

	saveVerCmp, err := CompareGameVersion(oldSystem.GameVersion, systemData.GameVersion)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrVersionCompare, err)
	}
	if saveVerCmp > 0 {
		return ErrExistingVersionGreater
	}

	if !ValidMigrators(systemData.AppliedMigrators, oldSystem.AppliedMigrators) {
		return ErrMigratorsDesynced
	}

	return nil
}

// ValidateWave ensures that, within the same seed, the wave of a session save
// only advances. A different seed is treated as a new run and is not compared.
func ValidateWave(existing, incoming defs.SessionSaveData) error {
	if existing.Seed == incoming.Seed && existing.WaveIndex > incoming.WaveIndex {
		return ErrWaveRegression
	}

	return nil
}
