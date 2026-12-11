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
	"bytes"
	"database/sql"
	"encoding/gob"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/klauspost/compress/zstd"
	"github.com/pagefaultgames/rogueserver/defs"
)

// Save data is stored compressed. Historically it was gob-encoded, but gob cannot
// represent the interface-typed fields used by real save data (for example
// `gameStats`, party members and modifiers are all decoded into
// `map[string]interface{}`). New rows are therefore JSON encoded; rows written by
// older builds are still readable through the gob fallback in `decodeSave`.
//
// The encoder and decoder are created once and their All-in-one methods are safe
// for concurrent use, which keeps the hot save path free of per-request
// allocation of (fairly expensive) zstd state.
var (
	zstdEncoder *zstd.Encoder
	zstdDecoder *zstd.Decoder
)

func init() {
	zstdEncoder, _ = zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedDefault))
	zstdDecoder, _ = zstd.NewReader(nil)

	// Required to decode legacy gob rows that contain interface-typed fields.
	gob.Register(map[string]interface{}{})
	gob.Register([]interface{}{})
}

// encodeSave serialises save data and compresses it.
func encodeSave(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal save data: %w", err)
	}

	return zstdEncoder.EncodeAll(raw, nil), nil
}

// decodeSave decompresses save data and deserialises it, supporting both the
// current JSON format and the legacy gob format.
func decodeSave(data []byte, value any) error {
	raw, err := zstdDecoder.DecodeAll(data, nil)
	if err != nil {
		return fmt.Errorf("failed to decompress save data: %w", err)
	}

	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		if err := json.Unmarshal(trimmed, value); err == nil {
			return nil
		}
	}

	// Legacy gob encoded row (or JSON that failed to unmarshal).
	if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(value); err != nil {
		return fmt.Errorf("failed to decode save data: %w", err)
	}

	return nil
}

// execer is implemented by both *sql.DB and *sql.Tx and allows the same query
// helpers to run inside or outside of a transaction.
type execer interface {
	Exec(query string, args ...any) (sql.Result, error)
	Query(query string, args ...any) (*sql.Rows, error)
	QueryRow(query string, args ...any) *sql.Row
}

var (
	_ execer = (*sql.DB)(nil)
	_ execer = (*sql.Tx)(nil)
)

func (s *store) TryAddSeedCompletion(uuid []byte, seed string, mode int) (bool, error) {
	var count int
	err := handle.QueryRow("SELECT COUNT(*) FROM dailyRunCompletions WHERE uuid = ? AND seed = ?", uuid, seed).Scan(&count)
	if err != nil {
		return false, err
	} else if count > 0 {
		return false, nil
	}

	_, err = handle.Exec("INSERT INTO dailyRunCompletions (uuid, seed, mode, timestamp) VALUES (?, ?, ?, UTC_TIMESTAMP())", uuid, seed, mode)
	if err != nil {
		return false, err
	}

	return true, nil
}

func (s *store) ReadSeedCompleted(uuid []byte, seed string) (bool, error) {
	var count int
	err := handle.QueryRow("SELECT COUNT(*) FROM dailyRunCompletions WHERE uuid = ? AND seed = ?", uuid, seed).Scan(&count)
	if err != nil {
		return false, err
	}

	return count > 0, nil
}

func readSystemSaveData(exec execer, uuid []byte) (defs.SystemSaveData, bool, error) {
	var system defs.SystemSaveData

	var data []byte
	err := exec.QueryRow("SELECT data FROM systemSaveData WHERE uuid = ?", uuid).Scan(&data)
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

func (s *store) ReadSystemSaveData(uuid []byte) (defs.SystemSaveData, error) {
	system, found, err := readSystemSaveData(handle, uuid)
	if err != nil {
		return system, err
	}
	if !found {
		return system, sql.ErrNoRows
	}

	return system, nil
}

func storeSystemSaveData(exec execer, uuid []byte, data defs.SystemSaveData) error {
	blob, err := encodeSave(data)
	if err != nil {
		return err
	}

	_, err = exec.Exec("INSERT INTO systemSaveData (uuid, data, timestamp) VALUES (?, ?, UTC_TIMESTAMP()) ON DUPLICATE KEY UPDATE data = VALUES(data), timestamp = VALUES(timestamp)", uuid, blob)
	if err != nil {
		return err
	}

	return nil
}

func (s *store) StoreSystemSaveData(uuid []byte, data defs.SystemSaveData) error {
	return storeSystemSaveData(handle, uuid, data)
}

func (s *store) DeleteSystemSaveData(uuid []byte) error {
	_, err := handle.Exec("DELETE FROM systemSaveData WHERE uuid = ?", uuid)
	if err != nil {
		return err
	}

	return nil
}

func readSessionSaveData(exec execer, uuid []byte, slot int) (defs.SessionSaveData, bool, error) {
	var session defs.SessionSaveData

	var data []byte
	err := exec.QueryRow("SELECT data FROM sessionSaveData WHERE uuid = ? AND slot = ?", uuid, slot).Scan(&data)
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

func (s *store) ReadSessionSaveData(uuid []byte, slot int) (defs.SessionSaveData, error) {
	session, found, err := readSessionSaveData(handle, uuid, slot)
	if err != nil {
		return session, err
	}
	if !found {
		return session, sql.ErrNoRows
	}

	return session, nil
}

func (s *store) GetLatestSessionSaveDataSlot(uuid []byte) (int, error) {
	var slot int
	err := handle.QueryRow("SELECT slot FROM sessionSaveData WHERE uuid = ? ORDER BY timestamp DESC, slot ASC LIMIT 1", uuid).Scan(&slot)
	if err != nil {
		return -1, err
	}

	return slot, nil
}

func storeSessionSaveData(exec execer, uuid []byte, data defs.SessionSaveData, slot int) error {
	blob, err := encodeSave(data)
	if err != nil {
		return err
	}

	_, err = exec.Exec("INSERT INTO sessionSaveData (uuid, slot, data, timestamp) VALUES (?, ?, ?, UTC_TIMESTAMP()) ON DUPLICATE KEY UPDATE data = VALUES(data), timestamp = VALUES(timestamp)", uuid, slot, blob)
	if err != nil {
		return err
	}

	return nil
}

func (s *store) StoreSessionSaveData(uuid []byte, data defs.SessionSaveData, slot int) error {
	return storeSessionSaveData(handle, uuid, data, slot)
}

func (s *store) DeleteSessionSaveData(uuid []byte, slot int) error {
	_, err := handle.Exec("DELETE FROM sessionSaveData WHERE uuid = ? AND slot = ?", uuid, slot)
	if err != nil {
		return err
	}

	return nil
}
