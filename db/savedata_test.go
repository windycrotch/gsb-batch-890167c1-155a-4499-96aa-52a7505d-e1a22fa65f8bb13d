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
	"encoding/gob"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/pagefaultgames/rogueserver/defs"
)

func TestEncodeDecodeSaveRoundTrip(t *testing.T) {
	system := defs.SystemSaveData{
		TrainerId:   7,
		SecretId:    7,
		GameStats:   map[string]any{"playTime": float64(123), "battles": float64(4)},
		DexData:     defs.DexData{1: {SeenAttr: float64(1), Ivs: []int{1, 2, 3}}},
		Unlocks:     defs.Unlocks{1: true},
		GameVersion: "1.12.0.10",
		Eggs:        []defs.EggData{{Id: 1, GachaType: 2}},
	}

	blob, err := encodeSave(system)
	if err != nil {
		t.Fatalf("encodeSave: %s", err)
	}

	var decoded defs.SystemSaveData
	if err := decodeSave(blob, &decoded); err != nil {
		t.Fatalf("decodeSave: %s", err)
	}

	stats, ok := decoded.GameStats.(map[string]any)
	if !ok {
		t.Fatalf("unexpected game stats type %T", decoded.GameStats)
	}
	if stats["playTime"] != float64(123) {
		t.Fatalf("playtime mismatch: %v", stats["playTime"])
	}
	if !decoded.Unlocks[1] {
		t.Fatalf("unlocks mismatch: %v", decoded.Unlocks)
	}
}

func TestDecodeLegacyGobSave(t *testing.T) {
	session := defs.SessionSaveData{
		Seed:      "legacy-seed",
		WaveIndex: 42,
		Party:     []defs.PokemonData{map[string]any{"id": float64(1)}},
	}

	// Reproduce a row written by older builds: gob, then zstd.
	var raw bytes.Buffer
	if err := gob.NewEncoder(&raw).Encode(session); err != nil {
		t.Fatalf("gob encode: %s", err)
	}

	zw, _ := zstd.NewWriter(nil)
	blob := zw.EncodeAll(raw.Bytes(), nil)
	zw.Close()

	var decoded defs.SessionSaveData
	if err := decodeSave(blob, &decoded); err != nil {
		t.Fatalf("decodeSave legacy: %s", err)
	}
	if decoded.Seed != "legacy-seed" || decoded.WaveIndex != 42 {
		t.Fatalf("legacy decode mismatch: %+v", decoded)
	}
}
