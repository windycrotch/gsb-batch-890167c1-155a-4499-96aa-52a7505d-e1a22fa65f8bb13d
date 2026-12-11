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
	"testing"

	"github.com/pagefaultgames/rogueserver/defs"
)

func TestValidateWave(t *testing.T) {
	tests := []struct {
		name     string
		existing defs.SessionSaveData
		incoming defs.SessionSaveData
		wantErr  bool
	}{
		{
			name:     "SameSeedForward",
			existing: defs.SessionSaveData{Seed: "s", WaveIndex: 10},
			incoming: defs.SessionSaveData{Seed: "s", WaveIndex: 11},
		},
		{
			name:     "SameSeedEqual",
			existing: defs.SessionSaveData{Seed: "s", WaveIndex: 10},
			incoming: defs.SessionSaveData{Seed: "s", WaveIndex: 10},
		},
		{
			name:     "SameSeedBackward",
			existing: defs.SessionSaveData{Seed: "s", WaveIndex: 10},
			incoming: defs.SessionSaveData{Seed: "s", WaveIndex: 9},
			wantErr:  true,
		},
		{
			name:     "DifferentSeedLowerWave",
			existing: defs.SessionSaveData{Seed: "s", WaveIndex: 10},
			incoming: defs.SessionSaveData{Seed: "t", WaveIndex: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateWave(tt.existing, tt.incoming)
			if tt.wantErr {
				if !errors.Is(err, ErrWaveRegression) {
					t.Fatalf("expected ErrWaveRegression, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
		})
	}
}

func TestValidatePlaytime(t *testing.T) {
	save := func(playTime any) defs.SystemSaveData {
		return defs.SystemSaveData{GameStats: map[string]any{"playTime": playTime}}
	}

	tests := []struct {
		name    string
		in      defs.SystemSaveData
		old     defs.SystemSaveData
		wantErr error
	}{
		{name: "Greater", in: save(float64(10)), old: save(float64(5))},
		{name: "Equal", in: save(float64(5)), old: save(float64(5))},
		{name: "Lower", in: save(float64(4)), old: save(float64(5)), wantErr: ErrGreaterPlaytime},
		{name: "MissingNew", in: save(nil), old: save(float64(5)), wantErr: ErrNoPlaytime},
		{name: "MissingOld", in: save(float64(5)), old: save(nil), wantErr: ErrNoPlaytime},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidatePlaytime(tt.in, tt.old)
			if tt.wantErr != nil {
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("expected %v, got %v", tt.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
		})
	}
}

func TestValidateSystemVersion(t *testing.T) {
	base := func(version string, migrators map[string]int) defs.SystemSaveData {
		return defs.SystemSaveData{GameVersion: version, AppliedMigrators: migrators}
	}

	if err := ValidateSystemVersion(base("1.12.0.10", nil), base("1.12.0.10", nil)); err != nil {
		t.Fatalf("expected equal version to pass, got %v", err)
	}

	if err := ValidateSystemVersion(base("1.10.0", nil), base("1.12.0.10", nil)); !errors.Is(err, ErrVersionTooLow) {
		t.Fatalf("expected ErrVersionTooLow, got %v", err)
	}

	if err := ValidateSystemVersion(base("1.12.0.10", nil), base("1.13.0", nil)); !errors.Is(err, ErrExistingVersionGreater) {
		t.Fatalf("expected ErrExistingVersionGreater, got %v", err)
	}

	old := base("1.12.0.10", map[string]int{"m1": 1})
	desynced := base("1.12.0.10", map[string]int{"m1": 2})
	if err := ValidateSystemVersion(desynced, old); !errors.Is(err, ErrMigratorsDesynced) {
		t.Fatalf("expected ErrMigratorsDesynced, got %v", err)
	}
}
