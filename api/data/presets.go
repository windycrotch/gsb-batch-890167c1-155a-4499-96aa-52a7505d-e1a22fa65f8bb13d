package data

import (
	"github.com/alfg/openencoder/api/types"
)

// Presets represents the Presets database operations.
type Presets interface {
	GetPresets(offset, count int) *[]types.Preset
	GetPresetByID(id int) (*types.Preset, error)
	GetPresetByName(name string) (*types.Preset, error)
	GetPresetsCount() int
	CreatePreset(user types.Preset) (*types.Preset, error)
	UpdatePresetByID(id int, preset types.Preset) *types.Preset
	UpdatePresetStatusByID(id int, active bool) error
}

// PresetsOp represents the users operations.
type PresetsOp struct{}

var _ Presets = &PresetsOp{}

// GetPresets Gets all presets.
func (p *PresetsOp) GetPresets(offset, count int) *[]types.Preset {
	const query = `
	  SELECT * FROM presets
	  ORDER BY id DESC
      LIMIT $1 OFFSET $2`

	db, err := ConnectDB()
	presets := []types.Preset{}
	if err != nil {
		log.Error(err)
		return &presets
	}
	if err := db.Select(&presets, query, count, offset); err != nil {
		log.Error(err)
	}
	return &presets
}

// GetPresetByID Gets a preset by ID.
func (p *PresetsOp) GetPresetByID(id int) (*types.Preset, error) {
	const query = `
      SELECT *
      FROM presets
      WHERE id = $1`

	db, err := ConnectDB()
	if err != nil {
		return &types.Preset{}, err
	}
	preset := types.Preset{}
	if err := db.Get(&preset, query, id); err != nil {
		log.Error(err)
		return &preset, err
	}
	return &preset, nil
}

// GetPresetByName Gets a preset by name.
func (p *PresetsOp) GetPresetByName(name string) (*types.Preset, error) {
	const query = `
      SELECT *
      FROM presets
      WHERE name = $1`

	db, err := ConnectDB()
	if err != nil {
		return &types.Preset{}, err
	}
	preset := types.Preset{}
	if err := db.Get(&preset, query, name); err != nil {
		log.Error(err)
		return &preset, err
	}
	return &preset, nil
}

// GetPresetsCount Gets a count of all presets.
func (p *PresetsOp) GetPresetsCount() int {
	var count int
	const query = `SELECT COUNT(*) FROM presets`

	db, err := ConnectDB()
	if err != nil {
		log.Error(err)
		return 0
	}
	if err := db.Get(&count, query); err != nil {
		log.Error(err)
	}
	return count
}

// CreatePreset creates a preset.
func (p *PresetsOp) CreatePreset(preset types.Preset) (*types.Preset, error) {
	const query = `
	  INSERT INTO
	    presets (name,description,data,active,output)
	  VALUES (:name,:description,:data,:active,:output)
	  RETURNING id`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}
	tx, err := db.Beginx()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	stmt, err := tx.PrepareNamed(query)
	if err != nil {
		log.Error(err.Error())
		return nil, err
	}

	var id int64 // Returned ID.
	if err := stmt.QueryRowx(&preset).Scan(&id); err != nil {
		log.Error(err.Error())
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	preset.ID = id
	return &preset, nil
}

// UpdatePresetByID Update job by ID.
func (p *PresetsOp) UpdatePresetByID(id int, preset types.Preset) *types.Preset {
	const query = `
        UPDATE presets
        SET name = :name, description = :description, data = :data, active = :active
        WHERE id = :id`

	db, err := ConnectDB()
	if err != nil {
		log.Error(err)
		return &preset
	}
	tx, err := db.Beginx()
	if err != nil {
		log.Error(err)
		return &preset
	}
	defer tx.Rollback()

	preset.ID = int64(id)
	if _, err := tx.NamedExec(query, &preset); err != nil {
		log.Error(err)
		return &preset
	}
	if err := tx.Commit(); err != nil {
		log.Error(err)
	}
	return &preset
}

// UpdatePresetStatusByID Update preset status by ID.
func (p *PresetsOp) UpdatePresetStatusByID(id int, active bool) error {
	const query = `UPDATE presets SET active = $2 WHERE id = $1`

	db, err := ConnectDB()
	if err != nil {
		return err
	}
	tx, err := db.Beginx()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.Exec(query, active, id); err != nil {
		log.Error(err)
		return err
	}
	return tx.Commit()
}
