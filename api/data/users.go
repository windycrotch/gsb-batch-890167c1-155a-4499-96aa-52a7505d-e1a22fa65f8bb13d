package data

import (
	"github.com/alfg/openencoder/api/types"
)

// Users represents the Users database operations.
type Users interface {
	GetUsers(offset, count int) *[]types.User
	GetUserByID(id int) (*types.User, error)
	GetUsersCount() int
	GetUserByUsername(username string) (*types.User, error)
	GetUserID(username string) int64
	CreateUser(user types.User) (*types.User, error)
	UpdateUserByID(id int, user *types.User) (*types.User, error)
	UpdateUserPasswordByID(id int64, user *types.User) (*types.User, error)
}

// UsersOp represents the users operations.
type UsersOp struct{}

var _ Users = &UsersOp{}

// GetUsers gets a list of users with an offset and count.
func (u UsersOp) GetUsers(offset, count int) *[]types.User {
	const query = `
	  SELECT *
	  FROM users
	  ORDER BY id DESC
      LIMIT $1 OFFSET $2`

	db, err := ConnectDB()
	users := []types.User{}
	if err != nil {
		log.Error(err)
		return &users
	}
	if err := db.Select(&users, query, count, offset); err != nil {
		log.Error(err)
	}
	return &users
}

// GetUserByID Gets a user by ID.
func (u UsersOp) GetUserByID(id int) (*types.User, error) {
	const query = `
      SELECT *
      FROM users
      WHERE id = $1`

	db, err := ConnectDB()
	if err != nil {
		return &types.User{}, err
	}
	user := types.User{}
	if err := db.Get(&user, query, id); err != nil {
		log.Error(err)
		return &user, err
	}
	return &user, nil
}

// GetUsersCount Gets a count of all users.
func (u UsersOp) GetUsersCount() int {
	var count int
	const query = `SELECT COUNT(*) FROM users`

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

// GetUserByUsername Gets a user by username.
func (u UsersOp) GetUserByUsername(username string) (*types.User, error) {
	const query = `
      SELECT
        users.*
      FROM users
      WHERE users.username = $1`

	db, err := ConnectDB()
	if err != nil {
		return nil, err
	}
	user := types.User{}
	if err := db.Get(&user, query, username); err != nil {
		log.Error(err)
		return &user, err
	}
	return &user, nil
}

// GetUserID Gets a user ID by username.
func (u UsersOp) GetUserID(username string) int64 {
	const query = "SELECT id FROM users WHERE username = $1"

	var id int64

	db, err := ConnectDB()
	if err != nil {
		log.Error(err)
		return 0
	}
	if err := db.QueryRow(query, username).Scan(&id); err != nil {
		log.Error(err)
	}
	return id
}

// CreateUser creates a user.
func (u UsersOp) CreateUser(user types.User) (*types.User, error) {
	const query = `
	  INSERT INTO
	    users (username,password,role)
	  VALUES (:username,:password,:role)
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
		log.Error(err)
		return nil, err
	}

	var id int64 // Returned ID.
	if err := stmt.QueryRowx(&user).Scan(&id); err != nil {
		log.Error(err.Error())
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	user.ID = id
	return &user, nil
}

// UpdateUserByID Update user by ID.
func (u UsersOp) UpdateUserByID(id int, user *types.User) (*types.User, error) {
	const query = `
        UPDATE users
        SET username = :username, password = :password, active = :active, role = :role
        WHERE id = :id`

	db, err := ConnectDB()
	if err != nil {
		return user, err
	}
	tx, err := db.Beginx()
	if err != nil {
		return user, err
	}
	defer tx.Rollback()

	user.ID = int64(id)
	if _, err := tx.NamedExec(query, &user); err != nil {
		log.Error(err)
		return user, err
	}
	if err := tx.Commit(); err != nil {
		return user, err
	}
	return user, nil
}

// UpdateUserPasswordByID Update user password by ID and reset force_password_reset.
func (u UsersOp) UpdateUserPasswordByID(id int64, user *types.User) (*types.User, error) {
	const query = `
        UPDATE users
        SET password = :password, force_password_reset = false
        WHERE id = :id`

	db, err := ConnectDB()
	if err != nil {
		return user, err
	}
	tx, err := db.Beginx()
	if err != nil {
		return user, err
	}
	defer tx.Rollback()

	user.ID = id
	if _, err := tx.NamedExec(query, &user); err != nil {
		log.Error(err)
		return user, err
	}
	if err := tx.Commit(); err != nil {
		return user, err
	}
	return user, nil
}
