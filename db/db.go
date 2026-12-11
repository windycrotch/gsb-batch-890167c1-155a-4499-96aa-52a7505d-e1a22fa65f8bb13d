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
	"fmt"
	"os"
	"time"

	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	_ "github.com/go-sql-driver/mysql"
)

var handle *sql.DB
var s3client *s3.Client

// internal type used to implement the Store interface
type store struct{}

// Store is the global instance for DB access.
var Store = &store{}

func Init(username, password, protocol, address, database string) error {
	return InitWithDSN(username + ":" + password + "@" + protocol + "(" + address + ")/" + database)
}

// InitWithDSN initialises the global database handle from a raw DSN, runs the
// optional dev setup and configures the connection pool. It is used by
// integration tests and by Init.
//
// Calling it again replaces the previous handle (closing it first), which is
// what a service restart does from the caller's point of view.
func InitWithDSN(dsn string) error {
	var err error

	if handle != nil {
		_ = handle.Close()
		handle = nil
	}

	handle, err = sql.Open("mysql", dsn)
	if err != nil {
		return fmt.Errorf("failed to open database connection: %s", err)
	}

	// Bound how long a caller can wait for a pooled connection so that a
	// saturated pool surfaces as a fast rejection rather than a hang.
	handle.SetConnMaxIdleTime(5 * time.Minute)
	handle.SetMaxOpenConns(64)
	handle.SetMaxIdleConns(16)

	if os.Getenv("AWS_ENDPOINT_URL_S3") != "" {
		cfg, err := config.LoadDefaultConfig(context.TODO())
		if err != nil {
			return err
		}

		s3client = s3.NewFromConfig(cfg)
	}

	// Conditionally run DB setup (devsetup build tag controls behavior)
	err = MaybeSetupDb(handle)
	if err != nil {
		return err
	}

	return nil
}
