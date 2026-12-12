package net

import "github.com/alfg/openencoder/api/data"

// newData is the data-access factory used by the transfer drivers.
func newData() *data.Data {
	return data.New()
}
