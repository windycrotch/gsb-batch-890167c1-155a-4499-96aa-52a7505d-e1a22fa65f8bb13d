package secrets

import "errors"

// Static-store write attempts are always a caller mistake.
var ErrStaticStoreReadOnly = errors.New("static secret store is read-only; use a persistent backend to store credentials")

// local-store file errors carry the file path for actionable messages.
type fileError struct {
	op   string
	path string
	err  error
}

func (e *fileError) Error() string { return e.op + " " + e.path + ": " + e.err.Error() }
func (e *fileError) Unwrap() error { return e.err }
