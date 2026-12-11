package runner

import "time"

// processReapGrace bounds how long exec waits for inherited pipes to drain
// after a command tree is killed before force-closing them. It stays well
// under the cancellation-to-final-artifact budget while giving a well-behaved
// child a chance to exit on its own.
const processReapGrace = 100 * time.Millisecond
