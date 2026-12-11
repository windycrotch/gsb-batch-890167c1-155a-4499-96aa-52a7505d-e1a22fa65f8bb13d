package logging

import (
	"sync"
	"testing"

	"github.com/n0rdy/pippin/types/loglevels"
)

// TestChannelLogger_ConcurrentWriteAndClose ensures that logging while Close
// is called concurrently never panics with "send on closed channel". It is
// intended to be run with -race.
func TestChannelLogger_ConcurrentWriteAndClose(t *testing.T) {
	ch := make(chan string, 1024)
	logger := NewChannelLogger(ch, loglevels.TRACE)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				logger.Debug("message")
				logger.Info("message")
				logger.Trace("message")
			}
		}(g)
	}

	// Drain concurrently so blocking sends do not stall the writers.
	drainDone := make(chan struct{})
	go func() {
		for range ch {
		}
		close(drainDone)
	}()

	// Close after a short overlap window; Close is idempotent and closes the
	// underlying channel exactly once.
	logger.Close()
	logger.Close()

	wg.Wait()
	<-drainDone
}
