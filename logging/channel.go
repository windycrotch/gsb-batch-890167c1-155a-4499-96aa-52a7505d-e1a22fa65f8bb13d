package logging

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/n0rdy/pippin/types/loglevels"
	"github.com/n0rdy/pippin/utils"
)

// ChannelLogger is a logger that writes to a channel.
// Please, make sure that you read from the channel, otherwise it will block the pipeline execution.
//
// ChannelLogger is handy when you want to write logs to a file or do some heavy actions on them, but don't want to affect performance of the pipeline.
//
// ChannelLogger accepts a log level as a parameter.
// It will print only those logs that have a level equal or higher than the specified one.
// Check [loglevels.LogLevel] for more details.
//
// Make sure to call the ChannelLogger.Close() method when you are done with the logger - this will close the channel.
// Close is idempotent and safe to call concurrently with logging: after Close returns, no further messages are sent
// to the underlying channel, and concurrent log calls never panic with "send on closed channel".
type ChannelLogger struct {
	ch    chan<- string
	level loglevels.LogLevel

	// sendMu serializes a blocking send with Close so that Close cannot close
	// the channel while a log call is blocked sending into it.
	sendMu sync.RWMutex

	closeOnce sync.Once
	closed    atomic.Bool
}

func NewChannelLogger(ch chan<- string, level loglevels.LogLevel) Logger {
	return &ChannelLogger{
		ch:    ch,
		level: level,
	}
}

func (cl *ChannelLogger) Trace(message string) {
	if cl.level <= loglevels.TRACE {
		cl.write(utils.TimeNowAsRFC3339NanoString() + loglevels.TracePrefix + message)
	}
}

func (cl *ChannelLogger) Debug(message string) {
	if cl.level <= loglevels.DEBUG {
		cl.write(utils.TimeNowAsRFC3339NanoString() + loglevels.DebugPrefix + message)
	}
}

func (cl *ChannelLogger) Info(message string) {
	if cl.level <= loglevels.INFO {
		cl.write(utils.TimeNowAsRFC3339NanoString() + loglevels.InfoPrefix + message)
	}
}

func (cl *ChannelLogger) Warn(message string, errs ...error) {
	if cl.level <= loglevels.WARN {
		cl.write(utils.TimeNowAsRFC3339NanoString() + loglevels.WarnPrefix + cl.messageWithErrors(message, errs...))
	}
}

func (cl *ChannelLogger) Error(message string, errs ...error) {
	if cl.level <= loglevels.ERROR {
		cl.write(utils.TimeNowAsRFC3339NanoString() + loglevels.ErrorPrefix + cl.messageWithErrors(message, errs...))
	}
}

// write sends a formatted message to the underlying channel.
// It preserves the original back-pressure behavior (a full unread channel
// blocks the caller) while being safe against concurrent Close.
func (cl *ChannelLogger) write(message string) {
	if cl.closed.Load() {
		return
	}

	cl.sendMu.RLock()
	defer cl.sendMu.RUnlock()

	if cl.closed.Load() {
		return
	}
	cl.ch <- message
}

func (cl *ChannelLogger) Close() error {
	cl.closeOnce.Do(func() {
		cl.closed.Store(true)
		// Wait for any in-flight blocking sends to finish before closing the
		// channel. New sends take the read lock and observe the closed flag.
		cl.sendMu.Lock()
		defer cl.sendMu.Unlock()
		close(cl.ch)
	})
	return nil
}

func (cl *ChannelLogger) messageWithErrors(message string, errs ...error) string {
	return fmt.Sprintf(message, errs)
}
