package logger

// LogWriter is the interface for writing log messages.
// Both Logger and MultiLogger implement this interface.
type LogWriter interface {
	Debug(format string, args ...interface{})
	Info(format string, args ...interface{})
	Warn(format string, args ...interface{})
	Error(format string, args ...interface{})
	Close()
}

// AsyncWriter is the non-blocking logging surface for request hot paths:
// entries are queued for a background writer instead of doing file I/O on
// the caller's goroutine. Both Logger and MultiLogger implement it.
type AsyncWriter interface {
	DebugAsync(format string, args ...interface{})
	InfoAsync(format string, args ...interface{})
	WarnAsync(format string, args ...interface{})
	ErrorAsync(format string, args ...interface{})
}

// DebugAsync queues a DEBUG entry when w supports async logging, otherwise
// falls back to a synchronous Debug.
func DebugAsync(w LogWriter, format string, args ...interface{}) {
	if aw, ok := w.(AsyncWriter); ok {
		aw.DebugAsync(format, args...)
		return
	}
	w.Debug(format, args...)
}

// InfoAsync queues an INFO entry when w supports async logging, otherwise
// falls back to a synchronous Info.
func InfoAsync(w LogWriter, format string, args ...interface{}) {
	if aw, ok := w.(AsyncWriter); ok {
		aw.InfoAsync(format, args...)
		return
	}
	w.Info(format, args...)
}

// WarnAsync queues a WARN entry when w supports async logging, otherwise
// falls back to a synchronous Warn.
func WarnAsync(w LogWriter, format string, args ...interface{}) {
	if aw, ok := w.(AsyncWriter); ok {
		aw.WarnAsync(format, args...)
		return
	}
	w.Warn(format, args...)
}

// ErrorAsync queues an ERROR entry when w supports async logging, otherwise
// falls back to a synchronous Error.
func ErrorAsync(w LogWriter, format string, args ...interface{}) {
	if aw, ok := w.(AsyncWriter); ok {
		aw.ErrorAsync(format, args...)
		return
	}
	w.Error(format, args...)
}

// Verify both types implement LogWriter.
var _ LogWriter = (*Logger)(nil)
var _ LogWriter = (*MultiLogger)(nil)

// Verify both types implement AsyncWriter.
var _ AsyncWriter = (*Logger)(nil)
var _ AsyncWriter = (*MultiLogger)(nil)

// MultiLogger wraps multiple loggers and writes to all of them.
// Used for rule-level dual-write: global logger + rule-specific logger.
type MultiLogger struct {
	loggers []LogWriter
}

// NewMulti creates a MultiLogger that writes to all provided loggers.
func NewMulti(loggers ...LogWriter) *MultiLogger {
	return &MultiLogger{loggers: loggers}
}

// Debug logs a message at DEBUG level to all loggers.
func (m *MultiLogger) Debug(format string, args ...interface{}) {
	for _, l := range m.loggers {
		l.Debug(format, args...)
	}
}

// Info logs a message at INFO level to all loggers.
func (m *MultiLogger) Info(format string, args ...interface{}) {
	for _, l := range m.loggers {
		l.Info(format, args...)
	}
}

// Warn logs a message at WARN level to all loggers.
func (m *MultiLogger) Warn(format string, args ...interface{}) {
	for _, l := range m.loggers {
		l.Warn(format, args...)
	}
}

// Error logs a message at ERROR level to all loggers.
func (m *MultiLogger) Error(format string, args ...interface{}) {
	for _, l := range m.loggers {
		l.Error(format, args...)
	}
}

// DebugAsync queues a DEBUG entry on every logger that supports async
// writing; loggers without async support get a synchronous Debug.
func (m *MultiLogger) DebugAsync(format string, args ...interface{}) {
	for _, l := range m.loggers {
		asyncOr(l, LevelDebug, format, args)
	}
}

// InfoAsync queues an INFO entry on every logger that supports async
// writing; loggers without async support get a synchronous Info.
func (m *MultiLogger) InfoAsync(format string, args ...interface{}) {
	for _, l := range m.loggers {
		asyncOr(l, LevelInfo, format, args)
	}
}

// WarnAsync queues a WARN entry on every logger that supports async
// writing; loggers without async support get a synchronous Warn.
func (m *MultiLogger) WarnAsync(format string, args ...interface{}) {
	for _, l := range m.loggers {
		asyncOr(l, LevelWarn, format, args)
	}
}

// ErrorAsync queues an ERROR entry on every logger that supports async
// writing; loggers without async support get a synchronous Error.
func (m *MultiLogger) ErrorAsync(format string, args ...interface{}) {
	for _, l := range m.loggers {
		asyncOr(l, LevelError, format, args)
	}
}

// asyncOr dispatches to the async method when the writer supports it,
// falling back to the synchronous variant otherwise.
func asyncOr(w LogWriter, level Level, format string, args []interface{}) {
	aw, ok := w.(AsyncWriter)
	if !ok {
		switch level {
		case LevelDebug:
			w.Debug(format, args...)
		case LevelInfo:
			w.Info(format, args...)
		case LevelWarn:
			w.Warn(format, args...)
		case LevelError:
			w.Error(format, args...)
		}
		return
	}
	switch level {
	case LevelDebug:
		aw.DebugAsync(format, args...)
	case LevelInfo:
		aw.InfoAsync(format, args...)
	case LevelWarn:
		aw.WarnAsync(format, args...)
	case LevelError:
		aw.ErrorAsync(format, args...)
	}
}

// Close closes all wrapped loggers.
func (m *MultiLogger) Close() {
	for _, l := range m.loggers {
		l.Close()
	}
}
