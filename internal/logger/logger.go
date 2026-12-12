package logger

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Level represents the log severity level.
type Level int

const (
	LevelDebug Level = iota
	LevelInfo
	LevelWarn
	LevelError
)

func (l Level) String() string {
	switch l {
	case LevelDebug:
		return "DEBUG"
	case LevelInfo:
		return "INFO"
	case LevelWarn:
		return "WARN"
	case LevelError:
		return "ERROR"
	default:
		return "UNKNOWN"
	}
}

// ParseLevel converts a string to a Level.
func ParseLevel(s string) Level {
	switch strings.ToLower(s) {
	case "debug":
		return LevelDebug
	case "info":
		return LevelInfo
	case "warn", "warning":
		return LevelWarn
	case "error":
		return LevelError
	default:
		return LevelInfo
	}
}

// asyncQueueSize bounds the background writer's backlog. Full means the disk
// can't keep up; excess lines are dropped (and counted) rather than blocking
// request handling on file I/O.
const asyncQueueSize = 4096

// queuedLine is a formatted log line waiting for the background writer.
type queuedLine struct {
	level Level
	line  string
}

// Logger provides structured file-based logging with daily rotation or single-file mode.
type Logger struct {
	mu            sync.Mutex
	mode          string // "daily" or "single"
	prefix        string // file name prefix (e.g. "hookrun", "deploy")
	logDir        string
	retentionDays int
	maxSizeMB     int64 // bytes, 0 = unlimited (only for single mode)
	minLevel      atomic.Int32
	currentDate   string
	file          *os.File
	console       bool // also print to stdout/stderr
	// Background writer for the Async variants: request hot paths enqueue
	// formatted lines instead of blocking on file I/O. quit is closed by
	// Close; the writer drains the queue before signalling writerDone.
	queue      chan queuedLine
	quit       chan struct{}
	writerDone chan struct{}
	closeOnce  sync.Once
	dropped    atomic.Uint64 // lines dropped because the queue was full
}

// Options holds configuration for creating a new Logger.
type Options struct {
	Mode          string // "daily" (default) | "single"
	Prefix        string // file name prefix (default: "hookrun")
	Path          string // directory path
	RetentionDays int    // only for daily mode (default: 30)
	MaxSizeMB     int    // only for single mode, 0 = unlimited
	MinLevel      Level  // minimum log level (default: Info)
	Console       bool   // also print to stdout/stderr (default: true)
}

// New creates a new Logger with the given options.
func New(opts Options) *Logger {
	if opts.Prefix == "" {
		opts.Prefix = "hookrun"
	}
	if opts.Mode == "" {
		opts.Mode = "daily"
	}
	if opts.RetentionDays <= 0 {
		opts.RetentionDays = 30
	}

	l := &Logger{
		mode:          opts.Mode,
		prefix:        opts.Prefix,
		logDir:        opts.Path,
		retentionDays: opts.RetentionDays,
		maxSizeMB:     int64(opts.MaxSizeMB) * 1024 * 1024,
		console:       opts.Console,
		queue:         make(chan queuedLine, asyncQueueSize),
		quit:          make(chan struct{}),
		writerDone:    make(chan struct{}),
	}
	l.minLevel.Store(int32(opts.MinLevel))
	go l.writerLoop()

	// Ensure log directory exists
	_ = os.MkdirAll(opts.Path, 0755)

	// Initial cleanup (only for daily mode)
	if l.mode == "daily" {
		l.Cleanup()
	}

	return l
}

// NewRuleLogger creates a logger for a specific rule config file.
// Inherits mode, retention from global settings. Console output is disabled.
func NewRuleLogger(logPath string, mode string, retentionDays int, maxSizeMB int) *Logger {
	dir := filepath.Dir(logPath)
	base := filepath.Base(logPath)
	prefix := strings.TrimSuffix(base, filepath.Ext(base))

	return New(Options{
		Mode:          mode,
		Prefix:        prefix,
		Path:          dir,
		RetentionDays: retentionDays,
		MaxSizeMB:     maxSizeMB,
		MinLevel:      LevelInfo,
		Console:       false, // rule-level loggers don't print to console
	})
}

// SetLevel sets the minimum log level.
func (l *Logger) SetLevel(level Level) {
	l.minLevel.Store(int32(level))
}

// SetConsole enables or disables console output.
func (l *Logger) SetConsole(enabled bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.console = enabled
}

// Debug logs a message at DEBUG level.
func (l *Logger) Debug(format string, args ...interface{}) {
	l.log(LevelDebug, format, args...)
}

// Info logs a message at INFO level.
func (l *Logger) Info(format string, args ...interface{}) {
	l.log(LevelInfo, format, args...)
}

// Warn logs a message at WARN level.
func (l *Logger) Warn(format string, args ...interface{}) {
	l.log(LevelWarn, format, args...)
}

// Error logs a message at ERROR level.
func (l *Logger) Error(format string, args ...interface{}) {
	l.log(LevelError, format, args...)
}

// log writes a log entry at the given level.
func (l *Logger) log(level Level, format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if int32(level) < l.minLevel.Load() {
		return
	}

	l.writeLineLocked(level, fmt.Sprintf(format, args...))
}

// writeLineLocked formats and writes one entry. Caller must hold l.mu.
func (l *Logger) writeLineLocked(level Level, msg string) {
	now := time.Now()
	line := fmt.Sprintf("[%s] [%s] %s\n", now.Format("2006-01-02 15:04:05"), level.String(), msg)

	// Console output
	if l.console {
		if level >= LevelError {
			fmt.Fprint(os.Stderr, line)
		} else {
			fmt.Fprint(os.Stdout, line)
		}
	}

	// File output
	l.ensureFile(now)

	if l.file != nil {
		_, _ = l.file.WriteString(line)
	}
}

// --- Asynchronous logging (request hot paths) ---
//
// The Async variants queue the entry for a background writer instead of
// doing file I/O on the caller's goroutine. Webhook accept paths (202/429
// responses) must stay within a tight latency budget even when many
// requests arrive concurrently; serialized disk writes on a loaded machine
// would otherwise dominate the response time. Ordering is preserved (single
// writer goroutine), Close drains the queue, and if the queue is full the
// entry is dropped (counted in Dropped) rather than blocking the request.

// DebugAsync queues a DEBUG entry for asynchronous writing.
func (l *Logger) DebugAsync(format string, args ...interface{}) {
	l.logAsync(LevelDebug, format, args...)
}

// InfoAsync queues an INFO entry for asynchronous writing.
func (l *Logger) InfoAsync(format string, args ...interface{}) {
	l.logAsync(LevelInfo, format, args...)
}

// WarnAsync queues a WARN entry for asynchronous writing.
func (l *Logger) WarnAsync(format string, args ...interface{}) {
	l.logAsync(LevelWarn, format, args...)
}

// ErrorAsync queues an ERROR entry for asynchronous writing.
func (l *Logger) ErrorAsync(format string, args ...interface{}) {
	l.logAsync(LevelError, format, args...)
}

func (l *Logger) logAsync(level Level, format string, args ...interface{}) {
	if int32(level) < l.minLevel.Load() {
		return
	}
	entry := queuedLine{level: level, line: fmt.Sprintf(format, args...)}
	select {
	case <-l.quit:
		// Logger is closing/closed: drop silently instead of risking a
		// send-after-close panic or writing to a closed file.
	case l.queue <- entry:
	default:
		l.dropped.Add(1)
	}
}

// Dropped returns how many async entries were discarded because the queue
// was full. Exposed for tests and diagnostics.
func (l *Logger) Dropped() uint64 {
	return l.dropped.Load()
}

// writerLoop is the single background writer for async entries. On quit it
// drains everything still queued before returning, so Close never loses
// accepted entries.
func (l *Logger) writerLoop() {
	defer close(l.writerDone)
	for {
		select {
		case entry := <-l.queue:
			l.writeQueued(entry)
		case <-l.quit:
			for {
				select {
				case entry := <-l.queue:
					l.writeQueued(entry)
				default:
					return
				}
			}
		}
	}
}

func (l *Logger) writeQueued(entry queuedLine) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.writeLineLocked(entry.level, entry.line)
}

// ensureFile opens or rotates the log file as needed.
func (l *Logger) ensureFile(now time.Time) {
	switch l.mode {
	case "daily":
		today := now.Format("2006-01-02")
		if l.file == nil || l.currentDate != today {
			l.rotateDaily(today)
		}
	case "single":
		if l.file == nil {
			l.openSingle()
		} else if l.maxSizeMB > 0 {
			l.rotateSingleIfNeeded()
		}
	}
}

// rotateDaily opens a new daily log file: {prefix}-{date}.log
func (l *Logger) rotateDaily(date string) {
	if l.file != nil {
		_ = l.file.Close()
	}

	filename := fmt.Sprintf("%s-%s.log", l.prefix, date)
	path := filepath.Join(l.logDir, filename)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] Failed to open log file %s: %v\n", path, err)
		l.file = nil
		return
	}

	l.file = f
	l.currentDate = date
}

// openSingle opens the single log file: {prefix}.log
func (l *Logger) openSingle() {
	if l.file != nil {
		_ = l.file.Close()
	}

	filename := fmt.Sprintf("%s.log", l.prefix)
	path := filepath.Join(l.logDir, filename)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] Failed to open log file %s: %v\n", path, err)
		l.file = nil
		return
	}

	l.file = f
}

// rotateSingleIfNeeded rotates the single file when it exceeds max size.
func (l *Logger) rotateSingleIfNeeded() {
	info, err := l.file.Stat()
	if err != nil || info.Size() < l.maxSizeMB {
		return
	}

	// Close current file
	_ = l.file.Close()

	// Rotate: prefix.log -> prefix-1.log (shift existing)
	basePath := filepath.Join(l.logDir, fmt.Sprintf("%s.log", l.prefix))
	rotatedPath := filepath.Join(l.logDir, fmt.Sprintf("%s-1.log", l.prefix))

	// Remove oldest rotated file if exists
	_ = os.Remove(rotatedPath)
	// Rename current to rotated
	_ = os.Rename(basePath, rotatedPath)

	// Open fresh file
	f, err := os.OpenFile(basePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[ERROR] Failed to reopen log file %s: %v\n", basePath, err)
		l.file = nil
		return
	}

	l.file = f
}

// Cleanup removes log files older than retentionDays (daily mode only).
// Matches files with pattern: {prefix}-YYYY-MM-DD.log
func (l *Logger) Cleanup() {
	cutoff := time.Now().AddDate(0, 0, -l.retentionDays)

	entries, err := os.ReadDir(l.logDir)
	if err != nil {
		return
	}

	matchPrefix := l.prefix + "-"
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		// Match pattern: {prefix}-YYYY-MM-DD.log
		if !strings.HasPrefix(name, matchPrefix) || !strings.HasSuffix(name, ".log") {
			continue
		}
		dateStr := strings.TrimPrefix(name, matchPrefix)
		dateStr = strings.TrimSuffix(dateStr, ".log")
		t, err := time.Parse("2006-01-02", dateStr)
		if err != nil {
			continue
		}
		if t.Before(cutoff) {
			_ = os.Remove(filepath.Join(l.logDir, name))
		}
	}
}

// Close stops the background writer (draining queued entries) and closes
// the current log file. Safe to call multiple times.
func (l *Logger) Close() {
	l.closeOnce.Do(func() {
		close(l.quit)
		<-l.writerDone
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.file != nil {
		_ = l.file.Close()
		l.file = nil
	}
}
