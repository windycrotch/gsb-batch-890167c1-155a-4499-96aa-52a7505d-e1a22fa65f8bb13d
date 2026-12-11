// Mock yt-dlp / ffmpeg executable used by integration tests. The binary is
// built once by TestMain and copied to two names; its role is derived from
// argv[0]. It is a standalone main package under cmd/, never imported by
// the server itself.
package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func main() {
	if pidDir := os.Getenv("MOCK_PID_DIR"); pidDir != "" {
		recordPID(pidDir)
	}
	if beatDir := os.Getenv("MOCK_HEARTBEAT_DIR"); beatDir != "" {
		stop := startHeartbeat(beatDir)
		defer stop()
	}

	if strings.Contains(strings.ToLower(filepath.Base(os.Args[0])), "ffmpeg") {
		runFFmpegMock()
		return
	}
	runYtDlpMock()
}

// startHeartbeat touches a per-process file every 50ms while the process is
// alive. Tests use the file's modification time to observe real process
// death without platform-specific process-table queries.
func startHeartbeat(dir string) func() {
	done := make(chan struct{})
	path := filepath.Join(dir, fmt.Sprintf("hb-%d", os.Getpid()))
	beat := func() {
		now := time.Now().Format(time.RFC3339Nano)
		_ = os.WriteFile(path, []byte(now), 0644)
	}
	beat()
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				beat()
			}
		}
	}()
	return func() { close(done) }
}

// recordPID appends this process's PID so tests can later verify that every
// spawned child was reaped. The write is flushed to disk immediately.
func recordPID(dir string) {
	f, err := os.OpenFile(filepath.Join(dir, "pids.log"),
		os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	_ = f.Sync()
}

// runYtDlpMock selects behavior from its last argument, which the server
// passes as the stream URL. The test URLs end with the mode name.
func runYtDlpMock() {
	mode := lastPathSegment(os.Args[len(os.Args)-1])
	switch mode {
	case "fail":
		os.Exit(1)
	case "sleep":
		for {
			time.Sleep(time.Second)
		}
	default: // "data" and anything else: emit deterministic bytes
		n := 256 * 1024
		if v := os.Getenv("MOCK_BYTES"); v != "" {
			if parsed, err := strconv.Atoi(v); err == nil {
				n = parsed
			}
		}
		chunk := make([]byte, 4096)
		for i := range chunk {
			chunk[i] = 'A'
		}
		remaining := n
		for remaining > 0 {
			take := len(chunk)
			if take > remaining {
				take = remaining
			}
			if _, err := os.Stdout.Write(chunk[:take]); err != nil {
				os.Exit(1)
			}
			remaining -= take
		}
	}
}

// lastPathSegment returns the final path segment of a URL or file path,
// trimming a trailing slash.
func lastPathSegment(raw string) string {
	raw = strings.TrimRight(raw, "/")
	if idx := strings.LastIndex(raw, "/"); idx >= 0 {
		return raw[idx+1:]
	}
	return raw
}

// runFFmpegMock selects behavior from MOCK_FFMPEG_MODE (default: passthrough).
func runFFmpegMock() {
	switch os.Getenv("MOCK_FFMPEG_MODE") {
	case "fail":
		os.Exit(1)
	case "sleep":
		_, _ = io.Copy(io.Discard, os.Stdin)
		for {
			time.Sleep(time.Second)
		}
	default: // "cat"
		_, _ = io.Copy(os.Stdout, os.Stdin)
	}
}
