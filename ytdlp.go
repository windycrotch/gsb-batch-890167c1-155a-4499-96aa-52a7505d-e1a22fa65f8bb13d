package main

import (
	"context"
	"io"
	"os/exec"
	"sync"
	"time"
)

// processReapTimeout bounds how long process cleanup may take. Both child
// processes are killed (SIGKILL-equivalent) and waited on, so in practice
// cleanup finishes in a few milliseconds; the deadline is a safety net.
const processReapTimeout = 2 * time.Second

// YtDlp wraps yt-dlp binary execution.
type YtDlp struct {
	Path   string
	FFmpeg string
}

// StreamResult holds the streaming output and process management.
type StreamResult struct {
	Stdout io.ReadCloser

	ctx    context.Context
	ytdlp  *exec.Cmd
	ffmpeg *exec.Cmd
	cancel context.CancelFunc

	// closeHook, when set, runs inside the first Close invocation. It lets
	// alternative backends (and test doubles) plug into the same lifecycle.
	closeHook func()

	once   sync.Once
	done   chan struct{}
	exited chan struct{} // closed when either child process exits early
}

// Stream starts yt-dlp piped to ffmpeg and returns a reader for the MP3 stream.
// The caller must call Close() when done to clean up resources. Close is
// idempotent and always reaps both child processes within processReapTimeout,
// regardless of whether the trigger is a client disconnect, an early child
// exit, or a server shutdown.
func (y *YtDlp) Stream(ctx context.Context, url string) (*StreamResult, error) {
	ctx, cancel := context.WithCancel(ctx)

	// yt-dlp command to fetch audio
	ytdlpCmd := exec.CommandContext(ctx, y.Path,
		"-f", "bestaudio[ext=m4a]/bestaudio",
		"--no-part",
		"--no-playlist",
		"--quiet",
		"--no-warnings",
		"-o", "-",
		url,
	)
	// Kill (not just SIGTERM) if the context is cancelled and the process
	// does not exit on its own; WaitDelay caps how long Wait can block on
	// stuck pipes so the supervisor can never linger past the reap budget.
	ytdlpCmd.Cancel = func() error { return ytdlpCmd.Process.Kill() }
	ytdlpCmd.WaitDelay = processReapTimeout

	// ffmpeg command to convert to MP3 stream
	ffmpegPath := y.FFmpeg
	if ffmpegPath == "" {
		ffmpegPath = "ffmpeg"
	}
	ffmpegCmd := exec.CommandContext(ctx, ffmpegPath,
		"-i", "pipe:0", // Read from stdin
		"-f", "mp3", // Output format
		"-acodec", "libmp3lame",
		"-ab", "128k", // Bitrate
		"-ar", "44100", // Sample rate
		"-ac", "2", // Stereo
		"-", // Output to stdout
	)
	ffmpegCmd.Cancel = func() error { return ffmpegCmd.Process.Kill() }
	ffmpegCmd.WaitDelay = processReapTimeout

	result := &StreamResult{
		ctx:    ctx,
		ytdlp:  ytdlpCmd,
		ffmpeg: ffmpegCmd,
		cancel: cancel,
		done:   make(chan struct{}),
		exited: make(chan struct{}),
	}

	// Connect yt-dlp stdout to ffmpeg stdin
	ytdlpStdout, err := ytdlpCmd.StdoutPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	ffmpegCmd.Stdin = ytdlpStdout

	// Get ffmpeg stdout for streaming
	ffmpegStdout, err := ffmpegCmd.StdoutPipe()
	if err != nil {
		cancel()
		return nil, err
	}
	result.Stdout = ffmpegStdout

	// Start both processes
	if err := ytdlpCmd.Start(); err != nil {
		cancel()
		return nil, err
	}
	if err := ffmpegCmd.Start(); err != nil {
		// yt-dlp is running; reap it before returning the error.
		_ = ytdlpCmd.Process.Kill()
		_ = ytdlpCmd.Wait()
		cancel()
		return nil, err
	}

	go result.supervise()
	return result, nil
}

// supervise owns the only Wait() calls on the child processes. It unblocks
// when either the session context is cancelled (client disconnect / server
// shutdown) or a child process exits early, then deterministically kills and
// reaps both processes so nothing can leak.
func (s *StreamResult) supervise() {
	defer close(s.done)

	waitDone := make(chan struct{}, 2)
	go func() { _ = s.ytdlp.Wait(); waitDone <- struct{}{} }()
	go func() { _ = s.ffmpeg.Wait(); waitDone <- struct{}{} }()

	select {
	case <-s.exited:
		// A child exited on its own (normal EOF or premature failure).
	case <-waitDone:
		// First Wait has returned; treat the pipeline as finished.
	case <-s.ctx.Done():
		// Session cancelled. CommandContext plus the Cancel hooks will kill
		// the processes; fall through to wait for the reaps.
	}

	s.cleanup(waitDone)
}

// cleanup kills both children and blocks until both Wait calls return or the
// reap timeout fires. Killing an already-dead process returns an error which
// is intentionally ignored.
func (s *StreamResult) cleanup(waitDone <-chan struct{}) {
	timeout := time.NewTimer(processReapTimeout)
	defer timeout.Stop()

	s.cancel()
	if p := s.ytdlp.Process; p != nil {
		_ = p.Kill()
	}
	if p := s.ffmpeg.Process; p != nil {
		_ = p.Kill()
	}
	// Closing the reader unblocks any io.Copy still draining ffmpeg output.
	if s.Stdout != nil {
		_ = s.Stdout.Close()
	}

	for i := 0; i < 2; i++ {
		select {
		case <-waitDone:
		case <-timeout.C:
			return
		}
	}
}

// Close terminates both processes and cleans up. It is safe to call
// concurrently or any number of times: only the first call triggers
// teardown, and every call blocks until the reaping goroutine has finished.
// It is also safe on a zero-value StreamResult (used by test doubles).
func (s *StreamResult) Close() error {
	s.once.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		if s.closeHook != nil {
			s.closeHook()
		}
		// Wake the supervisor if neither process has exited yet and the
		// context wasn't cancelled through another path.
		if s.exited != nil {
			close(s.exited)
		}
	})
	if s.done != nil {
		<-s.done
	}
	return nil
}
