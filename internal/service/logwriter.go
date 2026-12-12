package service

import (
	"bytes"
	"io"
	"log"
)

// logWriter adapts a child process's output stream to the Go standard logger,
// prefixing every complete line with the given tag. It is intentionally small
// and safe for concurrent use by one process (Stdout/Stderr each get their
// own writer instance).
type logWriter struct {
	tag string
	buf bytes.Buffer
}

func newLogWriter(tag string) io.Writer {
	return &logWriter{tag: tag}
}

func (w *logWriter) Write(p []byte) (int, error) {
	w.buf.Write(p) // bytes.Buffer.Write never fails

	for {
		line, err := w.buf.ReadBytes('\n')
		if len(line) > 0 {
			trimmed := bytes.TrimRight(line, "\r\n")
			if len(trimmed) > 0 {
				log.Printf("[%s] %s", w.tag, trimmed)
			}
		}

		if err != nil {
			// ErrBufferFull only if the buffer grew without a newline; keep
			// the remaining bytes and wait for more output.
			break
		}
	}

	return len(p), nil
}
