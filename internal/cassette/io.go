package cassette

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
)

// Recorder appends entries to a JSONL cassette.
//
// Durability and continuity rules:
//   - Each record is encoded into a buffer and written as one complete line
//     ending in "\n". A reader therefore never sees a half-written record.
//   - Interaction numbers are assigned in commit order at the moment a
//     completed interaction is stored. Interrupted attempts consume only a
//     failure number, so the interaction sequence stays contiguous: no reuse,
//     no gaps.
//   - A truncated or non-terminated tail can only come from an interrupted
//     writer; a reader discards it, and resume truncates the file before
//     appending so numbering restarts after the last complete record.
type Recorder struct {
	mu       sync.Mutex
	file     *os.File
	fsync    bool
	closed   bool
	nextID   uint64
	nextFail uint64
	usedIDs  map[uint64]bool
	usedFail map[uint64]bool
}

// ResumeInfo describes the numbering state recovered from an existing cassette.
type ResumeInfo struct {
	Interactions uint64
	Failures     uint64
}

// NewRecorder creates a cassette. An existing file is refused unless overwrite
// is set. To append to an existing cassette, use ResumeRecorder.
func NewRecorder(path string, header Header, overwrite, fsync bool) (*Recorder, error) {
	flags := os.O_CREATE | os.O_WRONLY | os.O_EXCL
	if overwrite {
		flags = os.O_CREATE | os.O_WRONLY | os.O_TRUNC
	}
	file, err := os.OpenFile(path, flags, 0o600)
	if err != nil {
		return nil, err
	}
	recorder := &Recorder{file: file, fsync: fsync, nextID: 1, nextFail: 1, usedIDs: map[uint64]bool{}, usedFail: map[uint64]bool{}}
	if err := recorder.writeHeader(header); err != nil {
		file.Close()
		return nil, err
	}
	return recorder, nil
}

// ResumeRecorder appends to an existing cassette. It scans the file in a
// streaming fashion so resuming a large cassette does not load it into memory.
// Numbering continues after the highest stored interaction and failure id. A
// truncated final line left by an interrupted writer is removed before new
// records are appended.
func ResumeRecorder(path string, header Header, fsync bool) (*Recorder, error) {
	info, err := ScanResume(path)
	if err != nil {
		return nil, err
	}
	return openScanned(path, header, info, fsync)
}

// ResumeScanned opens an existing cassette for appending using a scan the
// caller already performed, so a large cassette is read only once.
func ResumeScanned(path string, header Header, info ScanResult, fsync bool) (*Recorder, error) {
	return openScanned(path, header, info, fsync)
}

func openScanned(path string, header Header, info ScanResult, fsync bool) (*Recorder, error) {
	if info.Format != header.Format {
		return nil, fmt.Errorf("cannot resume cassette with format %q", info.Format)
	}
	if info.Repaired {
		if err := repairTail(path); err != nil {
			return nil, err
		}
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	usedIDs := info.IDs
	if usedIDs == nil {
		usedIDs = map[uint64]bool{}
	}
	usedFail := info.FailureIDs
	if usedFail == nil {
		usedFail = map[uint64]bool{}
	}
	return &Recorder{file: file, fsync: fsync, nextID: info.Interactions + 1, nextFail: info.Failures + 1, usedIDs: usedIDs, usedFail: usedFail}, nil
}

// ScanResult is the numbering state recovered by ScanResume.
type ScanResult struct {
	ResumeInfo
	Format     string
	Target     string
	Repaired   bool // the file had a non-terminated tail
	IDs        map[uint64]bool
	FailureIDs map[uint64]bool
}

// ScanResume streams a cassette and reports its header format and the highest
// interaction and failure ids. It validates each record structurally so that
// resuming a damaged cassette fails loudly instead of silently reusing ids.
func ScanResume(path string) (ScanResult, error) {
	file, err := os.Open(path)
	if err != nil {
		return ScanResult{}, err
	}
	defer file.Close()
	result := ScanResult{IDs: map[uint64]bool{}, FailureIDs: map[uint64]bool{}}
	reader := bufio.NewReaderSize(file, 64<<10)
	headerLine, err := reader.ReadBytes('\n')
	if err != nil && err != io.EOF {
		return ScanResult{}, err
	}
	if len(bytes.TrimSpace(headerLine)) == 0 {
		return ScanResult{}, errors.New("cassette has no header")
	}
	var header Header
	if err := json.Unmarshal(bytes.TrimSpace(headerLine), &header); err != nil {
		return ScanResult{}, fmt.Errorf("read cassette header: %w", err)
	}
	if err := validateHeader(&header); err != nil {
		return ScanResult{}, err
	}
	result.Format = header.Format
	result.Target = header.Target
	seenInteractions := result.IDs
	seenFailures := result.FailureIDs
	lineNumber := 1
	for {
		line, readErr := reader.ReadBytes('\n')
		if len(line) > 0 {
			lineNumber++
			complete := line[len(line)-1] == '\n'
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) > 0 {
				if !complete {
					result.Repaired = true
					// A trailing fragment without "\n" is not a record.
					break
				}
				if err := scanRecord(trimmed, lineNumber, seenInteractions, seenFailures); err != nil {
					return ScanResult{}, err
				}
			}
		}
		if readErr != nil {
			if readErr == io.EOF {
				break
			}
			return ScanResult{}, readErr
		}
	}
	for id := range seenInteractions {
		if id > result.Interactions {
			result.Interactions = id
		}
	}
	for id := range seenFailures {
		if id > result.Failures {
			result.Failures = id
		}
	}
	return result, nil
}

func scanRecord(line []byte, lineNumber int, interactions, failures map[uint64]bool) error {
	var envelope struct {
		ID        uint64          `json:"id"`
		FailureID uint64          `json:"failure_id"`
		Outcome   string          `json:"outcome"`
		Request   json.RawMessage `json:"request"`
		Error     json.RawMessage `json:"error"`
	}
	if err := json.Unmarshal(line, &envelope); err != nil {
		return fmt.Errorf("read interaction %d: %w", lineNumber-1, err)
	}
	if envelope.Outcome == OutcomeFailure {
		if envelope.FailureID == 0 {
			return fmt.Errorf("read interaction %d: failure record without failure_id", lineNumber-1)
		}
		if len(envelope.Error) == 0 || string(envelope.Error) == "null" {
			return fmt.Errorf("read interaction %d: failure record without error", lineNumber-1)
		}
		if failures[envelope.FailureID] {
			return fmt.Errorf("duplicate failure id %d", envelope.FailureID)
		}
		if len(envelope.Request) == 0 || string(envelope.Request) == "null" {
			return fmt.Errorf("read interaction %d: failure record without request", lineNumber-1)
		}
		failures[envelope.FailureID] = true
		return nil
	}
	if envelope.ID == 0 {
		return fmt.Errorf("read interaction %d: invalid interaction id 0", lineNumber-1)
	}
	if interactions[envelope.ID] {
		return fmt.Errorf("duplicate interaction id %d", envelope.ID)
	}
	interactions[envelope.ID] = true
	return nil
}

// repairTail truncates a cassette at its last complete record.
func repairTail(path string) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	size := info.Size()
	if size == 0 {
		return nil
	}
	end := make([]byte, 1)
	if _, err := file.ReadAt(end, size-1); err != nil {
		return err
	}
	if end[0] == '\n' {
		return nil
	}
	// Walk backwards in blocks until the last newline is found.
	const block = 64 << 10
	offset := size
	buffer := make([]byte, block)
	for offset > 0 {
		start := offset - block
		if start < 0 {
			start = 0
		}
		n := int(offset - start)
		if _, err := file.ReadAt(buffer[:n], start); err != nil && err != io.EOF {
			return err
		}
		if index := bytes.LastIndexByte(buffer[:n], '\n'); index >= 0 {
			return file.Truncate(start + int64(index) + 1)
		}
		offset = start
	}
	return file.Truncate(0)
}

func (r *Recorder) writeHeader(header Header) error {
	if header.Format == "" {
		header.Format = Format
	}
	line, err := encodeLine(header)
	if err != nil {
		return err
	}
	_, err = r.file.Write(line)
	return err
}

// NextID reports the interaction number the next successful interaction will
// receive. It is informational; the number is assigned at commit time.
func (r *Recorder) NextID() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.nextID
}

// Append stores a completed interaction and returns its assigned interaction
// number. The number is contiguous with the cassette's existing interactions.
func (r *Recorder) Append(entry Entry) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, errors.New("cassette is closed")
	}
	if entry.IsFailure() {
		return 0, errors.New("use AppendFailure for failure records")
	}
	assigned := r.nextID
	if entry.ID != 0 {
		if r.usedIDs[entry.ID] {
			return 0, fmt.Errorf("interaction id %d was already used", entry.ID)
		}
		assigned = entry.ID
	}
	entry.ID = assigned
	entry.Outcome = ""
	entry.FailureID = 0
	entry.Error = nil
	if err := r.append(entry); err != nil {
		return 0, err
	}
	r.usedIDs[assigned] = true
	if assigned >= r.nextID {
		r.nextID = assigned + 1
	}
	return assigned, nil
}

// AppendFailure stores an interrupted attempt. It consumes only a failure
// number, never an interaction number, and returns the failure identifier.
func (r *Recorder) AppendFailure(entry Entry) (uint64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return 0, errors.New("cassette is closed")
	}
	if entry.Error == nil || entry.Error.Kind == "" {
		return 0, errors.New("failure record requires an error kind")
	}
	assigned := r.nextFail
	if entry.FailureID != 0 {
		if r.usedFail[entry.FailureID] {
			return 0, fmt.Errorf("failure id %d was already used", entry.FailureID)
		}
		assigned = entry.FailureID
	}
	entry.Outcome = OutcomeFailure
	entry.ID = 0
	entry.FailureID = assigned
	if err := r.append(entry); err != nil {
		return 0, err
	}
	r.usedFail[assigned] = true
	if assigned >= r.nextFail {
		r.nextFail = assigned + 1
	}
	return assigned, nil
}

// Write stores an entry, choosing the success or failure path from its
// Outcome. Most callers should use Append or AppendFailure for clarity.
func (r *Recorder) Write(entry Entry) error {
	var err error
	if entry.IsFailure() {
		_, err = r.AppendFailure(entry)
	} else {
		_, err = r.Append(entry)
	}
	return err
}

// WriteFailure stores an audit record for an interrupted attempt.
func (r *Recorder) WriteFailure(entry Entry) error {
	_, err := r.AppendFailure(entry)
	return err
}

func (r *Recorder) append(entry Entry) error {
	line, err := encodeLine(entry)
	if err != nil {
		return err
	}
	if _, err := r.file.Write(line); err != nil {
		return err
	}
	if r.fsync {
		return r.file.Sync()
	}
	return nil
}

// Close flushes and closes the cassette. Every record was written as a
// complete line, so closing never leaves a half-written interaction.
func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	if r.fsync {
		_ = r.file.Sync()
	}
	return r.file.Close()
}

func encodeLine(value any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

// Load reads and validates a cassette. A final line without its terminating
// newline carries no complete interaction, so it is discarded while every
// complete record before it stays readable.
func Load(path string) (Header, []Entry, error) {
	header, entries, _, err := LoadWithResume(path)
	return header, entries, err
}

// LoadWithResume reads a cassette and reports the numbering state it declares.
// The numbering is derived from record contents, not from file order.
func LoadWithResume(path string) (Header, []Entry, ResumeInfo, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Header{}, nil, ResumeInfo{}, err
	}
	trimmed, _, err := trimTruncatedTail(data)
	if err != nil {
		return Header{}, nil, ResumeInfo{}, err
	}
	header, entries, err := decodeCassette(bytes.NewReader(trimmed))
	if err != nil {
		return Header{}, nil, ResumeInfo{}, err
	}
	var info ResumeInfo
	for _, entry := range entries {
		if entry.IsFailure() {
			if entry.FailureID > info.Failures {
				info.Failures = entry.FailureID
			}
		} else if entry.ID > info.Interactions {
			info.Interactions = entry.ID
		}
	}
	return header, entries, info, nil
}

// trimTruncatedTail drops a non-terminated final record. A JSONL cassette
// written by EQUAL always ends each record with "\n"; a trailing fragment is
// therefore either the last line of a killed writer or a damaged file. The
// caller decides whether silently dropping it is acceptable; when it is, the
// surviving records stay complete and readable.
func trimTruncatedTail(data []byte) (trimmed []byte, repaired bool, err error) {
	if len(data) == 0 {
		return data, false, nil
	}
	if data[len(data)-1] == '\n' {
		return data, false, nil
	}
	last := bytes.LastIndexByte(data, '\n')
	if last < 0 {
		return nil, false, errors.New("cassette is not JSONL: no complete record found")
	}
	return data[:last+1], true, nil
}

func decodeCassette(reader io.Reader) (Header, []Entry, error) {
	decoder := json.NewDecoder(bufio.NewReader(reader))
	var header Header
	if err := decoder.Decode(&header); err != nil {
		return Header{}, nil, fmt.Errorf("read cassette header: %w", err)
	}
	if err := validateHeader(&header); err != nil {
		return Header{}, nil, err
	}
	entries := []Entry{}
	seen := map[uint64]bool{}
	failures := map[uint64]bool{}
	for {
		var raw json.RawMessage
		err := decoder.Decode(&raw)
		if err == io.EOF {
			break
		}
		if err != nil {
			return Header{}, nil, fmt.Errorf("read interaction %d: %w", len(entries)+1, err)
		}
		var entry Entry
		if err := json.Unmarshal(raw, &entry); err != nil {
			return Header{}, nil, fmt.Errorf("read interaction %d: %w", len(entries)+1, err)
		}
		if err := validateEntry(entry); err != nil {
			return Header{}, nil, err
		}
		if entry.IsFailure() {
			if failures[entry.FailureID] {
				return Header{}, nil, fmt.Errorf("duplicate failure id %d", entry.FailureID)
			}
			failures[entry.FailureID] = true
		} else {
			if seen[entry.ID] {
				return Header{}, nil, fmt.Errorf("duplicate interaction id %d", entry.ID)
			}
			seen[entry.ID] = true
		}
		entries = append(entries, entry)
	}
	sort.SliceStable(entries, func(i, j int) bool {
		left, right := entries[i], entries[j]
		if left.IsFailure() != right.IsFailure() {
			return !left.IsFailure()
		}
		return left.OrderID() < right.OrderID()
	})
	return header, entries, nil
}

func validateHeader(header *Header) error {
	if header.Format != Format {
		return fmt.Errorf("unsupported cassette format %q", header.Format)
	}
	return nil
}

func validateEntry(entry Entry) error {
	if entry.IsFailure() {
		if entry.FailureID == 0 {
			return errors.New("failure record without failure_id")
		}
		if entry.Error == nil || entry.Error.Kind == "" {
			return fmt.Errorf("failure %d has no error kind", entry.FailureID)
		}
		// A failure record must not look like an interaction: it has no
		// number in the interaction sequence and no response to replay.
		if entry.ID != 0 {
			return fmt.Errorf("failure %d must not carry an interaction id", entry.FailureID)
		}
		if entry.Response.Status != 0 {
			return fmt.Errorf("failure %d must not carry a response", entry.FailureID)
		}
		// Failure records describe the request that could not be completed;
		// they are not responses and are never replayed.
		if entry.Request.Method == "" || entry.Request.URI == "" {
			return fmt.Errorf("failure %d has no request", entry.FailureID)
		}
		return validateRequestURI(entry.Request.URI, fmt.Sprintf("failure %d", entry.FailureID))
	}
	if entry.ID == 0 {
		return errors.New("invalid interaction id 0")
	}
	if entry.Request.Method == "" || entry.Request.URI == "" || entry.Response.Status < 100 || entry.Response.Status > 999 {
		return fmt.Errorf("invalid interaction %d", entry.ID)
	}
	if err := validateRequestURI(entry.Request.URI, fmt.Sprintf("interaction %d", entry.ID)); err != nil {
		return err
	}
	if _, err := entry.Request.Bytes(); err != nil {
		return fmt.Errorf("interaction %d request: %w", entry.ID, err)
	}
	if _, err := entry.Response.Bytes(); err != nil {
		return fmt.Errorf("interaction %d response: %w", entry.ID, err)
	}
	return nil
}

func validateRequestURI(uri, label string) error {
	if strings.ContainsAny(uri, " \t\r\n") {
		return fmt.Errorf("%s invalid request URI %q: whitespace is not allowed", label, uri)
	}
	if _, err := url.ParseRequestURI(uri); err != nil {
		return fmt.Errorf("%s request URI %q: %w", label, uri, err)
	}
	return nil
}
