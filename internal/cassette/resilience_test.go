package cassette

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func newTestRecorder(t *testing.T, path string) *Recorder {
	t.Helper()
	recorder, err := NewRecorder(path, Header{Format: Format, CreatedAt: time.Now().UTC().Format(time.RFC3339), Target: "https://example.com"}, false, false)
	if err != nil {
		t.Fatal(err)
	}
	return recorder
}

func successEntry(uri string) Entry {
	return Entry{Request: Request{Method: "GET", URI: uri}, Response: Response{Status: 200, Body: uri, BodyEncoding: "utf8"}}
}

func failureEntry(uri, kind string) Entry {
	return Entry{
		Outcome: OutcomeFailure,
		Request: Request{Method: "GET", URI: uri},
		Error:   &Failure{Kind: kind, Detail: "simulated"},
	}
}

func TestFailureRecordsDoNotConsumeInteractionNumbers(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resilient.jsonl")
	recorder := newTestRecorder(t, path)
	first, err := recorder.Append(successEntry("/one"))
	if err != nil || first != 1 {
		t.Fatalf("first interaction id = %d, %v", first, err)
	}
	failureID, err := recorder.AppendFailure(failureEntry("/timed-out", FailureUpstreamTimeout))
	if err != nil || failureID != 1 {
		t.Fatalf("failure id = %d, %v", failureID, err)
	}
	second, err := recorder.Append(successEntry("/two"))
	if err != nil || second != 2 {
		t.Fatalf("second interaction id = %d, %v (failure must not consume an interaction number)", second, err)
	}
	if err := recorder.Close(); err != nil {
		t.Fatal(err)
	}

	header, entries, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if header.Format != Format {
		t.Fatalf("header format %q", header.Format)
	}
	interactions, failures := InteractionCounts(entries)
	if interactions != 2 || failures != 1 {
		t.Fatalf("counts = %d interactions, %d failures", interactions, failures)
	}
	if got := Interactions(entries); len(got) != 2 || got[0].ID != 1 || got[1].ID != 2 {
		t.Fatalf("interaction numbering is not contiguous: %+v", got)
	}
	failed := Failures(entries)[0]
	if failed.FailureID != 1 || failed.Error.Kind != FailureUpstreamTimeout || failed.Request.URI != "/timed-out" {
		t.Fatalf("failure record lost its traceability: %+v", failed)
	}
	// A failure record must never present a response.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n")[1:] {
		var object map[string]any
		if err := json.Unmarshal([]byte(line), &object); err != nil {
			t.Fatalf("cassette line is not valid JSON: %v", err)
		}
		if object["outcome"] != OutcomeFailure {
			continue
		}
		found = true
		if _, ok := object["response"]; ok {
			t.Fatalf("failure record carries a response: %s", line)
		}
		if _, ok := object["id"]; ok {
			t.Fatalf("failure record carries an interaction id: %s", line)
		}
	}
	if !found {
		t.Fatal("failure record was not written to the cassette")
	}
}

func TestResumeContinuesNumberingAndRepairsTruncatedTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "resume.jsonl")
	recorder := newTestRecorder(t, path)
	for index := 0; index < 3; index++ {
		if _, err := recorder.Append(successEntry("/item")); err != nil {
			t.Fatal(err)
		}
	}
	if err := recorder.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a writer killed mid-line: append a partial record.
	partial := []byte(`{"id":99,"request":{"method":"GET","URI":"/half`)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.Write(partial); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}

	// Reading before resuming must already be possible and must not be poisoned
	// by the trailing fragment.
	_, entries, err := Load(path)
	if err != nil {
		t.Fatalf("load after interrupted write: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("recovered %d interactions, want 3", len(entries))
	}

	resumed, err := ResumeRecorder(path, Header{Format: Format}, false)
	if err != nil {
		t.Fatalf("resume: %v", err)
	}
	if got := resumed.NextID(); got != 4 {
		t.Fatalf("resume starts at %d, want 4", got)
	}
	for index := 0; index < 2; index++ {
		id, err := resumed.Append(successEntry("/more"))
		if err != nil {
			t.Fatal(err)
		}
		if want := uint64(4 + index); id != want {
			t.Fatalf("resumed interaction id = %d, want %d", id, want)
		}
	}
	failureID, err := resumed.AppendFailure(failureEntry("/retry", FailureUpstreamError))
	if err != nil || failureID != 1 {
		t.Fatalf("resumed failure id = %d, %v", failureID, err)
	}
	if err := resumed.Close(); err != nil {
		t.Fatal(err)
	}

	_, entries, err = Load(path)
	if err != nil {
		t.Fatal(err)
	}
	interactions, failures := InteractionCounts(entries)
	if interactions != 5 || failures != 1 {
		t.Fatalf("after resume: %d interactions, %d failures", interactions, failures)
	}
	for index, entry := range Interactions(entries) {
		if want := uint64(index + 1); entry.ID != want {
			t.Fatalf("interaction %d has id %d; numbering has a gap or reuse", index, entry.ID)
		}
	}
}

func TestResumeRejectsMalformedCompleteRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "broken.jsonl")
	recorder := newTestRecorder(t, path)
	if _, err := recorder.Append(successEntry("/ok")); err != nil {
		t.Fatal(err)
	}
	if err := recorder.Close(); err != nil {
		t.Fatal(err)
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	// A complete line that is not a valid record must fail loudly instead of
	// silently shifting numbering.
	if _, err := file.WriteString("{not json}\n"); err != nil {
		t.Fatal(err)
	}
	file.Close()
	if _, err := ResumeRecorder(path, Header{Format: Format}, false); err == nil {
		t.Fatal("resume accepted a malformed record")
	}
}

func TestLoadRejectsDuplicateAndMissingIds(t *testing.T) {
	for name, lines := range map[string]string{
		"duplicate": `{"format":"equal/v1","created_at":"x"}` + "\n" +
			`{"id":1,"request":{"method":"GET","uri":"/a"},"response":{"status":200}}` + "\n" +
			`{"id":1,"request":{"method":"GET","uri":"/b"},"response":{"status":200}}` + "\n",
		"zero": `{"format":"equal/v1","created_at":"x"}` + "\n" +
			`{"id":0,"request":{"method":"GET","uri":"/a"},"response":{"status":200}}` + "\n",
		"failure-without-error": `{"format":"equal/v1","created_at":"x"}` + "\n" +
			`{"outcome":"failure","failure_id":1,"request":{"method":"GET","uri":"/a"}}` + "\n",
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "cassette.jsonl")
			if err := os.WriteFile(path, []byte(lines), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, _, err := Load(path); err == nil {
				t.Fatal("invalid cassette was accepted")
			}
		})
	}
}

func TestFailureRecordsSurviveRedactionAndJSONRoundTrip(t *testing.T) {
	entry := Entry{
		Outcome: OutcomeFailure,
		Request: Request{Method: "POST", URI: "/login", Headers: http.Header{"Authorization": {"secret"}}},
		Error:   &Failure{Kind: FailureUpstreamTimeout, Detail: "deadline exceeded"},
	}
	RedactRequest(&entry.Request, DefaultRedactions)
	if entry.Request.Headers.Get("Authorization") != Redacted {
		t.Fatal("failure record was not redacted")
	}
	encoded, err := json.Marshal(entry)
	if err != nil {
		t.Fatal(err)
	}
	var decoded Entry
	if err := json.Unmarshal(encoded, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.IsFailure() || decoded.FailureID != 0 || decoded.Error.Kind != FailureUpstreamTimeout {
		t.Fatalf("round trip changed the failure record: %+v", decoded)
	}
}
