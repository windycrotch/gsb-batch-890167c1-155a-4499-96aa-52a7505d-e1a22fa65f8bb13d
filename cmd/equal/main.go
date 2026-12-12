package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Balanov/equal/internal/cassette"
	"github.com/Balanov/equal/internal/lab"
)

var Version = "0.2.1"

type stringsFlag []string

func (s *stringsFlag) String() string { return strings.Join(*s, ",") }
func (s *stringsFlag) Set(value string) error {
	*s = append(*s, value)
	return nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "--version" || args[0] == "version") {
		fmt.Fprintf(stdout, "EQUAL %s\n", Version)
		return 0
	}
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	var err error
	incompatible := false
	switch args[0] {
	case "record":
		err = runRecord(ctx, args[1:], stderr)
	case "replay":
		err = runReplay(ctx, args[1:], stderr)
	case "verify":
		incompatible, err = runVerify(args[1:], stdout)
	case "inspect":
		err = runInspect(args[1:], stdout)
	case "export":
		err = runExport(args[1:], stdout)
	case "help", "--help", "-h":
		usage(stdout)
		return 0
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		usage(stderr)
		return 2
	}
	if err == nil {
		return 0
	}
	if incompatible {
		return 3
	}
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	fmt.Fprintln(stderr, "equal:", err)
	return 1
}

func usage(writer io.Writer) {
	fmt.Fprintln(writer, `EQUAL — turn real API traffic into a local sandbox and OpenAPI.

Usage:
  equal record --target URL --cassette FILE [--listen ADDR]   (existing cassette is resumed)
  equal replay --cassette FILE [--listen ADDR] [--strict]
  equal export --cassette FILE [--out openapi.json]
  equal verify --target URL --cassette FILE [--json REPORT]
  equal inspect --cassette FILE [--json]
  equal --version

Defaults: listen 127.0.0.1:8080, max body 16 MiB.
Replay terminal states: 404 no_matching_interaction, 429 quota_exhausted.
Exit codes: 0 success, 1 runtime error, 2 usage, 3 incompatible.`)
}

func newFlags(name string, stderr io.Writer) *flag.FlagSet {
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(stderr)
	return flags
}

// openCassette creates a new cassette, resumes an existing one, or replaces it
// when overwrite is set. Resuming keeps numbering contiguous and repairs a
// final line truncated by an interrupted writer.
func openCassette(path string, header cassette.Header, overwrite, fsync bool, stderr io.Writer) (*cassette.Recorder, bool, error) {
	if overwrite {
		recorder, err := cassette.NewRecorder(path, header, true, fsync)
		return recorder, false, err
	}
	if info, err := cassette.ScanResume(path); err == nil {
		if info.Target != "" && header.Target != "" && info.Target != header.Target {
			fmt.Fprintf(stderr, "warning: resuming a cassette recorded against %s with target %s\n", info.Target, header.Target)
		}
		recorder, err := cassette.ResumeScanned(path, header, info, fsync)
		return recorder, true, err
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, false, err
	}
	recorder, err := cassette.NewRecorder(path, header, false, fsync)
	return recorder, false, err
}

func runRecord(ctx context.Context, args []string, stderr io.Writer) error {
	flags := newFlags("record", stderr)
	listen := flags.String("listen", "127.0.0.1:8080", "listen address")
	targetRaw := flags.String("target", "", "upstream base URL")
	path := flags.String("cassette", "", "output JSONL cassette")
	maxBody := flags.Int64("max-body", lab.DefaultMaxBody, "maximum body size in bytes")
	timeout := flags.Duration("timeout", 30*time.Second, "upstream request timeout")
	overwrite := flags.Bool("overwrite", false, "replace an existing cassette instead of resuming it")
	fsync := flags.Bool("fsync", false, "fsync every recorded interaction")
	noRedact := flags.Bool("no-redact", false, "disable built-in secret redaction")
	var extraRedactions stringsFlag
	flags.Var(&extraRedactions, "redact", "additional header, query, or JSON field name")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *targetRaw == "" || *path == "" {
		return errors.New("record requires --target and --cassette and accepts no positional arguments")
	}
	if *maxBody <= 0 || *timeout <= 0 {
		return errors.New("--max-body and --timeout must be positive")
	}
	target, err := lab.ParseTarget(*targetRaw)
	if err != nil {
		return err
	}
	redactions := []string{}
	if !*noRedact {
		redactions = append(redactions, cassette.DefaultRedactions...)
	}
	redactions = cassette.NormalizedNames(append(redactions, extraRedactions...))
	header := cassette.Header{Format: cassette.Format, CreatedAt: time.Now().UTC().Format(time.RFC3339), Target: target.String(), Redactions: redactions}
	recorder, resumed, err := openCassette(*path, header, *overwrite, *fsync, stderr)
	if err != nil {
		return err
	}
	defer recorder.Close()
	if resumed {
		fmt.Fprintf(stderr, "resuming cassette %s at interaction %d\n", *path, recorder.NextID())
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	fmt.Fprintf(stderr, "EQUAL record %s → %s\nlistening on http://%s\ncassette %s\n", listener.Addr(), target, listener.Addr(), *path)
	handler := lab.NewRecord(lab.RecordOptions{Target: target, Cassette: recorder, Redactions: redactions, Client: lab.HTTPClient(*timeout), MaxBody: *maxBody, Logf: func(format string, args ...any) { fmt.Fprintf(stderr, format+"\n", args...) }})
	return lab.Serve(ctx, listener, handler)
}

func runReplay(ctx context.Context, args []string, stderr io.Writer) error {
	flags := newFlags("replay", stderr)
	listen := flags.String("listen", "127.0.0.1:8080", "listen address")
	path := flags.String("cassette", "", "input JSONL cassette")
	strict := flags.Bool("strict", false, "require the exact global interaction order")
	maxBody := flags.Int64("max-body", lab.DefaultMaxBody, "maximum body size in bytes")
	var matchHeaders stringsFlag
	flags.Var(&matchHeaders, "match-header", "request header included in matching")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *path == "" {
		return errors.New("replay requires --cassette and accepts no positional arguments")
	}
	if *maxBody <= 0 {
		return errors.New("--max-body must be positive")
	}
	header, entries, err := cassette.Load(*path)
	if err != nil {
		return err
	}
	interactions, failures := cassette.InteractionCounts(entries)
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	fmt.Fprintf(stderr, "EQUAL replay %d interactions from %s (%d recorded failures excluded)\nlistening on http://%s\nupstream network: disabled\n", interactions, *path, failures, listener.Addr())
	handler := lab.NewReplay(header, entries, *strict, cassette.NormalizedNames(matchHeaders), *maxBody)
	return lab.Serve(ctx, listener, handler)
}

func runVerify(args []string, stdout io.Writer) (bool, error) {
	flags := newFlags("verify", stdout)
	targetRaw := flags.String("target", "", "candidate base URL")
	path := flags.String("cassette", "", "input JSONL cassette")
	reportPath := flags.String("json", "", "write a machine-readable JSON report")
	maxBody := flags.Int64("max-body", lab.DefaultMaxBody, "maximum body size in bytes")
	timeout := flags.Duration("timeout", 30*time.Second, "candidate request timeout")
	var ignoreJSON, compareHeaders, rawHeaders stringsFlag
	flags.Var(&ignoreJSON, "ignore-json", "JSON Pointer to ignore; * matches one segment")
	flags.Var(&compareHeaders, "compare-header", "response header to compare; repeatable")
	flags.Var(&rawHeaders, "header", "candidate request header 'Name: value'")
	if err := flags.Parse(args); err != nil {
		return false, err
	}
	if flags.NArg() != 0 || *targetRaw == "" || *path == "" {
		return false, errors.New("verify requires --target and --cassette and accepts no positional arguments")
	}
	if *maxBody <= 0 || *timeout <= 0 {
		return false, errors.New("--max-body and --timeout must be positive")
	}
	target, err := lab.ParseTarget(*targetRaw)
	if err != nil {
		return false, err
	}
	headers, err := parseHeaders(rawHeaders)
	if err != nil {
		return false, err
	}
	header, entries, err := cassette.Load(*path)
	if err != nil {
		return false, err
	}
	// Verification exercises a candidate with recorded requests. Interrupted
	// attempts have no response to compare against, so only completed
	// interactions are sent.
	report, err := lab.Verify(header, cassette.Interactions(entries), lab.VerifyOptions{
		Target: target, Client: lab.HTTPClient(*timeout), MaxBody: *maxBody,
		Headers: headers, IgnoreJSON: ignoreJSON, CompareHeaders: compareHeaders,
	})
	if err != nil {
		return false, err
	}
	for _, result := range report.Results {
		for _, difference := range result.Differences {
			fmt.Fprintf(stdout, "FAIL #%d %s %s\n  %s\n  expected: %s\n  actual:   %s\n", result.ID, result.Method, result.URI, difference.Field, difference.Expected, difference.Actual)
		}
	}
	fmt.Fprintf(stdout, "EQUAL verify: %d/%d compatible · %d failed\n", report.Passed, report.Total, report.Failed)
	if *reportPath != "" {
		file, err := os.OpenFile(*reportPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			return false, err
		}
		encoder := json.NewEncoder(file)
		encoder.SetIndent("", "  ")
		encoder.SetEscapeHTML(false)
		err = encoder.Encode(report)
		closeErr := file.Close()
		if err != nil {
			return false, err
		}
		if closeErr != nil {
			return false, closeErr
		}
	}
	return report.Failed > 0, report.Error()
}

func runInspect(args []string, stdout io.Writer) error {
	flags := newFlags("inspect", stdout)
	path := flags.String("cassette", "", "input JSONL cassette")
	asJSON := flags.Bool("json", false, "emit JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *path == "" {
		return errors.New("inspect requires --cassette and accepts no positional arguments")
	}
	header, entries, err := cassette.Load(*path)
	if err != nil {
		return err
	}
	interactions, failures := cassette.InteractionCounts(entries)
	if *asJSON {
		failureRecords := make([]map[string]any, 0, failures)
		for _, entry := range cassette.Failures(entries) {
			failureRecords = append(failureRecords, map[string]any{
				"failure_id": entry.FailureID, "kind": entry.Error.Kind,
				"method": entry.Request.Method, "uri": entry.Request.URI, "detail": entry.Error.Detail,
			})
		}
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		return encoder.Encode(map[string]any{"header": header, "interactions": interactions, "failures": failures, "failure_records": failureRecords})
	}
	fmt.Fprintf(stdout, "format:       %s\ncreated_at:   %s\ntarget:       %s\ninteractions: %d\nfailures:     %d\nredactions:   %s\n", header.Format, header.CreatedAt, header.Target, interactions, failures, strings.Join(header.Redactions, ", "))
	for _, entry := range cassette.Interactions(entries) {
		fmt.Fprintf(stdout, "#%d %s %s → %d\n", entry.ID, entry.Request.Method, entry.Request.URI, entry.Response.Status)
	}
	for _, entry := range cassette.Failures(entries) {
		fmt.Fprintf(stdout, "!%d %s %s → %s: %s\n", entry.FailureID, entry.Request.Method, entry.Request.URI, entry.Error.Kind, entry.Error.Detail)
	}
	return nil
}

func runExport(args []string, stdout io.Writer) error {
	flags := newFlags("export", stdout)
	path := flags.String("cassette", "", "input JSONL cassette")
	output := flags.String("out", "", "output OpenAPI JSON file; stdout when omitted")
	title := flags.String("title", "Observed API", "OpenAPI document title")
	version := flags.String("api-version", "0.1.0", "API version recorded in the document")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *path == "" {
		return errors.New("export requires --cassette and accepts no positional arguments")
	}
	header, entries, err := cassette.Load(*path)
	if err != nil {
		return err
	}
	// Only completed exchanges describe the API; interrupted attempts do not.
	document := cassette.OpenAPI(header, cassette.Interactions(entries), *title, *version)
	writer := stdout
	if *output != "" {
		file, err := os.OpenFile(*output, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return fmt.Errorf("create OpenAPI output: %w", err)
		}
		writer = file
		defer func() { _ = file.Close() }()
	}
	encoder := json.NewEncoder(writer)
	encoder.SetIndent("", "  ")
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(document); err != nil {
		return fmt.Errorf("write OpenAPI document: %w", err)
	}
	return nil
}

func parseHeaders(values []string) (http.Header, error) {
	headers := make(http.Header)
	for _, value := range values {
		name, content, ok := strings.Cut(value, ":")
		name = strings.TrimSpace(name)
		if !ok || name == "" {
			return nil, fmt.Errorf("invalid --header %q; expected 'Name: value'", value)
		}
		headers.Add(name, strings.TrimSpace(content))
	}
	return headers, nil
}
