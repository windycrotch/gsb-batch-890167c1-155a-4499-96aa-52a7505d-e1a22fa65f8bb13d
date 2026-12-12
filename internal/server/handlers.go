package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/openchami/magellan/internal/format"
	"github.com/openchami/magellan/internal/poweractions"
	magellan "github.com/openchami/magellan/pkg"
	"github.com/openchami/magellan/pkg/bmc"
)

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// handleInventory crawls one or more BMCs for Redfish inventory and returns the
// same collect-format JSON array that `magellan collect` emits, so the response
// can be piped directly into `magellan send`.
//
// Request body (any of the following):
//
//	{"bmc": "https://bmc1"}                  // a single BMC
//	{"bmcs": ["https://bmc1", "https://bmc2"]} // multiple BMCs
//	["https://bmc1", "https://bmc2"]          // a bare JSON array of BMC URLs
func (s *Server) handleInventory(w http.ResponseWriter, r *http.Request) {
	// Read the raw body so we can accept either a bare JSON array of BMC URLs
	// or an object with "bmc"/"bmcs" fields.
	raw, err := readBody(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, "could not read request body: "+err.Error())
		return
	}
	bmcURIs, err := parseInventoryTargets(raw)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(bmcURIs) == 0 {
		writeError(w, http.StatusBadRequest, "at least one BMC is required (field 'bmc', 'bmcs', or a JSON array of URLs)")
		return
	}

	// Build the asset list. Each BMC URL is parsed into the Host/Port split that
	// the collector expects.
	assets := make([]magellan.RemoteAsset, 0, len(bmcURIs))
	for _, u := range bmcURIs {
		asset, err := bmcToAsset(u)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		assets = append(assets, asset)
	}

	insecure := s.svc.Insecure || isInsecureRequest(r)
	concurrency := len(assets)
	if concurrency < 1 {
		concurrency = 1
	}
	params := &magellan.CollectParams{
		Concurrency:  concurrency,
		Insecure:     insecure,
		SecretStore:  s.svc.Secrets,
		OutputFormat: format.FORMAT_JSON,
	}
	collection, err := s.svc.Collect(assets, params)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	if collection == nil {
		collection = []map[string]any{}
	}
	// The collect-format array is written directly (not wrapped) so it matches
	// what `magellan send` accepts.
	writeJSON(w, http.StatusOK, collection)
}

// readBody reads the entire request body.
func readBody(r *http.Request) ([]byte, error) {
	defer func() { _ = r.Body.Close() }()
	return io.ReadAll(r.Body)
}

// parseInventoryTargets accepts either a bare JSON array of BMC URL strings or
// an object with "bmc" (single) and/or "bmcs" (array) fields, and returns the
// normalized list of BMC URLs.
func parseInventoryTargets(raw []byte) ([]string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, nil
	}

	// Bare JSON array of strings.
	if strings.HasPrefix(trimmed, "[") {
		var urls []string
		if err := json.Unmarshal([]byte(trimmed), &urls); err != nil {
			return nil, fmt.Errorf("invalid JSON array of BMC URLs: %v", err)
		}
		return urls, nil
	}

	// Object form.
	var obj struct {
		BMC  string   `json:"bmc"`
		BMCs []string `json:"bmcs"`
	}
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return nil, fmt.Errorf("invalid JSON body: %v", err)
	}
	urls := append([]string{}, obj.BMCs...)
	if obj.BMC != "" {
		urls = append([]string{obj.BMC}, urls...)
	}
	return urls, nil
}

// bmcToAsset parses a BMC base URL into the RemoteAsset shape the collector
// expects (Host holds scheme://host, Port holds the port).
func bmcToAsset(raw string) (magellan.RemoteAsset, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return magellan.RemoteAsset{}, fmt.Errorf("invalid BMC URL %q: %v", raw, err)
	}
	if u.Scheme == "" || u.Host == "" {
		return magellan.RemoteAsset{}, fmt.Errorf("invalid BMC URL %q: must include scheme and host", raw)
	}
	port := u.Port()
	if port == "" {
		if u.Scheme == "http" {
			port = "80"
		} else {
			port = "443"
		}
	}
	portNum, err := strconv.Atoi(port)
	if err != nil {
		return magellan.RemoteAsset{}, fmt.Errorf("invalid port in BMC URL %q: %v", raw, err)
	}
	return magellan.RemoteAsset{
		Host:        fmt.Sprintf("%s://%s", u.Scheme, u.Hostname()),
		Port:        portNum,
		Protocol:    "tcp",
		State:       true,
		Timestamp:   time.Now(),
		ServiceType: magellan.BMC,
	}, nil
}

// handlePowerState returns the power state of a ComputerSystem.
// Query: ?bmc=<url>&system=<id>.
func (s *Server) handlePowerState(w http.ResponseWriter, r *http.Request) {
	bmcURI, systemID, ok := powerTarget(w, r)
	if !ok {
		return
	}
	insecure := s.svc.Insecure || isInsecureRequest(r)
	state, err := s.svc.PowerState(r.Context(), bmcURI, systemID, insecure)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"bmc":        bmcURI,
		"system":     systemID,
		"powerState": state,
	})
}

// handleResetTypes returns the reset types a ComputerSystem advertises.
// Query: ?bmc=<url>&system=<id>.
func (s *Server) handleResetTypes(w http.ResponseWriter, r *http.Request) {
	bmcURI, systemID, ok := powerTarget(w, r)
	if !ok {
		return
	}
	insecure := s.svc.Insecure || isInsecureRequest(r)
	types, err := s.svc.ResetTypes(r.Context(), bmcURI, systemID, insecure)
	if err != nil {
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"bmc":        bmcURI,
		"system":     systemID,
		"resetTypes": types,
	})
}

// powerActionRequest is the body for POST /v1/power.
type powerActionRequest struct {
	BMC    string `json:"bmc"`
	System string `json:"system"`
	// Exactly one of Operation (vendor-neutral, with fallback/escalation) or
	// ResetType (raw Redfish token) must be set.
	Operation string `json:"operation,omitempty"`
	ResetType string `json:"resetType,omitempty"`
	// Wait confirms the operation reached its target power state (operations
	// only; not valid with a raw ResetType).
	Wait           bool `json:"wait,omitempty"`
	TimeoutSeconds int  `json:"timeoutSeconds,omitempty"`
	// OnConflict selects "queue" (default) or "reject" when another action on
	// the same BMC/system is already executing.
	OnConflict string `json:"onConflict,omitempty"`
}

// abandonGrace bounds how long an HTTP handler waits for the worker to record
// its terminal verdict after the client request ends. The worker converges
// fast (the dispatch context is cancelled), so this stays well below typical
// proxy timeouts while still letting the immediate response carry the
// final conclusion.
const abandonGrace = 2 * time.Second

// handlePowerAction records a power action under a stable request ID, executes
// it through the action manager, and returns the ID plus its current
// conclusion. The same ID can be queried later via GET
// /v1/power/actions/{id}; repeated queries always return the same terminal
// verdict.
func (s *Server) handlePowerAction(w http.ResponseWriter, r *http.Request) {
	var req powerActionRequest
	if !decodeJSON(w, r, &req) {
		return
	}
	if req.BMC == "" || req.System == "" {
		writeError(w, http.StatusBadRequest, "fields 'bmc' and 'system' are required")
		return
	}
	if (req.Operation == "") == (req.ResetType == "") {
		writeError(w, http.StatusBadRequest, "exactly one of 'operation' or 'resetType' is required")
		return
	}
	if req.ResetType != "" && req.Wait {
		writeError(w, http.StatusBadRequest, "'wait' is only supported with 'operation', not raw 'resetType'")
		return
	}
	if req.Operation != "" && !bmc.KnownOperation(bmc.Operation(req.Operation)) {
		writeError(w, http.StatusBadRequest, "unknown operation; known: "+operationsList())
		return
	}

	insecure := s.svc.Insecure || isInsecureRequest(r)
	actionReq := poweractions.Request{
		BMC:            req.BMC,
		System:         req.System,
		Operation:      req.Operation,
		ResetType:      req.ResetType,
		Wait:           req.Wait,
		Insecure:       insecure,
		Policy:         poweractions.ParseConflictPolicy(req.OnConflict),
		ConfirmTimeout: time.Duration(req.TimeoutSeconds) * time.Second,
	}

	rec, err := s.actions.Submit(actionReq)
	if err != nil {
		if errors.Is(err, poweractions.ErrShuttingDown) {
			writeError(w, http.StatusServiceUnavailable, err.Error())
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	// Follow the action until it terminates or this HTTP request ends. The
	// manager's own execution context is independent of r.Context(), so a
	// client disconnect stops the wait without killing BMC work unrecorded.
	rec, awaitErr := s.actions.Await(r.Context(), rec.ID)
	if awaitErr != nil && r.Context().Err() != nil {
		// The request was cancelled or hit the server timeout. Stop waiting and
		// let the worker converge, then report the distinguishable verdict.
		reason := poweractions.KindClientCancelled
		if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
			reason = poweractions.KindClientTimeout
		}
		s.actions.MarkAbandoned(rec.ID, reason)
		rec = s.awaitAbandoned(rec.ID)
	}

	w.Header().Set("Location", "/v1/power/actions/"+rec.ID)
	writeJSON(w, statusForRecord(rec), actionResponse(rec))
}

// awaitAbandoned gives the worker a short, request-independent window to record
// its terminal verdict after abandonment, so the immediate response is usually
// final rather than an intermediate state.
func (s *Server) awaitAbandoned(id string) *poweractions.Record {
	ctx, cancel := context.WithTimeout(context.Background(), abandonGrace)
	defer cancel()
	rec, err := s.actions.Await(ctx, id)
	if err != nil {
		// Not terminal within the grace window: return the latest state. It
		// remains queryable and will reach a terminal verdict shortly.
		rec, err = s.actions.Get(context.Background(), id)
		if err != nil {
			return &poweractions.Record{ID: id, Status: poweractions.StatusIssued,
				Kind: poweractions.KindClientCancelled, Reason: "request ended; conclusion pending"}
		}
	}
	return rec
}

// handlePowerActionGet returns the (immutable-once-terminal) conclusion of one
// action. Optional ?wait=true long-polls until termination.
func (s *Server) handlePowerActionGet(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "id")
	if id == "" {
		writeError(w, http.StatusBadRequest, "action id is required")
		return
	}

	rec, err := s.actions.Get(r.Context(), id)
	if err != nil {
		if errors.Is(err, poweractions.ErrRecordNotFound) {
			writeError(w, http.StatusNotFound, "no power action with id "+id)
			return
		}
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}

	if truthy(r.URL.Query().Get("wait")) && !rec.Status.Terminal() {
		rec, err = s.actions.Await(r.Context(), id)
		if err != nil && r.Context().Err() != nil {
			// Long-poll window elapsed: return the current state, not an error.
			rec, _ = s.actions.Get(context.Background(), id)
		}
	}
	// A successful lookup is always 200; the action's own conclusion lives in
	// the body's status/kind fields so terminal verdicts remain stable and
	// cache-friendly regardless of which conclusion was reached.
	writeJSON(w, http.StatusOK, actionResponse(rec))
}

// handlePowerActionList returns recent action records, newest first. Reads do
// not create records, so repeated queries never grow the history.
func (s *Server) handlePowerActionList(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	recs, err := s.actions.List(r.Context(), limit)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	responses := make([]map[string]any, 0, len(recs))
	for _, rec := range recs {
		responses = append(responses, actionResponse(rec))
	}
	writeJSON(w, http.StatusOK, map[string]any{"actions": responses})
}

// actionResponse renders one record as the stable public JSON shape.
func actionResponse(rec *poweractions.Record) map[string]any {
	resp := map[string]any{
		"id":        rec.ID,
		"bmc":       rec.BMC,
		"system":    rec.System,
		"status":    string(rec.Status),
		"terminal":  rec.Status.Terminal(),
		"createdAt": rec.CreatedAt.UTC().Format(time.RFC3339Nano),
		"updatedAt": rec.UpdatedAt.UTC().Format(time.RFC3339Nano),
	}
	if rec.Operation != "" {
		resp["operation"] = rec.Operation
	}
	if rec.ResetType != "" {
		resp["resetType"] = rec.ResetType
	}
	if rec.Wait {
		resp["wait"] = true
	}
	if rec.Kind != "" {
		resp["kind"] = rec.Kind
	}
	if rec.Reason != "" {
		resp["reason"] = rec.Reason
	}
	if rec.FinalState != "" {
		resp["finalState"] = rec.FinalState
	}
	if rec.Escalated {
		resp["escalated"] = true
		resp["escalatedTo"] = rec.EscalatedTo
	}
	if rec.DispatchedAt != nil {
		resp["dispatchedAt"] = rec.DispatchedAt.UTC().Format(time.RFC3339Nano)
	}
	if rec.TerminalAt != nil {
		resp["terminalAt"] = rec.TerminalAt.UTC().Format(time.RFC3339Nano)
	}
	return resp
}

// statusForRecord maps an action record to an HTTP status code. Terminal
// conclusions are always retrievable with 200 on GET; the codes below apply to
// the POST response and long-polled GETs.
func statusForRecord(rec *poweractions.Record) int {
	switch rec.Status {
	case poweractions.StatusConfirmed:
		return http.StatusOK
	case poweractions.StatusQueued, poweractions.StatusRunning, poweractions.StatusIssued:
		return http.StatusAccepted
	case poweractions.StatusRejected:
		switch rec.Kind {
		case poweractions.KindConflict:
			return http.StatusConflict
		case poweractions.KindUnsupported:
			return http.StatusUnprocessableEntity
		default:
			return http.StatusBadGateway
		}
	case poweractions.StatusCancelled:
		// 499 is the conventional "client closed request" code; the canonical
		// distinction lives in the body's kind field regardless of proxy support.
		return 499
	case poweractions.StatusNotExecuted:
		return http.StatusServiceUnavailable
	default:
		return http.StatusAccepted
	}
}

// powerTarget extracts and validates the bmc/system query parameters shared by
// the power read endpoints.
func powerTarget(w http.ResponseWriter, r *http.Request) (bmcURI, systemID string, ok bool) {
	bmcURI = r.URL.Query().Get("bmc")
	systemID = r.URL.Query().Get("system")
	if bmcURI == "" || systemID == "" {
		writeError(w, http.StatusBadRequest, "query parameters 'bmc' and 'system' are required")
		return "", "", false
	}
	return bmcURI, systemID, true
}

// isInsecureRequest checks for insecure override in query param or header.
// Query: ?insecure=true (case-insensitive). Header: X-Magellan-Insecure with
// truthy values (true, 1, t, yes, on), case-insensitive.
func isInsecureRequest(r *http.Request) bool {
	q := r.URL.Query().Get("insecure")
	if truthy(q) {
		return true
	}
	if h := r.Header.Get("X-Magellan-Insecure"); truthy(h) {
		return true
	}
	return false
}

func truthy(v string) bool {
	if v == "" {
		return false
	}
	switch strings.ToLower(v) {
	case "true", "1", "t", "yes", "y", "on":
		return true
	default:
		return false
	}
}

func operationsList() string {
	ops := bmc.Operations()
	parts := make([]string, len(ops))
	for i, op := range ops {
		parts[i] = string(op)
	}
	return joinComma(parts)
}

func joinComma(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += ", "
		}
		out += p
	}
	return out
}

// decodeJSON decodes a JSON request body, writing a 400 on failure. It rejects
// unknown fields so malformed requests fail loudly rather than silently.
func decodeJSON(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}
