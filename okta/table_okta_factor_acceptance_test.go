package okta

// Executable acceptance suite for the okta_factor contract. The four tests
// whose names match the workbench post-run probe commands are:
//
//	TestFactorListSingleUser     (A1: single-value user_id filter, ownership,
//	                             unknown factor type preservation, missing profile)
//	TestFactorListPaging         (A2: 500 factors / 200 per page, no loss/dup)
//	TestFactorCancelRecovery     (A5: cancellation releases the session and the
//	                             next query rebuilds it)
//	TestFactorListLatency        (A7: P95 <= 800ms, P99 <= 1500ms)
//
// Additional tests cover the list-qualifier variant (A1), unknown-user empty
// set (A4), concurrent identical queries (A6), 429 retry exhaustion with
// session eviction (A8), the qualifier extraction and the 2s cache release.
//
// Every E2E test drives the REAL plugin entry point (plugin.Server + the
// in-process local plugin stream) against a loopback httptest Okta fixture, so
// the production table definition, qual mapping, transforms, streaming and
// connection cache are all exercised rather than a same-package double.

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/turbot/steampipe-plugin-sdk/v6/anywhere"
	"github.com/turbot/steampipe-plugin-sdk/v6/connection"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// ---------------------------------------------------------------------------
// Fake Okta server
// ---------------------------------------------------------------------------

type accUser struct {
	ID    string
	Login string
}

type accFactor struct {
	ID         string
	FactorType string
	Provider   string
	Status     string
	Created    string
	HasProfile bool
	Profile    interface{}
}

func (f accFactor) toMap() map[string]interface{} {
	m := map[string]interface{}{
		"id":         f.ID,
		"factorType": f.FactorType,
		"provider":   f.Provider,
		"status":     f.Status,
	}
	// Omit optional timestamps when unset: an explicit empty string is not a
	// valid RFC3339 time and would make the strict SDK decoder reject the row.
	if f.Created != "" {
		m["created"] = f.Created
	}
	if f.HasProfile {
		m["profile"] = f.Profile
	}
	return m
}

func accGenerateFactors(userID string, n int) []accFactor {
	out := make([]accFactor, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, accFactor{
			ID:         fmt.Sprintf("%s-f%04d", userID, i),
			FactorType: "push",
			Provider:   "OKTA",
			Status:     "ACTIVE",
			Created:    "2024-01-02T03:04:05.000Z",
			HasProfile: true,
			Profile:    map[string]interface{}{"deviceType": "SmartPhone_IPhone"},
		})
	}
	return out
}

type accFakeOkta struct {
	server *httptest.Server

	mu            sync.Mutex
	users         []accUser
	factorsByUser map[string][]accFactor
	pageSize      int
	rate429       map[string]int // key userID#pageIdx -> number of 429s still to serve
	pageAttempts  map[string]int // key userID#offset -> requests received
	blocking      bool
	blockStarted  chan struct{}
	blockOnce     sync.Once
	blockRelease  chan struct{}

	userListCalls  atomic.Int64
	userGetCalls   atomic.Int64
	factorReqCalls atomic.Int64
}

func newAccFakeOkta() *accFakeOkta {
	return &accFakeOkta{
		factorsByUser: map[string][]accFactor{},
		pageSize:      200,
		rate429:       map[string]int{},
		pageAttempts:  map[string]int{},
		blockStarted:  make(chan struct{}),
		blockRelease:  make(chan struct{}),
	}
}

func (f *accFakeOkta) enableBlock() {
	f.mu.Lock()
	f.blocking = true
	f.mu.Unlock()
}

func (f *accFakeOkta) disableBlock() {
	f.mu.Lock()
	f.blocking = false
	f.mu.Unlock()
	select {
	case <-f.blockRelease:
	default:
		close(f.blockRelease)
	}
}

func accWriteJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func accWriteOktaError(w http.ResponseWriter, status int, code, summary string) {
	accWriteJSON(w, status, map[string]interface{}{
		"errorCode":    code,
		"errorSummary": summary,
		"errorId":      "acc-error-id",
		"errorLink":    "acc-error-link",
	})
}

func (f *accFakeOkta) handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/api/v1/users", func(w http.ResponseWriter, r *http.Request) {
		f.userListCalls.Add(1)
		f.serveUsersPage(w, r)
	})

	mux.HandleFunc("/api/v1/users/", func(w http.ResponseWriter, r *http.Request) {
		rest := strings.TrimPrefix(r.URL.Path, "/api/v1/users/")
		parts := strings.Split(strings.Trim(rest, "/"), "/")
		userID := parts[0]
		if userID == "" {
			accWriteOktaError(w, http.StatusNotFound, "E0000007", "Not found")
			return
		}

		// /api/v1/users/{id}
		if len(parts) == 1 {
			f.userGetCalls.Add(1)
			f.mu.Lock()
			var found *accUser
			for i := range f.users {
				if f.users[i].ID == userID {
					u := f.users[i]
					found = &u
					break
				}
			}
			f.mu.Unlock()
			if found == nil {
				accWriteOktaError(w, http.StatusNotFound, "E0000007", "Not found: Resource not found: "+userID+" (User)")
				return
			}
			accWriteJSON(w, http.StatusOK, map[string]interface{}{
				"id":      found.ID,
				"status":  "ACTIVE",
				"profile": map[string]interface{}{"login": found.Login, "email": found.Login},
			})
			return
		}

		if parts[1] != "factors" {
			accWriteOktaError(w, http.StatusNotFound, "E0000007", "Not found")
			return
		}

		// /api/v1/users/{id}/factors/{factorID}
		if len(parts) == 3 {
			f.factorReqCalls.Add(1)
			factorID := parts[2]
			f.mu.Lock()
			var rec *accFactor
			for i := range f.factorsByUser[userID] {
				if f.factorsByUser[userID][i].ID == factorID {
					rc := f.factorsByUser[userID][i]
					rec = &rc
					break
				}
			}
			f.mu.Unlock()
			if rec == nil {
				accWriteOktaError(w, http.StatusNotFound, "E0000007", "Not found: Invalid Factor")
				return
			}
			accWriteJSON(w, http.StatusOK, rec.toMap())
			return
		}

		// /api/v1/users/{id}/factors (list, paged)
		f.factorReqCalls.Add(1)

		f.mu.Lock()
		_, userExists := f.factorsByUser[userID]
		if !userExists {
			for i := range f.users {
				if f.users[i].ID == userID {
					userExists = true
					break
				}
			}
		}
		blocking := f.blocking
		f.mu.Unlock()

		// Real Okta returns 404 for the factors of an unknown user; the plugin
		// must turn that into an empty result rather than an error.
		if !userExists {
			accWriteOktaError(w, http.StatusNotFound, "E0000007", "Not found: Resource not found: "+userID+" (User)")
			return
		}

		if blocking {
			f.blockOnce.Do(func() { close(f.blockStarted) })
			select {
			case <-r.Context().Done():
				return
			case <-f.blockRelease:
			}
		}

		f.serveFactorsPage(w, r, userID)
	})

	return mux
}

func accOffset(r *http.Request) int {
	after := r.URL.Query().Get("after")
	if after == "" {
		return 0
	}
	n, err := strconv.Atoi(after)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

func (f *accFakeOkta) serveUsersPage(w http.ResponseWriter, r *http.Request) {
	pageSize := f.pageSize
	if pageSize <= 0 {
		pageSize = 200
	}
	start := accOffset(r)

	f.mu.Lock()
	all := make([]map[string]interface{}, 0, len(f.users))
	for _, u := range f.users {
		all = append(all, map[string]interface{}{
			"id":      u.ID,
			"status":  "ACTIVE",
			"profile": map[string]interface{}{"login": u.Login, "email": u.Login},
		})
	}
	f.mu.Unlock()

	if start > len(all) {
		start = len(all)
	}
	end := start + pageSize
	if end > len(all) {
		end = len(all)
	}
	if end < len(all) {
		w.Header().Add("Link", fmt.Sprintf(`</api/v1/users?after=%d&limit=%d>; rel="next"`, end, pageSize))
	}
	accWriteJSON(w, http.StatusOK, all[start:end])
}

func (f *accFakeOkta) serveFactorsPage(w http.ResponseWriter, r *http.Request, userID string) {
	pageSize := f.pageSize
	if pageSize <= 0 {
		pageSize = 200
	}
	start := accOffset(r)
	pageIdx := start / pageSize

	attemptKey := userID + "#" + strconv.Itoa(start)
	f.mu.Lock()
	f.pageAttempts[attemptKey]++
	rateKey := fmt.Sprintf("%s#%d", userID, pageIdx)
	remaining := f.rate429[rateKey]
	if remaining > 0 {
		f.rate429[rateKey] = remaining - 1
	}
	factors := append([]accFactor(nil), f.factorsByUser[userID]...)
	f.mu.Unlock()

	if remaining > 0 {
		// The Okta SDK derives its backoff from Date + X-Rate-Limit-Reset;
		// the configured small MaxBackoff caps the wait.
		w.Header().Set("Date", time.Now().UTC().Format(http.TimeFormat))
		w.Header().Set("X-Rate-Limit-Reset", strconv.FormatInt(time.Now().Add(time.Second).Unix(), 10))
		accWriteOktaError(w, http.StatusTooManyRequests, "E0000047", "Too many requests")
		return
	}

	if start > len(factors) {
		start = len(factors)
	}
	end := start + pageSize
	if end > len(factors) {
		end = len(factors)
	}
	if end < len(factors) {
		w.Header().Add("Link", fmt.Sprintf(`</api/v1/users/%s/factors?after=%d&limit=%d>; rel="next"`, userID, end, pageSize))
	}
	page := make([]map[string]interface{}, 0, end-start)
	for _, rec := range factors[start:end] {
		page = append(page, rec.toMap())
	}
	accWriteJSON(w, http.StatusOK, page)
}

// ---------------------------------------------------------------------------
// Plugin harness (real PluginServer + in-process local stream)
// ---------------------------------------------------------------------------

type accHarness struct {
	t       *testing.T
	fake    *accFakeOkta
	server  *httptest.Server
	ps      *grpc.PluginServer
	callSeq atomic.Int64
}

func newAccHarness(t *testing.T, fake *accFakeOkta) *accHarness {
	t.Helper()
	t.Setenv("OKTA_TESTING_DISABLE_HTTPS_CHECK", "true")

	srv := httptest.NewServer(fake.handler())
	t.Cleanup(srv.Close)
	fake.server = srv

	config := fmt.Sprintf("domain = %q\ntoken = \"acc-token\"\n", srv.URL)
	ps := plugin.Server(&plugin.ServeOpts{PluginFunc: Plugin})

	resp, err := ps.SetAllConnectionConfigs(&proto.SetAllConnectionConfigsRequest{
		Configs: []*proto.ConnectionConfig{{
			Connection: "acc",
			Plugin:     pluginName,
			Config:     config,
		}},
		MaxCacheSizeMb: 100,
	})
	if err != nil {
		t.Fatalf("SetAllConnectionConfigs: %v", err)
	}
	if len(resp.GetFailedConnections()) > 0 {
		t.Fatalf("connection config failed: %v", resp.GetFailedConnections())
	}

	return &accHarness{t: t, fake: fake, server: srv, ps: ps}
}

// execute runs one okta_factor query and returns the streamed rows as
// column-name -> decoded value maps.
func (h *accHarness) execute(ctx context.Context, quals map[string]*proto.Quals) ([]map[string]interface{}, error) {
	cols := []string{"id", "user_id", "user_name", "factor_type", "provider", "status", "profile"}
	req := &proto.ExecuteRequest{
		Table:        "okta_factor",
		CallId:       fmt.Sprintf("acc-call-%d", h.callSeq.Add(1)),
		QueryContext: &proto.QueryContext{Columns: cols, Quals: quals},
		Connection:   "acc",
		ExecuteConnectionData: map[string]*proto.ExecuteConnectionData{
			"acc": {CacheEnabled: false},
		},
	}

	stream := anywhere.NewLocalPluginStream(ctx)
	h.ps.CallExecuteAsync(req, stream)

	var rows []map[string]interface{}
	for {
		resp, err := stream.Recv()
		if err != nil {
			return rows, err
		}
		if resp == nil {
			return rows, nil
		}
		if resp.Row == nil {
			continue
		}
		row := make(map[string]interface{}, len(resp.Row.Columns))
		for name, col := range resp.Row.Columns {
			row[name] = accColumnValue(col)
		}
		rows = append(rows, row)
	}
}

func accColumnValue(col *proto.Column) interface{} {
	if col == nil {
		return nil
	}
	switch v := col.Value.(type) {
	case *proto.Column_StringValue:
		return v.StringValue
	case *proto.Column_IntValue:
		return v.IntValue
	case *proto.Column_DoubleValue:
		return v.DoubleValue
	case *proto.Column_BoolValue:
		return v.BoolValue
	case *proto.Column_JsonValue:
		var out interface{}
		_ = json.Unmarshal(v.JsonValue, &out)
		return out
	case *proto.Column_TimestampValue:
		return v.TimestampValue.AsTime()
	default:
		return nil
	}
}

func accEqQual(column, value string) map[string]*proto.Quals {
	return map[string]*proto.Quals{
		column: {Quals: []*proto.Qual{{
			FieldName: column,
			Operator:  &proto.Qual_StringValue{StringValue: "="},
			Value:     &proto.QualValue{Value: &proto.QualValue_StringValue{StringValue: value}},
		}}},
	}
}

func accInQual(column string, values ...string) map[string]*proto.Quals {
	qvs := make([]*proto.QualValue, 0, len(values))
	for _, v := range values {
		qvs = append(qvs, &proto.QualValue{Value: &proto.QualValue_StringValue{StringValue: v}})
	}
	return map[string]*proto.Quals{
		column: {Quals: []*proto.Qual{{
			FieldName: column,
			Operator:  &proto.Qual_StringValue{StringValue: "="},
			Value:     &proto.QualValue{Value: &proto.QualValue_ListValue{ListValue: &proto.QualValueList{Values: qvs}}},
		}}},
	}
}

func accIDSet(rows []map[string]interface{}) map[string]struct{} {
	set := make(map[string]struct{}, len(rows))
	for _, r := range rows {
		set[fmt.Sprint(r["id"])] = struct{}{}
	}
	return set
}

func accExpectedIDs(userID string, n int) map[string]struct{} {
	set := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		set[fmt.Sprintf("%s-f%04d", userID, i)] = struct{}{}
	}
	return set
}

func accPercentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// ---------------------------------------------------------------------------
// A1: single-value user_id filter returns exactly that user's factors, with
// SDK-unknown factor types and missing profiles preserved.
// ---------------------------------------------------------------------------

func TestFactorListSingleUser(t *testing.T) {
	fake := newAccFakeOkta()
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}, {ID: "u2", Login: "two@example.com"}}
	fake.factorsByUser["u1"] = []accFactor{
		{
			ID: "uft1", FactorType: "signed_nonce", Provider: "OKTA", Status: "ACTIVE",
			Created:    "2024-01-02T03:04:05.000Z",
			HasProfile: true,
			Profile:    map[string]interface{}{"name": "Laptop", "platform": "MACOS"},
		},
		{
			ID: "opf1", FactorType: "push", Provider: "OKTA", Status: "ACTIVE",
			HasProfile: true, Profile: map[string]interface{}{"deviceType": "SmartPhone_IPhone"},
		},
		{
			ID: "hw1", FactorType: "token:hardware", Provider: "YUBICO", Status: "PENDING_ACTIVATION",
			HasProfile: false,
		},
	}
	fake.factorsByUser["u2"] = []accFactor{
		{ID: "u2-f1", FactorType: "push", Provider: "OKTA", Status: "ACTIVE", HasProfile: true,
			Profile: map[string]interface{}{"deviceType": "SmartPhone_IPhone"}},
	}
	h := newAccHarness(t, fake)

	rows, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("rows = %d, want 3 (rows=%+v)", len(rows), rows)
	}

	byID := make(map[string]map[string]interface{}, len(rows))
	for _, r := range rows {
		id := fmt.Sprint(r["id"])
		byID[id] = r
		if r["user_id"] != "u1" {
			t.Errorf("row %s user_id = %v, want u1", id, r["user_id"])
		}
		if r["user_name"] != "one@example.com" {
			t.Errorf("row %s user_name = %v, want one@example.com", id, r["user_name"])
		}
	}

	signed, ok := byID["uft1"]
	if !ok {
		t.Fatal("signed_nonce factor uft1 missing from results")
	}
	if signed["factor_type"] != "signed_nonce" {
		t.Errorf("uft1 factor_type = %v, want signed_nonce", signed["factor_type"])
	}
	if signed["provider"] != "OKTA" {
		t.Errorf("uft1 provider = %v, want OKTA", signed["provider"])
	}
	if signed["status"] != "ACTIVE" {
		t.Errorf("uft1 status = %v, want ACTIVE", signed["status"])
	}
	prof, ok := signed["profile"].(map[string]interface{})
	if !ok {
		t.Fatalf("uft1 profile = %#v, want object", signed["profile"])
	}
	if prof["name"] != "Laptop" || prof["platform"] != "MACOS" {
		t.Errorf("uft1 profile not preserved: %#v", prof)
	}

	hardware, ok := byID["hw1"]
	if !ok {
		t.Fatal("hardware factor hw1 missing from results")
	}
	if hardware["factor_type"] != "token:hardware" || hardware["provider"] != "YUBICO" || hardware["status"] != "PENDING_ACTIVATION" {
		t.Errorf("hw1 common fields wrong: %#v", hardware)
	}
	if hardware["profile"] != nil {
		t.Errorf("hw1 missing profile should be NULL, got %#v", hardware["profile"])
	}

	if _, leaked := byID["u2-f1"]; leaked {
		t.Fatal("factor belonging to u2 leaked into the u1-filtered result")
	}
}

// A1 list qualifier: user_id IN ('u1','u2') returns both users' factors;
// duplicates in the list are de-duplicated; an unknown id in the list yields
// only the known user's factors.
func TestFactorListUserIDListFilter(t *testing.T) {
	fake := newAccFakeOkta()
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}, {ID: "u2", Login: "two@example.com"}}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", 3)
	fake.factorsByUser["u2"] = accGenerateFactors("u2", 2)
	h := newAccHarness(t, fake)

	rows, err := h.execute(context.Background(), accInQual("user_id", "u1", "u2"))
	if err != nil {
		t.Fatalf("IN u1,u2: %v", err)
	}
	if len(rows) != 5 {
		t.Fatalf("IN u1,u2 rows = %d, want 5", len(rows))
	}
	ids := accIDSet(rows)
	if len(ids) != 5 {
		t.Fatalf("IN u1,u2 unique ids = %d, want 5", len(ids))
	}
	for _, want := range []string{"u1-f0000", "u1-f0002", "u2-f0000", "u2-f0001"} {
		if _, ok := ids[want]; !ok {
			t.Errorf("expected id %s in list-filter result", want)
		}
	}

	// A one-element list qualifier is fanned out by the SDK into a single
	// per-value execution and must return exactly that user's factors.
	rowsSingleList, err := h.execute(context.Background(), accInQual("user_id", "u1"))
	if err != nil {
		t.Fatalf("IN u1: %v", err)
	}
	if len(rowsSingleList) != 3 || len(accIDSet(rowsSingleList)) != 3 {
		t.Fatalf("single-element list rows=%d unique=%d, want 3/3", len(rowsSingleList), len(accIDSet(rowsSingleList)))
	}

	// Unknown id alongside a known id: the unknown target is an empty set.
	rowsMixed, err := h.execute(context.Background(), accInQual("user_id", "ghost", "u1"))
	if err != nil {
		t.Fatalf("IN ghost,u1: %v", err)
	}
	if len(rowsMixed) != 3 {
		t.Fatalf("IN ghost,u1 rows = %d, want 3", len(rowsMixed))
	}
	for _, r := range rowsMixed {
		if r["user_id"] != "u1" {
			t.Errorf("unexpected row for user %v in mixed list filter", r["user_id"])
		}
	}
}

// A4: a user_id that is not in the user collection returns an empty set with
// no error, and a known user with zero factors also returns empty.
func TestFactorUnknownUserReturnsEmpty(t *testing.T) {
	fake := newAccFakeOkta()
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}, {ID: "u3", Login: "three@example.com"}}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", 2)
	// u3 exists but has no factors entry.
	fake.factorsByUser["u3"] = []accFactor{}
	h := newAccHarness(t, fake)

	for _, uid := range []string{"does-not-exist", "u3"} {
		rows, err := h.execute(context.Background(), accEqQual("user_id", uid))
		if err != nil {
			t.Errorf("user %q: unexpected error: %v", uid, err)
			continue
		}
		if len(rows) != 0 {
			t.Errorf("user %q: rows = %d, want empty", uid, len(rows))
		}
	}
}

// A3 dedicated end-to-end check for an SDK-unmodeled factor type.
func TestFactorUnknownFactorTypePreserved(t *testing.T) {
	fake := newAccFakeOkta()
	fake.users = []accUser{{ID: "u9", Login: "nine@example.com"}}
	fake.factorsByUser["u9"] = []accFactor{{
		ID: "nonce-1", FactorType: "signed_nonce", Provider: "OKTA", Status: "ACTIVE",
		Created:    "2024-05-06T07:08:09.000Z",
		HasProfile: true,
		Profile: map[string]interface{}{
			"name":     "FastPass Laptop",
			"platform": "WINDOWS",
			"nested":   map[string]interface{}{"a": float64(1), "b": []interface{}{"x", "y"}},
		},
	}}
	h := newAccHarness(t, fake)

	rows, err := h.execute(context.Background(), accEqQual("user_id", "u9"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	r := rows[0]
	for _, tc := range []struct{ col, want string }{
		{"id", "nonce-1"}, {"factor_type", "signed_nonce"},
		{"provider", "OKTA"}, {"status", "ACTIVE"}, {"user_id", "u9"},
	} {
		if got := fmt.Sprint(r[tc.col]); got != tc.want {
			t.Errorf("column %s = %q, want %q", tc.col, got, tc.want)
		}
	}
	prof, ok := r["profile"].(map[string]interface{})
	if !ok {
		t.Fatalf("profile = %#v", r["profile"])
	}
	nested, ok := prof["nested"].(map[string]interface{})
	if !ok || nested["a"] != float64(1) {
		t.Fatalf("nested profile not preserved: %#v", prof["nested"])
	}
}

// ---------------------------------------------------------------------------
// A2: 500 factors with 200 per page -> exactly 500 unique ids, 3 pages.
// ---------------------------------------------------------------------------

func TestFactorListPaging(t *testing.T) {
	const n = 500
	fake := newAccFakeOkta()
	fake.pageSize = 200
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", n)
	h := newAccHarness(t, fake)

	rows, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if len(rows) != n {
		t.Fatalf("rows = %d, want %d", len(rows), n)
	}

	counts := make(map[string]int, n)
	for _, r := range rows {
		counts[fmt.Sprint(r["id"])]++
	}
	dups := 0
	for id, c := range counts {
		if c > 1 {
			dups++
			t.Errorf("factor id %s streamed %d times", id, c)
		}
	}
	if dups > 0 {
		t.Fatalf("%d duplicated ids", dups)
	}
	if len(counts) != n {
		t.Fatalf("unique ids = %d, want %d", len(counts), n)
	}
	if got, want := accIDSet(rows), accExpectedIDs("u1", n); len(got) != len(want) {
		t.Fatalf("id set size = %d, want %d", len(got), len(want))
	} else {
		for id := range want {
			if _, ok := got[id]; !ok {
				t.Errorf("missing factor id %s", id)
			}
		}
	}
	if calls := fake.factorReqCalls.Load(); calls != 3 {
		t.Errorf("factor list HTTP requests = %d, want 3 (pages of 200/200/100)", calls)
	}
}

// Same contract with a different page size (5 pages of 100) to prove the
// Link-header following is not hard-wired to 200.
func TestFactorListPagingSmallPages(t *testing.T) {
	const n = 500
	fake := newAccFakeOkta()
	fake.pageSize = 100
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", n)
	h := newAccHarness(t, fake)

	rows, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != n || len(accIDSet(rows)) != n {
		t.Fatalf("rows=%d unique=%d, want %d/%d", len(rows), len(accIDSet(rows)), n, n)
	}
	if calls := fake.factorReqCalls.Load(); calls != 5 {
		t.Errorf("factor list HTTP requests = %d, want 5", calls)
	}
}

// No user_id qualifier: the list must enumerate every user (with user-page
// following) and then page each user's factors, returning the complete union
// with no cross-user leakage or duplicates.
func TestFactorListAllUsers(t *testing.T) {
	fake := newAccFakeOkta()
	// A small shared page size forces BOTH the user collection and every
	// factor collection to span multiple Link pages.
	fake.pageSize = 2
	fake.users = []accUser{
		{ID: "u1", Login: "one@example.com"},
		{ID: "u2", Login: "two@example.com"},
		{ID: "u3", Login: "three@example.com"},
	}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", 3) // 2 + 1
	fake.factorsByUser["u2"] = accGenerateFactors("u2", 2) // 2
	fake.factorsByUser["u3"] = accGenerateFactors("u3", 4) // 2 + 2
	h := newAccHarness(t, fake)

	rows, err := h.execute(context.Background(), map[string]*proto.Quals{})
	if err != nil {
		t.Fatalf("all-users execute: %v", err)
	}
	const wantTotal = 3 + 2 + 4
	if len(rows) != wantTotal {
		t.Fatalf("all-users rows = %d, want %d", len(rows), wantTotal)
	}
	if len(accIDSet(rows)) != wantTotal {
		t.Fatalf("all-users unique ids = %d, want %d (duplicates across pages/users)", len(accIDSet(rows)), wantTotal)
	}

	perUser := map[string]int{}
	for _, r := range rows {
		uid := fmt.Sprint(r["user_id"])
		perUser[uid]++
		if uid != "u1" && uid != "u2" && uid != "u3" {
			t.Errorf("row for unexpected user_id %q", uid)
		}
		if fmt.Sprint(r["user_name"]) == "" {
			t.Errorf("row %v has empty user_name", r["id"])
		}
	}
	for uid, want := range map[string]int{"u1": 3, "u2": 2, "u3": 4} {
		if perUser[uid] != want {
			t.Errorf("user %s rows = %d, want %d", uid, perUser[uid], want)
		}
	}

	// 3 users at page size 2 -> two user-list HTTP requests (2 + 1).
	if calls := fake.userListCalls.Load(); calls != 2 {
		t.Errorf("user list HTTP requests = %d, want 2 (user pagination)", calls)
	}
	// Factor pages: u1=2, u2=1, u3=2 -> five factor-list HTTP requests.
	if calls := fake.factorReqCalls.Load(); calls != 5 {
		t.Errorf("factor list HTTP requests = %d, want 5 (per-user paging)", calls)
	}
}

// ---------------------------------------------------------------------------
// A5: a query blocked mid-flight and cancelled must release the cached session
// promptly; the next query against the same connection builds a fresh session
// and returns all rows.
// ---------------------------------------------------------------------------

func TestFactorCancelRecovery(t *testing.T) {
	fake := newAccFakeOkta()
	fake.pageSize = 200
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", 500)
	fake.enableBlock()
	h := newAccHarness(t, fake)

	ctx, cancel := context.WithCancel(context.Background())
	type firstResult struct {
		rows []map[string]interface{}
		err  error
	}
	done := make(chan firstResult, 1)
	go func() {
		rows, err := h.execute(ctx, accEqQual("user_id", "u1"))
		done <- firstResult{rows: rows, err: err}
	}()

	select {
	case <-fake.blockStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("the blocked factor request never reached the fake server")
	}

	cancel()
	select {
	case res := <-done:
		t.Logf("cancelled run returned rows=%d err=%v", len(res.rows), res.err)
	case <-time.After(10 * time.Second):
		t.Fatal("the cancelled query did not return within 10s")
	}

	// The cancel watcher evicts the session immediately; give the scheduler a
	// brief moment, then the recovery query must work regardless.
	time.Sleep(100 * time.Millisecond)
	fake.disableBlock()

	rows, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
	if err != nil {
		t.Fatalf("recovery query after cancellation failed: %v", err)
	}
	if len(rows) != 500 {
		t.Fatalf("recovery rows = %d, want 500", len(rows))
	}
	if len(accIDSet(rows)) != 500 {
		t.Fatalf("recovery unique ids = %d, want 500", len(accIDSet(rows)))
	}
}

// Directly verifies the "release within 2 seconds" cache contract and that a
// new session is built afterwards.
func TestFactorSessionCacheReleaseWithinBudget(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accWriteJSON(w, http.StatusOK, []interface{}{})
	}))
	defer srv.Close()

	t.Setenv("OKTA_TESTING_DISABLE_HTTPS_CHECK", "true")
	t.Setenv("OKTA_CLIENT_ORGURL", srv.URL)
	t.Setenv("OKTA_CLIENT_TOKEN", "acc-token")

	cc, err := connection.NewConnectionCache("acc-unit", 100000)
	if err != nil {
		t.Fatalf("NewConnectionCache: %v", err)
	}
	d := &plugin.QueryData{ConnectionCache: cc}

	ctx, cancel := context.WithCancel(context.Background())
	first, err := connectFactorClient(ctx, d)
	if err != nil {
		t.Fatalf("connectFactorClient: %v", err)
	}
	if first == nil {
		t.Fatal("nil client")
	}
	if cached, ok := d.ConnectionCache.Get(context.Background(), factorSessionCacheKey); !ok || cached != first {
		t.Fatal("factor client was not cached under the expected key")
	}

	cancel()
	deadline := time.Now().Add(2 * time.Second)
	released := false
	for time.Now().Before(deadline) {
		if _, ok := d.ConnectionCache.Get(context.Background(), factorSessionCacheKey); !ok {
			released = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !released {
		t.Fatal("factor session cache was not released within the 2s budget after cancel")
	}

	second, err := connectFactorClient(context.Background(), d)
	if err != nil {
		t.Fatalf("rebuild after release: %v", err)
	}
	if second == first {
		t.Fatal("expected a new session client after cache release")
	}
}

// Verifies the explicit eviction used by the error/cancellation paths removes
// only the matching session and that a subsequent connect rebuilds it.
func TestFactorSessionEvictionOnFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accWriteJSON(w, http.StatusOK, []interface{}{})
	}))
	defer srv.Close()

	t.Setenv("OKTA_TESTING_DISABLE_HTTPS_CHECK", "true")
	t.Setenv("OKTA_CLIENT_ORGURL", srv.URL)
	t.Setenv("OKTA_CLIENT_TOKEN", "acc-token")

	cc, err := connection.NewConnectionCache("acc-evict", 100000)
	if err != nil {
		t.Fatal(err)
	}
	d := &plugin.QueryData{ConnectionCache: cc}

	client, err := connectFactorClient(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	evictFactorSession(d, client)
	if _, ok := d.ConnectionCache.Get(context.Background(), factorSessionCacheKey); ok {
		t.Fatal("evicted session still present in cache")
	}
	rebuilt, err := connectFactorClient(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt == client {
		t.Fatal("eviction must force a fresh client on the next connect")
	}

	// Evicting a stale client identity must not remove the current session.
	other, err := connectFactorClient(context.Background(), d)
	if err != nil {
		t.Fatal(err)
	}
	evictFactorSession(d, client) // client is the older (already replaced) pointer
	if _, ok := d.ConnectionCache.Get(context.Background(), factorSessionCacheKey); !ok {
		t.Fatal("identity-checked eviction removed a newer session")
	}
	if current, ok := d.ConnectionCache.Get(context.Background(), factorSessionCacheKey); !ok || current != other {
		t.Fatal("current session was disturbed by stale eviction")
	}
}

// Unit coverage for qualifier extraction without any server.
func TestFactorListTargetsExtraction(t *testing.T) {
	// No qualifier -> enumerate all users.
	d := &plugin.QueryData{EqualsQuals: plugin.KeyColumnEqualsQualMap{}}
	if targets, all := factorListTargets(d); !all || len(targets) != 0 {
		t.Fatalf("empty quals: all=%v targets=%d", all, len(targets))
	}
	d = &plugin.QueryData{}
	if targets, all := factorListTargets(d); !all || len(targets) != 0 {
		t.Fatalf("nil quals map: all=%v targets=%d", all, len(targets))
	}

	// Single string value.
	qv := &proto.QualValue{Value: &proto.QualValue_StringValue{StringValue: "u1"}}
	d = &plugin.QueryData{EqualsQuals: plugin.KeyColumnEqualsQualMap{"user_id": qv}}
	targets, all := factorListTargets(d)
	if all || len(targets) != 1 || targets[0].userID != "u1" {
		t.Fatalf("string qual: all=%v targets=%+v", all, targets)
	}

	// List value with duplicates and blanks.
	list := &proto.QualValueList{Values: []*proto.QualValue{
		{Value: &proto.QualValue_StringValue{StringValue: "u1"}},
		{Value: &proto.QualValue_StringValue{StringValue: "u2"}},
		{Value: &proto.QualValue_StringValue{StringValue: "u1"}},
		{Value: &proto.QualValue_StringValue{StringValue: ""}},
	}}
	d = &plugin.QueryData{EqualsQuals: plugin.KeyColumnEqualsQualMap{"user_id": {Value: &proto.QualValue_ListValue{ListValue: list}}}}
	targets, all = factorListTargets(d)
	if all || len(targets) != 2 {
		t.Fatalf("list qual: all=%v targets=%+v", all, targets)
	}
	if targets[0].userID != "u1" || targets[1].userID != "u2" {
		t.Fatalf("list order/content wrong: %+v", targets)
	}

	// Present but empty list -> explicit empty target set, not all users.
	emptyList := &proto.QualValueList{}
	d = &plugin.QueryData{EqualsQuals: plugin.KeyColumnEqualsQualMap{"user_id": {Value: &proto.QualValue_ListValue{ListValue: emptyList}}}}
	if targets, all := factorListTargets(d); all || len(targets) != 0 {
		t.Fatalf("empty list: all=%v targets=%d, want false/0", all, len(targets))
	}
}

// ---------------------------------------------------------------------------
// A6: 20 concurrent identical queries return identical counts and id sets.
// ---------------------------------------------------------------------------

func TestFactorConcurrentConsistency(t *testing.T) {
	const n = 500
	const concurrency = 20
	fake := newAccFakeOkta()
	fake.pageSize = 200
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", n)
	h := newAccHarness(t, fake)

	// Warm the shared connection session/cache before the fan-out.
	warm, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
	if err != nil || len(warm) != n {
		t.Fatalf("warmup failed: rows=%d err=%v", len(warm), err)
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	results := make([]struct {
		rows int
		uniq int
		err  error
	}, concurrency)

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rows, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
			res := struct {
				rows int
				uniq int
				err  error
			}{rows: len(rows), uniq: len(accIDSet(rows)), err: err}
			mu.Lock()
			results[i] = res
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	for i, res := range results {
		if res.err != nil {
			t.Errorf("concurrent query %d: %v", i, res.err)
			continue
		}
		if res.rows != n {
			t.Errorf("concurrent query %d: rows=%d want %d", i, res.rows, n)
		}
		if res.uniq != n {
			t.Errorf("concurrent query %d: unique=%d want %d (duplicate ids)", i, res.uniq, n)
		}
	}

	// The shared client/pages must have served all 20 fan-out queries.
	if calls := fake.factorReqCalls.Load(); calls < concurrency*3 {
		t.Errorf("factor requests = %d, want at least %d (3 pages x %d queries)", calls, concurrency*3, concurrency)
	}
}

// ---------------------------------------------------------------------------
// A7: latency budget for 500 factors / 200 per page, P95 <= 800ms,
// P99 <= 1500ms across repeated listings.
// ---------------------------------------------------------------------------

func TestFactorListLatency(t *testing.T) {
	const n = 500
	const samples = 25
	fake := newAccFakeOkta()
	fake.pageSize = 200
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", n)
	h := newAccHarness(t, fake)

	// Warmup: establish the session, connections and caches outside the
	// measured samples.
	if rows, err := h.execute(context.Background(), accEqQual("user_id", "u1")); err != nil || len(rows) != n {
		t.Fatalf("warmup: rows=%d err=%v", len(rows), err)
	}

	durations := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		start := time.Now()
		rows, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
		d := time.Since(start)
		if err != nil {
			t.Fatalf("sample %d: %v", i, err)
		}
		if len(rows) != n {
			t.Fatalf("sample %d: rows=%d want %d", i, len(rows), n)
		}
		durations = append(durations, d)
	}

	p50 := accPercentile(durations, 0.50)
	p95 := accPercentile(durations, 0.95)
	p99 := accPercentile(durations, 0.99)
	var max time.Duration
	for _, d := range durations {
		if d > max {
			max = d
		}
	}
	t.Logf("factor listing latency over %d samples (500 factors, 3 pages): p50=%v p95=%v p99=%v max=%v",
		samples, p50, p95, p99, max)

	if p95 > 800*time.Millisecond {
		t.Fatalf("P95 listing latency %v exceeds budget 800ms (samples=%v)", p95, durations)
	}
	if p99 > 1500*time.Millisecond {
		t.Fatalf("P99 listing latency %v exceeds budget 1500ms (samples=%v)", p99, durations)
	}
}

// ---------------------------------------------------------------------------
// A8: a persistent 429 mid-paging is retried per the configured policy; after
// exhaustion the query fails with a clear error and the failed session is
// evicted, so a following query establishes a fresh session and succeeds.
// ---------------------------------------------------------------------------

func TestFactorRateLimitRetryExhausted(t *testing.T) {
	// Keep the SDK retry backoff short for the test: maxRetries=1 means one
	// retry after the first 429; maxBackoff=1 caps the wait at one second.
	t.Setenv("OKTA_CLIENT_RATE_LIMIT_MAX_RETRIES", "1")
	t.Setenv("OKTA_CLIENT_RATE_LIMIT_MAX_BACKOFF", "1")

	fake := newAccFakeOkta()
	fake.pageSize = 200
	fake.users = []accUser{{ID: "u1", Login: "one@example.com"}}
	fake.factorsByUser["u1"] = accGenerateFactors("u1", 500)
	// Page index 1 is the second page (offset 200). It keeps returning 429
	// regardless of how many times the SDK retries.
	fake.rate429["u1#1"] = 10
	h := newAccHarness(t, fake)

	rows, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
	if err == nil {
		t.Fatalf("expected rate-limit exhaustion error, got rows=%d", len(rows))
	}
	if !strings.Contains(err.Error(), "rate limit retries exhausted") {
		t.Fatalf("error %q does not name the exhausted rate-limit retry policy", err.Error())
	}
	t.Logf("exhausted query error: %v (partial rows=%d)", err, len(rows))

	// The second page must have been attempted at least twice (initial + retry).
	if attempts := fake.pageAttempts["u1#200"]; attempts < 2 {
		t.Errorf("second page attempts = %d, want >= 2 (retry policy exercised)", attempts)
	}

	// Clear the injection: the next query must build/use a clean session and
	// return all factors without a connection error.
	fake.mu.Lock()
	delete(fake.rate429, "u1#1")
	fake.mu.Unlock()

	rows2, err := h.execute(context.Background(), accEqQual("user_id", "u1"))
	if err != nil {
		t.Fatalf("recovery after rate-limit exhaustion failed: %v", err)
	}
	if len(rows2) != 500 || len(accIDSet(rows2)) != 500 {
		t.Fatalf("recovery rows=%d unique=%d, want 500/500", len(rows2), len(accIDSet(rows2)))
	}
}
