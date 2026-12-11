package sysmap

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SAP/terraform-provider-scc/internal/api"
	apiobjects "github.com/SAP/terraform-provider-scc/internal/api/apiObjects"
	"github.com/stretchr/testify/require"
)

// mockSCC is an in-memory Cloud Connector system-mapping server. It emulates the
// documented REST endpoints with a fixed per-request delay and configurable
// fault injection so the resilience and performance guarantees can be
// exercised deterministically.
type mockSCC struct {
	t *testing.T

	mu      sync.Mutex
	records map[string]apiobjects.SystemMapping // key: region/subaccount/vhost:vport

	requests atomic.Int64
	delay    time.Duration

	// Serialize mutations the way the real SCC serializes them with an internal
	// lock: the mutation mutex is held for the whole (delayed) handler.
	serializeMutations bool
	mutationMu         sync.Mutex

	// Fault injection: key -> number of leading responses of that kind.
	post503        map[string]int
	postLock400    map[string]int
	postReset      map[string]int
	delete500      map[string]int
	delete404      bool
	conflictStatus int // 0 => 409 for duplicates
}

func newMockSCC(t *testing.T, delay time.Duration) *mockSCC {
	t.Helper()
	return &mockSCC{
		t:              t,
		records:        map[string]apiobjects.SystemMapping{},
		delay:          delay,
		post503:        map[string]int{},
		postLock400:    map[string]int{},
		postReset:      map[string]int{},
		delete500:      map[string]int{},
		conflictStatus: http.StatusConflict,
	}
}

func (m *mockSCC) keyOf(region, sub, vh, vp string) string {
	return region + "/" + sub + "/" + vh + ":" + vp
}

// parsePath extracts (region, subaccount, virtualHost, virtualPort, isCollection)
// from the systemMappings URL path.
func parseMappingPath(path string) (region, sub, vh, vp string, collection bool, ok bool) {
	const prefix = "/api/v1/configuration/subaccounts/"
	if !strings.HasPrefix(path, prefix) {
		return "", "", "", "", false, false
	}
	rest := strings.TrimPrefix(path, prefix)
	parts := strings.Split(rest, "/")
	// [region, subaccount, "systemMappings", (vh:vp)?]
	if len(parts) < 3 || parts[2] != "systemMappings" {
		return "", "", "", "", false, false
	}
	region, sub = parts[0], parts[1]
	if len(parts) == 3 || parts[3] == "" {
		return region, sub, "", "", true, true
	}
	item := parts[3]
	colon := strings.LastIndex(item, ":")
	if colon < 0 {
		return region, sub, "", "", false, false
	}
	return region, sub, item[:colon], item[colon+1:], false, true
}

func (m *mockSCC) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.requests.Add(1)

		if r.URL.Path == "/api/v1/connector/version" {
			writeJSON(w, http.StatusOK, map[string]string{"version": "2.16.0"})
			return
		}

		region, sub, vh, vp, collection, ok := parseMappingPath(r.URL.Path)
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"message": fmt.Sprintf("unknown path %s", r.URL.Path)})
			return
		}
		key := m.keyOf(region, sub, vh, vp)

		isMutation := r.Method == http.MethodPost || r.Method == http.MethodPut || r.Method == http.MethodDelete
		if isMutation && m.serializeMutations {
			m.mutationMu.Lock()
			defer m.mutationMu.Unlock()
		}

		if m.delay > 0 {
			time.Sleep(m.delay) // fixed per-request latency, as specified
		}

		switch {
		case r.Method == http.MethodPost && collection:
			m.handlePost(w, r, region, sub)
		case r.Method == http.MethodGet && !collection:
			m.handleGet(w, key)
		case r.Method == http.MethodPut && !collection:
			m.handlePut(w, r, key)
		case r.Method == http.MethodDelete && !collection:
			m.handleDelete(w, key)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
}

func (m *mockSCC) handlePost(w http.ResponseWriter, r *http.Request, region, sub string) {
	// The collection URL has no identity segment; the mapping key lives in the
	// request body. Decode first so fault injection and storage use the real key.
	var body apiobjects.SystemMapping
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"message": "invalid JSON body: " + err.Error()})
		return
	}
	key := m.keyOf(region, sub, body.VirtualHost, body.VirtualPort)

	// Connection-reset injection (hijack + abrupt close).
	if n := m.postReset[key]; n > 0 {
		m.postReset[key] = n - 1
		hijackClose(m.t, w)
		return
	}
	if n := m.post503[key]; n > 0 {
		m.post503[key] = n - 1
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"type": "ServiceUnavailable", "message": "connector temporarily unavailable"})
		return
	}
	if n := m.postLock400[key]; n > 0 {
		m.postLock400[key] = n - 1
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"type":    "ConcurrentModificationException",
			"message": "Concurrent modification of system mappings; another request holds the lock",
		})
		return
	}

	m.mu.Lock()
	_, exists := m.records[key]
	if exists {
		status := m.conflictStatus
		if status == 0 {
			status = http.StatusConflict
		}
		m.mu.Unlock()
		writeJSON(w, status, map[string]string{"type": "Conflict", "message": "system mapping already exists for " + key})
		return
	}
	m.records[key] = body
	m.mu.Unlock()

	w.Header().Set("Location", r.URL.String())
	w.WriteHeader(http.StatusCreated)
}

func (m *mockSCC) handleGet(w http.ResponseWriter, key string) {
	m.mu.Lock()
	rec, ok := m.records[key]
	m.mu.Unlock()
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"message": "system mapping not found: " + key})
		return
	}
	writeJSON(w, http.StatusOK, rec)
}

func (m *mockSCC) handlePut(w http.ResponseWriter, r *http.Request, key string) {
	var body apiobjects.SystemMapping
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"message": "invalid JSON body"})
		return
	}
	m.mu.Lock()
	if _, ok := m.records[key]; !ok {
		m.mu.Unlock()
		writeJSON(w, http.StatusNotFound, map[string]string{"message": "system mapping not found: " + key})
		return
	}
	body.VirtualHost = vhFromKey(key)
	body.VirtualPort = vpFromKey(key)
	m.records[key] = body
	m.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (m *mockSCC) handleDelete(w http.ResponseWriter, key string) {
	if m.delete404 {
		writeJSON(w, http.StatusNotFound, map[string]string{"message": "system mapping not found: " + key})
		return
	}
	if n := m.delete500[key]; n > 0 {
		m.delete500[key] = n - 1
		writeJSON(w, http.StatusInternalServerError, map[string]string{"message": "delete failed transiently"})
		return
	}
	m.mu.Lock()
	delete(m.records, key)
	m.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (m *mockSCC) snapshot() map[string]apiobjects.SystemMapping {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]apiobjects.SystemMapping, len(m.records))
	for k, v := range m.records {
		out[k] = v
	}
	return out
}

func (m *mockSCC) recordCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.records)
}

func (m *mockSCC) server() *httptest.Server {
	return httptest.NewServer(m.handler())
}

func mockClient(t *testing.T, srv *httptest.Server) *api.RestApiClient {
	t.Helper()
	base, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return &api.RestApiClient{BaseURL: base, Client: srv.Client()}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func hijackClose(t *testing.T, w http.ResponseWriter) {
	t.Helper()
	hj, ok := w.(http.Hijacker)
	if !ok {
		t.Errorf("ResponseWriter does not support hijacking")
		return
	}
	conn, _, err := hj.Hijack()
	if err != nil {
		t.Errorf("hijack failed: %v", err)
		return
	}
	_ = conn.Close()
}

func vhFromKey(key string) string {
	parts := strings.Split(key, "/")
	item := parts[len(parts)-1]
	idx := strings.LastIndex(item, ":")
	return item[:idx]
}

func vpFromKey(key string) string {
	parts := strings.Split(key, "/")
	item := parts[len(parts)-1]
	idx := strings.LastIndex(item, ":")
	return item[idx+1:]
}
