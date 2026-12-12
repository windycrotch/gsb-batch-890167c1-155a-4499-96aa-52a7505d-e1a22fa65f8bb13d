package server_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/openchami/magellan/internal/server"
	"github.com/openchami/magellan/pkg/secrets"
	"github.com/openchami/magellan/pkg/service"
	"github.com/openchami/magellan/pkg/test"
	"github.com/stmcginnis/gofish/schemas"
	"github.com/stretchr/testify/require"
)

// controllableRedfish is a simulated BMC whose reset endpoint blocks until a
// test releases it, so request cancellation and timeouts can be exercised
// deterministically over real HTTP. It models any number of ComputerSystems
// (one state per system ID) so performance tests can fan out across targets.
type controllableRedfish struct {
	mu sync.Mutex
	// systems is the full set of IDs advertised in the Systems collection, so
	// gofish's collection lookup resolves every system the tests fan out to.
	systems []string
	states  map[string]string
	resets  []string
	// release, when non-nil, blocks each reset until closed.
	release chan struct{}
	server  *httptest.Server
}

func newControllableRedfish(t *testing.T, initialState string) *controllableRedfish {
	return newControllableRedfishSystems(t, initialState, []string{"Node0"})
}

// newControllableRedfishSystems builds a mock advertising the given system IDs,
// each starting in initialState with its own tracked power state.
func newControllableRedfishSystems(t *testing.T, initialState string, systemIDs []string) *controllableRedfish {
	t.Helper()
	bmc := &controllableRedfish{
		systems: append([]string{}, systemIDs...),
		states:  make(map[string]string, len(systemIDs)),
		release: make(chan struct{}),
	}
	for _, id := range systemIDs {
		bmc.states[id] = initialState
	}
	systemID := func(r *http.Request) string {
		// /redfish/v1/Systems/<id>...
		parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/redfish/v1/Systems/"), "/")
		if len(parts) > 0 && parts[0] != "" {
			return parts[0]
		}
		return "Node0"
	}
	mux := chi.NewMux()
	mux.HandleFunc("/redfish/v1/", test.Make(test.RESPONSE_ServiceRoot))
	mux.HandleFunc("/redfish/v1", test.Make(test.RESPONSE_ServiceRoot))
	mux.HandleFunc("/redfish/v1/Systems", func(w http.ResponseWriter, r *http.Request) {
		// Advertise the full pre-configured system set so gofish's collection
		// lookup resolves every per-system ID used by the tests.
		bmc.mu.Lock()
		ids := append([]string{}, bmc.systems...)
		bmc.mu.Unlock()
		sort.Strings(ids)
		members := make([]string, 0, len(ids))
		for _, id := range ids {
			members = append(members, fmt.Sprintf(`{"@odata.id":"/redfish/v1/Systems/%s"}`, id))
		}
		fmt.Fprintf(w, `{"@odata.id":"/redfish/v1/Systems","@odata.type":"#ComputerSystemCollection.ComputerSystemCollection","Members":[%s],"Members@odata.count":%d,"Name":"Systems Collection"}`,
			strings.Join(members, ","), len(ids))
	})
	mux.HandleFunc("/redfish/v1/Managers", test.Make(test.RESPONSE_Managers))
	mux.HandleFunc("/redfish/v1/Managers/bmc", test.Make(test.RESPONSE_Manager))
	mux.HandleFunc("/redfish/v1/Managers/bmc/EthernetInterfaces", test.Make(test.RESPONSE_ManagerEthernetInterfaceCollection))
	mux.HandleFunc("/redfish/v1/Managers/bmc/EthernetInterfaces/1", test.Make(test.RESPONSE_ManagerEthernetInterface))
	mux.HandleFunc("/redfish/v1/Systems/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := systemID(r)
		bmc.mu.Lock()
		s, ok := bmc.states[id]
		bmc.mu.Unlock()
		if !ok {
			s = initialState
		}
		_, _ = w.Write([]byte(systemJSONWithID(schemas.PowerState(s), id)))
	})
	mux.HandleFunc("/redfish/v1/Systems/{id}/Actions/ComputerSystem.Reset", func(w http.ResponseWriter, r *http.Request) {
		id := systemID(r)
		var body struct{ ResetType string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		bmc.mu.Lock()
		bmc.resets = append(bmc.resets, id+":"+body.ResetType)
		switch body.ResetType {
		case "On", "ForceOn":
			bmc.states[id] = "On"
		case "ForceOff", "GracefulShutdown":
			bmc.states[id] = "Off"
		}
		bmc.mu.Unlock()

		if bmc.release != nil {
			select {
			case <-bmc.release:
			case <-r.Context().Done():
				// Simulate a BMC that keeps processing even if the client goes
				// away: the action may still have landed.
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
	bmc.server = httptest.NewTLSServer(mux)
	t.Cleanup(bmc.server.Close)
	return bmc
}

// systemJSONWithID renders a one-system Redfish document with a chosen ID.
func systemJSONWithID(state schemas.PowerState, id string) string {
	return fmt.Sprintf(`{
		"@odata.id": "/redfish/v1/Systems/%[1]s",
		"@odata.type": "#ComputerSystem.v1_5_0.ComputerSystem",
		"Id": "%[1]s", "Name": "%[1]s", "PowerState": "%[2]s",
		"Actions": { "#ComputerSystem.Reset": {
			"ResetType@Redfish.AllowableValues": ["On","ForceOff","GracefulShutdown","ForceRestart"],
			"target": "/redfish/v1/Systems/%[1]s/Actions/ComputerSystem.Reset"
		}}
	}`, id, state)
}

func (b *controllableRedfish) url() string { return b.server.URL }

func (b *controllableRedfish) resetCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.resets)
}

// liveManagers maps a test HTTP base URL to its power-action manager so
// acceptance tests can drive graceful shutdown without a separate endpoint.
var (
	liveManagersMu sync.Mutex
	liveManagers   = map[string]*server.Server{}
)

func newLiveServer(t *testing.T) *httptest.Server {
	t.Helper()
	svc := service.New(secrets.NewStaticStore("test", "test"))
	svc.Insecure = true
	t.Cleanup(svc.Close)
	srv, err := server.New(svc, server.Config{RequestTimeout: 5 * time.Second})
	require.NoError(t, err)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	liveManagersMu.Lock()
	liveManagers[ts.URL] = srv
	liveManagersMu.Unlock()
	t.Cleanup(func() {
		liveManagersMu.Lock()
		delete(liveManagers, ts.URL)
		liveManagersMu.Unlock()
	})
	return ts
}

// liveManager returns the server behind a test URL.
func liveManager(t *testing.T) *server.Server {
	t.Helper()
	liveManagersMu.Lock()
	defer liveManagersMu.Unlock()
	for _, srv := range liveManagers {
		return srv
	}
	t.Fatal("no live server registered")
	return nil
}

// liveTestServer bundles an httptest server with the power-action server that
// backs it, so tests can drive manager shutdown directly.
type liveTestServer struct {
	*httptest.Server
	actions *server.Server
}

// ManagerShutdown converges the action manager and releases its durable store.
func (l *liveTestServer) ManagerShutdown(t *testing.T) error {
	t.Helper()
	return l.actions.Actions().Shutdown()
}

// newDurableLiveServer builds a server whose action records persist in a SQLite
// file, mirroring --power-actions-store in production. Multiple servers opened
// on the same path simulate a process restart.
func newDurableLiveServer(t *testing.T, storePath string) *liveTestServer {
	t.Helper()
	svc := service.New(secrets.NewStaticStore("test", "test"))
	svc.Insecure = true
	t.Cleanup(svc.Close)
	srv, err := server.New(svc, server.Config{
		RequestTimeout:       5 * time.Second,
		PowerActionStorePath: storePath,
	})
	require.NoError(t, err)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &liveTestServer{Server: ts, actions: srv}
}

// TestHTTPDurableRecordSurvivesServerRestart proves a terminal conclusion is
// still queryable, unchanged, after the process exits and a new one opens the
// same store.
func TestHTTPDurableRecordSurvivesServerRestart(t *testing.T) {
	storePath := filepath.Join(t.TempDir(), "power-actions.db")
	mock := newControllableRedfish(t, "Off")
	close(mock.release)

	first := newDurableLiveServer(t, storePath)
	resp, body := postPower(t, first.URL, fmt.Sprintf(
		`{"bmc":%q,"system":"Node0","operation":"on","wait":true}`, mock.url()))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	id := body["id"].(string)
	original := mustGetAction(t, first.URL, id)
	require.Equal(t, "confirmed", original["status"])
	// Converge the manager and close the durable SQLite file before reopening.
	require.NoError(t, first.ManagerShutdown(t))

	// A brand-new server (simulated restart) opens the same durable store.
	second := newDurableLiveServer(t, storePath)
	t.Cleanup(func() { _ = second.ManagerShutdown(t) })
	again := mustGetAction(t, second.URL, id)
	require.Equal(t, original["status"], again["status"])
	require.Equal(t, id, again["id"])
	require.Equal(t, true, again["terminal"])
}

func postPower(t *testing.T, base, body string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Post(base+"/v1/power", "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer resp.Body.Close()
	var parsed map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&parsed))
	return resp, parsed
}

func getAction(t *testing.T, base, id string) (*http.Response, map[string]any) {
	t.Helper()
	resp, err := http.Get(base + "/v1/power/actions/" + id)
	require.NoError(t, err)
	defer resp.Body.Close()
	var parsed map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&parsed))
	return resp, parsed
}

// TestHTTPStableIDAndIdempotentQuery drives the full HTTP path: a POST returns
// a stable ID, and every subsequent GET returns the identical conclusion.
func TestHTTPStableIDAndIdempotentQuery(t *testing.T) {
	ts := newLiveServer(t)
	mock := newControllableRedfish(t, "Off")
	close(mock.release) // never block

	resp, body := postPower(t, ts.URL, fmt.Sprintf(
		`{"bmc":%q,"system":"Node0","operation":"on","wait":true}`, mock.url()))
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "confirmed", body["status"])
	id, ok := body["id"].(string)
	require.True(t, ok && id != "")

	for i := 0; i < 5; i++ {
		qresp, qbody := getAction(t, ts.URL, id)
		require.Equal(t, http.StatusOK, qresp.StatusCode)
		require.Equal(t, id, qbody["id"])
		require.Equal(t, "confirmed", qbody["status"])
		require.Equal(t, true, qbody["terminal"])
	}
}

// TestHTTPConflictRejection proves mutual exclusion over real HTTP: while one
// action runs, a same-target request with onConflict=reject gets an explicit
// 409 and a queryable rejected record; the BMC only ever saw one reset.
func TestHTTPConflictRejection(t *testing.T) {
	ts := newLiveServer(t)
	mock := newControllableRedfish(t, "On") // blocks until the test releases

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		_, _ = postPower(t, ts.URL, fmt.Sprintf(
			`{"bmc":%q,"system":"Node0","operation":"off","wait":true}`, mock.url()))
	}()

	waitUntil(t, func() bool { return mock.resetCount() == 1 })

	resp, body := postPower(t, ts.URL, fmt.Sprintf(
		`{"bmc":%q,"system":"Node0","operation":"on","onConflict":"reject"}`, mock.url()))
	require.Equal(t, http.StatusConflict, resp.StatusCode)
	require.Equal(t, "rejected", body["status"])
	require.Equal(t, "conflict", body["kind"])
	id := body["id"].(string)

	// The rejected record is independently queryable and immutable.
	qresp, qbody := getAction(t, ts.URL, id)
	require.Equal(t, http.StatusOK, qresp.StatusCode)
	require.Equal(t, "rejected", qbody["status"])
	require.Equal(t, 1, mock.resetCount(), "no second reset may interleave")

	close(mock.release)
	<-firstDone
}

// TestHTTPClientCancellationReportsIssued cancels an in-flight request and then
// proves the action's record settles as issued (never confirmed) and stays
// queryable.
func TestHTTPClientCancellationReportsIssued(t *testing.T) {
	ts := newLiveServer(t)
	mock := newControllableRedfish(t, "On")

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/power",
		strings.NewReader(fmt.Sprintf(`{"bmc":%q,"system":"Node0","operation":"off","wait":true}`, mock.url())))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	// The request must be in flight before we can observe the reset landing.
	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		if resp, derr := http.DefaultClient.Do(req); derr == nil {
			_ = resp.Body.Close()
		}
	}()

	waitUntil(t, func() bool { return mock.resetCount() == 1 })
	cancel()
	<-reqDone

	// Find the action via the list endpoint and verify its terminal verdict.
	listResp, err := http.Get(ts.URL + "/v1/power/actions?limit=1")
	require.NoError(t, err)
	defer listResp.Body.Close()
	var listed struct {
		Actions []map[string]any `json:"actions"`
	}
	require.NoError(t, json.NewDecoder(listResp.Body).Decode(&listed))
	require.Len(t, listed.Actions, 1)
	id := listed.Actions[0]["id"].(string)

	waitUntil(t, func() bool {
		_, qbody := getAction(t, ts.URL, id)
		return qbody["terminal"] == true
	})
	_, final := getAction(t, ts.URL, id)
	require.Equal(t, "issued", final["status"], "cancelled after dispatch must not be confirmed")
	require.Equal(t, "client-cancelled", final["kind"])

	close(mock.release)
}

// TestHTTPRequestTimeoutReportsClientTimeout drives the server's own request
// deadline: a slow confirmation must end the request with a timeout-class
// verdict, never a false confirmation, while the record stays queryable.
func TestHTTPRequestTimeoutReportsClientTimeout(t *testing.T) {
	svc := service.New(secrets.NewStaticStore("test", "test"))
	svc.Insecure = true
	t.Cleanup(svc.Close)
	srv, err := server.New(svc, server.Config{RequestTimeout: 300 * time.Millisecond})
	require.NoError(t, err)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)

	mock := newControllableRedfish(t, "On") // reset blocks until released

	resp, err := http.Post(ts.URL+"/v1/power", "application/json", strings.NewReader(fmt.Sprintf(
		`{"bmc":%q,"system":"Node0","operation":"off","wait":true}`, mock.url())))
	require.NoError(t, err)
	// Either the structured 202 (issued) or a gateway timeout is acceptable at
	// the transport edge; the durable record is the source of truth.
	require.Contains(t, []int{http.StatusAccepted, http.StatusGatewayTimeout}, resp.StatusCode)
	_ = resp.Body.Close()

	waitUntil(t, func() bool { return mock.resetCount() == 1 })

	listed := listAllActions(t, ts.URL)
	require.Len(t, listed, 1)
	id := listed[0]["id"].(string)

	waitUntil(t, func() bool {
		_, q := getAction(t, ts.URL, id)
		return q["terminal"] == true
	})
	_, final := getAction(t, ts.URL, id)
	require.Equal(t, "issued", final["status"])
	require.Equal(t, "client-timeout", final["kind"],
		"a server-side request deadline must be distinguishable from a client cancel")

	close(mock.release)
}

// listAllActions returns every action record via the list endpoint.
func listAllActions(t *testing.T, base string) []map[string]any {
	t.Helper()
	resp, err := http.Get(base + "/v1/power/actions?limit=1000")
	require.NoError(t, err)
	defer resp.Body.Close()
	var listed struct {
		Actions []map[string]any `json:"actions"`
	}
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&listed))
	return listed.Actions
}

// mustGetAction fetches one action record, failing the test on any error.
func mustGetAction(t *testing.T, base, id string) map[string]any {
	t.Helper()
	resp, body := getAction(t, base, id)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET action %s status = %d", id, resp.StatusCode)
	}
	return body
}

// TestHTTPActionNotFound checks the 404 contract for unknown identifiers.
func TestHTTPActionNotFound(t *testing.T) {
	ts := newLiveServer(t)
	resp, err := http.Get(ts.URL + "/v1/power/actions/pa_nonexistent")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}

func waitUntil(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}
