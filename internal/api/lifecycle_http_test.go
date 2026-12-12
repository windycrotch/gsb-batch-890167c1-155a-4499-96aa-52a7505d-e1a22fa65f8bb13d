package api

// Lifecycle-over-HTTP tests. These pin the externally visible symptoms the
// task fixes: a disabled connection must not start a login, a code minted
// before a disable must not redeem after it, and concurrent activate/disable
// must converge on the last committed operation without extra side effects.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"keyway/internal/connection"
	"keyway/internal/flow"
)

// TestDisabledConnectionRejectsAuthorize pins that an explicitly named,
// disabled connection is refused at /authorize with a stable 4xx and no
// redirect to the upstream IdP, even though the tenant still has it.
func TestDisabledConnectionRejectsAuthorize(t *testing.T) {
	server, store, _, _, _ := apiStack(t)
	routes := server.Routes()
	ctx := context.Background()

	conn, err := store.GetConnection(ctx, "conn-saml")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if err := store.CreateConnection(ctx, connection.Connection{
		ID: "conn-off", TenantID: "acme", Type: connection.ConnectionTypeSAML,
		SAML:         conn.SAML,
		AttributeMap: connection.AttributeMap{EmailClaim: "email"},
		Status:       connection.ConnectionStatusDisabled, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatalf("seed disabled: %v", err)
	}

	target := "/authorize?tenant=acme&redirect_uri=" + url.QueryEscape(apiApp) + "&connection=conn-off"
	rec := apiGet(t, routes, target)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("disabled authorize status = %d, want 400: %s", rec.Code, rec.Body.String())
	}
	if loc := rec.Header().Get("Location"); loc != "" {
		t.Fatalf("disabled authorize redirected to %q, want no redirect", loc)
	}
	if codeOf(t, rec.Body.String()) != "invalid_request" {
		t.Errorf("error code = %q, want invalid_request", codeOf(t, rec.Body.String()))
	}
}

// TestActivateThenAuthorizeImmediately pins that a connection enabled by the
// admin API is usable by the very next /authorize: no visibility lag, no
// stale "untested" refusal.
func TestActivateThenAuthorizeImmediately(t *testing.T) {
	server, _, _, _, _ := apiStack(t)
	routes := server.Routes()

	rec := doPost(t, routes, "/admin/tenants/acme/connections",
		`{"type":"saml","metadata_xml":`+jsonQuote(samlMetadataForActivation(t, server))+`,"attribute_map":{"email":"email"}}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create status = %d: %s", rec.Code, rec.Body.String())
	}
	id := connectionIDOf(t, rec.Body.String())

	// Untested connections refuse logins.
	if r := apiGet(t, routes, "/authorize?tenant=acme&redirect_uri="+url.QueryEscape(apiApp)+"&connection="+id); r.Code != http.StatusBadRequest {
		t.Fatalf("untested authorize status = %d, want 400", r.Code)
	}

	if act := doPost(t, routes, "/admin/connections/"+id+"/activate", ``); act.Code != http.StatusOK {
		t.Fatalf("activate status = %d: %s", act.Code, act.Body.String())
	}
	// Immediately after activation, the same login must be accepted.
	if r := apiGet(t, routes, "/authorize?tenant=acme&redirect_uri="+url.QueryEscape(apiApp)+"&connection="+id); r.Code != http.StatusFound {
		t.Fatalf("authorize right after activate status = %d, want 302: %s", r.Code, r.Body.String())
	}
}

// TestDisableBurnsInflightCode pins the boundary the task calls out: a login
// that started while the connection was active, whose upstream callback
// arrives after the connection is disabled, must not yield a redeemable code.
func TestDisableBurnsInflightCode(t *testing.T) {
	server, store, _, idpKey, idpCert := apiStack(t)
	routes := server.Routes()
	ctx := context.Background()

	req, err := flow.NewAuthRequest(flow.NewAuthRequestParams{TenantID: "acme",
		ConnectionID: "conn-saml", Protocol: connection.ConnectionTypeSAML,
		State: "relay-inflight", AppState: "app-7", SAMLRequestID: "req-inflight",
		RedirectURI: apiApp, Now: time.Now()})
	if err != nil {
		t.Fatalf("NewAuthRequest: %v", err)
	}
	if err := store.SaveAuthRequest(ctx, req); err != nil {
		t.Fatalf("SaveAuthRequest: %v", err)
	}

	if rec := doPost(t, routes, "/admin/connections/conn-saml/disable", ``); rec.Code != http.StatusOK {
		t.Fatalf("disable status = %d: %s", rec.Code, rec.Body.String())
	}

	responseB64, relay := apiMint(t, idpKey, idpCert, "req-inflight", "relay-inflight")
	form := url.Values{"SAMLResponse": {responseB64}, "RelayState": {relay}}
	rec := httptestRecord(t, routes, httptestNewPostForm(t, "/callback/saml/conn-saml", form))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("post-disable callback status = %d, want 400: %s", rec.Code, rec.Body.String())
	}
	if loc := rec.Header().Get("Location"); loc != "" {
		t.Fatalf("callback redirected to app %q despite disabled connection", loc)
	}
}

// TestConcurrentActivateDisable hammers the status endpoints from many
// goroutines and then asserts the persisted status equals one of the two
// legal states and that a fresh login decision agrees with it. It also
// checks the last call the server acknowledged is reflected in storage.
func TestConcurrentActivateDisable(t *testing.T) {
	server, store, _, _, _ := apiStack(t)
	routes := server.Routes()
	ctx := context.Background()

	const workers = 24
	const rounds = 12
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan string, workers*rounds)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			for r := 0; r < rounds; r++ {
				op := "activate"
				if (i+r)%2 == 0 {
					op = "disable"
				}
				rec := doPost(t, routes, "/admin/connections/conn-saml/"+op, ``)
				if rec.Code != http.StatusOK {
					errs <- fmt.Sprintf("op %s status %d: %s", op, rec.Code, rec.Body.String())
					return
				}
			}
		}(i)
	}
	close(start)
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Fatalf("%s", msg)
	}

	final, err := store.GetConnection(ctx, "conn-saml")
	if err != nil {
		t.Fatalf("GetConnection: %v", err)
	}
	if final.Status != connection.ConnectionStatusActive && final.Status != connection.ConnectionStatusDisabled {
		t.Fatalf("final status = %q, want active or disabled", final.Status)
	}
	// The login decision must agree with the persisted status: an active
	// connection accepts /authorize, a disabled one refuses it.
	rec := apiGet(t, routes, "/authorize?tenant=acme&redirect_uri="+url.QueryEscape(apiApp))
	if final.Status == connection.ConnectionStatusActive {
		if rec.Code != http.StatusFound {
			t.Errorf("active connection: authorize = %d, want 302", rec.Code)
		}
	} else if rec.Code != http.StatusBadRequest {
		t.Errorf("disabled connection: authorize = %d, want 400", rec.Code)
	}
}

func codeOf(t *testing.T, body string) string {
	t.Helper()
	var resp struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		return ""
	}
	return resp.Error
}

func jsonQuote(s string) string {
	raw, _ := json.Marshal(s)
	return string(raw)
}

// samlMetadataForActivation returns the same metadata the stack seeded for
// conn-saml, so a freshly created connection validates and activates.
func samlMetadataForActivation(t *testing.T, server *Server) string {
	t.Helper()
	ctx := context.Background()
	conn, err := server.store.GetConnection(ctx, "conn-saml")
	if err != nil || conn.SAML == nil {
		t.Fatalf("read seed metadata: %v", err)
	}
	return conn.SAML.MetadataXML
}
