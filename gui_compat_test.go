package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestCompatControlHandlers ensures the original package-main GUI handler
// surface still compiles and delegates to the session server.
func TestCompatControlHandlers(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/api/version", nil)
	rec := httptest.NewRecorder()
	guiControlGetVersion(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("version status = %d", rec.Code)
	}
	var versionResp guiResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &versionResp); err != nil || versionResp.Code != "OK" {
		t.Fatalf("version body = %q err = %v", rec.Body.String(), err)
	}

	reqChecks := httptest.NewRequest(http.MethodGet, "/api/control/checks", nil)
	recChecks := httptest.NewRecorder()
	guiControlListChecks(recChecks, reqChecks)
	if recChecks.Code != http.StatusOK {
		t.Fatalf("checks status = %d body = %s", recChecks.Code, recChecks.Body.String())
	}
	var checksResp guiResponse
	if err := json.Unmarshal(recChecks.Body.Bytes(), &checksResp); err != nil {
		t.Fatalf("checks body invalid JSON: %v", err)
	}
	infos, ok := checksResp.Params.([]any)
	if !ok || len(infos) < 8 {
		t.Fatalf("checks params = %#v", checksResp.Params)
	}

	// The response helper must keep producing the legacy envelope shape.
	b := makeGuiControlResponse(guiResponse{Code: "OK", Message: "OK"})
	var legacy guiResponse
	if err := json.Unmarshal(b, &legacy); err != nil || legacy.Code != "OK" {
		t.Fatalf("makeGuiControlResponse produced %s", b)
	}
}
