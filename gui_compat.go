package main

import (
	"encoding/json"
	"net/http"

	"github.com/gorilla/websocket"
	"github.com/robert-kisteleki/netiscope/checks"
	"github.com/robert-kisteleki/netiscope/guiserver"
)

// This file preserves the small package-main GUI surface from the original
// gui.go for source compatibility (including any in-package automation that
// references these symbols). The real implementation lives in the
// guiserver package; the wrappers below delegate to the process-wide server
// that runGui wires with the embedded static assets.

type guiResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Params  any    `json:"params,omitempty"`
}

func makeGuiControlResponse(response guiResponse) []byte {
	b, err := json.Marshal(response)
	if err != nil {
		panic(err)
	}
	return b
}

func makeGuiCheckItem(item checks.ResultItem) []byte {
	b, err := json.Marshal(item)
	if err != nil {
		panic(err)
	}
	return b
}

// defaultGUIServer is the fallback server used by the legacy handler wrappers.
// runGui replaces it with one configured with the embedded web assets.
var defaultGUIServer = guiserver.New(guiserver.Config{
	Version: version,
	Runner:  guiserver.NewCheckRunner(version),
})

func guiControlGetVersion(w http.ResponseWriter, r *http.Request) {
	defaultGUIServer.HandleVersion(w, r)
}

func guiControlListChecks(w http.ResponseWriter, r *http.Request) {
	defaultGUIServer.HandleListChecks(w, r)
}

func guiControlStart(w http.ResponseWriter, r *http.Request) {
	defaultGUIServer.HandleStart(w, r)
}

func guiControlStop(w http.ResponseWriter, r *http.Request) {
	defaultGUIServer.HandleStop(w, r)
}

// resultsWsHandle preserves the original WebSocket handler type. Its
// upgrader field is retained for compatibility; the session server uses its
// own upgrader (which allows the same-origin/automated clients).
type resultsWsHandle struct {
	upgrader websocket.Upgrader
}

func (wsh resultsWsHandle) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	defaultGUIServer.HandleWebSocket(w, r)
}
