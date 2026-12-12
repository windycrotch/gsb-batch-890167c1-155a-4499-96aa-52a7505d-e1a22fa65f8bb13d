package guiserver

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	"github.com/robert-kisteleki/netiscope/util"
)

// API paths exposed by the GUI server. They match the original frontend
// endpoints so existing tooling and bookmarks keep working.
const (
	PathVersion = "/api/version"
	PathChecks  = "/api/control/checks"
	PathStart   = "/api/control/start"
	PathStop    = "/api/control/stop"
	PathStatus  = "/api/control/status"
	PathResults = "/api/results/"
)

// Config configures the GUI server.
type Config struct {
	// Version is reported by /api/version and included in session starts.
	Version string
	// Static serves the embedded web UI (typically http.FS of assets/).
	Static http.FileSystem
	// Runner executes sessions. Defaults to the real checks runner.
	Runner Runner
	// Upgrader overrides the default WebSocket upgrader.
	Upgrader *websocket.Upgrader
	// TakeoverTimeout bounds waiting for a previous session to converge.
	// Zero uses the default (3s).
	TakeoverTimeout time.Duration
	// QueueSize is the per-connection outbound message buffer. Zero uses
	// the default (4096).
	QueueSize int
	// WriteTimeout is the per-frame WebSocket write deadline. Zero uses the
	// default (10s).
	WriteTimeout time.Duration
}

// StartBody is the JSON body of POST /api/control/start.
type StartBody struct {
	Checks []string `json:"checks"`
	IPv4   bool     `json:"ipv4"`
	IPv6   bool     `json:"ipv6"`
}

type apiResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Params  any    `json:"params,omitempty"`
}

// Server is the HTTP handler tree for the Netiscope GUI.
type Server struct {
	mgr      *Manager
	mux      *http.ServeMux
	upgrader websocket.Upgrader
}

// New creates a Server with the given configuration.
func New(cfg Config) *Server {
	mgr := NewManager(ManagerConfig{
		Version:         cfg.Version,
		Runner:          cfg.Runner,
		TakeoverTimeout: cfg.TakeoverTimeout,
		QueueSize:       cfg.QueueSize,
		WriteTimeout:    cfg.WriteTimeout,
	})

	upgrader := websocket.Upgrader{
		// The tool is a localhost diagnostic appliance; accept all origins
		// so automated clients and embedded pages can always connect.
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	if cfg.Upgrader != nil {
		upgrader = *cfg.Upgrader
		if upgrader.CheckOrigin == nil {
			upgrader.CheckOrigin = func(r *http.Request) bool { return true }
		}
	}

	s := &Server{
		mgr:      mgr,
		upgrader: upgrader,
	}

	mux := http.NewServeMux()
	mux.HandleFunc(PathVersion, s.HandleVersion)
	mux.HandleFunc(PathChecks, s.HandleListChecks)
	mux.HandleFunc(PathStart, s.HandleStart)
	mux.HandleFunc(PathStop, s.HandleStop)
	mux.HandleFunc(PathStatus, s.HandleStatus)
	mux.HandleFunc(PathResults, s.HandleWebSocket)
	if cfg.Static != nil {
		mux.Handle("/", http.FileServer(cfg.Static))
	} else {
		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			http.NotFound(w, r)
		})
	}
	s.mux = mux
	return s
}

// Handler returns the HTTP handler (the routed mux).
func (s *Server) Handler() http.Handler { return s.mux }

// Manager exposes the session manager (useful for tests and monitoring).
func (s *Server) Manager() *Manager { return s.mgr }

// ListenAndServe serves the GUI on addr.
func (s *Server) ListenAndServe(addr string) error {
	return http.ListenAndServe(addr, s.mux)
}

func writeJSON(w http.ResponseWriter, status int, resp apiResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(resp)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, apiResponse{Code: "ERROR", Message: message})
}

func (s *Server) HandleVersion(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "Invalid method")
		return
	}
	version := s.mgr.version
	if version == "" {
		version = "dev"
	}
	writeJSON(w, http.StatusOK, apiResponse{Code: "OK", Message: "OK", Params: version})
}

func (s *Server) HandleListChecks(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "Invalid method")
		return
	}

	selected := util.GetChecks()
	allChecks := util.GetAllChecks()

	type CheckInfo struct {
		Name    string `json:"name"`
		Enabled bool   `json:"enabled"`
	}
	infos := make([]CheckInfo, 0, len(allChecks))
	for _, name := range allChecks {
		enabled := false
		for _, sel := range selected {
			if sel == name {
				enabled = true
				break
			}
		}
		infos = append(infos, CheckInfo{Name: name, Enabled: enabled})
	}
	writeJSON(w, http.StatusOK, apiResponse{Code: "OK", Message: "", Params: infos})
}

func (s *Server) HandleStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "Invalid method")
		return
	}

	var body StartBody
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	if err := dec.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "Invalid JSON body: "+err.Error())
		return
	}

	sess, err := s.mgr.Start(RunnerRequest{
		Checks: body.Checks,
		IPv4:   body.IPv4,
		IPv6:   body.IPv6,
	})
	if err != nil {
		// The only expected failure is a previous session that refused to
		// converge in time; tell the client to retry rather than stacking
		// sessions.
		writeError(w, http.StatusConflict, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, apiResponse{
		Code:    "OK",
		Message: "Started",
		Params: map[string]any{
			"session_id": sess.ID,
			"status":     sess.Status(),
			"checks":     body.Checks,
		},
	})
}

func (s *Server) HandleStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "Invalid method")
		return
	}

	sess := s.mgr.Stop()
	params := map[string]any{}
	if sess != nil {
		params["session_id"] = sess.ID
		params["status"] = sess.Status()
	}
	writeJSON(w, http.StatusOK, apiResponse{Code: "OK", Message: "Stopped", Params: params})
}

func (s *Server) HandleStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "Invalid method")
		return
	}
	writeJSON(w, http.StatusOK, apiResponse{Code: "OK", Message: "OK", Params: s.mgr.CurrentInfo()})
}

func (s *Server) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		// Upgrade already wrote an error response; nothing else to do.
		return
	}

	client := newWSClient(conn, s.mgr.QueueSize())
	go client.writePump(s.mgr)
	go client.readPump(s.mgr)

	// Atomically register and replay the current session so this connection
	// receives the complete current stream (or the terminal summary of the
	// most recent session) instead of hanging.
	s.mgr.attach(client)
}
