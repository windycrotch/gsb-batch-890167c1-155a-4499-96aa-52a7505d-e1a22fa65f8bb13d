package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/alfg/ffmpegd/ffmpeg"
	"github.com/gorilla/websocket"
)

const (
	logo = `
███████╗███████╗███╗   ███╗██████╗ ███████╗ ██████╗ ██████╗
██╔════╝██╔════╝████╗ ████║██╔══██╗██╔════╝██╔════╝ ██╔══██╗
█████╗  █████╗  ██╔████╔██║██████╔╝█████╗  ██║  ███╗██║  ██║
██╔══╝  ██╔══╝  ██║╚██╔╝██║██╔═══╝ ██╔══╝  ██║   ██║██║  ██║
██║     ██║     ██║ ╚═╝ ██║██║     ███████╗╚██████╔╝██████╔╝
╚═╝     ╚═╝     ╚═╝     ╚═╝╚═╝     ╚══════╝ ╚═════╝ ╚═════╝
                                                      v2.1.0
	`
	version     = "ffmpegd version 2.1.0"
	description = "[\u001b[32mffmpegd\u001b[0m] - websocket server for \u001b[33mffmpeg-commander\u001b[0m.\n"
	usage       = `
Usage:
  ffmpegd [--host address] [port]   Run server on localhost:8080 by default.
  ffmpegd version                   Print version.
  ffmpegd help                      This help text.

Options:
  --host address   Address to listen on. Use 0.0.0.0 to let other machines on
                   your network connect. Can also be set with $FFMPEGD_HOST.
	`
	progressInterval = time.Second * 1
	writeTimeout     = time.Second * 10
	maxQueuedJobs    = 100
	// shutdownGrace bounds how long a running encode may take to finish after
	// a termination signal before it is killed. Together with the HTTP
	// shutdown and the post-kill wait this keeps the total exit time under
	// 10 seconds.
	shutdownGrace = 6 * time.Second
	// killWait is how long shutdown waits for ffmpeg to exit after being
	// killed at the end of the grace period.
	killWait = 1500 * time.Millisecond
	// maxMessageSize bounds a single websocket frame (encoded payloads are
	// large JSON documents, but not unbounded).
	maxMessageSize = 8 << 20
)

var (
	port = "8080"
	host = "localhost"

	// Sites allowed to connect, besides the daemon's own localhost origin.
	remoteOrigins = []string{
		"https://alfg.github.io",
		"https://alfg.dev",
		"https://ffmpeg-commander.com",
		"https://www.ffmpeg-commander.com",
	}
	allowedOrigins []string

	srv      = newServer()
	upgrader = websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return isAllowedOrigin(r.Header.Get("Origin"))
		},
	}
)

// Message is a payload from a client.
//
// An "encode" message is submitted under the connection's session. An
// optional "session" field rejoins an existing session (so a reloaded page
// can see the jobs it submitted); "job" names the job a "cancel" applies to.
type Message struct {
	Type    string `json:"type"`
	Session string `json:"session,omitempty"`
	Job     string `json:"job,omitempty"`

	Input   string `json:"input"`
	Output  string `json:"output"`
	Payload string `json:"payload"`
}

// Status is one job's state, sent as progress and as a terminal result.
//
// Type is the event kind (queued, progress, done, cancelled, error) and State
// is the job's lifecycle state; Percent stays below 100 until the job is
// finished, so 100 is only ever sent together with a terminal state.
type Status struct {
	Type  string `json:"type"`
	State string `json:"state"`
	ID    string `json:"id"`
	// Position is a queued job's 1-based place in line.
	Position int `json:"position,omitempty"`

	Percent   float64 `json:"percent"`
	Speed     string  `json:"speed"`
	FPS       float64 `json:"fps"`
	Err       string  `json:"err,omitempty"`
	Cancelled bool    `json:"cancelled,omitempty"`

	Input  string `json:"input,omitempty"`
	Output string `json:"output,omitempty"`
}

// hello is the reply to a new connection or a rejoin request.
type hello struct {
	Type    string   `json:"type"`
	Session string   `json:"session"`
	Jobs    []Status `json:"jobs"`
}

// cancelResult answers a cancel request, so the outcome is never silent.
type cancelResult struct {
	Type      string   `json:"type"`
	Job       string   `json:"job,omitempty"`
	Cancelled []string `json:"cancelled"`
	Err       string   `json:"err,omitempty"`
}

// rejection answers a request the server would not carry out: a bad message,
// a full queue, or a job that cannot be cancelled. Unlike a failed job it has
// no id, so it can never be mistaken for a job's terminal state.
type rejection struct {
	Type string `json:"type"`
	Err  string `json:"err"`
}

// FilesResponse is the HTTP response for the files endpoint.
type FilesResponse struct {
	Cwd     string   `json:"cwd"`
	Folders []string `json:"folders"`
	Files   []file   `json:"files"`
}

type file struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

func Run() {
	if err := parseArgs(os.Args[1:]); err != nil {
		fmt.Println("\u001b[31m" + err.Error() + "\u001b[0m")
		fmt.Println(usage)
		os.Exit(2)
	}
	allowedOrigins = append([]string{
		"http://localhost:" + port,
		"http://127.0.0.1:" + port,
	}, remoteOrigins...)

	// CLI Banner.
	printBanner()

	// Check if FFmpeg/FFprobe are available.
	if err := verifyFFmpeg(); err != nil {
		fmt.Println("\u001b[31m" + err.Error() + "\u001b[0m")
		fmt.Println("\u001b[31mPlease ensure FFmpeg and FFprobe are installed and available on $PATH.\u001b[0m")
		os.Exit(1)
	}

	// HTTP/WS Server.
	if err := startServer(); err != nil {
		fmt.Println("\u001b[31mServer stopped: " + err.Error() + "\u001b[0m")
		os.Exit(1)
	}
}

func parseArgs(args []string) error {
	if h := os.Getenv("FFMPEGD_HOST"); h != "" {
		host = h
	}

	for i := 0; i < len(args); i++ {
		arg := args[i]
		switch {
		case arg == "version" || arg == "-v" || arg == "--version":
			fmt.Println(version)
			os.Exit(0)
		case arg == "help" || arg == "-h" || arg == "--help":
			fmt.Println(usage)
			os.Exit(0)
		case arg == "--host" || arg == "-host":
			if i+1 == len(args) {
				return errors.New("--host needs an address, such as 0.0.0.0")
			}
			i++
			host = args[i]
		case strings.HasPrefix(arg, "--host="):
			host = strings.TrimPrefix(arg, "--host=")
		default:
			if n, err := strconv.Atoi(arg); err != nil || n < 1 || n > 65535 {
				return fmt.Errorf("unknown argument %q", arg)
			}
			port = arg
		}
	}
	return nil
}

func printBanner() {
	fmt.Println(logo)
	fmt.Print(description + "\n")
}

// listen opens the server's listeners. "localhost" listens on both loopback
// addresses, since browsers may resolve it to either.
func listen() ([]net.Listener, error) {
	if host != "localhost" {
		l, err := net.Listen("tcp", net.JoinHostPort(host, port))
		if err != nil {
			return nil, err
		}
		return []net.Listener{l}, nil
	}

	l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", port))
	if err != nil {
		return nil, err
	}
	listeners := []net.Listener{l}
	// IPv6 may be unavailable; IPv4 alone is enough.
	if l6, err := net.Listen("tcp", net.JoinHostPort("::1", port)); err == nil {
		listeners = append(listeners, l6)
	}
	return listeners, nil
}

func isLoopback(h string) bool {
	if h == "localhost" {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func startServer() error {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", handleConnections)
	mux.HandleFunc("/files", handleFiles)
	mux.Handle("/", http.FileServer(http.Dir("./")))

	listeners, err := listen()
	if err != nil {
		fmt.Println("\u001b[31mCould not start server: " + err.Error() + "\u001b[0m")
		if strings.Contains(err.Error(), "address already in use") {
			fmt.Println("Is ffmpegd already running? To use another port, run: ffmpegd 8081")
		}
		return err
	}

	httpServer := &http.Server{Handler: mux}

	// One worker runs encodes in submission order, and the session reaper
	// forgets idle sessions so their retained states cannot accumulate.
	go srv.worker()
	go srv.reapSessions(time.Minute)

	for _, l := range listeners {
		go func(l net.Listener) {
			if err := httpServer.Serve(l); err != nil && !errors.Is(err, http.ErrServerClosed) {
				fmt.Printf("\r\u001b[31mServer stopped: %s\u001b[0m\n", err)
			}
		}(l)
	}

	fmt.Println("  Server started on \u001b[33mhttp://" + net.JoinHostPort(host, port) + "\u001b[0m.")
	if !isLoopback(host) {
		fmt.Println("  \u001b[31mListening on " + host + ", so other machines may be able to connect.\u001b[0m")
	}
	fmt.Println("  - Go to \u001b[33mhttps://ffmpeg-commander.com\u001b[0m to connect!")
	fmt.Println("  - \u001b[33mffmpegd\u001b[0m must be enabled in ffmpeg-commander options.")
	fmt.Println("")
	fmt.Printf("Waiting for connection...")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()

	fmt.Printf("\r\u001b[33mShutting down...\u001b[0m%s\n", clearLine)
	shutdown(httpServer, srv)
	fmt.Println("Server stopped.")
	return nil
}

// shutdown stops accepting work, lets the running encode finish, cleans up
// and closes the connections. It returns within shutdownGrace plus a short
// fixed cost, well under the 10 second budget.
func shutdown(httpServer *http.Server, s *server) {
	start := time.Now()

	// Refuse new jobs first, so nothing that was already connected can slip a
	// job in while the listeners are being closed. Live connections stay open
	// for now, so the client sees the running job's final state.
	output, running := s.beginShutdown()

	// Stop accepting connections and HTTP requests. Hijacked websocket
	// connections are not waited on here; they are closed once the running
	// job has been reported.
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		httpServer.Close()
	}

	if running {
		fmt.Printf("\rFinishing %s before exit...%s\n", output, clearLine)
		if !s.waitIdle(start.Add(s.grace)) {
			// Out of time: stop ffmpeg so the process can exit on schedule.
			s.killRunning()
			s.waitIdle(start.Add(s.grace + s.killGrace))
		}
	}

	s.closeAll()
	cleanTempDir()
}

// cleanTempDir removes stale two-pass log directories left behind by an
// earlier run that was killed before it could clean up. Recent directories are
// left alone: they may belong to another ffmpegd that is running right now.
func cleanTempDir() {
	dirs, err := filepath.Glob(filepath.Join(os.TempDir(), "ffmpegd-2pass-*"))
	if err != nil {
		return
	}
	cutoff := time.Now().Add(-time.Hour)
	for _, d := range dirs {
		info, err := os.Stat(d)
		if err != nil || info.ModTime().After(cutoff) {
			continue
		}
		os.RemoveAll(d)
	}
}

func isAllowedOrigin(origin string) bool {
	for _, o := range allowedOrigins {
		if origin == o {
			return true
		}
	}
	return false
}

func handleConnections(w http.ResponseWriter, r *http.Request) {
	if origin := r.Header.Get("Origin"); !isAllowedOrigin(origin) {
		fmt.Printf("\rRejected connection from %q: not an allowed origin.%s\n", origin, clearLine)
		http.Error(w, "origin not allowed", http.StatusForbidden)
		return
	}
	handleConnectionsOn(srv, w, r)
}

// handleConnectionsOn serves one websocket connection with the given server.
// The origin check lives in handleConnections; tests call this directly.
func handleConnectionsOn(srv *server, w http.ResponseWriter, r *http.Request) {
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		fmt.Printf("\rWaiting for connection...\u001b[31m websocket connection failed!\u001b[0m")
		return
	}
	c := newConn(ws)
	// A reloaded page can name its session in the URL; a fresh one gets a new
	// id in the hello reply.
	sess := srv.attach(c, r.URL.Query().Get("session"))
	defer srv.detach(c)

	ws.SetReadLimit(maxMessageSize)
	ws.SetReadDeadline(time.Now().Add(pongWait))
	ws.SetPongHandler(func(string) error {
		return ws.SetReadDeadline(time.Now().Add(pongWait))
	})

	fmt.Printf("\rWaiting for connection......\u001b[32mconnected!\u001b[0m")
	srv.sendHello(c, sess)

	for {
		_, data, err := ws.ReadMessage()
		if err != nil {
			fmt.Printf("\rWaiting for connection...\u001b[31mdisconnected!\u001b[0m")
			return
		}
		ws.SetReadDeadline(time.Now().Add(pongWait))

		var msg Message
		if err := json.Unmarshal(data, &msg); err != nil {
			c.sendJSON(rejection{Type: "error", Err: "invalid message: " + err.Error()})
			continue
		}

		switch msg.Type {
		case "hello", "session", "status", "rejoin":
			if msg.Session != "" {
				sess = srv.rejoin(c, msg.Session)
			}
			srv.sendHello(c, sess)
		case "encode":
			if _, err := srv.submit(sess, msg); err != nil {
				c.sendJSON(rejection{Type: "error", Err: err.Error()})
			}
		case "cancel":
			ids, err := srv.cancel(sess, msg.Job)
			res := cancelResult{Type: "cancel-result", Job: msg.Job, Cancelled: ids}
			if res.Cancelled == nil {
				res.Cancelled = []string{}
			}
			if err != nil {
				res.Err = err.Error()
			}
			c.sendJSON(res)
		default:
			c.sendJSON(rejection{Type: "error", Err: fmt.Sprintf("unknown message type %q", msg.Type)})
		}
	}
}

// sendHello sends the session id and the job states retained for it.
func (s *server) sendHello(c *conn, sess *session) {
	c.sendJSON(hello{Type: "hello", Session: sess.id, Jobs: s.snapshot(sess)})
}

func handleFiles(w http.ResponseWriter, r *http.Request) {
	prefix := r.URL.Query().Get("prefix")
	if prefix == "" {
		prefix = "."
	}
	prefix = strings.TrimSuffix(prefix, "/")

	wd, _ := os.Getwd()
	resp := &FilesResponse{
		Cwd:     wd,
		Folders: []string{},
		Files:   []file{},
	}

	files, _ := os.ReadDir(cleanPath(prefix))
	for _, f := range files {
		if f.IsDir() {
			if prefix == "." {
				resp.Folders = append(resp.Folders, f.Name()+"/")
			} else {
				resp.Folders = append(resp.Folders, prefix+"/"+f.Name()+"/")
			}
		} else {
			info, err := f.Info()
			if err != nil {
				continue // Removed since the directory was read.
			}
			obj := file{Name: prefix + "/" + f.Name(), Size: info.Size()}
			if prefix == "." {
				obj.Name = f.Name()
			}
			resp.Files = append(resp.Files, obj)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	cors(w, r)
	json.NewEncoder(w).Encode(resp)
}

func cleanPath(path string) string {
	// Clean path to make safe for use with filepath.Join.
	if path == "" {
		return ""
	}
	path = filepath.Clean(path)
	if !filepath.IsAbs(path) {
		path = filepath.Clean(string(os.PathSeparator) + path)
		path, _ = filepath.Rel(string(os.PathSeparator), path)
	}
	return filepath.Clean(path)
}

func cors(w http.ResponseWriter, r *http.Request) {
	w.Header().Add("Vary", "Origin")
	if origin := r.Header.Get("Origin"); isAllowedOrigin(origin) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
	}
}

func verifyFFmpeg() error {
	f := &ffmpeg.FFmpeg{}
	version, err := f.Version()
	if err != nil {
		return err
	}
	fmt.Println("  Checking FFmpeg version....\u001b[32m" + version + "\u001b[0m")

	probe := &ffmpeg.FFProbe{}
	version, err = probe.Version()
	if err != nil {
		return err
	}
	fmt.Println("  Checking FFprobe version...\u001b[32m" + version + "\u001b[0m\n")
	return nil
}

// clearLine erases what's left of a progress line after \r.
const clearLine = "\u001b[K"

// totalFrames returns the frame count of the first video stream, or 0.
func totalFrames(p *ffmpeg.FFProbeResponse) int {
	for _, s := range p.Streams {
		if s.CodecType == "video" {
			n, _ := strconv.Atoi(s.NbFrames)
			return n
		}
	}
	return 0
}
