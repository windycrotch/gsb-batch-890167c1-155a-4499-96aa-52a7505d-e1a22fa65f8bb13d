package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
	"github.com/puzpuzpuz/xsync/v3"
	"github.com/retrixe/octyne/auth"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/natefinch/lumberjack.v2"
)

// Logger handles file logging to zapLogger.
type Logger struct {
	Zap *zap.SugaredLogger
	LoggingConfig
	Lock sync.RWMutex
	// fileWriter is the active lumberjack sink. It is closed when the logger is
	// replaced during a config reload so repeated reloads do not leak file
	// handles (and the memory/handle growth that comes with them).
	fileWriter *lumberjack.Logger
}

// Info calls the underlying zap.Logger if the action should be logged.
func (l *Logger) Info(action string, args ...interface{}) {
	l.Lock.RLock()
	defer l.Lock.RUnlock()
	if l.ShouldLog(action) {
		l.Zap.Infow("user performed action", append([]interface{}{"action", action}, args...)...)
	}
}

// createZapLoggerWithSink creates a zap.Logger instance and returns the
// underlying lumberjack sink (nil when file logging is disabled).
func createZapLoggerWithSink(config LoggingConfig) (*zap.SugaredLogger, *lumberjack.Logger) {
	var w zapcore.WriteSyncer
	var fileWriter *lumberjack.Logger
	if config.Enabled {
		fileWriter = &lumberjack.Logger{
			Filename: filepath.Join(config.Path, "octyne.log"),
			MaxSize:  1, // megabytes
		}
		w = zapcore.AddSync(fileWriter)
	} else {
		w = zapcore.AddSync(io.Discard)
	}
	return zap.New(zapcore.NewCore(
		zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), w, zap.InfoLevel)).Sugar(), fileWriter
}

// CreateZapLogger creates a new zap.Logger instance.
func CreateZapLogger(config LoggingConfig) *zap.SugaredLogger {
	logger, _ := createZapLoggerWithSink(config)
	return logger
}

// ExposedProcess contains Process along with connected clients and cached output.
type ExposedProcess struct {
	*Process
	Clients     *xsync.MapOf[chan interface{}, string]
	Console     string
	ConsoleLock sync.RWMutex

	// consoleLines tracks the number of retained lines so the scrollback cap
	// can be enforced without re-splitting the whole buffer on every line.
	consoleLines int
	// consoleClosed is set once the console stream has been terminated.
	consoleClosed atomic.Bool
	consoleOnce   sync.Once
	pumpDone      chan struct{}
}

// appendConsoleLine appends one line to the capped scrollback buffer. The cap
// is exactly consoleScrollbackLimit lines; oldest lines are dropped first.
func (ep *ExposedProcess) appendConsoleLine(line string) {
	ep.ConsoleLock.Lock()
	defer ep.ConsoleLock.Unlock()
	if ep.consoleLines == 0 {
		ep.Console = line
	} else {
		ep.Console += "\n" + line
	}
	ep.consoleLines++
	if ep.consoleLines > consoleScrollbackLimit {
		// Remove the oldest line (up to and including its trailing newline).
		if idx := strings.IndexByte(ep.Console, '\n'); idx >= 0 {
			ep.Console = ep.Console[idx+1:]
		}
		ep.consoleLines--
	}
}

// snapshotConsole returns the current scrollback as a single string for a newly
// attached subscriber.
func (ep *ExposedProcess) snapshotConsole() string {
	ep.ConsoleLock.RLock()
	defer ep.ConsoleLock.RUnlock()
	return ep.Console
}

// consoleIsClosed reports whether the stream has been terminated.
func (ep *ExposedProcess) consoleIsClosed() bool {
	return ep.consoleClosed.Load()
}

// safeClientSend delivers a message to a subscriber channel without ever
// panicking on a channel that was closed while a disconnect was being
// processed.
func safeClientSend(ch chan interface{}, message interface{}) {
	defer func() { _ = recover() }()
	ch <- message
}

// broadcastConsoleEnd sends the explicit terminal signal (nil) to every
// subscriber after all buffered output lines have been delivered, then clears
// the client set. Channel ordering guarantees each subscriber reads its lines
// before the nil sentinel.
func (ep *ExposedProcess) broadcastConsoleEnd() {
	ep.consoleClosed.Store(true)
	ep.Clients.Range(func(connection chan interface{}, _ string) bool {
		safeClientSend(connection, nil)
		return true
	})
	ep.Clients.Clear()
}

// closeConsole terminates the console pump by closing the pipe writer. The
// pump drains remaining output, stops scanning and broadcasts the end signal.
// It is idempotent.
func (ep *ExposedProcess) closeConsole() {
	ep.consoleOnce.Do(func() {
		ep.consoleClosed.Store(true)
		if ep.Process != nil && ep.Process.Input != nil {
			_ = ep.Process.Input.Close()
		}
	})
}

// startConsolePump runs the single line reader for this process for its whole
// lifetime. There is exactly one pump per ExposedProcess; it never recreates
// its scanner, so restarting a child generation (which reuses the same pipe)
// can never cause historical lines to be re-read or re-pushed.
func (ep *ExposedProcess) startConsolePump() {
	ep.pumpDone = make(chan struct{})
	go func() {
		defer close(ep.pumpDone)
		scanner := bufio.NewScanner(ep.Output)
		buf := make([]byte, 0, 64*1024) // Support up to 1 MB lines.
		scanner.Buffer(buf, 1024*1024)
		for scanner.Scan() {
			line := scanner.Text()
			ep.appendConsoleLine(line)
			ep.Clients.Range(func(connection chan interface{}, _ string) bool {
				safeClientSend(connection, line)
				return true
			})
		}
		if err := scanner.Err(); err != nil {
			log.Println("Error in " + ep.Name + " console: " + err.Error())
		}
		// The output pipe was closed during removal: signal every subscriber
		// that the console stream has ended instead of leaving it hanging.
		ep.broadcastConsoleEnd()
	}()
}

// Ticket is a one-time ticket usable by browsers to quickly authenticate with the WebSocket API.
type Ticket struct {
	Time   int64
	User   string
	Token  string
	IPAddr string
}

// Connector is used to create an HTTP API for external apps to talk with octyne.
type Connector struct {
	auth.Authenticator
	*websocket.Upgrader
	*Logger
	Processes *xsync.MapOf[string, *ExposedProcess]
	Tickets   *xsync.MapOf[string, Ticket]

	// reconcileMu serialises configuration reconciliation (initial boot,
	// PATCH /config and GET /config/reload) so that concurrent reloads can
	// never observe a half-applied desired set or create duplicate processes.
	reconcileMu sync.Mutex
}

// GetIP gets an IP address from http.Request.RemoteAddr.
func GetIP(r *http.Request) string {
	if r.Header.Get("x-forwarded-for") != "" {
		return strings.Split(r.Header.Get("x-forwarded-for"), ", ")[0]
	}
	index := strings.LastIndex(r.RemoteAddr, ":")
	if index == -1 {
		return r.RemoteAddr
	}
	return r.RemoteAddr[:index]
}

// WrapEndpointWithCtx provides Connector instances to HTTP endpoint handler functions.
func WrapEndpointWithCtx(
	connector *Connector,
	endpoint func(connector *Connector, w http.ResponseWriter, r *http.Request),
) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { endpoint(connector, w, r) }
}

// InitializeConnector initializes a connector to create an HTTP API for interaction.
func InitializeConnector(config *Config) *Connector {
	// Create an authenticator.
	var authenticator auth.Authenticator
	var err error
	if config.Redis.Enabled {
		authenticator, err =
			auth.NewRedisAuthenticator(config.Redis.Role, UsersJsonPath, config.Redis.URL)
	} else {
		authenticator, err = auth.NewMemoryAuthenticator(UsersJsonPath)
	}
	if err != nil {
		// skipcq RVV-A0003
		log.Fatalln("An error occurred while initializing the authenticator!", err)
	}
	// Create the connector.
	zapLogger, fileWriter := createZapLoggerWithSink(config.Logging)
	connector := &Connector{
		Logger:        &Logger{LoggingConfig: config.Logging, Zap: zapLogger, fileWriter: fileWriter},
		Processes:     xsync.NewMapOf[string, *ExposedProcess](),
		Tickets:       xsync.NewMapOf[string, Ticket](),
		Authenticator: &auth.ReplaceableAuthenticator{Engine: authenticator},
		Upgrader: &websocket.Upgrader{
			Subprotocols: []string{"console-v2"},
			CheckOrigin: func(_ *http.Request) bool {
				return true
			},
		},
	}
	return connector
}

// GetMux returns a new HTTP request multiplexer for the connector.
func (connector *Connector) GetMux(webUi bool) *http.ServeMux {
	// Initialize all routes for the connector.
	/*
		All routes:
		GET /login
		GET /logout
		GET /ott (one-time ticket)

		GET /config
		PATCH /config
		GET /config/reload

		GET /accounts
		POST /accounts
		PATCH /accounts?username=username (username is optional, will be required in v2)
		DELETE /accounts?username=username

		GET /servers?extrainfo=true/false

		GET /server/{id} (statistics like uptime, CPU and RAM)
		POST /server/{id} (to start and stop a server)

		WS /server/{id}/console?ticket=ticket (has console-v2 protocol)

		GET /server/{id}/files?path=path
		GET /server/{id}/file?path=path&ticket=ticket
		POST /server/{id}/file?path=path (takes a form file with the file name, path= is path to folder)
		POST /server/{id}/folder?path=path
		DELETE /server/{id}/file?path=path
		PATCH /server/{id}/file (moving files, copying files and renaming them)

		POST /server/{id}/compress?path=path&compress=true/false (compress is optional, default: true)
		POST /server/{id}/decompress?path=path
	*/

	prefix := ""
	mux := http.NewServeMux()

	// WebUI
	if webUi {
		prefix = "/api"
		mux.Handle("/", http.FileServer(ecthelionFileSystem{http.FS(Ecthelion)}))
	}

	mux.Handle(prefix+"/login", WrapEndpointWithCtx(connector, loginEndpoint))
	mux.Handle(prefix+"/logout", WrapEndpointWithCtx(connector, logoutEndpoint))
	mux.Handle(prefix+"/ott", WrapEndpointWithCtx(connector, ottEndpoint))
	mux.Handle(prefix+"/accounts", WrapEndpointWithCtx(connector, accountsEndpoint))

	mux.HandleFunc(prefix+"/", rootEndpoint)
	mux.Handle(prefix+"/config", WrapEndpointWithCtx(connector, configEndpoint))
	mux.Handle(prefix+"/config/reload", WrapEndpointWithCtx(connector, configReloadEndpoint))
	mux.Handle(prefix+"/servers", WrapEndpointWithCtx(connector, serversEndpoint))
	mux.Handle(prefix+"/server/{id}", WrapEndpointWithCtx(connector, serverEndpoint))
	mux.Handle(prefix+"/server/{id}/console", WrapEndpointWithCtx(connector, consoleEndpoint))

	mux.Handle(prefix+"/server/{id}/files", WrapEndpointWithCtx(connector, filesEndpoint))
	mux.Handle(prefix+"/server/{id}/file", WrapEndpointWithCtx(connector, fileEndpoint))
	mux.Handle(prefix+"/server/{id}/folder", WrapEndpointWithCtx(connector, folderEndpoint))
	mux.Handle(prefix+"/server/{id}/compress", WrapEndpointWithCtx(connector, compressionEndpoint))
	mux.Handle(prefix+"/server/{id}/compress/v2", WrapEndpointWithCtx(connector, compressionEndpoint))
	mux.Handle(prefix+"/server/{id}/decompress", WrapEndpointWithCtx(connector, decompressionEndpoint))
	return mux
}

// AddProcess registers a process with the connector to be accessed via the
// HTTP API and starts its single console pump. It returns the exposed wrapper.
func (connector *Connector) AddProcess(proc *Process) *ExposedProcess {
	process := &ExposedProcess{
		Process:  proc,
		Clients:  xsync.NewMapOf[chan interface{}, string](),
		Console:  "",
		pumpDone: make(chan struct{}),
	}
	proc.exposed = process
	connector.Processes.Store(process.Name, process)
	process.startConsolePump()
	return process
}

// removeExposedIfSame deletes the registry entry for ep only when the map still
// points at that exact instance. This prevents a stale teardown of an old
// generation/instance from removing a newer entry created by a remove+re-add
// reload sequence.
func (connector *Connector) removeExposedIfSame(ep *ExposedProcess) {
	if ep == nil {
		return
	}
	connector.Processes.Compute(ep.Name, func(old *ExposedProcess, loaded bool) (*ExposedProcess, bool) {
		if loaded && old == ep {
			return old, true // delete
		}
		return old, false // keep the current entry
	})
}

func httpError(w http.ResponseWriter, errMsg string, code int) {
	w.Header().Set("content-type", "application/json")
	errorJson, err := json.Marshal(struct {
		Error string `json:"error"`
	}{Error: errMsg})
	if err == nil {
		http.Error(w, string(errorJson), code)
	} else {
		http.Error(w, "{\"error\": \"Internal Server Error!\"}", http.StatusInternalServerError)
	}
}

type ecthelionFileSystem struct {
	fs http.FileSystem
}

var ecthelionPathRegex = regexp.MustCompile(`(ecthelion\/out\/dashboard\/).+?([\/\.].*)`)

func (f ecthelionFileSystem) Open(name string) (http.File, error) {
	name = filepath.Join("ecthelion/out", name)
	if name != "ecthelion/out" && !strings.ContainsRune(name, '.') {
		name += ".html"
	}

	if strings.HasPrefix(name, "ecthelion/out/dashboard") {
		name = ecthelionPathRegex.ReplaceAllString(name, "$1[server]$2")
	}

	if strings.HasPrefix(name, "ecthelion/out/dashboard/[server]/files") {
		name = "ecthelion/out/dashboard/[server]/files/[[...path]].html"
	}

	return f.fs.Open(name)
}

func writeJsonStringRes(w http.ResponseWriter, resp string) error {
	w.Header().Set("content-type", "application/json")
	_, err := fmt.Fprintln(w, resp)
	return err
}

func writeJsonStructRes(w http.ResponseWriter, resp interface{}) error {
	w.Header().Set("content-type", "application/json")
	return json.NewEncoder(w).Encode(resp)
}

// ReloadConfigFile reads, standardises and parses the configuration at path and
// only applies it when the whole file is valid. A read/parse failure returns
// an error without touching the running state, so a failed reload can never
// leave the panel with a half-updated process set.
func (connector *Connector) ReloadConfigFile(path string) (Config, error) {
	config, err := ReadConfigFrom(path)
	if err != nil {
		return Config{}, err
	}
	connector.UpdateConfig(&config)
	return config, nil
}

// UpdateConfig converges the running process set with the desired configuration
// in config. It is the single reconciliation entry point used by boot,
// PATCH /config and GET /config/reload.
//
// The reconcile lock makes concurrent or repeated reloads idempotent: a server
// already present is updated in place (never duplicated), servers missing from
// the registry are created exactly once, and servers absent from the new config
// are marked for removal and torn down after their child exits.
func (connector *Connector) UpdateConfig(config *Config) {
	// Update logged actions / logger sink. This never fails: a new sink is
	// always constructed and the previous file handle is closed to avoid leaks
	// across hundreds of reloads.
	func() {
		connector.Logger.Lock.Lock()
		defer connector.Logger.Lock.Unlock()
		if connector.Logger.Zap != nil {
			_ = connector.Logger.Zap.Sync()
		}
		if connector.Logger.fileWriter != nil {
			_ = connector.Logger.fileWriter.Close()
		}
		zapLogger, fileWriter := createZapLoggerWithSink(config.Logging)
		connector.Logger.Zap = zapLogger
		connector.Logger.LoggingConfig = config.Logging
		connector.Logger.fileWriter = fileWriter
	}()

	// Replace authenticator if changed. We are guaranteed that Authenticator is Replaceable.
	replaceableAuthenticator := connector.Authenticator.(*auth.ReplaceableAuthenticator)
	replaceableAuthenticator.EngineMutex.Lock()
	defer replaceableAuthenticator.EngineMutex.Unlock()
	redisAuthenticator, usingRedis := replaceableAuthenticator.Engine.(*auth.RedisAuthenticator)
	if usingRedis != config.Redis.Enabled ||
		(usingRedis && redisAuthenticator.URL != config.Redis.URL) ||
		(usingRedis && redisAuthenticator.Role != config.Redis.Role) {
		var newAuthenticator auth.Authenticator
		var err error
		if config.Redis.Enabled {
			newAuthenticator, err =
				auth.NewRedisAuthenticator(config.Redis.Role, UsersJsonPath, config.Redis.URL)
		} else {
			newAuthenticator, err = auth.NewMemoryAuthenticator(UsersJsonPath)
		}
		if err != nil {
			// Keep the previous authenticator and its working state: a failed
			// authenticator swap must not degrade the running panel/API.
			log.Println("Failed to update authenticator during config reload!", err)
		} else {
			if usingRedis {
				redisAuthenticator.Close()
			}
			replaceableAuthenticator.Engine = newAuthenticator
		}
	}

	// Serialise the actual process-set reconciliation against every other
	// reload/apply. The lock is held only for map bookkeeping and lifecycle
	// intent calls; child supervision runs in its own goroutines.
	connector.reconcileMu.Lock()
	defer connector.reconcileMu.Unlock()

	// Upsert desired servers in a deterministic order so concurrent observers
	// and repeated reloads converge identically.
	names := make([]string, 0, len(config.Servers))
	for name := range config.Servers {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		serverConfig := config.Servers[name]
		existing, exists := connector.Processes.Load(name)
		if !exists {
			// CreateProcess registers the ExposedProcess before starting the
			// child, so a concurrent reload will observe the entry and never
			// create a second one.
			CreateProcess(name, serverConfig, connector)
			continue
		}
		proc := existing.Process
		proc.ServerConfigMutex.Lock()
		proc.ServerConfig = serverConfig
		proc.ServerConfigMutex.Unlock()
		// A name that was removed by an earlier reconcile but whose old instance
		// is still tearing down must be replaced by a fresh instance; otherwise
		// the stale monitor's cleanup could fight the new configuration.
		proc.lifeMu.Lock()
		removing := proc.removing
		proc.lifeMu.Unlock()
		if removing {
			fresh := CreateProcess(name, serverConfig, connector)
			// The new entry is stored under the same key by AddProcess; the old
			// instance's compare-and-delete will no-op because the map now points
			// at the fresh ExposedProcess.
			_ = fresh
		} else {
			// The server is still desired: clear any stale deletion marker.
			proc.ToDelete.Store(false)
		}
	}

	// Remove servers no longer present in the desired configuration. MarkRemoved
	// stops the child and the monitor removes the map entry + ends the console
	// once the process has actually exited.
	connector.Processes.Range(func(key string, value *ExposedProcess) bool {
		if _, ok := config.Servers[key]; !ok {
			value.Process.MarkRemoved(connector)
		}
		return true
	})
	// TODO: Reload HTTP/WebUI/Unix socket server.
}
