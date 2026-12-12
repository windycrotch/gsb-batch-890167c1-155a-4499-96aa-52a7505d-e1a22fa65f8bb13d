package handlers

import (
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/logger"
	"github.com/gofiber/template/html"
	"github.com/gofiber/websocket/v2"
)

// repoRoot walks up from the current working directory until it finds the
// repository root (identified by go.mod). It makes template/asset paths work
// both when the binary runs from the repo/Docker workdir and when `go test`
// runs with cwd set to the package directory (e.g. internal/handlers).
func repoRoot() string {
	if root := os.Getenv("QUIK_REPO_ROOT"); root != "" {
		if info, err := os.Stat(filepath.Join(root, "go.mod")); err == nil && !info.IsDir() {
			return root
		}
	}
	dir, err := os.Getwd()
	if err != nil {
		return "."
	}
	for i := 0; i < 8; i++ {
		if info, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil && !info.IsDir() {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	return "."
}

func viewsDir() string {
	if dir := os.Getenv("VIEWS_DIR"); dir != "" {
		return dir
	}
	return filepath.Join(repoRoot(), "views")
}

func assetsDir() string {
	if dir := os.Getenv("ASSETS_DIR"); dir != "" {
		return dir
	}
	return filepath.Join(repoRoot(), "assets")
}

// NewApp builds the fiber application with all routes registered. It is used
// by cmd/main and by the acceptance tests so they exercise the real routing and
// websocket upgrade path.
func NewApp() *fiber.App {
	engine := html.New(viewsDir(), ".html")
	app := fiber.New(fiber.Config{Views: engine})
	app.Use(logger.New(logger.Config{Output: os.Stdout}))
	app.Use(cors.New())

	RegisterRoutes(app)
	return app
}

// NewQuietApp builds the same application but discards request logs; useful for
// high-churn tests that do not need the access log.
func NewQuietApp() *fiber.App {
	engine := html.New(viewsDir(), ".html")
	app := fiber.New(fiber.Config{Views: engine})
	app.Use(logger.New(logger.Config{Output: io.Discard}))
	app.Use(cors.New())

	RegisterRoutes(app)
	return app
}

// RegisterRoutes wires every HTTP and websocket route.
func RegisterRoutes(app *fiber.App) {
	app.Get("/", Welcome)
	app.Get("/room/create", RoomCreate)
	app.Get("/room/:uuid", Room)
	app.Get("/room/:uuid/websocket", websocket.New(RoomWebsocket, websocket.Config{
		HandshakeTimeout: 10 * time.Second,
	}))
	app.Get("/room/:uuid/chat", RoomChat)
	app.Get("/room/:uuid/chat/websocket", websocket.New(RoomChatWebsocket))
	app.Get("/room/:uuid/viewer/websocket", websocket.New(RoomViewerWebsocket))
	app.Get("/stream/:suuid", Stream)
	app.Get("/stream/:suuid/websocket", websocket.New(StreamWebsocket, websocket.Config{
		HandshakeTimeout: 10 * time.Second,
	}))
	app.Get("/stream/:suuid/chat/websocket", websocket.New(StreamChatWebsocket))
	app.Get("/stream/:suuid/viewer/websocket", websocket.New(StreamViewerWebsocket))
	app.Static("/", assetsDir())
}
