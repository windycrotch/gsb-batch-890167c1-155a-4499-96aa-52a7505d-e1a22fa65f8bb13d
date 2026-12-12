package handlers

import (
	"fmt"
	"os"

	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
)

func Stream(c *fiber.Ctx) error {
	suuid := c.Params("suuid")
	if suuid == "" {
		c.Status(400)
		return nil
	}

	ws := "ws"
	if os.Getenv("ENVIRONMENT") == "PRODUCTION" {
		ws = "wss"
	}

	if stream := w.GetStream(suuid); stream != nil {
		return c.Render("stream", fiber.Map{
			"StreamWebsocketAddr": fmt.Sprintf("%s://%s/stream/%s/websocket", ws, c.Hostname(), suuid),
			"ChatWebsocketAddr":   fmt.Sprintf("%s://%s/stream/%s/chat/websocket", ws, c.Hostname(), suuid),
			"ViewerWebsocketAddr": fmt.Sprintf("%s://%s/stream/%s/viewer/websocket", ws, c.Hostname(), suuid),
			"Type":                "stream",
		}, "layouts/main")
	}

	return c.Render("stream", fiber.Map{
		"NoStream": "true",
		"Leave":    "true",
	}, "layouts/main")
}

func StreamWebsocket(c *websocket.Conn) {
	suuid := c.Params("suuid")
	if suuid == "" {
		return
	}
	if w.ShuttingDown() {
		rejectDuringShutdown(c)
		return
	}

	stream := w.GetStream(suuid)
	if stream == nil {
		_ = c.Close()
		return
	}

	lease := stream.AcquireConn(c.Conn)
	if lease == nil {
		rejectDuringShutdown(c)
		return
	}
	defer lease.Release()

	w.StreamConn(c, stream.Peers)
}

func StreamViewerWebsocket(c *websocket.Conn) {
	suuid := c.Params("suuid")
	if suuid == "" {
		return
	}
	if w.ShuttingDown() {
		rejectDuringShutdown(c)
		return
	}

	stream := w.GetStream(suuid)
	if stream == nil {
		_ = c.Close()
		return
	}

	lease := stream.AcquireConn(c.Conn)
	if lease == nil {
		rejectDuringShutdown(c)
		return
	}
	defer lease.Release()

	runViewerCount(c, stream.Peers, stream.Viewers)
}
