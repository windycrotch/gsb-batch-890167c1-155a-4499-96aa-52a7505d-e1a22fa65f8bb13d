package handlers

import (
	"fmt"
	"os"

	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
	guuid "github.com/google/uuid"
)

func RoomCreate(c *fiber.Ctx) error {
	return c.Redirect(fmt.Sprintf("/room/%s", guuid.New().String()))
}

func Room(c *fiber.Ctx) error {
	uuid := c.Params("uuid")
	if uuid == "" {
		c.Status(400)
		return nil
	}

	ws := "ws"
	if os.Getenv("ENVIRONMENT") == "PRODUCTION" {
		ws = "wss"
	}

	uuid, suuid, _ := createOrGetRoom(uuid)
	return c.Render("peer", fiber.Map{
		"RoomWebsocketAddr":   fmt.Sprintf("%s://%s/room/%s/websocket", ws, c.Hostname(), uuid),
		"RoomLink":            fmt.Sprintf("%s://%s/room/%s", c.Protocol(), c.Hostname(), uuid),
		"ChatWebsocketAddr":   fmt.Sprintf("%s://%s/room/%s/chat/websocket", ws, c.Hostname(), uuid),
		"ViewerWebsocketAddr": fmt.Sprintf("%s://%s/room/%s/viewer/websocket", ws, c.Hostname(), uuid),
		"StreamLink":          fmt.Sprintf("%s://%s/stream/%s", c.Protocol(), c.Hostname(), suuid),
		"Type":                "room",
	}, "layouts/main")
}

func RoomWebsocket(c *websocket.Conn) {
	uuid := c.Params("uuid")
	if uuid == "" {
		return
	}
	if w.ShuttingDown() {
		rejectDuringShutdown(c)
		return
	}

	_, _, room := createOrGetRoom(uuid)
	lease := room.AcquireConn(c.Conn)
	if lease == nil {
		rejectDuringShutdown(c)
		return
	}
	defer lease.Release()

	w.RoomConn(c, room.Peers)
}

// createOrGetRoom keeps the original helper signature for callers/tests and
// delegates to the lifecycle registry.
func createOrGetRoom(uuid string) (string, string, *w.Room) {
	room := w.GetOrCreateRoom(uuid)
	return uuid, room.SUUID, room
}

func RoomViewerWebsocket(c *websocket.Conn) {
	uuid := c.Params("uuid")
	if uuid == "" {
		return
	}
	if w.ShuttingDown() {
		rejectDuringShutdown(c)
		return
	}

	room := w.GetRoom(uuid)
	if room == nil {
		// The room was reclaimed (or never created via the page). Nothing to
		// push to; close the upgraded socket rather than leaking the handler.
		_ = c.Close()
		return
	}

	lease := room.AcquireConn(c.Conn)
	if lease == nil {
		rejectDuringShutdown(c)
		return
	}
	defer lease.Release()

	runViewerCount(c, room.Peers, room.Viewers)
}

type websocketMessage struct {
	Event string `json:"event"`
	Data  string `json:"data"`
}
