package handlers

import (
	"v/pkg/chat"
	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
)

func RoomChat(c *fiber.Ctx) error {
	return c.Render("chat", fiber.Map{}, "layouts/main")
}

func RoomChatWebsocket(c *websocket.Conn) {
	uuid := c.Params("uuid")
	if uuid == "" {
		return
	}
	if w.ShuttingDown() {
		rejectDuringShutdown(c)
		return
	}

	room := w.GetRoom(uuid)
	if room == nil || room.Hub == nil {
		_ = c.Close()
		return
	}

	lease := room.AcquireConn(c.Conn)
	if lease == nil {
		rejectDuringShutdown(c)
		return
	}
	defer lease.Release()

	chat.PeerChatConn(c.Conn, room.Hub)
}

func StreamChatWebsocket(c *websocket.Conn) {
	suuid := c.Params("suuid")
	if suuid == "" {
		return
	}
	if w.ShuttingDown() {
		rejectDuringShutdown(c)
		return
	}

	stream := w.GetStream(suuid)
	if stream == nil || stream.Hub == nil {
		_ = c.Close()
		return
	}

	lease := stream.AcquireConn(c.Conn)
	if lease == nil {
		rejectDuringShutdown(c)
		return
	}
	defer lease.Release()

	chat.PeerChatConn(c.Conn, stream.Hub)
}
