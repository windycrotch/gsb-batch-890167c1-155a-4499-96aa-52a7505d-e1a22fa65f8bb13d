package handlers

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	w "v/pkg/webrtc"

	"github.com/fasthttp/websocket"
)

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// TestRoomReclaim is the acceptance probe for the room lifecycle: after the
// last participant and all viewer/chat connections leave, the room and its
// derived stream mapping are reclaimed within the 30s budget (the test lowers
// the idle timeout to keep the run fast), and revisiting the same room address
// yields a brand-new empty room with no stale members or messages.
func TestRoomReclaim(t *testing.T) {
	// Production default is 30s; the lifecycle reads the package variable at
	// timer-arm time, so a short value makes the probe fast and deterministic.
	resetLifecycle(t, 250*time.Millisecond)
	ts := startHandlerTestServer(t)

	uuid := "reclaim-" + strings.ReplaceAll(time.Now().Format("150405.000000"), ".", "")
	suuid := w.StreamUUID(uuid)
	roomPage := ts.httpURL("/room/" + uuid)

	// --- First visit: the room page creates the room + stream alias. ---
	resp, err := http.Get(roomPage)
	if err != nil {
		t.Fatalf("GET room page: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("room page status = %d, body: %s", resp.StatusCode, string(body))
	}
	// html/template escapes "/" as "\/" inside the <script> block (valid JS
	// escaping; the browser recovers the real URL), so normalize before matching.
	rendered := strings.ReplaceAll(string(body), `\/`, "/")
	if !strings.Contains(rendered, "/room/"+uuid+"/websocket") {
		t.Fatalf("rendered room page does not reference the room websocket: %s", string(body[:minInt(400, len(body))]))
	}
	oldRoom := w.GetRoom(uuid)
	if oldRoom == nil {
		t.Fatal("GET /room/:uuid did not create the room")
	}
	if w.GetStream(suuid) != oldRoom {
		t.Fatal("stream mapping was not aliased to the new room")
	}

	// --- Connect the full set of channels: viewer panel, chat, signaling. ---
	viewerConn := dialHandlerWS(t, ts.wsURL("/room/"+uuid+"/viewer/websocket"))
	viewer := newCountReader(viewerConn)
	viewer.waitForCount(t, 0, 3*time.Second) // immediate initial push

	chatConn := dialHandlerWS(t, ts.wsURL("/room/"+uuid+"/chat/websocket"))
	chatRec := newTextRecorder(chatConn)
	if err := chatConn.WriteMessage(websocket.TextMessage, []byte("before-reclaim")); err != nil {
		t.Fatalf("chat send: %v", err)
	}
	if got := chatRec.drainText(t, 1, 3*time.Second); got[0] != "before-reclaim" {
		t.Fatalf("chat echo = %q", got[0])
	}

	sigConn := dialHandlerWS(t, ts.wsURL("/room/"+uuid+"/websocket"))
	newTextRecorder(sigConn) // drains offer/candidate frames

	// Signaling membership must appear on the panel within 2s.
	viewer.waitForCount(t, 1, 2*time.Second)

	// Disconnect the participant; the panel must reflect the real count (0)
	// within the 2s budget.
	if err := sigConn.Close(); err != nil {
		t.Logf("close signaling: %v", err)
	}
	viewer.waitForCount(t, 0, 2*time.Second)

	// --- Everyone leaves: chat + viewer panel close. ---
	_ = chatConn.Close()
	_ = viewerConn.Close()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if w.TotalLeases() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if w.TotalLeases() != 0 {
		t.Fatalf("leases did not drain: total=%d", w.TotalLeases())
	}

	// The grace period has not elapsed yet (TTL=250ms and we check at once):
	// the room must still be present so brief reconnects are not disrupted.
	if room := w.GetRoom(uuid); room == nil {
		t.Fatal("room was reclaimed before the idle grace period elapsed")
	}

	// --- Reclamation: both indexes must drop the room within budget. ---
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if w.GetRoom(uuid) == nil && w.GetStream(suuid) == nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if w.GetRoom(uuid) != nil || w.GetStream(suuid) != nil {
		t.Fatalf("room/stream mappings not reclaimed in time: rooms=%d streams=%d", w.RoomCount(), w.StreamCount())
	}
	if w.RoomCount() != 0 || w.StreamCount() != 0 {
		t.Fatalf("global maps not empty after reclaim: rooms=%d streams=%d", w.RoomCount(), w.StreamCount())
	}

	// --- Revisit the SAME address: must be a brand-new empty room. ---
	resp2, err := http.Get(roomPage)
	if err != nil {
		t.Fatalf("GET room page after reclaim: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("revisited room page status = %d", resp2.StatusCode)
	}

	newRoom := w.GetRoom(uuid)
	if newRoom == nil {
		t.Fatal("revisit did not create a new room")
	}
	if newRoom == oldRoom {
		t.Fatal("revisit returned the reclaimed room instance (stale state)")
	}
	if w.GetStream(suuid) != newRoom {
		t.Fatal("stream alias was not rebound to the fresh room")
	}
	if newRoom.Peers.Count() != 0 {
		t.Fatalf("fresh room has stale peer count %d", newRoom.Peers.Count())
	}
	if newRoom.Hub.ClientCount() != 0 {
		t.Fatalf("fresh room has stale chat clients %d", newRoom.Hub.ClientCount())
	}

	// --- No old messages leak into the fresh room. ---
	newChat := dialHandlerWS(t, ts.wsURL("/room/"+uuid+"/chat/websocket"))
	newChatRec := newTextRecorder(newChat)
	select {
	case msg := <-newChatRec.ch:
		t.Fatalf("fresh room leaked an old message: %q", msg)
	case <-time.After(300 * time.Millisecond):
	}

	if err := newChat.WriteMessage(websocket.TextMessage, []byte("fresh-message")); err != nil {
		t.Fatalf("fresh chat send: %v", err)
	}
	if got := newChatRec.drainText(t, 1, 3*time.Second); got[0] != "fresh-message" {
		t.Fatalf("fresh room chat echo = %q", got[0])
	}
	_ = newChat.Close()
}
