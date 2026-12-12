package handlers

import (
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	w "v/pkg/webrtc"

	"github.com/fasthttp/websocket"
)

// TestBroadcastConvergence is the handlers-package half of the combined probe
// `go test ./pkg/chat ./internal/handlers -run TestBroadcastConvergence`. It
// drives the real fiber routes (upgrade -> handlers -> chat.Hub) over loopback
// websockets with interleaved churn.
func TestBroadcastConvergence(t *testing.T) {
	resetLifecycle(t, 30*time.Second)
	ts := startHandlerTestServer(t)

	uuid := "bc-e2e-" + strings.ReplaceAll(time.Now().Format("150405.000000"), ".", "")
	resp, err := http.Get(ts.httpURL("/room/" + uuid))
	if err != nil {
		t.Fatalf("create room page: %v", err)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	room := w.GetRoom(uuid)
	if room == nil {
		t.Fatal("room not created")
	}

	const stableN = 10
	conns := make([]*websocket.Conn, stableN)
	recs := make([]*textRecorder, stableN)
	for i := 0; i < stableN; i++ {
		conns[i] = dialHandlerWS(t, ts.wsURL("/room/"+uuid+"/chat/websocket"))
		recs[i] = newTextRecorder(conns[i])
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && room.Hub.ClientCount() != stableN {
		time.Sleep(5 * time.Millisecond)
	}
	if room.Hub.ClientCount() != stableN {
		t.Fatalf("chat clients = %d, want %d", room.Hub.ClientCount(), stableN)
	}

	const msgN = 30
	want := make([]string, msgN)
	for i := range want {
		want[i] = fmt.Sprintf("e2e-%03d", i)
	}
	for _, m := range want {
		if err := conns[0].WriteMessage(websocket.TextMessage, []byte(m)); err != nil {
			t.Fatalf("send: %v", err)
		}
	}
	for i, r := range recs {
		got := r.drainText(t, msgN, 5*time.Second)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("client %d stream mismatch (got %d frames)", i, len(got))
		}
	}

	// Interleave 50 quick join/leave cycles with broadcasts.
	const churn = 50
	const extra = 50
	extraWant := make([]string, extra)
	for i := range extraWant {
		extraWant[i] = fmt.Sprintf("e2e-churn-%04d", i)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < churn; i++ {
			c := dialHandlerWS(t, ts.wsURL("/room/"+uuid+"/chat/websocket"))
			_ = c.Close()
		}
	}()
	for i, m := range extraWant {
		_ = conns[1].WriteMessage(websocket.TextMessage, []byte(m))
		if i%5 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	<-done

	for i, r := range recs {
		got := r.drainText(t, extra, 8*time.Second)
		if !reflect.DeepEqual(got, extraWant) {
			t.Fatalf("stable client %d churn-phase mismatch (got %d)", i, len(got))
		}
	}

	for _, c := range conns {
		_ = c.Close()
	}
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && room.Hub.ClientCount() != 0 {
		time.Sleep(5 * time.Millisecond)
	}
	if room.Hub.ClientCount() != 0 {
		t.Fatalf("chat hub leaked %d clients after disconnect", room.Hub.ClientCount())
	}
}
