package guiserver_test

import (
	"testing"
	"time"

	"github.com/robert-kisteleki/netiscope/guiserver"
)

// TestRealCheckRunnerEndToEnd boots the production check runner behind the
// real HTTP/WS server and runs the local network_interfaces check (no external
// network dependencies) plus an unknown check name. It verifies that findings
// flow from checks.RunSession through the session emitter and hub all the way
// to a WebSocket client and that the session ends with a terminal event.
func TestRealCheckRunnerEndToEnd(t *testing.T) {
	h := newHarness(t, guiserver.NewCheckRunner("test-version"))
	c := dialWS(t, h)

	status, resp := h.start("network_interfaces", "definitely_not_a_check")
	if status != 200 {
		t.Fatalf("start status=%d body=%v", status, resp)
	}
	sid := startSID(t, resp)

	end := c.waitFor(t, isEndFor(sid), 20*time.Second)
	if end.Status != guiserver.StatusCompleted {
		t.Fatalf("real-check session status=%s reason=%s", end.Status, end.Reason)
	}

	var sawInterfacesStart, sawNoSuchCheck bool
	for _, m := range c.snapshot() {
		if m.SessionID != sid {
			continue
		}
		if m.Check == "network_interfaces" && m.Mnemonic == "NETWORK_INTERFACES_START" {
			sawInterfacesStart = true
		}
		if m.Mnemonic == "NO_SUCH_CHECK" {
			sawNoSuchCheck = true
		}
	}
	if !sawInterfacesStart {
		t.Fatal("did not receive NETWORK_INTERFACES_START from the real check")
	}
	if !sawNoSuchCheck {
		t.Fatal("did not receive NO_SUCH_CHECK for the unknown check name")
	}
	if end.ResultCount < 2 {
		t.Fatalf("expected at least 2 findings, got %d", end.ResultCount)
	}
}

// TestRealCheckRunnerStopCancelsLocalCheck verifies that stopping a session
// running the real network_interfaces check (which finishes quickly anyway)
// still yields a stopped/completed terminal event and a valid summary.
func TestRealCheckRunnerStopCancelsLocalCheck(t *testing.T) {
	h := newHarness(t, guiserver.NewCheckRunner("test-version"))
	c := dialWS(t, h)

	_, resp := h.start("network_interfaces")
	sid := startSID(t, resp)
	// Stop immediately; the check may already have completed, in which case
	// the end status is completed; otherwise it must be stopped.
	h.stop()
	end := c.waitFor(t, isEndFor(sid), 5*time.Second)
	if end.Status != guiserver.StatusStopped && end.Status != guiserver.StatusCompleted {
		t.Fatalf("unexpected terminal status %s", end.Status)
	}
	if end.DurationMS < 0 {
		t.Fatalf("negative duration")
	}
}
