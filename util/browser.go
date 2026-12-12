package util

import (
	"fmt"
	"os/exec"
	"runtime"
)

// OpenBrowser opens the specified URL in the default web browser.
// The returned error is informational: a GUI server must keep running even
// when no browser can be launched (for example in a headless/CI environment).
func OpenBrowser(url string) error {
	var cmd *exec.Cmd

	switch runtime.GOOS {
	case "linux":
		cmd = exec.Command("xdg-open", url)
	case "darwin":
		cmd = exec.Command("open", url)
	case "windows":
		// The empty quoted argument is the window title required by `start`.
		cmd = exec.Command("cmd", "/c", "start", "", url)
	default:
		return fmt.Errorf("opening a browser is not supported on %s", runtime.GOOS)
	}

	return cmd.Start()
}
