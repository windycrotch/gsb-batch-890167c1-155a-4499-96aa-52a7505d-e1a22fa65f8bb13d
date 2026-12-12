/*
  Netiscope

  For copyright, license, documentation, full source code and others see
  https://github.com/robert-kisteleki/netiscope
*/

package main

import (
	"embed"
	"io/fs"
	"log"
	"net/http"
	"time"

	"github.com/robert-kisteleki/netiscope/guiserver"
	"github.com/robert-kisteleki/netiscope/util"
)

//go:embed assets
var embeddedFS embed.FS

// runGui starts the session-oriented HTTP/WebSocket GUI server.
func runGui() {
	// "assets" is where static stuff goes to, but it's served with HTTP under /
	serverRoot, err := fs.Sub(embeddedFS, "assets")
	if err != nil {
		panic(err)
	}

	guiServer := guiserver.New(guiserver.Config{
		Version: version,
		Static:  http.FS(serverRoot),
		Runner:  guiserver.NewCheckRunner(version),
	})
	// Share the same session manager with the legacy package-main wrappers.
	defaultGUIServer = guiServer

	listenAddr := util.GetListenHostPort()

	if !util.NoBrowser() {
		if err := util.OpenBrowser("http://" + listenAddr + "/"); err != nil {
			// A missing browser must not prevent the server from serving
			// (this matters on headless/CI machines and on Windows).
			log.Printf("Could not open the web browser automatically: %v", err)
		}
	}

	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           guiServer.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	log.Printf("Netiscope GUI listening on http://%s/", listenAddr)
	if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("GUI server failed: %v", err)
	}
}
