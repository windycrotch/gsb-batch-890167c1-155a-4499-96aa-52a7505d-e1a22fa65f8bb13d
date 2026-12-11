//go:build !agentonly

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"
)

const tailscalePort = "17400"

const tailscaleBackend = "127.0.0.1:17401"
const tailscaleTarget = "tcp://" + tailscaleBackend

const tailscaleCliForbiddenNote = "Serve forwarding: unchecked (the Tailscale CLI requires an administrator account)."

const tailscaleDaemonPlist = "Library/LaunchDaemons/com.tailscale.tailscaled.plist"
const tailscaleSystemExtension = "Applications/Tailscale.app/Contents/Library/SystemExtensions/io.tailscale.ipn.macsys.network-extension.systemextension"

const tailscaleAppPath = "/Applications/Tailscale.app/Contents/MacOS/Tailscale"
const tailscaleMacSocket = "/var/run/tailscaled.socket"

type tailscaleCli struct {
	path      string
	socket    string
	vpnBundle string
}

var (
	tailscaleDaemon          = tailscaleCli{path: "tailscale"}
	tailscaleNixDaemon       = tailscaleCli{path: "/run/current-system/sw/bin/tailscale", socket: tailscaleMacSocket}
	tailscaleGui             = tailscaleCli{path: tailscaleAppPath, vpnBundle: "io.tailscale.ipn.macsys"}
	tailscaleAppStore        = tailscaleCli{path: tailscaleAppPath, vpnBundle: "io.tailscale.ipn.macos"}
	tailscaleStandardAccount = tailscaleCli{}
)

type tailscaleHost struct {
	goos  string
	files fs.FS
	uid   int
}

var localTailscaleHost = tailscaleHost{runtime.GOOS, os.DirFS("/"), os.Getuid()}

func (h tailscaleHost) backend(ctx context.Context, command overviewCommand) (tailscaleCli, error) {
	if h.goos != "darwin" {
		return tailscaleDaemon, nil
	}
	for _, plist := range []string{
		tailscaleDaemonPlist,
		"Library/LaunchDaemons/homebrew.mxcl.tailscale.plist",
		"Library/LaunchDaemons/sh.brew.tailscale.plist",
	} {
		info, err := fs.Stat(h.files, plist)
		if err == nil && info.Mode().IsRegular() {
			data, err := command(ctx, "/usr/bin/plutil", "-extract", "ProgramArguments.0", "raw", "-o", "-", "/"+plist)
			if err != nil {
				// The upstream installer writes this plist root-only and installs
				// tailscaled in /usr/local/bin.
				if plist == tailscaleDaemonPlist && h.uid != 0 && info.Mode().Perm() == 0700 {
					return tailscaleCli{path: "/usr/local/bin/tailscale", socket: tailscaleMacSocket}, nil
				}
				return tailscaleCli{}, fmt.Errorf("cannot read Tailscale service %s: %w", plist, err)
			}
			daemon := strings.TrimSuffix(string(data), "\n")
			// nix-darwin wraps its store command in a shell that waits for /nix/store.
			if plist == tailscaleDaemonPlist && daemon == "/bin/sh" {
				return tailscaleNixDaemon, nil
			}
			if !filepath.IsAbs(daemon) || filepath.Base(daemon) != "tailscaled" {
				return tailscaleCli{}, fmt.Errorf("expected an absolute tailscaled executable in %s", plist)
			}
			return tailscaleCli{path: filepath.Join(filepath.Dir(daemon), "tailscale"), socket: tailscaleMacSocket}, nil
		}
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return tailscaleCli{}, fmt.Errorf("cannot detect the Tailscale daemon installation: %w", err)
		}
	}
	_, err := fs.Stat(h.files, tailscaleSystemExtension)
	if errors.Is(err, fs.ErrNotExist) {
		if _, err := fs.Stat(h.files, strings.TrimPrefix(tailscaleAppPath, "/")); err != nil {
			return tailscaleCli{}, fmt.Errorf("cannot find the Tailscale app executable: %w", err)
		}
		return tailscaleAppStore, nil
	}
	if err != nil {
		return tailscaleCli{}, fmt.Errorf("cannot detect the standalone Tailscale app: %w", err)
	}
	if h.uid == 0 {
		return tailscaleGui, nil
	}
	// Query the account explicitly so temporary admin grants are reflected even in a long-lived login session.
	groups, err := command(ctx, "/usr/bin/id", "-Gn", strconv.Itoa(h.uid))
	if err != nil {
		return tailscaleCli{}, fmt.Errorf("cannot check Tailscale CLI permissions: %w", err)
	}
	if !slices.Contains(strings.Fields(string(groups)), "admin") {
		return tailscaleStandardAccount, nil
	}
	return tailscaleGui, nil
}

type tailscaleStatus struct {
	Version      string
	BackendState string
	Self         struct{ DNSName string }
}

type tailscaleServeConfig struct {
	TCP map[string]struct {
		HTTPS         bool
		HTTP          bool
		TCPForward    string
		TerminateTLS  string
		ProxyProtocol int
	}
	Web map[string]struct {
		Handlers map[string]struct {
			Proxy         string
			Path          string
			Text          string
			AcceptAppCaps []string
		}
	}
	AllowFunnel map[string]bool
	Foreground  map[string]tailscaleServeConfig
}

func (cli tailscaleCli) run(ctx context.Context, command overviewCommand, args ...string) ([]byte, error) {
	// Without an explicit socket the macOS daemon CLI can prefer the GUI's LocalAPI.
	if cli.socket != "" {
		args = append([]string{"--socket=" + cli.socket}, args...)
	}
	return command(ctx, cli.path, args...)
}

func (cli tailscaleCli) node(ctx context.Context, command overviewCommand) (tailscaleStatus, error) {
	data, err := cli.run(ctx, command, "status", "--json")
	if err != nil {
		return tailscaleStatus{}, fmt.Errorf("cannot query Tailscale; check that it is installed and running: %w", err)
	}
	var status tailscaleStatus
	if json.Unmarshal(data, &status) != nil || status.BackendState != "Running" || status.Self.DNSName == "" {
		return status, errors.New("tailscale_not_running_or_missing_hostname")
	}
	status.Self.DNSName = strings.TrimSuffix(status.Self.DNSName, ".")
	return status, nil
}

func (cli tailscaleCli) readServe(ctx context.Context, command overviewCommand) (tailscaleServeConfig, error) {
	data, err := cli.run(ctx, command, "serve", "status", "--json")
	if err != nil {
		return tailscaleServeConfig{}, fmt.Errorf("cannot read Tailscale Serve configuration: %w", err)
	}
	var config tailscaleServeConfig
	if json.Unmarshal(data, &config) != nil {
		return config, errors.New("invalid_tailscale_serve_configuration")
	}
	return config, nil
}

func (c tailscaleServeConfig) occupiesPort() bool {
	if _, ok := c.TCP[tailscalePort]; ok {
		return true
	}
	for host := range c.Web {
		if strings.HasSuffix(host, ":"+tailscalePort) {
			return true
		}
	}
	for host, enabled := range c.AllowFunnel {
		if enabled && strings.HasSuffix(host, ":"+tailscalePort) {
			return true
		}
	}
	for _, config := range c.Foreground {
		if config.occupiesPort() {
			return true
		}
	}
	return false
}

func (c tailscaleServeConfig) forwardsTo(hostname, target string) bool {
	hostPort := net.JoinHostPort(hostname, tailscalePort)
	tcp, ok := c.TCP[tailscalePort]
	if !ok || tcp.HTTPS || tcp.HTTP || tcp.TerminateTLS != "" || tcp.ProxyProtocol != 0 ||
		tcp.TCPForward != strings.TrimPrefix(target, "tcp://") || c.AllowFunnel[hostPort] {
		return false
	}
	for name := range c.Web {
		if strings.HasSuffix(name, ":"+tailscalePort) {
			return false
		}
	}
	for _, config := range c.Foreground {
		if config.occupiesPort() {
			return false
		}
	}
	return true
}

func ensureTailscale(ctx context.Context, target string, cli tailscaleCli, command overviewCommand) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := cli.checkVpn(ctx, command); err != nil {
		return err
	}
	status, err := cli.node(ctx, command)
	if err != nil {
		return err
	}
	config, err := cli.readServe(ctx, command)
	if err != nil {
		return err
	}
	if config.forwardsTo(status.Self.DNSName, target) {
		return nil
	}
	if config.occupiesPort() {
		return errors.New("tailscale Serve port 17400 is already configured; resolve the conflict before enabling Passlet")
	}
	if _, err := cli.run(ctx, command, "serve", "--bg", "--tcp="+tailscalePort, target); err != nil {
		return fmt.Errorf("cannot configure Tailscale Serve; check Tailscale Serve permissions: %w", err)
	}
	config, err = cli.readServe(ctx, command)
	if err != nil {
		return err
	}
	if !config.forwardsTo(status.Self.DNSName, target) {
		return errors.New("tailscale_forwarding_not_verified")
	}
	return nil
}

func (backend tailscaleCli) checkVpn(ctx context.Context, command overviewCommand) error {
	if backend.vpnBundle == "" {
		return nil
	}
	// Invoking the GUI app's CLI before its VPN connects can stop it at login.
	// https://github.com/ParetoSecurity/passlet/issues/109
	data, err := command(ctx, "/usr/sbin/scutil", "--nc", "list")
	if err != nil {
		return fmt.Errorf("cannot check the Tailscale VPN connection: %w", err)
	}
	for line := range strings.SplitSeq(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 3 && fields[0] == "*" && fields[1] == "(Connected)" &&
			fields[len(fields)-1] == "[VPN:"+backend.vpnBundle+"]" {
			return nil
		}
	}
	return errors.New("waiting for the Tailscale VPN to connect")
}
