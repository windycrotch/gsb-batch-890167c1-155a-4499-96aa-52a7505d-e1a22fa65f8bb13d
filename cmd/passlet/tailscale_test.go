//go:build !agentonly

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"testing/fstest"
	"time"
)

func tailscaleConfigJSON(target string) string {
	return fmt.Sprintf(`{"TCP":{"17400":{"TCPForward":%q}}}`, strings.TrimPrefix(target, "tcp://"))
}

func installTailscaleFixture(t *testing.T, socket string) string {
	t.Helper()
	dir := t.TempDir()
	script := `#!/bin/sh
case "$*" in
 'status --json') printf '%s' '{"Version":"1.106.3","BackendState":"Running","Self":{"DNSName":"mac.example.ts.net."}}' ;;
 'serve status --json') printf '%s' '` + strings.ReplaceAll(tailscaleConfigJSON(socket), "'", "'\\''") + `' ;;
 *) exit 99 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "tailscale"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return filepath.Join(dir, "tailscale")
}

func useMacTailscale(t *testing.T, files fstest.MapFS) {
	t.Helper()
	previous := localTailscaleHost
	localTailscaleHost = tailscaleHost{"darwin", files, 501}
	t.Cleanup(func() { localTailscaleHost = previous })
}

func TestEnsureTailscale(t *testing.T) {
	const socket = tailscaleTarget
	const status = `{"Version":"1.106.3","BackendState":"Running","Self":{"DNSName":"mac.example.ts.net."}}`
	for _, tc := range []struct {
		name, initial        string
		wantWrite, wantError bool
	}{
		{"missing", `{}`, true, false},
		{"matching", tailscaleConfigJSON(socket), false, false},
		{"unrelated port", `{"TCP":{"443":{"HTTPS":true}},"Web":{"mac.example.ts.net:443":{"Handlers":{"/":{"Text":"keep"}}}},"AllowFunnel":{"mac.example.ts.net:443":true}}`, true, false},
		{"other backend", tailscaleConfigJSON("tcp://127.0.0.1:9999"), false, true},
		{"raw TCP", `{"TCP":{"17400":{"TCPForward":"127.0.0.1:1234"}}}`, false, true},
		{"foreground", `{"Foreground":{"session":{"TCP":{"17400":{"HTTPS":true}}}}}`, false, true},
		{"Funnel", `{"AllowFunnel":{"mac.example.ts.net:17400":true}}`, false, true},
		{"web without TCP", `{"Web":{"mac.example.ts.net:17400":{"Handlers":{"/":{"Text":"keep"}}}}}`, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := tc.initial
			var writes [][]string
			err := ensureTailscale(context.Background(), socket, tailscaleDaemon, func(_ context.Context, name string, args ...string) ([]byte, error) {
				if name != "tailscale" {
					t.Fatalf("unexpected command %s", name)
				}
				switch strings.Join(args, " ") {
				case "status --json":
					return []byte(status), nil
				case "serve status --json":
					return []byte(config), nil
				default:
					writes = append(writes, args)
					config = tailscaleConfigJSON(socket)
					return nil, nil
				}
			})
			if (err != nil) != tc.wantError || (len(writes) == 1) != tc.wantWrite {
				t.Fatalf("writes %v error %v", writes, err)
			}
			if tc.wantWrite && !reflect.DeepEqual(writes[0], []string{"serve", "--bg", "--tcp=17400", socket}) {
				t.Fatalf("unexpected mutation %v", writes)
			}
		})
	}
}

func TestEnsureTailscaleFailures(t *testing.T) {
	for _, mode := range []string{"status failed", "status invalid", "stopped", "no hostname", "config failed", "config invalid", "configure failed", "verification failed", "verification invalid", "verification read failed"} {
		t.Run(mode, func(t *testing.T) {
			writes := 0
			err := ensureTailscale(context.Background(), "/tmp/ts.sock", tailscaleDaemon, func(_ context.Context, _ string, args ...string) ([]byte, error) {
				switch strings.Join(args, " ") {
				case "status --json":
					switch mode {
					case "status failed":
						return nil, errors.New("unavailable")
					case "status invalid":
						return []byte("invalid"), nil
					case "stopped":
						return []byte(`{"BackendState":"Stopped"}`), nil
					case "no hostname":
						return []byte(`{"BackendState":"Running"}`), nil
					}
					return []byte(`{"Version":"1.106.3","BackendState":"Running","Self":{"DNSName":"mac.example.ts.net"}}`), nil
				case "serve status --json":
					if mode == "config failed" || (mode == "verification read failed" && writes != 0) {
						return nil, errors.New("unavailable")
					}
					if mode == "config invalid" || (mode == "verification invalid" && writes != 0) {
						return []byte("invalid"), nil
					}
					return []byte(`{}`), nil
				default:
					writes++
					if mode == "configure failed" {
						return nil, errors.New("permission denied")
					}
					return nil, nil
				}
			})
			if err == nil {
				t.Fatal("failure reported success")
			}
		})
	}
}

func TestEnsureTailscaleWaitsForMacVPN(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	for _, tc := range []struct {
		name, state, bundle string
		commandError        error
		wantCli             bool
	}{
		{"standalone connected", "Connected", "io.tailscale.ipn.macsys", nil, true},
		{"App Store connected", "Connected", "io.tailscale.ipn.macos", nil, true},
		{"disconnected", "Disconnected", "io.tailscale.ipn.macsys", nil, false},
		{"connecting", "Connecting", "io.tailscale.ipn.macsys", nil, false},
		{"disconnecting", "Disconnecting", "io.tailscale.ipn.macsys", nil, false},
		{"other Tailscale variant connected", "Connected", "io.tailscale.ipn.macos", nil, false},
		{"unrelated VPN", "Connected", "other.vpn", nil, false},
		{"missing VPN", "", "", nil, false},
		{"check failed", "Connected", "io.tailscale.ipn.macsys", errors.New("scutil failed"), false},
		{"cancelled", "", "", context.Canceled, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []string
			cli := tailscaleGui
			if tc.name == "App Store connected" {
				cli = tailscaleAppStore
			}
			err := ensureTailscale(context.Background(), tailscaleTarget, cli, func(_ context.Context, name string, args ...string) ([]byte, error) {
				call := name + " " + strings.Join(args, " ")
				calls = append(calls, call)
				switch call {
				case "/usr/sbin/scutil --nc list":
					return fmt.Appendf(nil, "Available network connection services:\n* (Connected) other VPN (other.vpn) \"Other\" [VPN:other.vpn]\n* (%s) fixture VPN (%s) \"Renamed (Connected) VPN\" [VPN:%s]\n", tc.state, tc.bundle, tc.bundle), tc.commandError
				case tailscaleAppPath + " status --json":
					return []byte(`{"BackendState":"Running","Self":{"DNSName":"mac.example.ts.net."}}`), nil
				case tailscaleAppPath + " serve status --json":
					return []byte(tailscaleConfigJSON(tailscaleTarget)), nil
				default:
					t.Fatalf("unexpected command %s", call)
					return nil, nil
				}
			})
			want := []string{"/usr/sbin/scutil --nc list"}
			if tc.wantCli {
				want = append(want, tailscaleAppPath+" status --json", tailscaleAppPath+" serve status --json")
			}
			if !reflect.DeepEqual(calls, want) || (err == nil) != tc.wantCli {
				t.Fatalf("calls %v, error %v", calls, err)
			}
			if tc.commandError != nil && !errors.Is(err, tc.commandError) {
				t.Fatalf("lost command error: %v", err)
			}
		})
	}
}

func TestMacTailscaleBackend(t *testing.T) {
	for _, tc := range []struct {
		name   string
		files  fstest.MapFS
		uid    int
		groups string
		want   tailscaleCli
	}{
		{"upstream root-only plist", fstest.MapFS{tailscaleDaemonPlist: {Mode: 0700}}, 501, "", tailscaleCli{path: "/usr/local/bin/tailscale", socket: tailscaleMacSocket}},
		{"App Store", fstest.MapFS{strings.TrimPrefix(tailscaleAppPath, "/"): {}}, 501, "", tailscaleAppStore},
		{"standalone root", fstest.MapFS{tailscaleSystemExtension: {}}, 0, "", tailscaleGui},
		{"standalone admin", fstest.MapFS{tailscaleSystemExtension: {}}, 501, "staff admin wheel", tailscaleGui},
		{"standalone standard", fstest.MapFS{tailscaleSystemExtension: {}}, 501, "staff", tailscaleStandardAccount},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := tailscaleHost{"darwin", tc.files, tc.uid}
			got, err := host.backend(context.Background(), func(_ context.Context, name string, args ...string) ([]byte, error) {
				if name == "/usr/bin/plutil" && tc.name == "upstream root-only plist" {
					return nil, os.ErrPermission
				}
				if tc.groups == "" || name != "/usr/bin/id" || strings.Join(args, " ") != "-Gn 501" {
					t.Fatalf("unexpected command %s %v", name, args)
				}
				return []byte(tc.groups), nil
			})
			if err != nil || got != tc.want {
				t.Fatalf("backend %v, error %v", got, err)
			}
		})
	}
}

func TestMissingTailscaleApp(t *testing.T) {
	useMacTailscale(t, fstest.MapFS{})
	_, problem := overviewRemoteAddresses(context.Background(), true, func(context.Context, string, ...string) ([]byte, error) {
		t.Fatal("looked up VPN status without an installed app")
		return nil, nil
	})
	if !strings.Contains(problem, "cannot find the Tailscale app executable") {
		t.Fatal(problem)
	}
}

func TestTailscaleVpnCheckWithoutPath(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("requires macOS scutil")
	}
	t.Setenv("PATH", t.TempDir())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tailscaleGui.checkVpn(ctx, overviewOutput); err != nil && !strings.HasPrefix(err.Error(), "waiting for the Tailscale VPN") {
		t.Fatal(err)
	}
}

func TestTailscaleRejectsAmbiguousForwarding(t *testing.T) {
	for _, data := range []string{
		`{"TCP":{"17400":{"TCPForward":"127.0.0.1:17401","HTTPS":true}}}`,
		`{"TCP":{"17400":{"TCPForward":"127.0.0.1:17401","HTTP":true}}}`,
		`{"TCP":{"17400":{"TCPForward":"127.0.0.1:17401","TerminateTLS":"mac.example.ts.net"}}}`,
		`{"TCP":{"17400":{"TCPForward":"127.0.0.1:17401","ProxyProtocol":2}}}`,
		`{"TCP":{"17400":{"TCPForward":"127.0.0.1:17401"}},"Web":{"mac.example.ts.net:17400":{}}}`,
		`{"TCP":{"17400":{"TCPForward":"127.0.0.1:17401"}},"AllowFunnel":{"mac.example.ts.net:17400":true}}`,
		`{"TCP":{"17400":{"TCPForward":"127.0.0.1:17401"}},"Foreground":{"session":{"TCP":{"17400":{}}}}}`,
	} {
		var config tailscaleServeConfig
		if err := json.Unmarshal([]byte(data), &config); err != nil {
			t.Fatal(err)
		}
		if config.forwardsTo("mac.example.ts.net", tailscaleTarget) {
			t.Fatal("ambiguous forwarding accepted")
		}
	}
}

func TestMixedInstallationUsesDaemonForDiscovery(t *testing.T) {
	useMacTailscale(t, fstest.MapFS{"Library/LaunchDaemons/sh.brew.tailscale.plist": {}, tailscaleSystemExtension: {}})
	daemonCli := installTailscaleFixture(t, tailscaleTarget)
	guiDir := t.TempDir()
	marker := filepath.Join(guiDir, "invoked")
	t.Setenv("GUI_MARKER", marker)
	if err := os.WriteFile(filepath.Join(guiDir, "tailscale"), []byte("#!/bin/sh\n: > \"$GUI_MARKER\"\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", guiDir)
	daemon := filepath.Join(filepath.Dir(daemonCli), "tailscaled")
	for _, tc := range []struct {
		name, program, problem string
		err                    error
	}{
		{"configured", daemon, "", nil},
		{"missing CLI", filepath.Join(guiDir, "missing", "tailscaled"), "Tailscale executable is missing:", nil},
		{"relative daemon", "tailscaled", "expected an absolute tailscaled", nil},
		{"unreadable plist", "", "cannot read Tailscale service", os.ErrPermission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			command := func(ctx context.Context, name string, args ...string) ([]byte, error) {
				if name == "/usr/bin/plutil" {
					return []byte(tc.program + "\n"), tc.err
				}
				if len(args) == 0 || args[0] != "--socket=/var/run/tailscaled.socket" {
					t.Fatalf("unbound daemon command: %s %v", name, args)
				}
				return overviewOutput(ctx, name, args[1:]...)
			}
			addresses, problem := overviewRemoteAddresses(context.Background(), true, command)
			if tc.problem == "" {
				if problem != "" || !reflect.DeepEqual(addresses, []string{"https://mac.example.ts.net:17400"}) {
					t.Fatalf("addresses=%v problem=%q", addresses, problem)
				}
			} else if len(addresses) != 0 || !strings.Contains(problem, tc.problem) {
				t.Fatalf("addresses=%v problem=%q", addresses, problem)
			}
			if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("GUI wrapper invoked", err)
			}
		})
	}
}

func TestCancelledGuiCommand(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := overviewOutput(ctx, tailscaleAppPath, "status", "--json"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
