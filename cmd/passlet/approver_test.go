//go:build !agentonly

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"passlet.dev/passlet/testutil/testkeys"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"passlet.dev/passlet/internal/passlet"
)

func approverTestPaths(t *testing.T) (string, string) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "passlet-approver-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	t.Setenv("HOME", dir)
	helper := filepath.Join(dir, "helper")
	// Health checks must never invoke the approval helper.
	if err := os.WriteFile(helper, []byte("#!/bin/sh\ntouch '"+filepath.Join(dir, "invoked")+"'\nexit 1\n"), 0700); err != nil {
		t.Fatal(err)
	}
	writePairingConfig(t, dir, false)
	return dir, helper
}

func TestApproverRejectsUnsafeConfiguration(t *testing.T) {
	dir, helper := approverTestPaths(t)
	plain := filepath.Join(dir, "not-executable")
	if err := os.WriteFile(plain, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"unknown flag", []string{"--unknown"}, "flag provided but not defined"},
		{"relative helper", []string{"--helper", "relative"}, "approver_requires_absolute_helper"},
		{"positional argument", []string{"--helper", helper, "unexpected"}, "approver_requires_absolute_helper"},
		{"missing helper", []string{"--helper", filepath.Join(dir, "missing")}, "helper_unavailable"},
		{"directory helper", []string{"--helper", dir}, "helper_unavailable"},
		{"nonexecutable helper", []string{"--helper", plain}, "helper_unavailable"},
		{"removed listener flag", []string{"--tailscale-listen", "127.0.0.1:17401"}, "flag provided but not defined"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			socket := passlet.DefaultSocket()
			args := tc.args
			err := approver(context.Background(), args)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v; want %s", err, tc.want)
			}
			if _, err := os.Stat(socket); !os.IsNotExist(err) {
				t.Fatal("invalid configuration created a socket")
			}
		})
	}
}

func TestApproverReadsConfigurationBeforeBinding(t *testing.T) {
	dir, helper := approverTestPaths(t)
	t.Setenv("HOME", dir)
	configDir := filepath.Join(dir, ".config", "passlet")
	if err := os.MkdirAll(configDir, 0700); err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(configDir, "approver.toml")
	if err := os.WriteFile(config, []byte(`unexpected = true`), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"--helper", helper}
	if err := approver(context.Background(), args); err == nil || !strings.Contains(err.Error(), "invalid_approver_config") {
		t.Fatalf("invalid config: %v", err)
	}
	if _, err := os.Stat(passlet.DefaultSocket()); !os.IsNotExist(err) {
		t.Fatal("invalid config created a socket")
	}
}

func TestApproverStartupFailuresReleaseSocket(t *testing.T) {
	for _, mode := range []string{"socket occupied", "audit unavailable", "Tailscale port occupied", "Tailscale unavailable"} {
		t.Run(mode, func(t *testing.T) {
			dir, helper := approverTestPaths(t)
			socket := passlet.DefaultSocket()
			enabled := false
			switch mode {
			case "socket occupied":
				if err := os.MkdirAll(passlet.DefaultSocket(), 0700); err != nil {
					t.Fatal(err)
				}
			case "audit unavailable":
				if err := os.MkdirAll(filepath.Join(passlet.StateDir(), "audit.sqlite"), 0700); err != nil {
					t.Fatal(err)
				}
			default:
				enabled = true
				if mode == "Tailscale port occupied" {
					l, err := net.Listen("tcp4", tailscaleBackend)
					if err != nil {
						t.Fatal(err)
					}
					defer l.Close()
				} else {
					t.Setenv("PATH", t.TempDir())
				}
			}
			writePairingConfig(t, dir, enabled)
			err := approver(context.Background(), []string{"--helper", helper})
			if err == nil {
				t.Fatal("startup unexpectedly succeeded")
			}
			if mode == "audit unavailable" && err.Error() != "audit_unavailable" {
				t.Fatal(err)
			}
			if mode == "socket occupied" {
				if err := os.Remove(socket); err != nil {
					t.Fatal(err)
				}
			}
			l, err := passlet.ListenUnix(socket)
			if err != nil {
				t.Fatalf("failed startup retained socket or lock: %v", err)
			}
			l.Close()

		})
	}
}

func TestApproverHealthAndCancellation(t *testing.T) {
	for _, mode := range []string{"disabled", "standalone offline, no token", "daemon and standalone", "Homebrew daemon", "Homebrew legacy label"} {
		t.Run(mode, func(t *testing.T) {
			enabled := mode != "disabled"
			files := fstest.MapFS{tailscaleSystemExtension: {}}
			switch mode {
			case "Homebrew daemon":
				files = fstest.MapFS{"Library/LaunchDaemons/sh.brew.tailscale.plist": {}}
			case "Homebrew legacy label":
				files["Library/LaunchDaemons/homebrew.mxcl.tailscale.plist"] = &fstest.MapFile{}
			case "daemon and standalone":
				files[tailscaleDaemonPlist] = &fstest.MapFile{}
				files["Library/Tailscale/ipnport"] = &fstest.MapFile{Mode: os.ModeSymlink, Data: []byte("49184")}
				files["Library/Tailscale/sameuserproof-49184"] = &fstest.MapFile{Mode: 0}
			}
			useMacTailscale(t, files)
			var calls []string
			dir, helper := approverTestPaths(t)
			socket := passlet.DefaultSocket()
			writePairingConfig(t, dir, enabled)
			fixtureCli := installTailscaleFixture(t, tailscaleTarget)
			t.Setenv("PATH", t.TempDir())
			configured := false
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				defer close(done)
				done <- approverWithCommand(ctx, []string{"--helper", helper}, func(ctx context.Context, name string, args ...string) ([]byte, error) {
					calls = append(calls, strings.Join(append([]string{name}, args...), " "))
					if name == "/usr/bin/plutil" {
						if mode == "daemon and standalone" {
							return []byte("/bin/sh\n"), nil
						}
						return []byte(filepath.Join(filepath.Dir(fixtureCli), "tailscaled") + "\n"), nil
					}
					if name == "/usr/bin/id" {
						return []byte("staff"), nil
					}
					if name == "/usr/sbin/scutil" {
						return []byte("* (Disconnected)"), nil
					}
					if len(args) > 0 && args[0] == "--socket=/var/run/tailscaled.socket" {
						args = args[1:]
					}
					switch strings.Join(args, " ") {
					case "serve status --json":
						if !configured {
							return []byte("{}"), nil
						}
					case "serve --bg --tcp=17400 " + tailscaleTarget:
						configured = true
						return nil, nil
					}
					if name == tailscaleNixDaemon.path {
						name = fixtureCli
					}
					return overviewOutput(ctx, name, args...)
				})
			}()
			t.Cleanup(func() {
				cancel()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("server did not stop")
				}
			})
			deadline := time.Now().Add(5 * time.Second)
			for {
				healthCtx, stop := context.WithTimeout(context.Background(), 100*time.Millisecond)
				err := passlet.Health(healthCtx, "unix://"+socket)
				stop()
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("server never became healthy: %v", err)
				}
				time.Sleep(10 * time.Millisecond)
			}
			if enabled {
				if err := overviewHealth(ctx, tailscaleTarget); err != nil {
					t.Fatalf("paired loopback listener: %v", err)
				}
			}
			if _, err := os.Stat(filepath.Join(dir, "invoked")); !os.IsNotExist(err) {
				t.Fatal("health invoked approval helper")
			}
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("shutdown timed out")
			}
			var want []string
			switch mode {
			case "standalone offline, no token":
				want = []string{"/usr/bin/id -Gn 501"}
			case "daemon and standalone", "Homebrew daemon", "Homebrew legacy label":
				label := "com.tailscale.tailscaled"
				cli := tailscaleNixDaemon.path
				if mode != "daemon and standalone" {
					cli = fixtureCli
					label = "sh.brew.tailscale"
					if mode == "Homebrew legacy label" {
						label = "homebrew.mxcl.tailscale"
					}
				}
				want = append(want, "/usr/bin/plutil -extract ProgramArguments.0 raw -o - /Library/LaunchDaemons/"+label+".plist")
				cli += " --socket=/var/run/tailscaled.socket"
				want = append(want, cli+" status --json", cli+" serve status --json", cli+" serve --bg --tcp=17400 "+tailscaleTarget, cli+" serve status --json")
			}
			if !reflect.DeepEqual(calls, want) {
				t.Fatalf("calls %v, want %v", calls, want)
			}
			for _, path := range []string{socket} {
				l, err := passlet.ListenUnix(path)
				if err != nil {
					t.Fatalf("shutdown retained socket or lock: %v", err)
				}
				l.Close()
			}
		})
	}
}

func TestTailscaleBackendDetectionFailures(t *testing.T) {
	// A symlink loop simulates a filesystem error other than a missing installation.
	for _, path := range []string{tailscaleDaemonPlist, tailscaleSystemExtension, "id"} {
		t.Run(path, func(t *testing.T) {
			root := t.TempDir()
			name := filepath.Join(root, path)
			if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(name, name); err != nil {
				t.Fatal(err)
			}
			if path == "id" {
				if err := os.MkdirAll(filepath.Join(root, tailscaleSystemExtension), 0700); err != nil {
					t.Fatal(err)
				}
			}
			previous := localTailscaleHost
			localTailscaleHost = tailscaleHost{"darwin", os.DirFS(root), 501}
			t.Cleanup(func() { localTailscaleHost = previous })
			command := func(context.Context, string, ...string) ([]byte, error) {
				return nil, errors.New("group lookup failed")
			}
			dir, helper := approverTestPaths(t)
			writePairingConfig(t, dir, true)
			_, problem := overviewRemoteAddresses(context.Background(), true, command)
			err := approverWithCommand(context.Background(), []string{"--helper", helper}, command)
			if err == nil || problem == "" || err.Error() != problem {
				t.Fatalf("startup %v, overview %q", err, problem)
			}
		})
	}
}

func writePairingConfig(t *testing.T, home string, tailscale bool) {
	t.Helper()
	testkeys.Write(t, home)
	os.MkdirAll(filepath.Join(home, ".config", "passlet"), 0700)
	data := fmt.Sprintf("tailscale = %t\n", tailscale)
	if err := os.WriteFile(filepath.Join(home, ".config", "passlet", "approver.toml"), []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestApproverRejectsInvalidPairingKeyBeforeBinding(t *testing.T) {
	dir, helper := approverTestPaths(t)
	if err := os.WriteFile(filepath.Join(dir, ".local", "share", "passlet", "approver.pem"), []byte("invalid existing key"), 0600); err != nil {
		t.Fatal(err)
	}
	err := approver(context.Background(), []string{"--helper", helper})
	if err == nil || err.Error() != "invalid_agent_private_key" {
		t.Fatalf("unexpected startup result: %v", err)
	}
	if _, err := os.Stat(passlet.DefaultSocket()); !os.IsNotExist(err) {
		t.Fatal("unpaired service created a listener")
	}
	if got := doctorFailureMessage(err); !strings.Contains(got, "PKCS#8 PEM") {
		t.Fatal(got)
	}
}

func TestApproverGeneratesDefaultPairingKey(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	if _, err := passlet.LoadOrCreatePairingKey(filepath.Join(passlet.StateDir(), "approver.pem"), filepath.Join(passlet.StateDir(), "approver.pub")); err != nil {
		t.Fatal(err)
	}
	if _, err := passlet.ReadPrivateKey(filepath.Join(passlet.StateDir(), "approver.pem")); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(passlet.StateDir(), "approver.pub"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := passlet.ParsePublicKey(string(data)); err != nil {
		t.Fatal(err)
	}
}
