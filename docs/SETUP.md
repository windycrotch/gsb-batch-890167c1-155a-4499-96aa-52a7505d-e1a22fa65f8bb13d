# Setup and troubleshooting

Install Approver on each approving Mac and Agent on each machine that requests access. No machine-wide daemon or root service is needed on the Mac. Setup, approval, and login startup run as the logged-in person.

## GitHub onboarding

Run `passlet approver github setup` on your Approver Mac and enter your GitHub handle, or use `passlet approver github setup --handle alice`. The app name is pre-filled as `passlet-alice` and remains editable on GitHub. Long handles are shortened to fit GitHub’s 34-character app-name limit. Setup checks for an existing app with that name before opening the browser and stops with a settings link if found. GitHub still validates names during creation. The loopback listener runs until setup completes or the setup process stops. It uses independent state values for manifest conversion and OAuth, a random callback path, and PKCE. Browser confirmation is required for app registration, installation, and user authorization. The app belongs to that person; install it in any organizations where it should operate. Installing an app does not grant the user access they did not already have.

After app creation and authorization, GitHub's authorization callback redirects the same browser tab to the installation page. Choose **All repositories** for the account or organization. The full default permission set requires an organization owner to approve installation on an organization. GitHub redirects to `http://127.0.0.1:17402/github/installed`; Passlet verifies that installation's app, user, permissions, and accessible repositories before saving credentials and showing success. The listener exists only during setup. If the port is occupied, setup stops before opening the browser; it never silently changes ports. The predictable installation callback is a signal to verify access, not proof of authorization. Manifest conversion and OAuth retain separate random state values, session paths, and PKCE. If GitHub rejects saved authorization, setup directs you to reset and configure again.

If organization approval is pending, Passlet first asks for the organization's GitHub name. It then shows a waiting page naming your app and linking to that organization's installation settings. Ask an organization owner to approve the installation and permissions there. Keep the tab and the `passlet approver github setup` command running, then click “Check approval” after approval. Passlet verifies access to that organization, even if the app is already installed on your personal account. The owner can ignore the localhost page that opens on their machine, and no callback URL needs to be forwarded. If approval is still pending or no selected repositories are accessible, the page lets you check again. Quitting an initial setup before completion does not save its credentials. If setup fails before saving credentials, delete the incomplete personal app from GitHub's Developer settings before restarting. Do not copy callback URLs, OAuth codes, or secret responses into support reports. If Keychain already contains credentials, setup asks for Touch ID to read the configured app identity and opens GitHub’s installation page without replacing credentials. Use `passlet approver github reset` to deliberately remove local credentials before starting over; protected items may not appear in Keychain Access.

The setup-complete page includes an optional logo step. Open your GitHub App settings in a separate window, drag the displayed logo onto the logo area under “Display information”, then click “Set new avatar”. The settings link targets that section directly in browsers that support text fragments. The logo is hosted at https://passlet.dev/passlet-github-app-logo.png, so it remains available after setup exits. A download link is available if your browser does not support dragging the image into GitHub.

App/account identity and tokens are stored together in one protected Keychain item. There is no separate metadata file. Noninteractive status checks do not unlock credentials or display account identity.


## Login startup

[Homebrew or Home Manager](INSTALLATION.md) installs the per-user LaunchAgent and manages updates and removal. It starts at graphical login and restarts failures with a ten-second throttle. Startup never runs provider setup or unlocks Keychain. Do not edit the generated plist or install the service through another manager.

Run `passlet doctor` to check availability. For launchd details use `launchctl print gui/$(id -u)/dev.passlet.agent`. If startup fails, verify you are in the logged-in Mac's graphical session and check this output for its last exit status. Reinstall the Homebrew cask or reactivate Home Manager after correcting the problem.

Use `passlet approver stop` and `passlet approver restart` to manage the installed Homebrew or Home Manager service. Stop unloads the job so launchd does not immediately respawn it, then waits for the old process to exit. If stopping fails or times out, restart aborts without registering another service. It stays stopped until you restart it, reactivate/reinstall the package, or log in again. Restart reads the installed service definition and configuration without rewriting package-managed files. For Nix changes, activate your Home Manager or nix-darwin configuration first; restart does not evaluate or apply Nix configuration. These commands run as your logged-in Mac user, without sudo.

To test a checkout, build it first, then temporarily stop the installed service and run the checkout in the foreground:

```sh
passlet approver stop
./build/Passlet.app/Contents/MacOS/passlet approver start
# After stopping the foreground process with Ctrl-C:
passlet approver restart
```

Use a signed development build for Touch ID and Keychain access. The checkout uses your existing configuration, pairings, and credentials. If you build only the Go CLI, pass `--helper /absolute/path/to/PassletHelper` to `approver start` to use a compatible signed helper. `start` runs the current binary in the foreground. `restart` always restores the installed package, even when invoked from a checkout. `reload` is not implemented; use restart to apply configuration changes. A private lock prevents two approvers from replacing each other's active socket. Never delete a live socket or its lock to work around an error.

Uninstalling through the package manager removes startup while retaining credentials and audit history. Sleep temporarily makes the Mac unavailable; delivered tokens remain usable.

## Pair agents

Successful `passlet approver github setup` pairs the local Agent automatically and switches its saved connection to this Mac, replacing any saved remote endpoint. Existing keys are reused. If the local Agent was revoked, setup requires explicit pairing instead of restoring its access.

Installation, service startup, and Tailscale settings are declarative. Pairing is managed by Passlet and survives Home Manager rebuilds. There are no public keys or pairing secrets to copy into Nix configuration.

On your Mac, run:

```sh
passlet approver pair
```

For a remote Agent connecting through Tailscale, use the printed HTTPS command. A standard account using the standalone Mac app prints only the local command. In that case, copy its fresh code and run the following on the remote Agent, substituting the Mac’s full Tailscale DNS name:

```sh
passlet pair --endpoint https://your-mac.your-tailnet.ts.net:17400 --code <code>
```

For the default socket on the Agent, omit the endpoint. This applies both to a local Agent on the Mac and to an SSH-forwarded socket at `~/.local/share/passlet/passlet.sock`:

```sh
passlet pair --code <code>
```

Approve the Agent's suggested `user@hostname` label on your Mac with Touch ID. Only approve a pairing you initiated. Pairing does not unlock or inspect provider credentials. Each newly issued credential still needs approval. The Agent can reuse unexpired grants from its private file cache.

The random pairing code pins the Approver's Ed25519 public key and carries a 256-bit secret. It expires after ten minutes, is consumed before approval, and can be used once. Creating a new code invalidates the previous code. A denied or interrupted pairing needs a fresh code. Treat the code as a temporary secret, share it only with your intended Agent, and avoid recording it in logs or screenshots.

Passlet creates missing private keys using Go's standard library and preserves existing keys. Each user on each machine has a separate key in `~/.local/share/passlet/agent.pem`; the Mac's key is `approver.pem`. These files stay private and never enter Git or the Nix store. The Agent saves its endpoint and Approver pin atomically in `connection.json`. The Approver saves trusted Agent labels and keys in `pairings.json`. All connections use mutually authenticated TLS 1.3, including local and SSH sockets. Pairing identifies possession of a key, not a particular executable. Other processes running under that account, and root, remain trusted.

Manage paired Agents on the Mac:

```sh
passlet approver agents list
passlet approver agents revoke alice@hetzner
```

Revocation takes effect on subsequent requests without restarting the service, including requests on an existing connection. It does not revoke GitHub tokens already issued to that Agent. Revoke an existing name before pairing a different key under the same name.

Commands select their endpoint in this order: `--endpoint`, `PASSLET_ENDPOINT`, the saved pairing, then the local socket. An endpoint override does not change the pinned Approver key. Unset `PASSLET_ENDPOINT` before pairing. Use `passlet doctor` to check an existing pairing.

When upgrading from v0.5.0, remove `programs.passlet.agent`, `programs.passlet.service.agents`, and `programs.passlet.service.privateKeyFile` from Home Manager. Remove `agents` and `private_key_file` from manually managed `approver.toml`. Keep service and Tailscale settings. Upgrade both ends. Successful GitHub setup pairs the local Agent automatically; pair other Agents explicitly. Old `agent.toml` and `endpoint` files are unused and may be removed. Existing private keys at the default paths are retained.

## SSH forwarding

Local and SSH Agents use the same `~/.local/share/passlet/passlet.sock` on the Mac. The Approver creates it on startup with mode `0600` in a private directory. There are no per-tunnel sockets. The paired key determines the displayed name on every transport.

For an account named `alice`, add this to `~/.ssh/config` on the Approver Mac:

```sshconfig
Host hetzner
    User alice
    RemoteForward /home/alice/.local/share/passlet/passlet.sock /Users/alice/.local/share/passlet/passlet.sock
    ExitOnForwardFailure yes
```

SSH creates the first socket on Hetzner, whose parent directory must exist with mode `0700`. Keep `ssh hetzner` open for a shell and tunnel, or use `ssh -NT hetzner` for just the tunnel. Other servers can forward to the same Mac socket and authenticate using their own keys.

To share the tunnel across SSH sessions, add `ControlMaster auto`, `ControlPersist 10m`, and `ControlPath ~/.ssh/master-%C` to that host block. The master connection owns the forward and remains open for ten minutes after the last session exits. Start a new master connection when changing forwarding settings, since an existing master retains its previous configuration.

Resetting a disposable sandbox removes its Agent key and saved pairing. Pair the replacement sandbox again and revoke the old Agent on your Mac. Reusing a hostname does not restore its identity.

`passlet approver doctor` checks the shared local listener. It cannot determine whether an SSH tunnel is connected. Run `passlet doctor` on the remote machine to check the complete authenticated connection. Missing or stale forwarded sockets receive tunnel troubleshooting advice.

## SSH server configuration

Use a separate remote Unix account per person and a mode-0700 directory for each forwarded socket. The server's sshd must allow stream-local forwarding. An administrator can scope these settings to the intended users:

```text
Match User alice,bob
    AllowStreamLocalForwarding yes
    StreamLocalBindMask 0177
    StreamLocalBindUnlink yes
```

Validate sshd configuration before reloading it and retain an existing admin session. `StreamLocalBindUnlink` on the server allows a new tunnel to replace its stale remote socket after disconnect. The SSH client's setting alone does not configure remote sshd. When the server cannot enable it, inspect the old tunnel and remove only your own stale forwarded socket before reconnecting. Replacing a live forward would interrupt requests.

After pairing her Agent, Alice runs this from her Mac:

```sh
ssh -NT -o ExitOnForwardFailure=yes \
  -R /home/alice/.local/share/passlet/passlet.sock:"$HOME/.local/share/passlet/passlet.sock" alice@hetzner
```

Bob uses `/home/bob/.local/share/passlet/passlet.sock` and `bob@hetzner` from his Mac. Each remote account pairs with `passlet pair --endpoint unix:///home/alice/.local/share/passlet/passlet.sock --code <code>`, using Bob’s path for Bob. The paths are absolute, not `~`; Unix socket paths must be short enough for the platform (Passlet limits its local listener to 103 bytes). No new TCP listener is opened by this transport.

Unix permissions isolate Alice from Bob, but not either from remote root or other processes sharing their account. Never describe this as attesting the agent executable. Root can request approval through either socket and read delivered tokens. A compromised same-user process can also request approval; examine the scopes in the native prompt.

## Tailscale

Enable `programs.passlet.service.tailscale = true;` with Home Manager, or merge `tailscale = true` into the Homebrew Approver configuration. Restart after changing configuration. Configuring Serve requires a running, signed-in Tailscale installation and permission to change its forwarding rules. Passlet never invokes sudo or changes tailnet policy.

On macOS, startup, pairing, and diagnostics use the CLI from the selected installation. For nix-darwin, Passlet uses the system profile’s `tailscale`. For Homebrew and the upstream system daemon, it uses the CLI installed alongside the service’s `tailscaled`. All three system-service layouts use the daemon socket at `/var/run/tailscaled.socket`. For the GUI app, it runs the executable inside `/Applications/Tailscale.app` in CLI mode. Shell aliases and PATH wrappers are unnecessary.

The Approver binds `127.0.0.1:17401` and configures `tailscale serve --bg --tcp=17400 tcp://127.0.0.1:17401`. [Serve forwards the encrypted TCP stream](https://tailscale.com/docs/reference/tailscale-cli/serve) without terminating TLS. Passlet authenticates both peers and encrypts tokens itself, so it works with the GUI Tailscale app without giving its sandbox access to Unix sockets. Tailnet HTTPS certificates are not needed. Agents still use `https://your-mac.your-tailnet.ts.net:17400`, with the Approver public key pinned in their pairing configuration.

When the CLI is available, startup reuses matching forwarding, creates it when absent, and refuses conflicts without changing unrelated ports. For the macOS app, startup first checks the VPN connection with `/usr/sbin/scutil` and leaves the Tailscale CLI alone until the App Store or standalone app’s VPN is connected. A system daemon installed by nix-darwin, Homebrew, or `tailscaled install-system-daemon` bypasses this app-specific check and keeps priority when both are installed. The installed service retries every 10 seconds while waiting, so Tailscale can finish connecting after login. A foreground start exits with a waiting message, rerun it after the VPN connects. If port 17400 still has an old Passlet HTTPS proxy, verify it belongs to Passlet and remove only that route with `tailscale serve --https=17400 off` before restarting. Never reset unrelated Serve configuration. When Passlet can inspect the configuration, it rejects Funnel and TLS termination on this route.

The Standalone macOS Tailscale app offers its CLI only to administrator accounts. When Passlet uses that app on a standard account, the Approver starts even while the VPN is offline. It leaves forwarding setup to an administrator, and `passlet approver doctor` reports that forwarding is unchecked. Pairing still prints the local or SSH pairing code while the VPN is offline.

With the standalone app connected, an administrator can run the following in a terminal to select its CLI for this shell session:

```sh
tailscale_app() { TAILSCALE_BE_CLI=1 /Applications/Tailscale.app/Contents/MacOS/Tailscale "$@"; }
```

Configure the persistent route once:

1. Run `tailscale_app serve status --json` and inspect port `17400`. Reuse an existing raw TCP forward to `127.0.0.1:17401` if it is tailnet-only. If another route, foreground handler, Funnel, or TLS termination uses that port, resolve the conflict before proceeding.
2. If port `17400` is unused, run `tailscale_app serve --bg --tcp=17400 tcp://127.0.0.1:17401`.
3. Run `tailscale_app serve status --json` again. Confirm that `TCP["17400"].TCPForward` is `127.0.0.1:17401`, with raw TCP, no web handler, and Funnel disabled for that port. Tailscale keeps this configuration across restarts.

Permit intended devices on TCP 17400 in tailnet policy. Pairing additionally distinguishes users on a shared server. Caller IP headers and Tailscale device names do not establish identity. Approval prompts show the trusted key's configured label; audit events record that label and its key fingerprint.

`passlet approver doctor` checks Tailscale status, the loopback listener, and Serve forwarding. It explains missing or mismatched configuration without changing it. Run `passlet doctor` on the Agent to verify end-to-end connectivity and authentication.

Disabling Tailscale stops the loopback listener after restart. The saved Serve route remains but cannot reach Passlet. To remove it, first verify it still belongs to Passlet, then use `tailscale serve --tcp=17400 off`.

## Coding-agent sandboxes

For HTTPS endpoints, Passlet uses the environment's proxy settings, including `HTTPS_PROXY` and `NO_PROXY`. Pairing and authenticated requests retain end-to-end TLS with the Approver key pinned. The proxy can see the destination and interrupt the connection, but cannot read credentials or impersonate the Approver. Unix sockets bypass proxies.

When Codex reports disabled networking and a connection is denied, Passlet identifies the sandbox restriction. Missing sockets, refused connections, and timeouts retain their own troubleshooting messages. Configure the required endpoint access, or approve running the individual Passlet command outside the sandbox. Do not automatically enable unrestricted networking or exclude every Passlet command.

A sandbox must allow connections to the selected Unix socket and writes to the grant cache in `~/.local/share/passlet/grants`. The other pairing files under `~/.local/share/passlet` only need to be readable. Create the cache directory before the first sandboxed run, because a sandbox that allows writes only inside it cannot create it:

```sh
mkdir -p -m 700 ~/.local/share/passlet/grants
```

On a local Mac, the socket is `~/.local/share/passlet/passlet.sock`. Use the absolute path when configuring an allowlist. Do not make the socket world-accessible to work around a sandbox denial.

Claude Code's sandbox blocks Unix sockets and writes outside the project by default. On macOS, allow the socket and the grant cache in Claude Code settings:

```json
{
  "sandbox": {
    "network": {
      "allowUnixSockets": ["/Users/alice/.local/share/passlet/passlet.sock"]
    },
    "filesystem": {
      "allowWrite": ["~/.local/share/passlet/grants"]
    }
  }
}
```

Inside the macOS sandbox, `gh` fails certificate verification unless `sandbox.enableWeakerNetworkIsolation` is `true`, which Claude Code documents as a possible data exfiltration path. Git and the skill's `curl` fallback work without it.

On Linux, Claude Code ignores `allowUnixSockets`, because its filter cannot match socket paths. Set `sandbox.network.allowAllUnixSockets` to `true` instead, with the same `allowWrite` entry. This lets sandboxed commands connect to every Unix socket on the machine, not only Passlet's.

Run `passlet doctor` inside the same sandbox as the failing command. A permission denial can come from filesystem permissions or sandbox policy; it does not prove the Approver is stopped. Compare with a check outside the sandbox when diagnosing policy restrictions, remembering that doctor requests Touch ID approval.

Successful pairing and doctor checks establish access to the Approver. Git and `gh` still need their own network access. On macOS, sandbox restrictions on system trust services can also prevent `gh` from validating HTTPS certificates. Consult the coding agent's sandbox configuration and allow the required access without disabling TLS verification. Opening all network access is not a Passlet requirement.

`passlet exec` removes inherited Git configuration to prevent ambient credential helpers from supplying credentials. It preserves Git's effective `http.proxyAuthMethod` for GitHub through `GIT_HTTP_PROXY_AUTHMETHOD`, accepting only Git's supported authentication methods. An explicitly set `GIT_HTTP_PROXY_AUTHMETHOD` takes precedence. Proxy addresses must remain available through the command's environment, such as `HTTPS_PROXY`; other inherited Git configuration is not copied. Never include proxy credentials in diagnostic output.

When managing plugins through Nix, avoid having both Nix and a plugin manager own the same cache directory. Codex can replace a managed symlink with a directory, causing Home Manager's link-target check to fail on the next rebuild. Resolve only the conflicting plugin cache entry before activation; preserve pairing files, grants, and writable agent configuration. This is a plugin installation conflict, not an Approver failure.

## Diagnostics

`passlet doctor` checks the selected Approver, requests native approval on its Mac, unlocks Keychain, refreshes authorization when needed, saves rotated credentials, and verifies the GitHub identity. It uses the same approval lock and deadline as credential requests, including when called remotely. It returns a failure for denied approval, invalid credentials, or failed verification, and never issues an agent token. Both the Agent and Approver must support the diagnostic endpoint; an older Approver reports that an update is required.

Common failures:

| Failure | Next step |
| --- | --- |
| Approver unavailable | Start the Mac login service; for SSH verify the tunnel and remote socket path; for HTTPS verify Serve and network policy. |
| Directory is not private | Check ownership and set the socket directory to 0700. Do not share it between users. |
| Helper unavailable | Use the signed app bundle and keep CLI/helper together. |
| GitHub setup missing | Run `passlet approver github setup` on the approving Mac. |
| Repository unavailable | Check the app installation, pending organization approvals, and the user's repository access. |
| GitHub denies permission | Confirm the operation and app's maximum permissions; request only the specific missing scope. |
| Approver busy | Complete or cancel the existing request; do not poll or retry automatically. |
| Approval timeout/disconnect | Restore connectivity and make a new explicit request when the user is ready. |
| Authorization expired/invalid | Perform fresh GitHub authorization; do not fall back to a PAT. |

`passlet approver audit --limit 20` shows recent events in a readable format. Add `--json` to output the complete structured records for scripts. An agent using a remote endpoint cannot fetch the Mac's audit history through the transport. The Approver stores its audit log at `~/.local/share/passlet/audit.sqlite`. The audit command reads that file and never creates it. Keep support excerpts limited to needed metadata, even though credentials are excluded.

Corrupted entries are skipped with a warning on stderr; stdout remains JSON. The
limit bounds the recent rows inspected, so corruption can result in fewer entries.
An unreadable database still reports an error.

## Repository groups

Request multiple repositories from the same owner with a comma-separated
`--repos` list. One approval grants access to exactly those repositories, using
the same permissions for each. Different owners require separate grants.

Requests accept up to 100 repositories, subject to transport size limits.
When the repository list exceeds the approval text budget, the last repository
line reads "and X additional repositories". The owner and every permission stay
visible. The token, grant file, and audit record retain the full explicit list;
the abbreviated display does not broaden or reduce access.

## Administrative access

Repository administration uses `--repos owner/repository --permissions administration:write`. Organization permissions require `--org organization`, for example `--org teamniteo --permissions members:write`. Account permissions require `--account your-handle`, for example `--account alice --permissions git_ssh_keys:write`. These three scopes are mutually exclusive. Account requests must match the authenticated GitHub user. Levels are validated per permission, including `admin` where GitHub supports it.

Organization and account requests explicitly approve wide access plus metadata read access to all repositories in that target's installation. They cannot include repository content permissions. The prompt identifies the scope and requested permissions. The intrinsic `metadata: read` permission is omitted from the prompt but retained in the grant, client validation, and audit record. Newly issued grants require exact permission matching, an expiring token, and native approval. The Agent can reuse a cached grant that covers the requested permissions within the same scope and target. Narrow requests remain bounded to fit the native prompt; broad app permissions do not mean an agent can request every permission at once.

`internal/passlet/github_permissions.json` is generated from GitHub's public `app-permissions` OpenAPI schema using `python3 scripts/github-permissions.py path/to/api.github.com.json`. Review the catalog diff and scope classifications before committing updates. The source hash is recorded. Metadata is overridden to read-only; single-file access needs a separate path design, and enterprise-only permissions are excluded. Account permissions are authorized by the user, not an installation's permission map. New organization/account scoped-token combinations require live GitHub validation; API fixtures alone do not establish provider support.

GitHub’s token API schema and app registration accept different permission sets. `manifestExcludedPermissions` records known registration incompatibilities separately; `organization_packages` is omitted from setup and rejected if explicitly requested during setup. Schema generation must not remove these exclusions. The broad defaults still require live registration validation.

### Terminal-led onboarding

`passlet approver github setup` suggests an editable handle from Git's `github.user`, then GitHub CLI account metadata if needed. It never obtains or uses a token from those tools. Press Enter to accept the handle, read the explanation, then press Enter to open GitHub. The terminal also prints a fallback URL. The local page automatically POSTs the manifest to GitHub; create and authorize the app, then install it for an account or organization. Installation verification and Keychain storage proceed automatically after GitHub's callback. Ctrl-C cancels setup and stops the localhost listener. No credentials are saved before verification.

For an existing account, setup unlocks the protected credentials with native approval, starts the same temporary localhost listener, and opens the existing app’s installation page. It waits for GitHub’s callback and verifies the installation without replacing credentials. Recovery after installing while Passlet was stopped remains a separate follow-up scenario. The random OAuth callback is only for the original authorization.

### Reset GitHub credentials

Run `passlet approver github reset` to remove the protected GitHub credential item. Confirm removal with Touch ID. There is no separate terminal confirmation. The GitHub App and installations are not deleted; the command prints the app settings link and instructions for starting setup again. If no credentials exist, reset exits successfully without prompting.

Setup reserves localhost port 17402 before prompting for a handle or opening Keychain. If it is occupied, close the application using the port and retry. Denied authorization, an unexpected GitHub identity, and failed Keychain storage never report completion. Errors include recovery instructions without exposing credentials. Organization approval remains planned in the roadmap until the live callback has been verified.

## SSH-agent forwarding

Passlet can forward your Mac's SSH agent to a paired Agent without keeping an SSH tunnel or network connection open. This works with Secretive or another SSH agent. Passlet holds no SSH private keys and does not bypass the upstream agent's signing approval policy.

On Linux, enable forwarding declaratively with Home Manager. It enables a systemd socket and sets `SSH_AUTH_SOCK` to `~/.local/share/passlet/ssh-agent.sock`:

```nix
programs.passlet = {
  enable = true;
  sshAgent.enable = true;
};
```

Systemd starts a Passlet process only when a client connects. That process exits when the client disconnects or its connection times out. No Passlet proxy process runs while the socket is unused.

For manual use or debugging, run `passlet ssh-agent` in one terminal. It stays in the foreground. In another terminal, set `export SSH_AUTH_SOCK="$HOME/.local/share/passlet/ssh-agent.sock"` before using SSH or sudo.

A persistent terminal server such as Rex must inherit `SSH_AUTH_SOCK` with that path. Restart its user service after changing its environment, or export the variable in the existing terminal. This proxy is local only; each agent-protocol request opens a fresh connection to the saved, paired Approver.

On the Approver Mac, configure the upstream socket. For Secretive with Home Manager:

```nix
programs.passlet.service.sshAgentSocket =
  "/Users/alice/Library/Containers/com.maxgoedjen.Secretive.SecretAgent/Data/socket.ssh";
```

For Homebrew, set the absolute path in `~/.config/passlet/approver.toml` and restart the Approver:

```toml
ssh_agent_socket = "/Users/alice/Library/Containers/com.maxgoedjen.Secretive.SecretAgent/Data/socket.ssh"
```

Forwarding is disabled when no upstream socket is configured. When configured, paired Agents can list keys and request signatures immediately. The upstream SSH agent controls which keys are available and whether signing requires Touch ID. No separate Passlet allowance is needed. Remove the setting and restart the Approver to disable forwarding, or revoke an Agent's pairing to block that Agent entirely.

Every request uses the Agent's paired identity, which is checked again before returning a signature. An unavailable upstream agent or denied signature produces an SSH-agent failure. Passlet does not fall back to another agent. Only key listing and signing are supported, not adding/removing keys, unlocking an agent, or agent extensions.

### Using it for sudo on Linux

The Linux server must already allow the corresponding SSH public key for sudo. On NixOS, enable `security.pam.sshAgentAuth.enable = true;` and manage the user's authorized keys through the system configuration. Keep the trusted public-key files under administrator control. Set `SSH_AUTH_SOCK` to the proxy socket in the Rex shell, then use ordinary `sudo` commands. PAM sends a fresh challenge through Passlet and verifies the SSH agent's signature, rather than trusting a boolean approval response from the socket.

SSH-agent forwarding permits general SSH signing, not a particular sudo command. Processes running as your Unix user, and root, may access the proxy. Your SSH agent's approval/caching policy still applies. Disabling forwarding does not invalidate sudo's authentication cache, established SSH sessions, or already delivered signatures. Set sudo's `timestamp_timeout` to zero if every invocation must authenticate anew. This does not protect a server from an attacker who already controls root.
