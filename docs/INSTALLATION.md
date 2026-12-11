# Installation

Passlet has two parts:

- Approver holds your credentials and asks you to approve access requests.
- Agent runs alongside your coding tools, requests access from Approver, and supplies the approved credentials to Git and `gh`.

Install Approver on the machine where you approve requests. Agent is included, so you can use Passlet locally without another installation.

Passlet requires macOS 26 or later on Apple Silicon. Linux Agents remain supported on amd64 and arm64. See [package maintenance](../packaging/README.md).

## Install Approver on macOS

Approver requires macOS 26 or later on Apple Silicon and a logged-in graphical session. Choose one package manager for Approver and use it for installation, updates, and removal.

### Nix / Home Manager

Home Manager installs Approver and Agent, starts Approver at graphical login, and restarts it after upgrades. The service runs a copy of the signed app at `~/.local/share/passlet/Passlet.app`, so it can start before the Nix store volume mounts. Remove any existing Homebrew-managed Passlet service before enabling it through Home Manager.

#### Add the flake

Add Passlet to your configuration's `flake.nix`:

```nix
inputs.passlet = {
  url = "github:ParetoSecurity/passlet";
  inputs.nixpkgs.follows = "nixpkgs";
};
```

Your `flake.lock` pins the repository revision and its release metadata. Passlet downloads the release archives using the recorded SHA-256 hashes. It preserves the macOS app's signature rather than rebuilding or modifying its executables.

#### Enable Home Manager

Pass `passlet` from your flake inputs to the configuration that declares your Home Manager modules. For standalone Home Manager, add it to the existing module list:

```nix
outputs = { nixpkgs, home-manager, passlet, ... }: {
  homeConfigurations.alice = home-manager.lib.homeManagerConfiguration {
    pkgs = nixpkgs.legacyPackages.aarch64-darwin;
    modules = [
      ./home.nix
      passlet.homeManagerModules.default
      { programs.passlet.enable = true; }
    ];
  };
};
```

Replace `alice` with your configuration name and use `aarch64-darwin` for Apple Silicon. Keep your existing Home Manager settings, including `home.username`, `home.homeDirectory`, and `home.stateVersion`.

If Home Manager is integrated with nix-darwin, add this to the system module where your flake's `passlet` input is in scope:

```nix
home-manager.users.alice = {
  imports = [ passlet.homeManagerModules.default ];
  programs.passlet.enable = true;
};
```

Activate through your existing configuration:

```sh
# Standalone Home Manager
home-manager switch --flake .#alice

# Home Manager integrated with nix-darwin
sudo darwin-rebuild switch --flake .#your-host
```

Activate while logged into your Mac’s graphical desktop.

#### Install agent plugins

Enable either or both plugins on each agent account:

```nix
programs.passlet = {
  enable = true;
  plugins.claude-code.enable = true;
  plugins.codex.enable = true;
};
```

Both options default to false. Enabling a plugin also enables its Home Manager program, preserving any package you select through `programs.claude-code.package` or `programs.codex.package`. This requires Home Manager 26.05 or newer.

The module registers the local marketplaces, loads the Claude Code plugin, and enables the Codex plugin with its versioned cache. Plugin contents come from your pinned Passlet input. Updating that input and activating Home Manager updates the plugins without marketplace commands. Codex follows `home.preferXdgDirectories` and `xdg.configHome` when locating its cache. Start a new agent session after activation.

Remove any manually declared Passlet marketplace, plugin list entry, cache link, or standalone skill before switching to these options. Other plugins and settings can remain in your configuration. Configure Passlet pairing separately as described below.

#### Configure Tailscale forwarding

Install Tailscale 1.106.3 or newer and sign in on both machines. On the Approver Mac, enable Tailscale in the Home Manager module alongside the Passlet module import:

```nix
{
  programs.passlet = {
    enable = true;
    service.tailscale = true;
  };
}
```

[Pair the Agents and Approver](SETUP.md#pair-agents), then activate with the same Home Manager or nix-darwin command used above. This works with both standalone Home Manager and Home Manager integrated with nix-darwin.

`programs.passlet.service.tailscale = true` lets remote Agents connect to Passlet through Tailscale. It does not install or start Tailscale.

Passlet chooses which Tailscale installation to use:

- If nix-darwin, Homebrew, or `tailscaled install-system-daemon` installed the Tailscale daemon as a system service, Passlet uses the daemon.
- Otherwise, Passlet uses the Tailscale Mac app.

If both are installed, the system daemon takes priority. Stopping it does not make Passlet switch to the app.

Passlet opens a mutually authenticated TLS listener on `127.0.0.1:17401` and configures raw TCP forwarding from Tailscale port `17400`. When the CLI is available, Passlet reuses matching forwarding and stops at conflicts. For a standard account using the standalone Mac app, an administrator configures the route once using the [Serve setup instructions](SETUP.md#tailscale).

Tailscale must be connected and signed in to configure Serve or reach the Mac remotely. The GUI app works with this loopback backend. Tailnet HTTPS certificates are not required because Passlet authenticates its own TLS connection using paired public keys. Passlet never invokes sudo or changes tailnet policy.

Run `passlet approver pair` on the Mac. On the remote Agent, use the HTTPS pairing command. If the Mac prints only the local command, reuse its fresh code with the Mac’s full Tailscale DNS name and port `17400`, as shown in [Pair agents](SETUP.md#pair-agents). Permit intended callers on TCP 17400 in network policy. The temporary GitHub setup callback uses localhost port 17402.

To disable remote access, set `programs.passlet.service.tailscale = false;` and reactivate. The saved Serve rule remains but its backend is stopped. See [Tailscale troubleshooting](SETUP.md#tailscale) for inspecting and removing only Passlet's rule.


### Homebrew

If you use Homebrew instead of Nix, install Approver and Agent together:

```sh
brew tap paretosecurity/passlet https://github.com/ParetoSecurity/passlet.git
brew install --cask paretosecurity/passlet/passlet
```

Run this from your graphical desktop as the user who will approve requests, then complete [GitHub setup](#set-up-github). The cask installs the signed bundle and starts Approver at login.

### Set up GitHub

After activation, run these commands as your normal user:

```sh
passlet approver github setup
passlet doctor
```

Setup opens GitHub in your browser to create and authorize your personal GitHub App. Approver keeps its credentials in your Mac's protected Keychain. Installation and activation never unlock Keychain or authorize GitHub automatically. Each access request still requires your approval.

## Install Approver on Linux

Coming soon. Approver currently requires macOS. You can already run Agent on Linux and connect it to Approver on your Mac. Linux releases contain Agent only, so `passlet approver` commands there report that they require the macOS build.

## Use Agent locally

Agent is installed alongside Approver. Successful GitHub setup automatically pairs it and switches its saved connection to this Mac, replacing any saved remote endpoint. No SSH connection, Tailscale configuration, separate Agent install, or pairing code is needed.

Clear any environment override, complete setup, then check the connection:

```sh
unset PASSLET_ENDPOINT
passlet approver github setup
passlet doctor
```

Existing keys are reused. A revoked local Agent requires [explicit pairing](SETUP.md#pair-agents) before it can request access again.

Install the [Claude Code or Codex plugin](../README.md#agent-plugins) and start a new coding-agent session. When it needs GitHub access, it can request the repositories and permissions for its task. Review the request and approve with Touch ID.

You can also [request and use access manually](../README.md#request-and-use-access). Delivered tokens keep working until expiry, even if Approver later goes offline.

## Install Agent on a remote machine or VM

Install Agent on the macOS or Linux machine where your coding tools run, and connect it to Approver on your Mac. The remote machine does not need its own GitHub setup or approval service. Both ARM64 and x86_64 are supported.

### Nix / Home Manager

Add the [Passlet flake input](#add-the-flake) to the remote machine's configuration. Import the module in that user's Home Manager configuration:

```nix
{
  imports = [ passlet.homeManagerModules.default ];
  programs.passlet = {
    enable = true;
    service.enable = false;
  };
}
```

Pass the `passlet` flake input into the module's scope, as in the [Approver configuration](#enable-home-manager). Setting `service.enable = false` installs Agent without starting Approver, including on macOS. On Linux, this is already the default.

Activate with `home-manager switch --flake .#alice`, or rebuild the existing nix-darwin/NixOS configuration if it manages Home Manager. For NixOS, use `sudo nixos-rebuild switch --flake .#your-host`.

### Nix without Home Manager

To install Agent in your user profile on macOS or Linux:

```sh
nix profile add github:ParetoSecurity/passlet
```

For a temporary session, use `nix shell github:ParetoSecurity/passlet`.

Alternatively, add the package to your NixOS configuration where the `passlet` input is in scope:

```nix
environment.systemPackages = [ passlet.packages.${pkgs.stdenv.hostPlatform.system}.default ];
```

These options install the package without registering Approver. The macOS package still includes the signed helper, but no local approval service is started.

### Homebrew on Linux

```sh
brew tap paretosecurity/passlet https://github.com/ParetoSecurity/passlet.git
brew install paretosecurity/passlet/passlet-agent
```

### Debian, Ubuntu and Fedora

Releases after 0.13.0 include `.deb` and `.rpm` packages for amd64 and arm64. Set `version` to the [latest release](https://github.com/ParetoSecurity/passlet/releases/latest) without the leading `v`, and `arch` to `arm64` on ARM machines.

```sh
version=X.Y.Z
arch=amd64

# Debian and Ubuntu
curl -fLO "https://github.com/ParetoSecurity/passlet/releases/download/v$version/passlet_${version}_linux_${arch}.deb"
sudo apt install "./passlet_${version}_linux_${arch}.deb"

# Fedora and RHEL
sudo dnf install "https://github.com/ParetoSecurity/passlet/releases/download/v$version/passlet_${version}_linux_${arch}.rpm"
```

The packages install Agent to `/usr/bin/passlet` and the agent skill to `/usr/share/passlet/skills`. They do not add a package repository, so install the next release's package the same way to update.

### Connect Agent to Approver

[Pair the Agent](SETUP.md#pair-agents), then follow the [SSH forwarding instructions](SETUP.md#ssh-server-configuration) to forward the shared Approver socket into the remote account. Use a separate Unix account and private socket directory for each person. The SSH connection must remain open when requesting new credentials.

On the remote machine, point Agent at the forwarded socket. For example, with a Linux account named `alice`:

```sh
passlet pair --endpoint unix:///home/alice/.local/share/passlet/passlet.sock --code <code>
passlet doctor
```

Use the actual absolute socket path. On a remote Mac, a typical account path starts with `/Users/alice` instead of `/home/alice`.

[Tailscale HTTPS](#configure-tailscale-forwarding) is an alternative to SSH. Configure both the listener and forwarding on the Approver Mac through Home Manager, then [pair the remote Agent](SETUP.md#pair-agents) with the Mac’s HTTPS endpoint and a fresh pairing code.

Install the [Claude Code or Codex plugin](../README.md#agent-plugins) on the remote account and start a new coding-agent session after saving the endpoint. Requests appear on your Approver Mac for approval. Keep GitHub setup and long-lived credentials on that Mac.

## Update or uninstall

For a flake-managed installation, update Passlet's input and activate again:

```sh
nix flake update passlet
```

Use the same activation command as during installation. Home Manager reloads Approver with the new package. For a profile installation, use `nix profile list` to find the installed name, then `nix profile upgrade <name>`.

To uninstall a Home Manager installation, remove `programs.passlet` settings and its module import, then reactivate. For a system package, remove it from `environment.systemPackages` and rebuild. For a profile, use `nix profile remove <name>`. Credentials and audit history remain in place.

### Homebrew updates

Use `brew upgrade --cask paretosecurity/passlet/passlet` for Approver on macOS or `brew upgrade paretosecurity/passlet/passlet-agent` for Agent on Linux. Replace `upgrade` with `uninstall` to remove the corresponding package. Removing Approver stops its login service while retaining credentials and audit history.

### Debian and RPM package updates

Install the new release's package as [during installation](#debian-ubuntu-and-fedora). Remove Agent with `sudo apt remove passlet` or `sudo dnf remove passlet`. Pairing state in `~/.local/share/passlet` remains in place.

## Without flakes

Pin the repository with your existing source manager and import `${passletSource}/packaging/nix/home-manager.nix`. The package remains available through `pkgs.callPackage "${passletSource}/packaging/nix/package.nix" { }`.
