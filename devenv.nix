{ pkgs, config, ... }: {
  packages = with pkgs; [
    bash
    go_1_27
    openssl
    python3
    git
    gh
    gnumake
    nfpm
    actionlint
    shellcheck
    gitleaks
    golangci-lint
  ] ++ [ (import ./nix/go-test-coverage.nix { inherit pkgs; }) ];

  env.PASSLET_DEVENV = "1";

  enterShell = ''
    for link in "${config.devenv.root}"/.agents/* "${config.devenv.root}"/.agents/skills/*; do
      if [ -L "$link" ]; then
        case "$(readlink "$link")" in
          /nix/store/*) rm "$link" ;;
        esac
      fi
    done
  '';

  scripts.check.exec = "make check";
  scripts.lint.exec = ''
    set -eu
    actionlint .github/workflows/*.yml
    shellcheck scripts/*.sh packaging/homebrew/*.sh
    gitleaks git --redact
  '';

  enterTest = ''
    make check
    make build
  '';
}
