#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
case "$(uname -s)" in
    Darwin)
        for binary in passlet PassletHelper; do
            test "$(/usr/bin/lipo -archs "build/unsigned/Passlet.app/Contents/MacOS/$binary")" = arm64
        done
        test "$(/usr/bin/plutil -extract LSMinimumSystemVersion raw -o - build/unsigned/Passlet.app/Contents/Info.plist)" = 26.0
        python3 scripts/test-nix-activation.py "$(nix-build nix/packaging-tests.nix --no-out-link)"
        archive="$PWD/build/package-fixture.zip"
        ditto -c -k --keepParent build/unsigned/Passlet.app "$archive"
        package=$(nix-build nix/package-artifact-test.nix --argstr archive "$archive" --no-out-link)
        /usr/bin/codesign --verify --deep --strict "$package/Applications/Passlet.app"
        diff -qr build/unsigned/Passlet.app "$package/Applications/Passlet.app"
        "$package/bin/passlet" --version
        local_app=$(mktemp -d)
        trap 'rm -rf "$local_app"' EXIT
        ditto "$package/Applications/Passlet.app" "$local_app/Passlet.app"
        chmod -R u+w "$local_app/Passlet.app"
        /usr/bin/codesign --verify --deep --strict "$local_app/Passlet.app"
        "$local_app/Passlet.app/Contents/MacOS/passlet" --version
        ;;
    Linux)
        archive="$PWD/build/package-fixture.tar.gz"
        tar -czf "$archive" -C build passlet
        package=$(nix-build nix/package-artifact-test.nix --argstr archive "$archive" --no-out-link)
        cmp build/passlet "$package/bin/passlet"
        "$package/bin/passlet" --version
        root=$PWD
        arch=$(./scripts/go.sh env GOARCH)
        stage=$(mktemp -d)
        trap 'rm -rf "$stage"' EXIT
        mkdir -p "$stage/skills/passlet" "$stage/docs"
        cp build/passlet README.md LICENSE "$stage/"
        cp plugins/passlet-dev/skills/passlet/SKILL.md "$stage/skills/passlet/"
        cp docs/*.md "$stage/docs/"
        for packager in deb rpm; do
            (cd "$stage" && PASSLET_VERSION=0.0.0 PASSLET_ARCH="$arch" nfpm package --config "$root/packaging/nfpm.yaml" --packager "$packager" --target "$stage/passlet.$packager")
        done
        ;;
    *) echo 'Unsupported package test platform' >&2; exit 1 ;;
esac
