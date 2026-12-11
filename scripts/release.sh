#!/bin/sh
# Prepare signed/notarized artifacts only. Publishing is a separate operation.
set -eu
cd "$(dirname "$0")/.."
: "${PASSLET_VERSION:?Set release version, e.g. 0.1.0}"
: "${NOTARIZATION_USERNAME:?Set Apple ID}"
: "${NOTARIZATION_PASSWORD:?Set app-specific password}"
: "${APPLE_TEAM_ID:?Set Apple team ID}"
python3 -c 'import os,re; assert re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", os.environ["PASSLET_VERSION"]), "Expected X.Y.Z version"'
# xcode-select also honors DEVELOPER_DIR; clear Nix's override first.
unset DEVELOPER_DIR SDKROOT
DEVELOPER_DIR="${PASSLET_DEVELOPER_DIR:-$(/usr/bin/xcode-select -p)}"
export DEVELOPER_DIR
if ! /usr/bin/xcrun --find notarytool >/dev/null 2>&1; then
    export DEVELOPER_DIR=/Library/Developer/CommandLineTools
fi
/usr/bin/xcrun --find notarytool >/dev/null
/usr/bin/xcrun --find stapler >/dev/null
export PASSLET_BUILD_MODE=release
./scripts/build-macos.sh
mkdir -p dist
root=$PWD
app=build/release/Passlet.app
archive="dist/passlet_${PASSLET_VERSION}_macos.zip"
ditto -c -k --keepParent "$app" build/release/notarization.zip
/usr/bin/xcrun notarytool submit build/release/notarization.zip --apple-id "$NOTARIZATION_USERNAME" --password "$NOTARIZATION_PASSWORD" --team-id "$APPLE_TEAM_ID" --wait
PATH=/usr/bin:/bin:/usr/sbin:/sbin ./scripts/staple.sh "$app"
spctl --assess --type execute --verbose "$app"
ditto -c -k --keepParent "$app" "$archive"
for arch in amd64 arm64; do
    stage="build/release/linux-$arch"
    mkdir -p "$stage/skills/passlet" "$stage/docs"
    GOOS=linux GOARCH="$arch" CGO_ENABLED=0 ./scripts/go.sh build -tags agentonly -trimpath -ldflags "-s -w -X main.version=$PASSLET_VERSION" -o "$stage/passlet" ./cmd/passlet
    cp plugins/passlet-dev/skills/passlet/SKILL.md "$stage/skills/passlet/SKILL.md"
    cp README.md LICENSE "$stage/"
    cp docs/*.md "$stage/docs/"
    tar -czf "dist/passlet_${PASSLET_VERSION}_linux_${arch}.tar.gz" -C "$stage" passlet skills docs README.md LICENSE
    for packager in deb rpm; do
        (cd "$stage" && PASSLET_ARCH="$arch" nfpm package --config "$root/packaging/nfpm.yaml" --packager "$packager" --target "$root/dist/passlet_${PASSLET_VERSION}_linux_${arch}.${packager}")
    done
done
(cd dist && shasum -a 256 "passlet_${PASSLET_VERSION}_macos.zip" \
    "passlet_${PASSLET_VERSION}_linux_amd64.tar.gz" "passlet_${PASSLET_VERSION}_linux_amd64.deb" "passlet_${PASSLET_VERSION}_linux_amd64.rpm" \
    "passlet_${PASSLET_VERSION}_linux_arm64.tar.gz" "passlet_${PASSLET_VERSION}_linux_arm64.deb" "passlet_${PASSLET_VERSION}_linux_arm64.rpm" \
    > "passlet_${PASSLET_VERSION}_SHA256SUMS")
python3 scripts/package-release.py "$PASSLET_VERSION" dist build/package-updates
echo 'Artifacts prepared in dist/. Nothing has been published.'
