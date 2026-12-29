#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

VERSION="$(sed -n 's/.*RelayVersion[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' internal/protocol/protocol.go | head -n 1)"
if [[ -z "$VERSION" ]]; then
  echo "error: failed to read RelayVersion from internal/protocol/protocol.go" >&2
  exit 1
fi

DIST="$ROOT/dist"
rm -rf "$DIST"
mkdir -p "$DIST"

TARGETS=(
  "darwin arm64"
  "darwin amd64"
  "linux amd64"
  "linux arm64"
)

echo "Building herdr-molly-relay v${VERSION} release archives..."

for target in "${TARGETS[@]}"; do
  read -r GOOS GOARCH <<<"$target"
  STAGE="$DIST/stage_${GOOS}_${GOARCH}"
  mkdir -p "$STAGE"
  echo "  -> ${GOOS}/${GOARCH}"
  CGO_ENABLED=0 GOOS="$GOOS" GOARCH="$GOARCH" \
    go build -trimpath -ldflags="-s -w" \
    -o "$STAGE/herdr-molly-relay" \
    ./cmd/herdr-molly-relay
  chmod 0755 "$STAGE/herdr-molly-relay"
  cp "$ROOT/README.md" "$STAGE/README.md"
  tar -czf "$DIST/herdr-molly-relay-${GOOS}-${GOARCH}.tar.gz" -C "$STAGE" herdr-molly-relay README.md
  rm -rf "$STAGE"
done

(
  cd "$DIST"
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 herdr-molly-relay-*.tar.gz > SHA256SUMS.txt
  else
    sha256sum herdr-molly-relay-*.tar.gz > SHA256SUMS.txt
  fi
)

echo "Done (v${VERSION}):"
ls -lh "$DIST"
cat "$DIST/SHA256SUMS.txt"
