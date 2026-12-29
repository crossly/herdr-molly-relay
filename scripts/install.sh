#!/usr/bin/env sh
# One-line installer for herdr-molly-relay (macOS & Linux, arm64 & amd64).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/crossly/herdr-molly-relay/main/scripts/install.sh | sh
set -eu

REPO="crossly/herdr-molly-relay"
INSTALL_DIR="${INSTALL_DIR:-$HOME/.local/bin}"
VERSION="${VERSION:-latest}"

OS="$(uname -s | tr '[:upper:]' '[:lower:]')"
case "$OS" in
  darwin|linux) ;;
  *) echo "Unsupported OS: $OS (expected darwin or linux)" >&2; exit 1 ;;
esac

ARCH_RAW="$(uname -m)"
case "$ARCH_RAW" in
  x86_64|amd64) ARCH="amd64" ;;
  arm64|aarch64) ARCH="arm64" ;;
  *) echo "Unsupported architecture: $ARCH_RAW (expected amd64 or arm64)" >&2; exit 1 ;;
esac

ARCHIVE="herdr-molly-relay-${OS}-${ARCH}.tar.gz"
if [ "$VERSION" = "latest" ]; then
  BASE_URL="https://github.com/${REPO}/releases/latest/download"
else
  BASE_URL="https://github.com/${REPO}/releases/download/${VERSION}"
fi

TMPDIR="$(mktemp -d)"
trap 'rm -rf "$TMPDIR"' EXIT INT TERM

echo "Downloading ${ARCHIVE} (${VERSION})..."
curl -fsSL "${BASE_URL}/${ARCHIVE}" -o "${TMPDIR}/${ARCHIVE}"
if curl -fsSL "${BASE_URL}/SHA256SUMS.txt" -o "${TMPDIR}/SHA256SUMS.txt" 2>/dev/null; then
  EXPECTED="$(grep " ${ARCHIVE}\$" "${TMPDIR}/SHA256SUMS.txt" | awk '{print $1}' | head -n 1 || true)"
  if [ -n "$EXPECTED" ]; then
    if command -v shasum >/dev/null 2>&1; then
      ACTUAL="$(shasum -a 256 "${TMPDIR}/${ARCHIVE}" | awk '{print $1}')"
    elif command -v sha256sum >/dev/null 2>&1; then
      ACTUAL="$(sha256sum "${TMPDIR}/${ARCHIVE}" | awk '{print $1}')"
    else
      ACTUAL="$EXPECTED"
    fi
    if [ "$ACTUAL" != "$EXPECTED" ]; then
      echo "SHA-256 verification failed! expected=${EXPECTED} actual=${ACTUAL}" >&2
      exit 1
    fi
    echo "Verified SHA-256: ${ACTUAL}"
  fi
fi

tar -xzf "${TMPDIR}/${ARCHIVE}" -C "${TMPDIR}"
mkdir -p "${INSTALL_DIR}"
install -m 0755 "${TMPDIR}/herdr-molly-relay" "${INSTALL_DIR}/herdr-molly-relay"

echo "Installed to ${INSTALL_DIR}/herdr-molly-relay"
echo ""
echo "Next steps:"
echo "  ${INSTALL_DIR}/herdr-molly-relay install-service   # Start & enable background service"
echo "  ${INSTALL_DIR}/herdr-molly-relay pair              # Print pairing URI for Molly Herdr"
