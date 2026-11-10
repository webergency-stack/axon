#!/bin/sh
# POSIX installer script for Axon (Webergency Stack)
set -eu

SERVICE="axon"
DAEMON_BIN="axon-server"
BINARIES="axon-server axon-cli"
REPO="webergency-stack/axon"
PREFIX="/usr/local"
VERSION="latest"
INSTALL_SYSTEMD=0

usage() {
  cat <<EOF
Usage: $0 [OPTIONS]

Options:
  --prefix <path>     Installation prefix (default: /usr/local)
  --version <ver>     Release version to install (default: latest)
  --systemd           Install and enable systemd unit on Linux
  -h, --help          Show this help message
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --prefix)
      PREFIX="$2"
      shift 2
      ;;
    --prefix=*)
      PREFIX="${1#*=}"
      shift
      ;;
    --version)
      VERSION="$2"
      shift 2
      ;;
    --version=*)
      VERSION="${1#*=}"
      shift
      ;;
    --systemd)
      INSTALL_SYSTEMD=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Error: Unknown argument '$1'" >&2
      usage >&2
      exit 1
      ;;
  esac
done

detect_os() {
  os_name="$(uname -s)"
  case "$os_name" in
    Linux)
      echo "Linux"
      ;;
    Darwin)
      echo "Darwin"
      ;;
    *)
      echo "Error: Unsupported operating system '$os_name' (expected Linux or Darwin)" >&2
      exit 1
      ;;
  esac
}

detect_arch() {
  arch_name="$(uname -m)"
  case "$arch_name" in
    x86_64|amd64)
      echo "x86_64"
      ;;
    aarch64|arm64)
      echo "aarch64"
      ;;
    *)
      echo "Error: Unsupported architecture '$arch_name' (expected x86_64 or aarch64)" >&2
      exit 1
      ;;
  esac
}

resolve_target() {
  os="$1"
  arch="$2"
  case "${os}-${arch}" in
    Linux-x86_64)
      echo "x86_64-unknown-linux-gnu"
      ;;
    Linux-aarch64)
      echo "aarch64-unknown-linux-gnu"
      ;;
    Darwin-x86_64)
      echo "x86_64-apple-darwin"
      ;;
    Darwin-aarch64)
      echo "aarch64-apple-darwin"
      ;;
    *)
      echo "Error: Unsupported target combination ${os}-${arch}" >&2
      exit 1
      ;;
  esac
}

verify_sha256() {
  archive_file="$1"
  sums_file="$2"
  archive_base="$(basename "$archive_file")"
  expected="$(grep "$archive_base" "$sums_file" | awk '{print $1}' | head -n 1)"
  if [ -z "$expected" ]; then
    echo "Error: Checksum for $archive_base not found in $sums_file" >&2
    exit 1
  fi
  if command -v sha256sum >/dev/null 2>&1; then
    actual="$(sha256sum "$archive_file" | awk '{print $1}')"
  elif command -v shasum >/dev/null 2>&1; then
    actual="$(shasum -a 256 "$archive_file" | awk '{print $1}')"
  else
    echo "Error: Neither sha256sum nor shasum found for SHA-256 verification" >&2
    exit 1
  fi
  if [ "$expected" != "$actual" ]; then
    echo "Error: SHA-256 checksum mismatch for $archive_base" >&2
    echo "  Expected: $expected" >&2
    echo "  Actual:   $actual" >&2
    exit 1
  fi
  echo "Verified SHA-256 checksum for $archive_base"
}

OS="$(detect_os)"
ARCH="$(detect_arch)"
TARGET="$(resolve_target "$OS" "$ARCH")"
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
BUNDLE_ROOT="$(CDPATH= cd -- "${SCRIPT_DIR}/.." 2>/dev/null && pwd || pwd)"

TMP_DIR=""
cleanup() {
  if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
  fi
}
trap cleanup EXIT INT TERM

SOURCE_DIR=""
if [ -f "${BUNDLE_ROOT}/${DAEMON_BIN}" ]; then
  SOURCE_DIR="$BUNDLE_ROOT"
elif [ -f "${SCRIPT_DIR}/${DAEMON_BIN}" ]; then
  SOURCE_DIR="$SCRIPT_DIR"
elif [ -f "${BUNDLE_ROOT}/target/release/${DAEMON_BIN}" ]; then
  SOURCE_DIR="${BUNDLE_ROOT}/target/release"
else
  TMP_DIR="$(mktemp -d)"
  if [ "$VERSION" = "latest" ]; then
    BASE_URL="https://github.com/${REPO}/releases/latest/download"
    VERSION_TAG="latest"
  else
    case "$VERSION" in
      v*) VERSION_TAG="$VERSION" ;;
      *) VERSION_TAG="v${VERSION}" ;;
    esac
    BASE_URL="https://github.com/${REPO}/releases/download/${VERSION_TAG}"
  fi
  TARBALL="${SERVICE}-${VERSION_TAG}-${TARGET}.tar.gz"
  curl -fsSL "${BASE_URL}/${TARBALL}" -o "${TMP_DIR}/${TARBALL}"
  curl -fsSL "${BASE_URL}/SHA256SUMS" -o "${TMP_DIR}/SHA256SUMS"
  verify_sha256 "${TMP_DIR}/${TARBALL}" "${TMP_DIR}/SHA256SUMS"
  tar -xzf "${TMP_DIR}/${TARBALL}" -C "$TMP_DIR"
  SOURCE_DIR="${TMP_DIR}/${SERVICE}-${VERSION_TAG}-${TARGET}"
fi

mkdir -p "${PREFIX}/bin"
for bin in $BINARIES; do
  if [ -f "${SOURCE_DIR}/${bin}" ]; then
    install -m 0755 "${SOURCE_DIR}/${bin}" "${PREFIX}/bin/${bin}"
    echo "Installed ${PREFIX}/bin/${bin}"
  fi
done

if [ "$INSTALL_SYSTEMD" -eq 1 ]; then
  if [ "$OS" != "Linux" ]; then
    echo "Error: --systemd is only supported on Linux" >&2
    exit 1
  fi
  UNIT_SRC=""
  if [ -f "${SOURCE_DIR}/packaging/${SERVICE}.service" ]; then
    UNIT_SRC="${SOURCE_DIR}/packaging/${SERVICE}.service"
  elif [ -f "${BUNDLE_ROOT}/packaging/${SERVICE}.service" ]; then
    UNIT_SRC="${BUNDLE_ROOT}/packaging/${SERVICE}.service"
  else
    echo "Error: Could not find packaging/${SERVICE}.service" >&2
    exit 1
  fi
  mkdir -p "/etc/${SERVICE}" "/etc/systemd/system"
  sed "s|/usr/local/bin/|${PREFIX}/bin/|g" "$UNIT_SRC" > "/etc/systemd/system/${SERVICE}.service"
  chmod 0644 "/etc/systemd/system/${SERVICE}.service"
  echo "Installed systemd unit to /etc/systemd/system/${SERVICE}.service"
  if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload
    systemctl enable "${SERVICE}.service"
  fi
fi
