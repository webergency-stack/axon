#!/usr/bin/env bash
# ==============================================================================
# Axon Universal Message Queue - Linux Multi-Architecture Build Script
# Builds release binaries for x86_64 (Intel/AMD) and aarch64 (ARM64)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m'

TARGET_ARCH="${1:-all}" # x86_64 | aarch64 | all | native

cd "${ROOT_DIR}"
mkdir -p dist/bin/x86_64 dist/bin/aarch64

echo -e "${BLUE}======================================================${NC}"
echo -e "${CYAN}⚡ Axon Linux Release Builder (Intel x86_64 / ARM64)${NC}"
echo -e "${BLUE}======================================================${NC}"
echo -e "[*] Target Selection: ${GREEN}${TARGET_ARCH}${NC}"

build_native() {
  local arch
  arch=$(uname -m)
  case "$arch" in
    x86_64|amd64) arch="x86_64" ;;
    aarch64|arm64) arch="aarch64" ;;
  esac

  echo -e "[*] Compiling natively for ${GREEN}${arch}${NC} using local cargo..."
  cargo build --release -p axon-server -p axon-cli

  cp -f target/release/axon-server "dist/bin/${arch}/axon-server"
  cp -f target/release/axon-cli "dist/bin/${arch}/axon-cli"
  chmod +x "dist/bin/${arch}/axon-server" "dist/bin/${arch}/axon-cli"

  if command -v strip &>/dev/null; then
    strip "dist/bin/${arch}/axon-server" "dist/bin/${arch}/axon-cli" 2>/dev/null || true
  fi

  echo -e "${GREEN}✓ Native build complete:${NC} dist/bin/${arch}/"
}

build_with_cross() {
  local target="$1"
  local dest_arch="$2"

  echo -e "[*] Cross-compiling for ${GREEN}${target}${NC} via 'cross'..."
  cross build --target "${target}" --release -p axon-server -p axon-cli

  cp -f "target/${target}/release/axon-server" "dist/bin/${dest_arch}/axon-server"
  cp -f "target/${target}/release/axon-cli" "dist/bin/${dest_arch}/axon-cli"
  chmod +x "dist/bin/${dest_arch}/axon-server" "dist/bin/${dest_arch}/axon-cli"

  echo -e "${GREEN}✓ Cross build complete:${NC} dist/bin/${dest_arch}/"
}

build_with_zigbuild() {
  local target="$1"
  local dest_arch="$2"

  echo -e "[*] Cross-compiling for ${GREEN}${target}${NC} via 'cargo zigbuild' (Zero Docker required)..."
  rustup target add "${target}" 2>/dev/null || true
  cargo zigbuild --target "${target}" --release -p axon-server -p axon-cli

  cp -f "target/${target}/release/axon-server" "dist/bin/${dest_arch}/axon-server"
  cp -f "target/${target}/release/axon-cli" "dist/bin/${dest_arch}/axon-cli"
  chmod +x "dist/bin/${dest_arch}/axon-server" "dist/bin/${dest_arch}/axon-cli"

  echo -e "${GREEN}✓ Zigbuild complete:${NC} dist/bin/${dest_arch}/"
}

build_with_docker() {
  local platform="$1"
  local dest_arch="$2"

  echo -e "[*] Compiling for ${GREEN}${platform}${NC} via Docker Buildx..."
  
  DOCKER_BUILDKIT=1 docker buildx build \
    --platform "${platform}" \
    --target builder \
    --output type=local,dest="dist/bin/${dest_arch}" \
    -f - . << 'EOF'
FROM rust:bookworm AS builder
WORKDIR /src
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config libssl-dev && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml Cargo.lock ./
COPY crates ./crates
COPY config ./config
RUN cargo build --release -p axon-server -p axon-cli && \
    strip target/release/axon-server target/release/axon-cli

FROM scratch
COPY --from=builder /src/target/release/axon-server /axon-server
COPY --from=builder /src/target/release/axon-cli /axon-cli
EOF

  chmod +x "dist/bin/${dest_arch}/axon-server" "dist/bin/${dest_arch}/axon-cli"
  echo -e "${GREEN}✓ Docker build complete:${NC} dist/bin/${dest_arch}/"
}

build_arch() {
  local arch="$1"
  local platform=""
  local cross_target=""

  if [[ "$arch" == "x86_64" ]]; then
    platform="linux/amd64"
    cross_target="x86_64-unknown-linux-musl"
  elif [[ "$arch" == "aarch64" ]]; then
    platform="linux/arm64"
    cross_target="aarch64-unknown-linux-musl"
  else
    echo -e "${RED}[Error] Unknown architecture: ${arch}${NC}"
    exit 1
  fi

  # 1. If running natively on Linux with matching arch
  if [[ "$(uname -s)" == "Linux" ]] && [[ "$(uname -m)" == "$arch" ]]; then
    build_native
    return
  fi

  # 2. If 'cargo-zigbuild' and 'zig' are available (zero Docker required)
  if command -v cargo-zigbuild &>/dev/null && command -v zig &>/dev/null; then
    build_with_zigbuild "${cross_target}" "${arch}"
    return
  fi

  # 3. If 'cross' is installed
  if command -v cross &>/dev/null; then
    build_with_cross "${cross_target}" "${arch}"
    return
  fi

  # 4. If Docker is available
  if command -v docker &>/dev/null; then
    build_with_docker "${platform}" "${arch}"
    return
  fi

  # If none of the above are available
  echo -e "${RED}[Error] No cross-compiler found on $(uname -s) for ${arch}.${NC}"
  echo ""
  echo "Non-Docker build options:"
  echo "  1. Directly on target Linux server (Ubuntu/Debian/Fedora/Arch):"
  echo "     git clone <repo> && cargo build --release -p axon-server -p axon-cli"
  echo "     Or run: sudo ./scripts/install-universal.sh (auto-compiles with cargo)"
  echo ""
  echo "  2. Cross-compile locally without Docker using zig:"
  echo "     cargo install cargo-zigbuild"
  echo "     ./scripts/build-linux.sh ${arch}"
  exit 1
}

case "$TARGET_ARCH" in
  native)
    build_native
    ;;
  x86_64|amd64)
    build_arch "x86_64"
    ;;
  aarch64|arm64)
    build_arch "aarch64"
    ;;
  all)
    echo -e "[*] Building for both x86_64 (Intel) and aarch64 (ARM64)..."
    build_arch "x86_64"
    build_arch "aarch64"
    ;;
  *)
    echo "Usage: $0 [x86_64|aarch64|all|native]"
    exit 1
    ;;
esac

echo ""
echo -e "${BLUE}======================================================${NC}"
echo -e "${GREEN}Build process finished successfully!${NC}"
ls -lh dist/bin/*/* 2>/dev/null || true
echo -e "${BLUE}======================================================${NC}"
