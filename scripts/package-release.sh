#!/usr/bin/env bash
# ==============================================================================
# Axon Universal Message Queue - Release Packaging Script
# Creates self-contained .tar.gz distribution bundles with installer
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

cd "${ROOT_DIR}"

VERSION=$(grep -m1 '^version' Cargo.toml | cut -d '"' -f2 || echo "0.1.0")

echo -e "${BLUE}======================================================${NC}"
echo -e "${CYAN}⚡ Packaging Axon Release v${VERSION}${NC}"
echo -e "${BLUE}======================================================${NC}"

mkdir -p dist/packages

package_arch() {
  local arch="$1"
  local bin_dir="dist/bin/${arch}"
  local pkg_name="axon-v${VERSION}-linux-${arch}"
  local pkg_dir="dist/packages/${pkg_name}"
  local tarball="dist/${pkg_name}.tar.gz"

  if [[ ! -f "${bin_dir}/axon-server" ]]; then
    echo -e "${YELLOW}[!] Skipping ${arch}: ${bin_dir}/axon-server not found.${NC}"
    echo "    Run ./scripts/build-linux.sh ${arch} first."
    return
  fi

  echo -e "[*] Packaging release bundle for ${GREEN}${arch}${NC}..."
  rm -rf "${pkg_dir}"
  mkdir -p "${pkg_dir}"

  # Copy binaries
  cp -p "${bin_dir}/axon-server" "${pkg_dir}/axon-server"
  if [[ -f "${bin_dir}/axon-cli" ]]; then
    cp -p "${bin_dir}/axon-cli" "${pkg_dir}/axon-cli"
  fi

  # Copy production configuration template
  cp -p "config/axon.production.toml" "${pkg_dir}/axon.toml"

  # Copy systemd service file
  cp -p "packaging/axon.service" "${pkg_dir}/axon.service"

  # Copy installer script directly inside the archive
  cp -p "scripts/install-ubuntu.sh" "${pkg_dir}/install.sh"
  chmod +x "${pkg_dir}/install.sh"

  # Create tarball
  (
    cd dist/packages
    tar -czf "../${pkg_name}.tar.gz" "${pkg_name}"
  )

  echo -e "${GREEN}✓ Created archive:${NC} ${tarball}"
}

package_arch "x86_64"
package_arch "aarch64"

# Generate SHA256 checksums if any tarball was generated
if ls dist/axon-v*.tar.gz 1>/dev/null 2>&1; then
  echo -e "[*] Generating SHA-256 checksums..."
  (
    cd dist
    if command -v sha256sum &>/dev/null; then
      sha256sum axon-v*.tar.gz > SHA256SUMS
    elif command -v shasum &>/dev/null; then
      shasum -a 256 axon-v*.tar.gz > SHA256SUMS
    fi
  )
  echo -e "${GREEN}✓ Checksums generated:${NC} dist/SHA256SUMS"
fi

echo ""
echo -e "${BLUE}======================================================${NC}"
echo -e "${GREEN}Packaging Summary:${NC}"
ls -lh dist/*.tar.gz 2>/dev/null || echo "No archives created yet."
echo ""
echo -e "Deploy to Ubuntu Server:"
echo -e "  1. Transfer archive to server:"
echo -e "     ${CYAN}scp dist/axon-v${VERSION}-linux-x86_64.tar.gz user@your-ubuntu-server:~/${NC}"
echo -e "  2. On server, extract and run the one-line installer:"
echo -e "     ${CYAN}tar -xzf axon-v${VERSION}-linux-x86_64.tar.gz${NC}"
echo -e "     ${CYAN}cd axon-v${VERSION}-linux-x86_64 && sudo ./install.sh${NC}"
echo -e "${BLUE}======================================================${NC}"
