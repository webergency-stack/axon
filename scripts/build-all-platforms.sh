#!/usr/bin/env bash
# ==============================================================================
# Axon Universal Multi-Platform Build & Packaging Orchestrator
# Builds native binaries, Debian/Ubuntu .deb, Fedora RPM spec, Arch PKGBUILD,
# and universal static tarballs for:
#   - Intel/AMD x86_64 (Ubuntu, Debian, Fedora, Arch Linux)
#   - ARM64 aarch64 (Ubuntu, Debian, Fedora, Arch Linux, Graviton, RPi)
# ==============================================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
MAGENTA='\033[0;35m'
NC='\033[0m'

cd "${ROOT_DIR}"

VERSION=$(grep -m1 '^version' Cargo.toml | cut -d '"' -f2 || echo "0.1.0")

echo -e "${BLUE}======================================================================${NC}"
echo -e "${CYAN}⚡ Axon Multi-Environment Build Suite v${VERSION}${NC}"
echo -e "${BLUE}======================================================================${NC}"
echo -e "Target Environments:"
echo -e "  - Ubuntu / Debian      (amd64 & arm64 .deb packages)"
echo -e "  - Fedora / RHEL        (x86_64 & aarch64 RPM spec & binaries)"
echo -e "  - Arch Linux / Manjaro (x86_64 & aarch64 PKGBUILD)"
echo -e "  - Universal Linux      (x86_64 & aarch64 .tar.gz with auto-installer)"
echo -e "${BLUE}======================================================================${NC}"

# 1. Build Binaries
TARGET="${1:-all}"

if [[ "$TARGET" == "skip-build" ]]; then
  echo -e "${YELLOW}[*] Skipping binary compilation, packaging existing dist/bin/...${NC}"
else
  chmod +x scripts/build-linux.sh
  ./scripts/build-linux.sh "$TARGET"
fi

mkdir -p dist/packages dist/archlinux dist/fedora

# 2. Package Universal Tarballs with Universal Installer
package_tarball() {
  local arch="$1"
  local bin_dir="dist/bin/${arch}"
  local pkg_name="axon-v${VERSION}-linux-${arch}"
  local pkg_dir="dist/packages/${pkg_name}"
  local tarball="dist/${pkg_name}.tar.gz"

  if [[ ! -f "${bin_dir}/axon-server" ]]; then
    echo -e "${YELLOW}[!] Skipping tarball for ${arch} (no binary in ${bin_dir})${NC}"
    return
  fi

  echo -e "[*] Packaging Universal Tarball for ${GREEN}${arch}${NC}..."
  rm -rf "${pkg_dir}"
  mkdir -p "${pkg_dir}"

  cp -p "${bin_dir}/axon-server" "${pkg_dir}/axon-server"
  if [[ -f "${bin_dir}/axon-cli" ]]; then
    cp -p "${bin_dir}/axon-cli" "${pkg_dir}/axon-cli"
  fi
  cp -p "config/axon.production.toml" "${pkg_dir}/axon.toml"
  cp -p "packaging/axon.service" "${pkg_dir}/axon.service"
  cp -p "scripts/install-universal.sh" "${pkg_dir}/install.sh"
  chmod +x "${pkg_dir}/install.sh"

  (
    cd dist/packages
    tar -czf "../${pkg_name}.tar.gz" "${pkg_name}"
  )
  echo -e "${GREEN}✓ Created archive:${NC} ${tarball}"
}

package_tarball "x86_64"
package_tarball "aarch64"

# 3. Package Debian / Ubuntu .deb
if command -v python3 &>/dev/null; then
  chmod +x scripts/package-deb.py
  if [[ -f "dist/bin/x86_64/axon-server" ]]; then
    python3 scripts/package-deb.py x86_64 dist/bin/x86_64 dist
  fi
  if [[ -f "dist/bin/aarch64/axon-server" ]]; then
    python3 scripts/package-deb.py aarch64 dist/bin/aarch64 dist
  fi
fi

# 4. Prepare Arch Linux PKGBUILD Package Bundle
echo -e "[*] Preparing Arch Linux PKGBUILD..."
cp -p packaging/archlinux/PKGBUILD dist/archlinux/
cp -p packaging/archlinux/axon.install dist/archlinux/
cp -p packaging/axon.service dist/archlinux/
cp -p config/axon.production.toml dist/archlinux/axon.toml
echo -e "${GREEN}✓ Arch Linux PKGBUILD ready:${NC} dist/archlinux/"

# 5. Prepare Fedora / RPM Spec Bundle
echo -e "[*] Preparing Fedora / RPM Spec Bundle..."
cp -p packaging/fedora/axon.spec dist/fedora/
cp -p packaging/axon.service dist/fedora/
cp -p config/axon.production.toml dist/fedora/axon.toml
echo -e "${GREEN}✓ Fedora / RPM bundle ready:${NC} dist/fedora/"

# 6. Generate Checksums
echo -e "[*] Generating SHA-256 checksums..."
(
  cd dist
  if command -v sha256sum &>/dev/null; then
    sha256sum axon*.* > SHA256SUMS 2>/dev/null || true
  elif command -v shasum &>/dev/null; then
    shasum -a 256 axon*.* > SHA256SUMS 2>/dev/null || true
  fi
)

echo ""
echo -e "${BLUE}======================================================================${NC}"
echo -e "${GREEN}🎉 All Packaging Finished Successfully!${NC}"
echo -e "${BLUE}======================================================================${NC}"
ls -lh dist/axon*.* 2>/dev/null || true
echo ""
echo -e "${MAGENTA}Deployment Matrix:${NC}"
echo -e "  ${CYAN}Ubuntu & Debian:${NC}"
echo -e "    sudo apt install ./dist/axon_${VERSION}_amd64.deb    # Intel x86_64"
echo -e "    sudo apt install ./dist/axon_${VERSION}_arm64.deb    # ARM aarch64"
echo ""
echo -e "  ${CYAN}Fedora & RHEL:${NC}"
echo -e "    tar -xzf dist/axon-v${VERSION}-linux-x86_64.tar.gz && sudo ./axon-v${VERSION}-linux-x86_64/install.sh"
echo "    (Or build native RPM with rpmbuild -ba dist/fedora/axon.spec)"
echo ""
echo -e "  ${CYAN}Arch Linux:${NC}"
echo -e "    cd dist/archlinux && makepkg -si"
echo ""
echo -e "  ${CYAN}Universal Any Linux Distro:${NC}"
echo -e "    tar -xzf dist/axon-v${VERSION}-linux-<arch>.tar.gz"
echo -e "    cd axon-v${VERSION}-linux-<arch> && sudo ./install.sh"
echo -e "${BLUE}======================================================================${NC}"
