#!/usr/bin/env bash
# ==============================================================================
# Axon Universal Message Queue - Universal Linux Installer
# Automatically detects and installs on:
#   - Ubuntu / Debian / Pop!_OS / Linux Mint
#   - Fedora / Red Hat Enterprise Linux / CentOS / Rocky / AlmaLinux
#   - Arch Linux / Manjaro / EndeavourOS
#   - openSUSE / SLES / Alpine Linux
# Architecture: Intel/AMD x86_64 and ARM64 (aarch64)
# ==============================================================================

set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m'

echo -e "${BLUE}======================================================${NC}"
echo -e "${CYAN}⚡ Axon Universal Message Queue - Linux Installer${NC}"
echo -e "${BLUE}======================================================${NC}"

# 1. Root Check
if [[ $EUID -ne 0 ]]; then
   echo -e "${RED}[Error] This script must be run as root or with sudo.${NC}"
   echo "Please run: sudo bash $0"
   exit 1
fi

# 2. Detect Linux Distribution
DISTRO_NAME="Generic Linux"
DISTRO_ID="linux"
if [[ -f /etc/os-release ]]; then
  # shellcheck source=/dev/null
  . /etc/os-release
  DISTRO_NAME="${PRETTY_NAME:-$NAME}"
  DISTRO_ID="${ID:-linux}"
fi

echo -e "[*] Detected Distribution: ${GREEN}${DISTRO_NAME}${NC} (${DISTRO_ID})"

# 3. Detect System Architecture
ARCH=$(uname -m)
case "$ARCH" in
  x86_64|amd64)
    TARGET_ARCH="x86_64"
    ;;
  aarch64|arm64)
    TARGET_ARCH="aarch64"
    ;;
  *)
    echo -e "${RED}[Error] Unsupported architecture: ${ARCH}${NC}"
    echo "Axon officially supports x86_64 (Intel/AMD) and aarch64 (ARM64)."
    exit 1
    ;;
esac

echo -e "[*] Detected Architecture:   ${GREEN}${TARGET_ARCH}${NC} (${ARCH})"

# 4. Locate Binaries
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." 2>/dev/null || pwd)"

SERVER_BIN=""
CLI_BIN=""

CANDIDATE_PATHS=(
  "${SCRIPT_DIR}/axon-server"
  "${SCRIPT_DIR}/../dist/bin/${TARGET_ARCH}/axon-server"
  "${SCRIPT_DIR}/../target/release/axon-server"
  "${ROOT_DIR}/target/release/axon-server"
  "./axon-server"
  "./target/release/axon-server"
)

for p in "${CANDIDATE_PATHS[@]}"; do
  if [[ -f "$p" && -x "$p" ]]; then
    SERVER_BIN="$p"
    CLI_CANDIDATE="$(dirname "$p")/axon-cli"
    if [[ -f "$CLI_CANDIDATE" && -x "$CLI_CANDIDATE" ]]; then
      CLI_BIN="$CLI_CANDIDATE"
    fi
    break
  fi
done

if [[ -z "$SERVER_BIN" ]]; then
  echo -e "${YELLOW}[!] Pre-built binaries not found in bundle.${NC}"
  
  if [[ -f "${ROOT_DIR}/Cargo.toml" ]] && command -v cargo &> /dev/null; then
    echo -e "[*] Compiling Axon release binaries natively on ${DISTRO_NAME}..."
    (
      cd "${ROOT_DIR}"
      cargo build --release -p axon-server -p axon-cli
    )
    SERVER_BIN="${ROOT_DIR}/target/release/axon-server"
    CLI_BIN="${ROOT_DIR}/target/release/axon-cli"
  else
    echo -e "${RED}[Error] Could not find 'axon-server' binary or Rust compiler.${NC}"
    echo "Please build binaries using ./scripts/build-linux.sh first."
    exit 1
  fi
fi

echo -e "[*] Server binary: ${GREEN}${SERVER_BIN}${NC}"
if [[ -n "$CLI_BIN" ]]; then
  echo -e "[*] CLI binary:    ${GREEN}${CLI_BIN}${NC}"
fi

# 5. Create System User and Group
echo -e "[*] Configuring system user 'axon'..."

NOLOGIN_SHELL="/bin/false"
if [[ -f /usr/sbin/nologin ]]; then
  NOLOGIN_SHELL="/usr/sbin/nologin"
elif [[ -f /sbin/nologin ]]; then
  NOLOGIN_SHELL="/sbin/nologin"
fi

if ! getent group axon >/dev/null; then
  groupadd -r axon 2>/dev/null || addgroup -S axon 2>/dev/null || true
fi

if ! id -u axon >/dev/null 2>&1; then
  useradd -r -g axon -d /var/lib/axon -s "$NOLOGIN_SHELL" -c "Axon Message Queue" axon 2>/dev/null || \
  adduser -S -D -H -h /var/lib/axon -s "$NOLOGIN_SHELL" -G axon axon 2>/dev/null || true
fi

# 6. Create Directories
echo -e "[*] Creating production directories..."
mkdir -p /etc/axon
mkdir -p /var/lib/axon/data
mkdir -p /var/log/axon
mkdir -p /usr/local/bin

chown -R axon:axon /var/lib/axon
chown -R axon:axon /var/log/axon
chmod 750 /var/lib/axon
chmod 750 /var/log/axon

# 7. Install Executables
echo -e "[*] Installing executables to /usr/local/bin/..."
install -m 755 "$SERVER_BIN" /usr/local/bin/axon-server
if [[ -n "$CLI_BIN" ]]; then
  install -m 755 "$CLI_BIN" /usr/local/bin/axon-cli
fi

# 8. Install Configuration
CONFIG_TARGET="/etc/axon/axon.toml"
if [[ ! -f "$CONFIG_TARGET" ]]; then
  echo -e "[*] Installing configuration to ${CONFIG_TARGET}..."
  if [[ -f "${SCRIPT_DIR}/../config/axon.production.toml" ]]; then
    install -m 640 -o root -g axon "${SCRIPT_DIR}/../config/axon.production.toml" "$CONFIG_TARGET"
  elif [[ -f "${SCRIPT_DIR}/axon.toml" ]]; then
    install -m 640 -o root -g axon "${SCRIPT_DIR}/axon.toml" "$CONFIG_TARGET"
  fi
else
  echo -e "[*] Preserving existing config at ${CONFIG_TARGET}"
fi

# 9. Configure Init System (systemd or OpenRC)
if pidof systemd &>/dev/null || [[ -d /run/systemd/system ]]; then
  echo -e "[*] Configuring systemd service unit..."
  SYSTEMD_UNIT="/etc/systemd/system/axon.service"
  
  if [[ -f "${SCRIPT_DIR}/../packaging/axon.service" ]]; then
    install -m 644 "${SCRIPT_DIR}/../packaging/axon.service" "$SYSTEMD_UNIT"
  elif [[ -f "${SCRIPT_DIR}/axon.service" ]]; then
    install -m 644 "${SCRIPT_DIR}/axon.service" "$SYSTEMD_UNIT"
  fi

  systemctl daemon-reload
  systemctl enable axon
  systemctl restart axon

  sleep 2
  if systemctl is-active --quiet axon; then
    echo -e "${GREEN}✓ Axon service is RUNNING and ENABLED via systemd.${NC}"
  else
    echo -e "${RED}[Error] Axon failed to start. Journal log excerpt:${NC}"
    journalctl -u axon -n 15 --no-pager || true
    exit 1
  fi
else
  echo -e "${YELLOW}[!] Non-systemd environment detected. You can start Axon manually:${NC}"
  echo "    su -s /bin/sh axon -c '/usr/local/bin/axon-server /etc/axon/axon.toml'"
fi

HOST_IP=$(hostname -I 2>/dev/null | awk '{print $1}' || echo "127.0.0.1")

echo ""
echo -e "${BLUE}======================================================${NC}"
echo -e "${GREEN}🎉 Axon Installed Successfully on ${DISTRO_NAME}!${NC}"
echo -e "${BLUE}======================================================${NC}"
echo -e "  Architecture:        ${CYAN}${TARGET_ARCH}${NC}"
echo -e "  Configuration:       ${CYAN}/etc/axon/axon.toml${NC}"
echo -e "  Data Directory:      ${CYAN}/var/lib/axon/data${NC}"
echo -e "  Server Binary:       ${CYAN}/usr/local/bin/axon-server${NC}"
echo ""
echo -e "  High-Throughput:     ${GREEN}tcp://${HOST_IP}:8883${NC}"
echo -e "  Low-Bandwidth (IoT): ${GREEN}tcp://${HOST_IP}:8884${NC}"
echo -e "  WebSocket Gateway:   ${GREEN}ws://${HOST_IP}:8885${NC}"
echo -e "  Web Dashboard (UI):  ${CYAN}http://${HOST_IP}:8886/dashboard${NC}"
echo -e "  Health Check:        ${CYAN}http://${HOST_IP}:8886/healthz${NC}"
echo -e "  Prometheus Metrics:  ${CYAN}http://${HOST_IP}:8886/metrics${NC}"
echo ""
echo -e "Service Control:"
echo -e "  systemctl status axon"
echo -e "  journalctl -u axon -f"
echo -e "${BLUE}======================================================${NC}"
