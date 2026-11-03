#!/usr/bin/env bash
# ==============================================================================
# Axon Universal Message Queue - Ubuntu / Debian Systemd Installer
# Supports: Ubuntu x86_64 (Intel/AMD) and aarch64 (ARM / Graviton / RPi)
# ==============================================================================

set -euo pipefail

RED='\033[0;31m'
GREEN='\033[0;32m'
BLUE='\033[0;34m'
YELLOW='\033[1;33m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

echo -e "${BLUE}======================================================${NC}"
echo -e "${CYAN}⚡ Axon Universal Message Queue - Ubuntu Installer${NC}"
echo -e "${BLUE}======================================================${NC}"

# 1. Check Root Privileges
if [[ $EUID -ne 0 ]]; then
   echo -e "${RED}[Error] This script must be run as root or with sudo.${NC}"
   echo "Please run: sudo bash $0"
   exit 1
fi

# 2. Detect System Architecture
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

echo -e "[*] Detected Architecture: ${GREEN}${TARGET_ARCH}${NC} (${ARCH})"

# 3. Locate or Build Binaries
SERVER_BIN=""
CLI_BIN=""

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." 2>/dev/null || pwd)"

# Search common binary locations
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

# If binaries are not found, check if we can compile from source
if [[ -z "$SERVER_BIN" ]]; then
  echo -e "${YELLOW}[!] Pre-built binaries not found in current directory.${NC}"
  
  if [[ -f "${ROOT_DIR}/Cargo.toml" ]] && command -v cargo &> /dev/null; then
    echo -e "[*] Rust toolchain detected. Compiling Axon release binaries natively..."
    (
      cd "${ROOT_DIR}"
      cargo build --release -p axon-server -p axon-cli
    )
    SERVER_BIN="${ROOT_DIR}/target/release/axon-server"
    CLI_BIN="${ROOT_DIR}/target/release/axon-cli"
  else
    echo -e "${RED}[Error] Could not find 'axon-server' binary or Rust compiler.${NC}"
    echo ""
    echo "To build from source on this machine, install Rust:"
    echo "  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh"
    echo "  source \$HOME/.cargo/env"
    echo "  cargo build --release -p axon-server -p axon-cli"
    echo ""
    echo "Or build a release tarball using ./scripts/package-release.sh and run install.sh from it."
    exit 1
  fi
fi

echo -e "[*] Using axon-server binary: ${GREEN}${SERVER_BIN}${NC}"
if [[ -n "$CLI_BIN" ]]; then
  echo -e "[*] Using axon-cli binary:    ${GREEN}${CLI_BIN}${NC}"
fi

# 4. Create Service User & Group
echo -e "[*] Configuring system user 'axon'..."
if ! getent group axon >/dev/null; then
  groupadd -r axon
fi

if ! id -u axon >/dev/null 2>&1; then
  useradd -r -g axon -d /var/lib/axon -s /bin/false -c "Axon Message Queue Service Account" axon
fi

# 5. Create Standard Directories
echo -e "[*] Setting up directory structures..."
mkdir -p /etc/axon
mkdir -p /var/lib/axon/data
mkdir -p /var/log/axon
mkdir -p /usr/local/bin

chown -R axon:axon /var/lib/axon
chown -R axon:axon /var/log/axon
chmod 750 /var/lib/axon
chmod 750 /var/log/axon

# 6. Install Binaries to /usr/local/bin
echo -e "[*] Installing executables to /usr/local/bin/..."
install -m 755 "$SERVER_BIN" /usr/local/bin/axon-server
if [[ -n "$CLI_BIN" ]]; then
  install -m 755 "$CLI_BIN" /usr/local/bin/axon-cli
fi

# 7. Install Default Configuration
CONFIG_TARGET="/etc/axon/axon.toml"
if [[ ! -f "$CONFIG_TARGET" ]]; then
  echo -e "[*] Installing production configuration template to ${CONFIG_TARGET}..."
  CONFIG_SRC="${SCRIPT_DIR}/../config/axon.production.toml"
  if [[ -f "$CONFIG_SRC" ]]; then
    install -m 640 -o root -g axon "$CONFIG_SRC" "$CONFIG_TARGET"
  elif [[ -f "${SCRIPT_DIR}/axon.toml" ]]; then
    install -m 640 -o root -g axon "${SCRIPT_DIR}/axon.toml" "$CONFIG_TARGET"
  else
    echo -e "${YELLOW}[!] Warning: axon.production.toml not found, please ensure /etc/axon/axon.toml exists.${NC}"
  fi
else
  echo -e "[*] Existing configuration preserved at ${CONFIG_TARGET}"
fi

# 8. Install Systemd Service Unit
echo -e "[*] Installing systemd service unit /etc/systemd/system/axon.service..."
SERVICE_SRC="${SCRIPT_DIR}/../packaging/axon.service"
if [[ -f "$SERVICE_SRC" ]]; then
  install -m 644 "$SERVICE_SRC" /etc/systemd/system/axon.service
elif [[ -f "${SCRIPT_DIR}/axon.service" ]]; then
  install -m 644 "${SCRIPT_DIR}/axon.service" /etc/systemd/system/axon.service
else
  # Inline fallback if files were separated
  cat << 'EOF' > /etc/systemd/system/axon.service
[Unit]
Description=Axon Universal High-Performance Message Queue
Documentation=https://github.com/webergency-stack/axon
After=network.target network-online.target
Wants=network-online.target

[Service]
Type=simple
User=axon
Group=axon
WorkingDirectory=/var/lib/axon
ExecStart=/usr/local/bin/axon-server /etc/axon/axon.toml
Restart=always
RestartSec=3s

KillMode=mixed
TimeoutStopSec=30s
LimitNOFILE=1048576
LimitNPROC=512000
TasksMax=infinity

ProtectSystem=full
ProtectHome=true
PrivateTmp=true
ReadWritePaths=/var/lib/axon /var/log/axon

StandardOutput=journal
StandardError=journal
SyslogIdentifier=axon

[Install]
WantedBy=multi-user.target
EOF
fi

# 9. Reload Systemd, Enable & Start
echo -e "[*] Reloading systemd daemon and enabling axon.service..."
systemctl daemon-reload
systemctl enable axon
systemctl restart axon

sleep 2

# 10. Verify Service Health
if systemctl is-active --quiet axon; then
  echo -e "${GREEN}✓ Axon service is RUNNING and ENABLED.${NC}"
else
  echo -e "${RED}[Error] Axon failed to start. Checking journal logs:${NC}"
  journalctl -u axon -n 20 --no-pager
  exit 1
fi

HOST_IP=$(hostname -I 2>/dev/null | awk '{print $1}' || echo "127.0.0.1")

echo ""
echo -e "${BLUE}======================================================${NC}"
echo -e "${GREEN}🎉 Axon Message Queue Installed Successfully!${NC}"
echo -e "${BLUE}======================================================${NC}"
echo -e "  Architecture:        ${CYAN}${TARGET_ARCH}${NC}"
echo -e "  Configuration:       ${CYAN}/etc/axon/axon.toml${NC}"
echo -e "  Data Directory:      ${CYAN}/var/lib/axon/data${NC}"
echo -e "  Binary:              ${CYAN}/usr/local/bin/axon-server${NC}"
echo ""
echo -e "  High-Throughput:     ${GREEN}tcp://${HOST_IP}:8883${NC}"
echo -e "  Low-Bandwidth (IoT): ${GREEN}tcp://${HOST_IP}:8884${NC}"
echo -e "  WebSocket Gateway:   ${GREEN}ws://${HOST_IP}:8885${NC}"
echo -e "  Web Dashboard (UI):  ${CYAN}http://${HOST_IP}:8886/dashboard${NC}"
echo -e "  Health Check:        ${CYAN}http://${HOST_IP}:8886/healthz${NC}"
echo -e "  Prometheus Metrics:  ${CYAN}http://${HOST_IP}:8886/metrics${NC}"
echo ""
echo -e "Useful Commands:"
echo -e "  systemctl status axon        # View service status"
echo -e "  systemctl restart axon       # Restart broker"
echo -e "  journalctl -u axon -f        # View live logs"
echo -e "${BLUE}======================================================${NC}"
