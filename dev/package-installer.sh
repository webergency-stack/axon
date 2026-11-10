#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Parse flags
DISTRO_TARGET="all"
ARCH_TAG=""

while [[ "$#" -gt 0 ]]; do
    case $1 in
        --distro) DISTRO_TARGET="$2"; shift ;;
        --arch) ARCH_TAG="$2"; shift ;;
        --bump|--patch) ./dev/bump-version.sh ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
    shift
done

VERSION=$(grep '^version = ' Cargo.toml | head -1 | cut -d '"' -f 2)

# Checks
BINARIES=("axon-server" "axon-cli")
for bin in "${BINARIES[@]}"; do
    if [ ! -f "release/$bin" ]; then
        echo "Error: Binary release/$bin not found. Please run ./dev/build-binaries.sh first."
        exit 1
    fi
done

# Detect binary architecture
BIN_INFO=$(file release/axon-server)
if echo "$BIN_INFO" | grep -qi "aarch64\|ARM aarch64"; then
    DETECTED_ARCH="arm64"
    DEB_ARCH="arm64"
    RPM_ARCH="aarch64"
elif echo "$BIN_INFO" | grep -qi "x86-64\|x86_64"; then
    DETECTED_ARCH="amd64"
    DEB_ARCH="amd64"
    RPM_ARCH="x86_64"
else
    DETECTED_ARCH="native"
    DEB_ARCH="amd64"
    RPM_ARCH="x86_64"
fi

if [ -n "$ARCH_TAG" ]; then
    DETECTED_ARCH="$ARCH_TAG"
fi

echo "=================================================================="
echo "⚡ Axon Installer Packaging (v$VERSION - $DETECTED_ARCH)"
echo "=================================================================="

# Create temporary payload tarball
TEMP_TAR=$(mktemp)
tar -czf "$TEMP_TAR" -C release axon-server axon-cli -C ../config axon.production.toml 2>/dev/null || \
tar -czf "$TEMP_TAR" -C release axon-server axon-cli

generate_installer_script() {
    local target_distro="$1" # universal | ubuntu | fedora | arch
    local output_file="$2"

    cat << 'HEADER_EOF' > "$output_file"
#!/bin/bash
set -e

# ==============================================================================
# Axon Universal Message Queue - Self-Extracting Installer
# ==============================================================================

if [ "$EUID" -ne 0 ]; then
    echo "Error: Please run as root (sudo)."
    exit 1
fi
HEADER_EOF

    # Inject Distro identity into banner
    case "$target_distro" in
        ubuntu)
            cat << 'DISTRO_EOF' >> "$output_file"
echo "=== Axon Message Queue - Ubuntu / Debian Dedicated Installer ==="
TARGET_FLAVOR="ubuntu"
DISTRO_EOF
            ;;
        fedora)
            cat << 'DISTRO_EOF' >> "$output_file"
echo "=== Axon Message Queue - Fedora / RHEL / CentOS Dedicated Installer ==="
TARGET_FLAVOR="fedora"
DISTRO_EOF
            ;;
        arch)
            cat << 'DISTRO_EOF' >> "$output_file"
echo "=== Axon Message Queue - Arch Linux Dedicated Installer ==="
TARGET_FLAVOR="arch"
DISTRO_EOF
            ;;
        *)
            cat << 'DISTRO_EOF' >> "$output_file"
echo "=== Axon Message Queue - Universal Linux Installer ==="
TARGET_FLAVOR="universal"
DISTRO_EOF
            ;;
    esac

    cat << 'BODY_EOF' >> "$output_file"

# 1. Distro Detection & Package Manager Dependencies
echo "--> Checking system environment and dependencies..."
OS_ID="unknown"
if [ -f /etc/os-release ]; then
    . /etc/os-release
    OS_ID="${ID:-unknown}"
    OS_LIKE="${ID_LIKE:-}"
fi

install_deps() {
    if [[ "$TARGET_FLAVOR" == "ubuntu" ]] || [[ "$OS_ID" == "ubuntu" ]] || [[ "$OS_ID" == "debian" ]] || [[ "$OS_LIKE" =~ (ubuntu|debian) ]]; then
        echo "--> Detected Ubuntu/Debian environment. Installing dependencies via apt..."
        apt-get update -y
        apt-get install -y tar gzip curl openssl logrotate ufw
    elif [[ "$TARGET_FLAVOR" == "fedora" ]] || [[ "$OS_ID" =~ (fedora|rhel|centos|rocky|almalinux) ]] || [[ "$OS_LIKE" =~ (fedora|rhel) ]]; then
        echo "--> Detected Fedora/RHEL environment. Installing dependencies via dnf/yum..."
        PKG_MAN=$(command -v dnf || command -v yum)
        $PKG_MAN install -y tar gzip curl openssl logrotate firewalld policycoreutils-python-utils 2>/dev/null || \
        $PKG_MAN install -y tar gzip curl openssl logrotate
    elif [[ "$TARGET_FLAVOR" == "arch" ]] || [[ "$OS_ID" =~ (arch|manjaro) ]]; then
        echo "--> Detected Arch Linux environment. Installing dependencies via pacman..."
        pacman -Sy --noconfirm tar gzip curl openssl logrotate
    elif [[ "$OS_ID" == "alpine" ]]; then
        echo "--> Detected Alpine Linux environment. Installing dependencies via apk..."
        apk add --no-cache tar gzip curl openssl
    else
        echo "--> Using standard POSIX utilities (tar, gzip, curl)..."
    fi
}

install_deps

# 2. Extract Embedded Payload
echo "--> Extracting Axon binaries and assets..."
TEMP_DIR=$(mktemp -d -t axon-install.XXXXXX)
PAYLOAD_LINE=$(awk '/^__PAYLOAD_BELOW__/ {print NR + 1; exit 0;}' "$0")
tail -n +$PAYLOAD_LINE "$0" | tar -xz -C "$TEMP_DIR"

# 3. Graceful Drain Existing Service if Running
if command -v systemctl &> /dev/null; then
    if systemctl is-active --quiet axon 2>/dev/null; then
        echo "--> Draining active clients gracefully before upgrade..."
        ADMIN_TOKEN=$(grep -E '^[[:space:]]*admin_token[[:space:]]*=' /etc/axon/axon.toml 2>/dev/null | sed -E 's/.*=[[:space:]]*["'"'"']?([^"'"'"']*)["'"'"']?.*/\1/' || true)
        if [ -n "$ADMIN_TOKEN" ]; then
            curl -s -X POST -H "X-Axon-Admin-Token: $ADMIN_TOKEN" http://127.0.0.1:8886/admin/drain 2>/dev/null || true
        else
            curl -s -X POST http://127.0.0.1:8886/admin/drain 2>/dev/null || true
        fi
        systemctl stop axon 2>/dev/null || true
    fi
fi

# 4. Install Binaries to /usr/local/lib/axon/ and create global symlinks
echo "--> Deploying binaries to /usr/local/lib/axon/..."
mkdir -p /usr/local/lib/axon
mv "$TEMP_DIR/axon-server" /usr/local/lib/axon/
mv "$TEMP_DIR/axon-cli" /usr/local/lib/axon/

chmod +x /usr/local/lib/axon/axon-server
chmod +x /usr/local/lib/axon/axon-cli

# Register standard 'axon' command and 'axon-cli' / 'axon-server' to global PATH
mkdir -p /usr/local/bin
ln -sf /usr/local/lib/axon/axon-cli /usr/local/bin/axon
ln -sf /usr/local/lib/axon/axon-cli /usr/local/bin/axon-cli
ln -sf /usr/local/lib/axon/axon-server /usr/local/bin/axon-server

# 5. Create Dedicated Unprivileged User and Directories
echo "--> Configuring service user and storage permissions..."
if ! getent group axon &>/dev/null; then
    groupadd -r axon 2>/dev/null || true
fi

if ! id -u axon &>/dev/null; then
    useradd -r -g axon -s /usr/sbin/nologin -d /var/lib/axon -c "Axon Message Queue" axon 2>/dev/null || \
    useradd -r -s /usr/sbin/nologin -d /var/lib/axon -c "Axon Message Queue" axon 2>/dev/null || true
fi

mkdir -p /etc/axon /var/lib/axon /var/log/axon
chmod 750 /etc/axon /var/lib/axon /var/log/axon
chown -R axon:axon /var/lib/axon /var/log/axon /etc/axon 2>/dev/null || true

# 6. Deploy Default Production Configuration if Missing
CONFIG_FILE="/etc/axon/axon.toml"
if [ ! -f "$CONFIG_FILE" ]; then
    if [ -f "$TEMP_DIR/axon.production.toml" ]; then
        cp "$TEMP_DIR/axon.production.toml" "$CONFIG_FILE"
    else
        cat << 'INNER_EOF' > "$CONFIG_FILE"
# Axon Universal Message Queue Configuration
node_id = 1
data_dir = "/var/lib/axon"
cluster_name = "axon-cluster"
shards = 360

[engine]
default_lease_duration_ms = 30000
default_max_retries = 5
max_in_flight_leases_per_consumer = 1000

[network]
high_throughput_listen = "0.0.0.0:8883"
low_bandwidth_listen = "0.0.0.0:8884"
websocket_listen = "0.0.0.0:8885"
http_metrics_listen = "0.0.0.0:8886"
raft_listen = "0.0.0.0:9101"

[storage]
segment_max_bytes = 67108864
flush_interval_ms = 10
enable_wal_checksum = true

[auth]
enabled = false
INNER_EOF
    fi
    chmod 640 "$CONFIG_FILE"
    chown axon:axon "$CONFIG_FILE" 2>/dev/null || true
    echo "Created default production configuration at $CONFIG_FILE"
else
    echo "Preserving existing configuration at $CONFIG_FILE"
fi

# 7. Distro-Specific Security & Firewalls (SELinux, Firewalld, UFW)
if [[ "$TARGET_FLAVOR" == "fedora" ]] || [[ "$OS_ID" =~ (fedora|rhel|centos|rocky|almalinux) ]]; then
    # Firewalld configuration
    if command -v firewall-cmd &>/dev/null && systemctl is-active --quiet firewalld 2>/dev/null; then
        echo "--> Configuring firewalld rules for Axon ports (8883, 8884, 8885, 8886, 9101)..."
        firewall-cmd --permanent --add-port={8883,8884,8885,8886,9101}/tcp 2>/dev/null || true
        firewall-cmd --reload 2>/dev/null || true
    fi

    # SELinux configuration
    if command -v getenforce &>/dev/null && [[ "$(getenforce)" != "Disabled" ]]; then
        echo "--> Setting SELinux contexts for Axon daemon and storage..."
        chcon -t bin_t /usr/local/lib/axon/axon-server 2>/dev/null || true
        chcon -t bin_t /usr/local/lib/axon/axon-cli 2>/dev/null || true
        if command -v semanage &>/dev/null; then
            semanage fcontext -a -t var_lib_t "/var/lib/axon(/.*)?" 2>/dev/null || true
            semanage fcontext -a -t var_log_t "/var/log/axon(/.*)?" 2>/dev/null || true
        fi
        restorecon -Rv /var/lib/axon /var/log/axon /usr/local/lib/axon 2>/dev/null || true
    fi
fi

if [[ "$TARGET_FLAVOR" == "ubuntu" ]] || [[ "$OS_ID" == "ubuntu" ]] || [[ "$OS_ID" == "debian" ]]; then
    # UFW configuration
    if command -v ufw &>/dev/null && ufw status | grep -q "Status: active" 2>/dev/null; then
        echo "--> Configuring UFW firewall rules for Axon ports..."
        ufw allow 8883/tcp comment "Axon High-Throughput" 2>/dev/null || true
        ufw allow 8884/tcp comment "Axon Low-Bandwidth" 2>/dev/null || true
        ufw allow 8885/tcp comment "Axon WebSocket" 2>/dev/null || true
        ufw allow 8886/tcp comment "Axon HTTP Dashboard/Metrics" 2>/dev/null || true
        ufw allow 9101/tcp comment "Axon Raft Mesh (Internal)" 2>/dev/null || true
    fi
fi

# 8. Setup Systemd Service
echo "--> Registering systemd service..."
SERVICE_FILE="/etc/systemd/system/axon.service"
cat << 'INNER_EOF' > "$SERVICE_FILE"
[Unit]
Description=Axon Universal Message Queue Broker
Documentation=https://github.com/webergency-stack/axon
After=network.target local-fs.target
Wants=network-online.target

[Service]
Type=simple
User=axon
Group=axon
ExecStart=/usr/local/lib/axon/axon-server /etc/axon/axon.toml
Restart=always
RestartSec=5
TimeoutStopSec=30
LimitNOFILE=1048576
LimitNPROC=524288
TasksMax=infinity
StandardOutput=journal
StandardError=journal
SyslogIdentifier=axon
ProtectSystem=full
ProtectHome=true
PrivateTmp=true
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
INNER_EOF

# 9. Setup Logrotate
if [ -d /etc/logrotate.d ]; then
cat << 'INNER_EOF' > /etc/logrotate.d/axon
/var/log/axon/*.log {
    su axon axon
    daily
    rotate 7
    compress
    delaycompress
    missingok
    notifempty
    copytruncate
}
INNER_EOF
fi

# 10. Start and Verify Service
if command -v systemctl &> /dev/null; then
    systemctl daemon-reload
    systemctl enable axon
    systemctl restart axon
    echo "--> Verifying Axon broker startup..."
    sleep 1
    if systemctl is-active --quiet axon; then
        echo "✓ Axon service is active and running!"
    else
        echo "Warning: Axon service did not report active immediately. Inspect with: journalctl -u axon -n 50"
    fi
fi

# Clean up
rm -rf "$TEMP_DIR"

echo ""
echo "=== Axon Installation Completed Successfully! ==="
echo ""
echo "Quick Commands:"
echo "  - CLI Tool:         axon --help"
echo "  - List Queues:      axon queue list"
echo "  - Check Status:     systemctl status axon"
echo "  - Stream Logs:      journalctl -u axon -f -o cat"
echo "  - Web Dashboard:    http://$(hostname -I 2>/dev/null | awk '{print $1}' || echo '127.0.0.1'):8886/dashboard"
echo "  - Health Check:     curl http://127.0.0.1:8886/healthz"
echo ""
exit 0
__PAYLOAD_BELOW__
BODY_EOF

    # Substitute version in header
    sed -i.bak "s/=== Axon Message Queue/=== Axon Message Queue (v$VERSION)/" "$output_file" && rm -f "${output_file}.bak"

    # Append binary payload
    cat "$TEMP_TAR" >> "$output_file"
    chmod +x "$output_file"
    echo "✓ Created installer: $output_file"
}

# Generate Requested Installers
mkdir -p dist

case "$DISTRO_TARGET" in
    ubuntu|debian)
        generate_installer_script "ubuntu" "axon-installer-ubuntu.sh"
        ln -sf axon-installer-ubuntu.sh axon-installer.sh
        ;;
    fedora|rhel|centos)
        generate_installer_script "fedora" "axon-installer-fedora.sh"
        ln -sf axon-installer-fedora.sh axon-installer.sh
        ;;
    arch)
        generate_installer_script "arch" "axon-installer-arch.sh"
        ln -sf axon-installer-arch.sh axon-installer.sh
        ;;
    all|universal)
        generate_installer_script "universal" "axon-installer.sh"
        generate_installer_script "ubuntu" "axon-installer-ubuntu.sh"
        generate_installer_script "fedora" "axon-installer-fedora.sh"
        generate_installer_script "arch" "axon-installer-arch.sh"
        ;;
    *)
        generate_installer_script "universal" "axon-installer.sh"
        ;;
esac

# Also build native .deb (Debian/Ubuntu), .pkg.tar.zst (Arch), and .rpm (RHEL/Fedora)
python3 scripts/package-deb.py "$DEB_ARCH" "release" "dist" 2>/dev/null || true
python3 scripts/package-arch.py "$RPM_ARCH" "release" "dist" 2>/dev/null || true

if command -v cargo-generate-rpm &>/dev/null; then
    (
        cd crates/axon-server
        cargo-generate-rpm --arch "$RPM_ARCH" --auto-req disabled -o "../../dist/axon-${VERSION}-1.${RPM_ARCH}.rpm" 2>/dev/null || true
    )
fi

rm "$TEMP_TAR"

echo ""
echo "=================================================================="
echo "🎉 Packaging Complete!"
echo "=================================================================="
ls -lh axon-installer*.sh dist/*.deb dist/*.pkg.tar.* dist/*.rpm 2>/dev/null || ls -lh axon-installer*.sh
echo "=================================================================="
