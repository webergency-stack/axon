#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

# Parse flags
if [ "$1" = "--bump" ] || [ "$1" = "--patch" ]; then
    ./dev/bump-version.sh
fi

VERSION=$(grep '^version = ' Cargo.toml | head -1 | cut -d '"' -f 2)

# Checks
BINARIES=("axon-server" "axon-cli")
for bin in "${BINARIES[@]}"; do
    if [ ! -f "release/$bin" ]; then
        echo "Error: Binary release/$bin not found. Please run ./dev/build-binaries.sh first."
        exit 1
    fi
done

echo "Packaging Axon v$VERSION binaries and configuration..."
TEMP_TAR=$(mktemp)
tar -czf "$TEMP_TAR" -C release axon-server axon-cli -C ../config axon.production.toml 2>/dev/null || \
tar -czf "$TEMP_TAR" -C release axon-server axon-cli

echo "Generating axon-installer.sh..."
cat << 'EOF' > axon-installer.sh
#!/bin/bash
set -e

# Self-Extracting Axon Installer
# This script installs dependencies, directories, systemd service, and registers commands.

if [ "$EUID" -ne 0 ]; then
    echo "Error: Please run as root (sudo)."
    exit 1
fi

echo "=== Axon Universal Message Queue Installer ==="

# 1. Detect Package Manager and Install Dependencies
echo "--> Checking system dependencies..."
if command -v apt-get &> /dev/null; then
    apt-get update -y
    apt-get install -y tar gzip curl openssl logrotate
elif command -v dnf &> /dev/null || command -v yum &> /dev/null; then
    PKG_MAN=$(command -v dnf || command -v yum)
    $PKG_MAN install -y tar gzip curl openssl logrotate
elif command -v pacman &> /dev/null; then
    pacman -Sy --noconfirm tar gzip curl openssl logrotate
elif command -v zypper &> /dev/null; then
    zypper install -y tar gzip curl openssl logrotate
elif command -v apk &> /dev/null; then
    apk add --no-cache tar gzip curl openssl
else
    echo "Warning: Unsupported package manager. Please ensure tar, gzip, and curl are installed manually."
fi

# 2. Extract Payload
echo "--> Extracting Axon binaries and assets..."
TEMP_DIR=$(mktemp -d -t axon-install.XXXXXX)
PAYLOAD_LINE=$(awk '/^__PAYLOAD_BELOW__/ {print NR + 1; exit 0;}' "$0")
tail -n +$PAYLOAD_LINE "$0" | tar -xz -C "$TEMP_DIR"

# 3. Stop running service if active
if command -v systemctl &> /dev/null; then
    if systemctl is-active --quiet axon 2>/dev/null; then
        echo "--> Draining and stopping existing axon service..."
        curl -s -X POST http://127.0.0.1:8886/admin/drain 2>/dev/null || true
        systemctl stop axon 2>/dev/null || true
    fi
fi

# 4. Clean Up Old Binaries from global PATH
echo "--> Updating system binaries in /usr/local/lib/axon/..."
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
echo "--> Setting up service user and storage directories..."
if ! getent group axon &>/dev/null; then
    groupadd -r axon 2>/dev/null || true
fi

if ! id -u axon &>/dev/null; then
    useradd -r -g axon -s /usr/sbin/nologin -d /var/lib/axon -c "Axon Message Queue" axon 2>/dev/null || \
    useradd -r -s /usr/sbin/nologin -d /var/lib/axon -c "Axon Message Queue" axon 2>/dev/null || true
fi

mkdir -p /etc/axon
mkdir -p /var/lib/axon
mkdir -p /var/log/axon

chmod 750 /etc/axon /var/lib/axon /var/log/axon
chown -R axon:axon /var/lib/axon /var/log/axon /etc/axon 2>/dev/null || true

# 6. Deploy Default Production Configuration if missing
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
    echo "Created default production config at $CONFIG_FILE"
else
    echo "Existing configuration file found at $CONFIG_FILE (preserving)..."
fi

# 7. Setup Systemd Service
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
ExecStopPost=/bin/sh -c 'curl -s -X POST http://127.0.0.1:8886/admin/drain 2>/dev/null || true'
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

# 8. Setup Logrotate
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

# 9. Reload Systemd, Enable, and Start Service
if command -v systemctl &> /dev/null; then
    systemctl daemon-reload
    systemctl enable axon
    systemctl restart axon
    echo "--> Waiting for Axon broker startup..."
    sleep 1
    if systemctl is-active --quiet axon; then
        echo "✓ Axon service is active and running!"
    else
        echo "Warning: Axon service did not start cleanly. Check logs with: journalctl -u axon -n 50"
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
EOF

sed -i.bak "s/=== Axon Universal Message Queue Installer ===/=== Axon Universal Message Queue Installer (v$VERSION) ===/" axon-installer.sh && rm -f axon-installer.sh.bak

cat "$TEMP_TAR" >> axon-installer.sh
rm "$TEMP_TAR"

chmod +x axon-installer.sh
echo "Success! Generated self-extracting installer bundle (v$VERSION): ./axon-installer.sh"
ls -lh axon-installer.sh
