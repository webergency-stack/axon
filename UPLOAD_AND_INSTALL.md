# Axon Build, Upload, and Installation Guide

This guide details the automated build, packaging, and zero-downtime deployment pipeline for the **Axon Universal Message Queue Broker**, matching the Webergency stack standards.

---

## 1. Prerequisites

### Step A: Setup Target Server Credentials
Create a `.env` file in the project root with the SSH credentials of your target Linux server (see `.env.example`):

```env
ssh=root@157.90.201.130
pass=your_ssh_password_here # (Leave empty if your local machine uses SSH public keys)

# Optional second server (for multi-node Raft clusters)
# ssh2=root@2.28.106.72
# pass2=second_server_password
```

### Step B: Setup Local Toolchain (Dev Machine - No Docker)
Ensure `cargo-zigbuild` and `zig` are installed locally to compile static Linux binaries without Docker:

```bash
# On macOS (Homebrew):
brew install zig
cargo install cargo-zigbuild

# On Linux:
cargo install cargo-zigbuild
```

---

## 2. Step-by-Step Deployment

Deploying Axon to your remote server takes 3 simple steps:

### Step 1: Cross-Compile Linux Binaries (No Docker)
Build release binaries for your target server architecture (`amd64` for Intel/AMD x86_64, or `arm64` for ARM/Graviton/Raspberry Pi):

```bash
# For Intel / AMD x64 servers:
./dev/build-binaries.sh --arch amd64

# Or for ARM64 servers:
./dev/build-binaries.sh --arch arm64

# (Or compile natively for current machine)
# ./dev/build-binaries.sh --native
```
*Binaries (`axon-server` and `axon-cli`) are statically linked via musl, stripped of debug symbols, and placed into `./release/`.*

### Step 2: Package Distro-Specific or Universal Installers
Generate self-extracting installer bundles:

```bash
# Generates all installers (Universal, Ubuntu, Fedora, Arch + native .deb package):
./dev/package-installer.sh

# Or generate for a specific distribution:
./dev/package-installer.sh --distro ubuntu
./dev/package-installer.sh --distro fedora
./dev/package-installer.sh --distro arch
```

Generated installer bundles:
- `axon-installer.sh`: **Universal intelligent installer** that detects `/etc/os-release` and configures the host automatically.
- `axon-installer-ubuntu.sh`: Dedicated for **Ubuntu & Debian**, configures `apt-get` and `ufw` firewall rules.
- `axon-installer-fedora.sh`: Dedicated for **Fedora, RHEL, Rocky, CentOS**, configures `dnf`, `firewalld` ports, and **SELinux** security labels.
- `axon-installer-arch.sh`: Dedicated for **Arch Linux & Manjaro**, configures `pacman` and systemd integration.
- `dist/axon_0.1.0_<arch>.deb`: Native Debian/Ubuntu package.

### Step 3: Upload and Install
Upload the installer bundle to your remote server and execute it automatically:

```bash
# Upload and run the universal installer:
./dev/upload-and-install.sh

# Or upload a distro-specific installer:
./dev/upload-and-install.sh --installer axon-installer-ubuntu.sh
./dev/upload-and-install.sh --installer axon-installer-fedora.sh

# If deploying to a specific server in .env:
./dev/upload-and-install.sh --server 1
./dev/upload-and-install.sh --server 2
```

---

## 3. Remote Verification & Management

Once deployed, the `axon` daemon is immediately active as a managed systemd service.

### 1. Verify Service Status
```bash
./dev/run-remote.sh "systemctl status axon"
```

### 2. Test the CLI
The installer registers the global `axon` command under `/usr/local/bin/axon`:
```bash
./dev/run-remote.sh "axon queue list"
```

### 3. Stream Live Logs
```bash
./dev/run-remote.sh "journalctl -u axon -f -o cat"
```

### 4. Restart or Rolling Update with Drain
```bash
./dev/restart-server.sh
```

### 5. Access the Web Dashboard & Metrics
Open in your browser:
- **Web UI & Cluster Dashboard**: `http://<your-server-ip>:8886/dashboard`
- **Prometheus Metrics**: `http://<your-server-ip>:8886/metrics`
- **Health Check**: `http://<your-server-ip>:8886/healthz`
