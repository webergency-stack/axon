# Axon Build, Upload, and Installation Guide

This guide details the automated build, packaging, and zero-downtime deployment pipeline for the **Axon Universal Message Queue Broker**, matching the Webergency stack standards.

---

## 1. Prerequisites

### Step A: Setup Target Server Credentials
Create a `.env` file in the project root with the SSH credentials of your target Linux server:

```env
ssh=root@157.90.201.130
pass=your_ssh_password_here # (Leave empty if your local machine uses SSH public keys)

# Optional second server (for multi-node Raft clusters)
# ssh2=root@2.28.106.72
# pass2=second_server_password
```

### Step B: Setup Local Toolchain (Dev Machine)
Ensure `cargo-zigbuild` and `zig` are available locally to compile static Linux binaries without Docker:

```bash
# On macOS:
brew install zig
cargo install cargo-zigbuild

# On Linux:
cargo install cargo-zigbuild
```

---

## 2. Step-by-Step Deployment

Deploying Axon to your remote server takes 3 simple steps:

### Step 1: Compile Linux Binaries
Build release binaries for your target server architecture (`amd64` for Intel/AMD x86_64, or `arm64` for ARM/Graviton/Raspberry Pi):

```bash
# For Intel / AMD x64 servers:
./dev/build-binaries.sh --arch amd64

# Or for ARM64 servers:
./dev/build-binaries.sh --arch arm64

# (Or compile natively for current machine)
# ./dev/build-binaries.sh --native
```
*Binaries (`axon-server` and `axon-cli`) are compiled with jemalloc, stripped of debug symbols, and placed into `./release/`.*

### Step 2: Package the Self-Extracting Installer
Generate the single self-extracting installer bundle (`axon-installer.sh`):

```bash
./dev/package-installer.sh
```
*This packages the compiled binaries and production configuration into a self-extracting shell script with automatic systemd and user management.*

### Step 3: Upload and Install
Upload the installer bundle to your remote server and execute it automatically:

```bash
./dev/upload-and-install.sh
```
*If you have multiple servers defined in `.env`, you can deploy to a specific server with:*
```bash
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
