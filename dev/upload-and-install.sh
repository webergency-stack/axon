#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

INSTALLER_FILE=""
SERVER_FILTER=""
USE_DEB=false
USE_PKG=false
USE_RPM=false

for arg in "$@"; do
    if [ "$arg" = "-h" ] || [ "$arg" = "--help" ]; then
        echo "Axon Remote Deployment Tool"
        echo "Usage: ./dev/upload-and-install.sh [options]"
        echo ""
        echo "Options:"
        echo "  --deb [file.deb]          Deploy native Debian/Ubuntu .deb package (auto-detects in dist/ if omitted)"
        echo "  --rpm [file.rpm]          Deploy native RHEL/Fedora .rpm package (auto-detects in dist/ if omitted)"
        echo "  --pkg [file.pkg.tar.zst]  Deploy native Arch Linux package via pacman (auto-detects in dist/ if omitted)"
        echo "  --installer <file.sh>     Specify shell installer script (default: axon-installer.sh)"
        echo "  --server <1|2>            Deploy only to server 1 or server 2 (default: all defined in .env)"
        echo "  -h, --help                Show this help message"
        echo ""
        echo "Examples:"
        echo "  ./dev/upload-and-install.sh --deb                       # Deploys native .deb on Ubuntu"
        echo "  ./dev/upload-and-install.sh --rpm                       # Deploys native .rpm on RHEL/Fedora"
        echo "  ./dev/upload-and-install.sh --pkg                       # Deploys native .pkg.tar.zst on Arch"
        echo "  ./dev/upload-and-install.sh --installer axon-installer.sh # Deploys self-extracting .sh script"
        echo "  ./dev/upload-and-install.sh --server 1 --deb"
        exit 0
    fi
done

# Load .env file if present
if [ ! -f .env ]; then
    echo "Error: .env file not found."
    echo "Please create a .env file with your target server credentials:"
    echo "  ssh=root@1.2.3.4"
    echo "  pass=your_password_here   # (Leave empty if using SSH key)"
    echo "  ssh2=root@5.6.7.8         # Optional second node"
    echo "  pass2=second_password     # Optional second node"
    exit 1
fi

export $(grep -v '^#' .env | sed 's/\r$//' | xargs)

if [ -z "${ssh:-}" ]; then
    echo "Error: 'ssh' variable is missing in .env."
    exit 1
fi

while [[ "$#" -gt 0 ]]; do
    case $1 in
        --server) SERVER_FILTER="$2"; shift ;;
        --installer) INSTALLER_FILE="$2"; shift ;;
        --deb)
            USE_DEB=true
            if [[ -n "${2:-}" ]] && [[ "$2" != --* ]]; then
                INSTALLER_FILE="$2"
                shift
            fi
            ;;
        --rpm)
            USE_RPM=true
            if [[ -n "${2:-}" ]] && [[ "$2" != --* ]]; then
                INSTALLER_FILE="$2"
                shift
            fi
            ;;
        --pkg|--pacman)
            USE_PKG=true
            if [[ -n "${2:-}" ]] && [[ "$2" != --* ]]; then
                INSTALLER_FILE="$2"
                shift
            fi
            ;;
        *) echo "Unknown option: $1"; exit 1 ;;
    esac
    shift
done

# Resolve package file
if [ "$USE_PKG" = true ] || [[ "$INSTALLER_FILE" == *.pkg.tar.* ]]; then
    if [ -z "$INSTALLER_FILE" ]; then
        INSTALLER_FILE=$(ls -t dist/*.pkg.tar.* 2>/dev/null | head -1 || echo "")
        if [ -z "$INSTALLER_FILE" ]; then
            echo "Error: No Arch Linux .pkg.tar.zst package found in dist/. Please run ./dev/package-installer.sh first."
            exit 1
        fi
    fi
elif [ "$USE_RPM" = true ] || [[ "$INSTALLER_FILE" == *.rpm ]]; then
    if [ -z "$INSTALLER_FILE" ]; then
        INSTALLER_FILE=$(ls -t dist/*.rpm 2>/dev/null | head -1 || echo "")
        if [ -z "$INSTALLER_FILE" ]; then
            echo "Error: No RPM package found in dist/. Please run ./dev/package-installer.sh first."
            exit 1
        fi
    fi
elif [ "$USE_DEB" = true ] || [[ "$INSTALLER_FILE" == *.deb ]]; then
    if [ -z "$INSTALLER_FILE" ]; then
        # Pick the latest .deb from dist/
        INSTALLER_FILE=$(ls -t dist/*.deb 2>/dev/null | head -1 || echo "")
        if [ -z "$INSTALLER_FILE" ]; then
            echo "Error: No .deb package found in dist/. Please run ./dev/package-installer.sh first."
            exit 1
        fi
    fi
else
    if [ -z "$INSTALLER_FILE" ]; then
        INSTALLER_FILE="axon-installer.sh"
    fi
fi

# Ensure payload file exists
if [ ! -f "$INSTALLER_FILE" ]; then
    echo "Error: Deployment file '$INSTALLER_FILE' not found."
    echo "Please build and package first:"
    echo "  ./dev/build-binaries.sh --arch amd64"
    echo "  ./dev/package-installer.sh"
    exit 1
fi

FILE_NAME=$(basename "$INSTALLER_FILE")

deploy_to_server() {
    local target_ssh="$1"
    local target_pass="${2:-}"

    local SSH_USER=$(echo "$target_ssh" | cut -d'@' -f1)
    local SSH_HOST=$(echo "$target_ssh" | cut -d'@' -f2)

    echo ""
    echo "========================================================"
    echo "--> Deploying $FILE_NAME to $SSH_HOST ($target_ssh)..."
    echo "========================================================"

    local REMOTE_CMD=""
    if [[ "$FILE_NAME" == *.pkg.tar.* ]]; then
        REMOTE_CMD="pacman -U --noconfirm /root/$FILE_NAME && rm -f /root/$FILE_NAME"
    elif [[ "$FILE_NAME" == *.rpm ]]; then
        REMOTE_CMD="(command -v dnf &>/dev/null && dnf install -y /root/$FILE_NAME || yum install -y /root/$FILE_NAME); rm -f /root/$FILE_NAME"
    elif [[ "$FILE_NAME" == *.deb ]]; then
        REMOTE_CMD="apt-get update -y && apt-get install -y --reinstall /root/$FILE_NAME && rm -f /root/$FILE_NAME"
    else
        REMOTE_CMD="bash /root/$FILE_NAME && rm -f /root/$FILE_NAME"
    fi

    if [ -n "$target_pass" ] && command -v expect &>/dev/null; then
        echo "--> Uploading $FILE_NAME via SCP (password auth)..."
        expect -c "
            set timeout 180
            spawn scp -o StrictHostKeyChecking=no $INSTALLER_FILE $SSH_USER@$SSH_HOST:/root/$FILE_NAME
            expect {
                \"*password:\" {
                    send \"$target_pass\r\"
                    exp_continue
                }
                \"*yes/no*\" {
                    send \"yes\r\"
                    exp_continue
                }
                eof
            }
        "

        echo "--> Executing installation on $SSH_HOST..."
        expect -c "
            set timeout 600
            spawn ssh -o StrictHostKeyChecking=no $SSH_USER@$SSH_HOST \"$REMOTE_CMD\"
            expect {
                \"*password:\" {
                    send \"$target_pass\r\"
                    exp_continue
                }
                \"*yes/no*\" {
                    send \"yes\r\"
                    exp_continue
                }
                eof
            }
        "
    else
        echo "--> Uploading $FILE_NAME via SCP (key auth)..."
        scp -o StrictHostKeyChecking=no "$INSTALLER_FILE" "$SSH_USER@$SSH_HOST:/root/$FILE_NAME"

        echo "--> Executing installation on $SSH_HOST..."
        ssh -o StrictHostKeyChecking=no "$SSH_USER@$SSH_HOST" "$REMOTE_CMD"
    fi

    echo "✓ Node $SSH_HOST deployed successfully with $FILE_NAME!"
}


if [ -z "$SERVER_FILTER" ] || [ "$SERVER_FILTER" = "1" ]; then
    deploy_to_server "$ssh" "${pass:-}"
fi

if [ -n "${ssh2:-}" ] && ( [ -z "$SERVER_FILTER" ] || [ "$SERVER_FILTER" = "2" ] ); then
    deploy_to_server "$ssh2" "${pass2:-}"
fi

echo ""
echo "========================================================"
echo "🎉 Axon Deployment and Installation Complete!"
echo "========================================================"
