#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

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

INSTALLER_FILE="axon-installer.sh"

# Ensure axon-installer.sh exists
if [ ! -f "$INSTALLER_FILE" ]; then
    echo "Error: $INSTALLER_FILE not found."
    echo "Please build and package the installer first:"
    echo "  ./dev/build-binaries.sh --arch amd64"
    echo "  ./dev/package-installer.sh"
    exit 1
fi

deploy_to_server() {
    local target_ssh="$1"
    local target_pass="${2:-}"

    local SSH_USER=$(echo "$target_ssh" | cut -d'@' -f1)
    local SSH_HOST=$(echo "$target_ssh" | cut -d'@' -f2)

    echo ""
    echo "========================================================"
    echo "--> Deploying Axon to $SSH_HOST ($target_ssh)..."
    echo "========================================================"

    if [ -n "$target_pass" ] && command -v expect &>/dev/null; then
        echo "--> Uploading $INSTALLER_FILE via SCP (password auth)..."
        expect -c "
            set timeout 180
            spawn scp -o StrictHostKeyChecking=no $INSTALLER_FILE $SSH_USER@$SSH_HOST:/root/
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

        echo "--> Executing installer on $SSH_HOST..."
        expect -c "
            set timeout 600
            spawn ssh -o StrictHostKeyChecking=no $SSH_USER@$SSH_HOST \"bash /root/$INSTALLER_FILE\"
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

        echo "--> Cleaning up remote installer file on $SSH_HOST..."
        expect -c "
            set timeout 30
            spawn ssh -o StrictHostKeyChecking=no $SSH_USER@$SSH_HOST \"rm -f /root/$INSTALLER_FILE\"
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
        echo "--> Uploading $INSTALLER_FILE via SCP (key auth)..."
        scp -o StrictHostKeyChecking=no "$INSTALLER_FILE" "$SSH_USER@$SSH_HOST:/root/"

        echo "--> Executing installer on $SSH_HOST..."
        ssh -o StrictHostKeyChecking=no "$SSH_USER@$SSH_HOST" "bash /root/$INSTALLER_FILE"

        echo "--> Cleaning up remote installer file on $SSH_HOST..."
        ssh -o StrictHostKeyChecking=no "$SSH_USER@$SSH_HOST" "rm -f /root/$INSTALLER_FILE"
    fi

    echo "✓ Node $SSH_HOST deployed and updated successfully!"
}

SERVER_FILTER=""
if [ "${1:-}" = "--server" ] && [ -n "${2:-}" ]; then
    SERVER_FILTER="$2"
fi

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
