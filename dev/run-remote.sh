#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [ ! -f .env ]; then
    echo "Error: .env file not found."
    exit 1
fi

export $(grep -v '^#' .env | sed 's/\r$//' | xargs)

if [ "${1:-}" = "--server" ] && [ "${2:-}" = "2" ]; then
    shift 2
    target_ssh="${ssh2:-}"
    target_pass="${pass2:-}"
else
    target_ssh="${ssh:-}"
    target_pass="${pass:-}"
fi

if [ -z "$target_ssh" ]; then
    echo "Error: ssh variable is missing in .env."
    exit 1
fi

SSH_USER=$(echo "$target_ssh" | cut -d'@' -f1)
SSH_HOST=$(echo "$target_ssh" | cut -d'@' -f2)

CMD="$*"
if [ -z "$CMD" ]; then
    CMD="axon queue list || systemctl status axon"
fi

if [ -n "$target_pass" ] && command -v expect &>/dev/null; then
    export SSH_USER SSH_HOST target_pass CMD
    expect -c '
        set timeout 60
        log_user 1
        set user $env(SSH_USER)
        set host $env(SSH_HOST)
        set pass $env(target_pass)
        set cmd $env(CMD)
        spawn ssh -o StrictHostKeyChecking=no $user@$host $cmd
        expect {
            "*password:" {
                send "$pass\r"
                exp_continue
            }
            "*yes/no*" {
                send "yes\r"
                exp_continue
            }
            eof
        }
    '
else
    ssh -o StrictHostKeyChecking=no "$SSH_USER@$SSH_HOST" "$CMD"
fi
