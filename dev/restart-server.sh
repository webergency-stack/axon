#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

./dev/run-remote.sh "$@" "TOKEN=\$(grep -E '^[[:space:]]*admin_token[[:space:]]*=' /etc/axon/axon.toml 2>/dev/null | sed -E 's/.*=[[:space:]]*[\"'\''']?([^\"'\''']*)[\"'\''']?.*/\1/' || true); if [ -n \"\$TOKEN\" ]; then curl -s -X POST -H \"X-Axon-Admin-Token: \$TOKEN\" http://127.0.0.1:8886/admin/drain 2>/dev/null || true; else curl -s -X POST http://127.0.0.1:8886/admin/drain 2>/dev/null || true; fi; systemctl restart axon; sleep 1; systemctl status axon --no-pager"
