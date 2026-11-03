#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

./dev/run-remote.sh "$@" "curl -s -X POST http://127.0.0.1:8886/admin/drain 2>/dev/null || true; systemctl restart axon; sleep 1; systemctl status axon --no-pager"
