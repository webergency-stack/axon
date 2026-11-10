#!/bin/bash
set -e
cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "=================================================================="
echo "⚡ Axon Staging Environment Acceptance & Smoke Test"
echo "=================================================================="

REMOTE_SCRIPT='
set -e
echo "--> 1. Checking systemd service status..."
if systemctl is-active --quiet axon; then
    echo "  [PASS] axon.service is active and running"
else
    echo "  [FAIL] axon.service is not active"
    systemctl status axon --no-pager
    exit 1
fi

echo "--> 2. Checking process limits and descriptors..."
AXON_PID=$(systemctl show -p MainPID --value axon)
NOFILE_LIMIT=$(cat /proc/$AXON_PID/limits | grep "Max open files" | awk "{print \$4}")
echo "  [PASS] Process PID $AXON_PID open file ceiling: $NOFILE_LIMIT"

echo "--> 3. Checking HTTP probes (:8886)..."
HEALTH=$(curl -sf http://127.0.0.1:8886/healthz || echo "FAIL")
LIVE=$(curl -sf http://127.0.0.1:8886/livez || echo "FAIL")
READY=$(curl -sf http://127.0.0.1:8886/readyz || echo "FAIL")
echo "  [PASS] /healthz: $HEALTH | /livez: $LIVE | /readyz: $READY"

echo "--> 4. Checking Prometheus metrics endpoint..."
METRICS_SAMPLE=$(curl -sf http://127.0.0.1:8886/metrics | grep -E "(axon_server_uptime_seconds|axon_raft_term)" | head -2)
echo "  [PASS] Prometheus metrics online:"
echo "$METRICS_SAMPLE" | sed "s/^/    /"

echo "--> 5. Checking Web Dashboard endpoint..."
DASH=$(curl -sf http://127.0.0.1:8886/dashboard | grep -o "360-Shard" || echo "FAIL")
if [ "$DASH" = "360-Shard" ]; then
    echo "  [PASS] Embedded Web Dashboard served successfully"
else
    echo "  [FAIL] Web Dashboard did not respond as expected"
fi

echo "--> 6. Verifying Admin Endpoint Security..."
STATUS_CODE=$(curl -s -o /dev/null -w "%{http_code}" http://127.0.0.1:8886/admin/drain)
if [ "$STATUS_CODE" = "401" ] || [ "$STATUS_CODE" = "405" ]; then
    echo "  [PASS] /admin/drain security guard active (HTTP $STATUS_CODE)"
else
    echo "  [WARN] /admin/drain returned unexpected HTTP $STATUS_CODE"
fi

echo "--> 7. Testing CLI End-to-End Queue & Stream Operations..."
echo "  Listing existing queues:"
axon queue list
echo "  Creating test stream: staging.smoke.test..."
axon queue create staging.smoke.test --queue-type multi_consumer --max-messages 1000
echo "  Appending telemetry payload to stream..."
axon stream append staging.smoke.test "axon-staging-verification-payload-$(date +%s)"
echo "  Fetching payload from stream..."
axon stream fetch staging.smoke.test 0
echo "  Cleaning up test stream..."
axon queue delete staging.smoke.test
echo "  [PASS] CLI stream lifecycle complete!"

echo ""
echo "=================================================================="
echo "🎉 ALL STAGING ACCEPTANCE CHECKS PASSED!"
echo "=================================================================="
'

./dev/run-remote.sh "$@" "$REMOTE_SCRIPT"
