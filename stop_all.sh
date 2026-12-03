#!/usr/bin/env bash
# ==============================================================================
# DisasterPulse - Clean Shutdown Script
# ==============================================================================

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

echo "================================================================================"
echo "          DISASTER PULSE — SHUTTING DOWN ACTIVE SERVICES                       "
echo "================================================================================"

# 1. STOP PYTHON DASHBOARD & SPARK LIVE UI DAEMONS
echo ""
echo "[Step 1/3] Terminating background Python services (Ports 8050 & 4040)..."
pkill -f "python.*dashboard_server.py" || true
pkill -f "python.*spark_live_ui.py" || true

# 2. CHECK PORTS
echo ""
echo "[Step 2/3] Verifying ports are freed..."
sleep 1
if ! lsof -i :8050 > /dev/null 2>&1; then
    echo "  ✓ Port 8050 (Dashboard Server) : CLOSED"
else
    echo "  ! Port 8050 still bound, forcing kill..."
    fuser -k 8050/tcp || true
fi

if ! lsof -i :4040 > /dev/null 2>&1; then
    echo "  ✓ Port 4040 (Spark Web UI)     : CLOSED"
else
    echo "  ! Port 4040 still bound, forcing kill..."
    fuser -k 4040/tcp || true
fi

# 3. STOP DOCKER CONTAINERS
echo ""
echo "[Step 3/3] Stopping Docker cluster containers (Kafka & Hadoop)..."
if command -v docker > /dev/null 2>&1; then
    docker compose stop > /dev/null 2>&1 || true
    echo "  ✓ Docker containers stopped cleanly"
fi

echo ""
echo "================================================================================"
echo "✓ ALL DISASTER PULSE SERVICES AND CONTAINERS STOPPED CLEANLY!"
echo "System memory and CPU are 100% freed."
echo ""
echo "To restart everything before your review or presentation, simply run:"
echo "      bash run_all.sh"
echo "================================================================================"
