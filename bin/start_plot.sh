#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
PACK="$ROOT/vendor/orderflow_pack"
BOARD_CHANNEL_ID="1480537635721314446"
mkdir -p "$ROOT/artifacts" "$ROOT/logs" "$ROOT/runtime/pids"
nohup "$PACK/run_plot.sh" "$ROOT/data/live" "$ROOT/artifacts/orderflow_chart.png" 8 "$BOARD_CHANNEL_ID" "" > "$ROOT/logs/plot.log" 2>&1 &
PID=$!
echo $PID > "$ROOT/runtime/pids/plot.pid"
echo "plot pid=$PID"
