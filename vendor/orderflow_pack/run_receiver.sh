#!/usr/bin/env bash
set -euo pipefail
export PATH="/data/data/com.termux/files/usr/bin:$PATH"
cd "$(dirname "$0")"
if [ -x /data/data/com.termux/files/usr/bin/node ]; then
  NODE_BIN=/data/data/com.termux/files/usr/bin/node
else
  NODE_BIN=$(command -v node)
fi
exec "$NODE_BIN" orderflow_monitor.mjs --symbol=btcusdt --seconds=0 --bookOut=../../data/live/live_book.jsonl --bookRawOut=../../data/live/live_book_raw.jsonl --bookBucketOut=../../data/live/live_book_bucketed.jsonl --tradeOut=../../data/live/live_trades.jsonl --tradeCompactOut=../../data/live/live_trades_compact.jsonl --tradeCompact1Out=../../data/live/live_trades_compact_1.jsonl --liquidationOut=../../data/live/live_liquidation.jsonl --forceOrderOut=../../data/live/live_forceorder.jsonl --featureOut=../../data/live/live_features_1s.jsonl --oiOut=../../data/live/live_oi.jsonl --featureWriteEverySec=1 --oiPollEverySec=5 --loopEveryMs=1000 --healthOut=../../runtime/health/receiver.json
