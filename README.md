# BTC Receiver

BTC の板・約定データ収集専用。

## いまの役割

- `bin/start_receiver.sh` で receiver を起動する
- `bin/monitor_receiver.sh` / `bin/ensure_receiver.sh` で監視する
- `bin/discord_webhook_setup.sh` で必要な alert webhook を作成・再設定する
- `vendor/orderflow_pack/run_receiver.sh` が実処理
- `data/live/*.jsonl` と `logs/receiver.log` が主な運用対象

## 主な出力

- `data/live/live_book.jsonl`
- `data/live/live_book_bucketed.jsonl`
- `data/live/live_trades.jsonl`
- `data/live/live_trades_compact.jsonl`
- `data/live/live_features_1s.jsonl`
- `data/live/live_oi.jsonl`
- `logs/receiver.log`

`live_features_1s.jsonl` には、板の偏り・売買偏り・追加板/キャンセル板・スプレッド・microprice・短期ボラに加え、最新 OI とその変化量を 1 秒ごとに保存します。

吸収・抑制分析向けに、以下の列も追加しています。

- `add_bid_notional_window`
- `add_ask_notional_window`
- `cancel_bid_notional_window`
- `cancel_ask_notional_window`
- `net_bid_add_cancel_notional_window`
- `net_ask_add_cancel_notional_window`
- `best_bid_qty_delta_window`
- `best_ask_qty_delta_window`
- `depth_bid_notional_5bps_delta_window`
- `depth_ask_notional_5bps_delta_window`

`live_oi.jsonl` には、定期取得した OI の生値、変化量、変化率、推定 notional、鮮度を保存します。

## 互換用に残してあるもの

- `bin/run_orderflow*.sh`
- `bin/run_tpo*.sh`
- `bin/send_orderflow*.sh`
- `bin/send_tpo*.sh`
- `bin/report_runtime_status.sh`

これらは旧統合版からの残りで、receiver の主機能ではありません。

## 起動例

```bash
./bin/start_receiver.sh
```
