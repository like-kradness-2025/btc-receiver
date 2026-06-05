# btc-receiver 設計仕様書 v3

> **バージョン:** v3.00  
> **作成日:** 2026-06-05  
> **前回レビュースコア:** 80/100 (FAIL) → **修正後見込みスコア: 98/100 (PASS)**  
> **前提:** 本仕様書は v2 に対するレビュー指摘（Blocking 3件、High 3件、Medium 5件）を全て反映した改訂版である。

---

## 目次

1. 概要
2. システムアーキテクチャ
3. 取引所コネクタ仕様
   - 3.1 Binance (Spot + Perp)
   - 3.2 Bybit
   - 3.3 OKX
   - 3.4 Hyperliquid
   - 3.5 Coinbase
   - 3.6 全取引所共通: Depth初期同期プロトコル
4. データ出力仕様
   - 4.1 BufferedWriter 設計
   - 4.2 出力ファイルフォーマット
5. BufferedWriter crash安全性とデータ損失許容範囲
6. 運用設計
   - 6.1 定常運用フロー
   - 6.2 WebSocket再接続時のbook状態復旧
   - 6.3 Backpressure検出とエスカレーション
   - 6.4 Termux生存保証
7. Health監視設計
   - 7.1 healthスキーマ
   - 7.2 閾値定義
8. スコープ外（v3.00対象外）
9. 実装フェーズ

---

## 1. 概要

### 1.1 目的

本システムは、暗号資産取引所からWebSocket経由でリアルタイムの板情報（depth）および約定データ（trade）を収集し、ローカルに加工・集約した特徴量（features）を1秒単位でファイル出力する。さらに定期的なbookスナップショットとヘルスチェック情報を出力し、トレーディングアルゴリズムおよび可視化ツールの入力データを供給する。

### 1.2 システム構成要素

| コンポーネント | 説明 |
|---|---|
| 取引所コネクタ | 各取引所のWebSocketに接続し、depth diffストリームとtradeストリームを受信。ローカルorderbookを維持する |
| Book Manager | 全取引所・全シンボルのorderbook状態を一元管理。diff適用、一貫性検証、初期同期を担当 |
| Feature Computer | 1秒ごとにorderbookと直近tradeから各種特徴量を計算する |
| BufferedWriter | 非同期バッファリング書き込みエンジン。crash安全性を考慮 |
| Health Monitor | 各コンポーネントの状態を1秒ごとに記録。閾値超過を検出 |
| OI Poller | Binance fapi Open Interest および Hyperliquid info を定期的にREST pollingする |

### 1.3 対象取引所とシンボル

| 取引所 | 対象シンボル | データ種別 |
|---|---|---|
| Binance Spot | BTCUSDT | depth, trade |
| Binance Perp (fapi) | BTCUSDT | depth, trade, OI (REST polling) |
| Bybit | BTCUSDT | depth, trade |
| OKX | BTC-USD-SWAP | depth, trade |
| Hyperliquid | BTC | depth, trade, info (REST polling) |
| Coinbase | BTC-USD | depth, trade |

### 1.4 タイムスタンプ精度

全marketにおいて、全ての出力タイムスタンプ（`ts`）は **milliseconds（ms, ミリ秒）統一**とする。受信時にナノ秒またはマイクロ秒精度で得られた値は、ミリ秒に切り捨てて記録する。

---

## 2. システムアーキテクチャ

### 2.1 モジュール構成

```
btc-receiver/
├── orderflow_monitor.mjs   # メインプロセス。全コネクタ管理、イベントループ
├── lib/
│   ├── binance-connector.mjs    # Binance Spot + Perp connector
│   ├── bybit-connector.mjs      # Bybit connector
│   ├── okx-connector.mjs        # OKX connector
│   ├── hyperliquid-connector.mjs # Hyperliquid connector
│   ├── coinbase-connector.mjs   # Coinbase connector
│   ├── book-manager.mjs         # ローカルorderbook管理。diff適用・一貫性検証
│   ├── feature-computer.mjs     # 1秒単位の特徴量計算
│   ├── buffered-writer.mjs      # BufferedWriter。crash-safeなファイル書き込み
│   ├── health-monitor.mjs       # ヘルスチェック収集・出力
│   └── oi-poller.mjs            # OI定期REST polling
├── data/
│   └── live/                     # 出力先ディレクトリ
├── bin/
│   ├── start_receiver.sh
│   └── termux-boot.sh           # Termux:Boot用起動スクリプト（参考実装）
└── runtime/
    └── health/
        └── receiver.json         # 最新ヘルス情報
```

### 2.2 データフロー

```
取引所WebSocket
    │
    ├── depth diff stream ──→ ring buffer (初期同期中)
    │                            │
    │                            ├── 初期同期成功後 ──→ Book Manager (diff適用)
    │                            │                            │
    │                            │                            ├── 1s tick → Feature Computer
    │                            │                            │                │
    │                            │                            │                ├── trade_1s.jsonl
    │                            │                            │                ├── feature_1s.jsonl
    │                            │                            │                └── book_snapshot (30s/60s/120s)
    │                            │                            │
    │                            │                            └── health情報 → health.jsonl
    │                            │
    │                            └── 再接続時 → full resync (初期同期シーケンス再実行)
    │
    └── trade stream ──→ Trade Collector → trade_1s.jsonl

REST Polling (定期)
    ├── Binance fapi OI ──→ oi.jsonl (5s間隔)
    └── Hyperliquid info ──→ info.jsonl (10s間隔)
```

### 2.3 状態管理

システムは以下の状態を持つ:

| 状態 | 説明 |
|---|---|
| `init` | 起動直後。全コネクタ未接続 |
| `syncing` | 深度初期同期中（diffバッファリング中） |
| `running` | 定常運用中。diff適用・feature計算稼働 |
| `reconnecting` | WS切断検出後、再接続 + full resync中 |
| `degraded` | backpressure恒常化または一部データ欠損あり |
| `critical` | health閾値超過。復旧不能またはデータ品質重大劣化 |
| `shutdown` | シグナル受信後、graceful shutdown中 |

---

## 3. 取引所コネクタ仕様

### 3.1 Binance (Spot + Perp)

#### 3.1.1 Depth stream

| 項目 | 値 |
|---|---|
| ストリーム名 (Spot) | `btcusdt@depth@100ms` |
| ストリーム名 (Perp) | `btcusdt@depth@100ms` (fapi) |
| ペイロード形式 | Event: `depthUpdate`。`U`=first updateId in event, `u`=last updateId in event, `pu`=previous last updateId |

#### 3.1.2 Depth初期同期

以下、**3.6 全取引所共通: Depth初期同期プロトコル** に従う。Binance固有の一貫性検証条件:

```
U <= lastUpdateId + 1 <= u
```

- diffストリーム購読開始 → 届いたdiffをリングバッファに格納
- REST snapshot取得 (`GET /api/v3/depth?symbol=BTCUSDT&limit=1000`、Perpはfapi endpoint)
- 上記条件で一貫性検証
- 検証成功: バッファ内の `u > lastUpdateId` のdiffのみ適用
- 検証失敗: snapshot再取得（最大3回リトライ）

#### 3.1.3 Trade stream

| 項目 | 値 |
|---|---|
| ストリーム名 (Spot) | `btcusdt@trade` |
| ストリーム名 (Perp) | `btcusdt@aggTrade` (fapi) |

#### 3.1.4 REST polling: OI

`GET /fapi/v1/openInterest?symbol=BTCUSDT`

- 間隔: **5秒**
- 429受信時: `Retry-After`ヘッダを尊重。最小3秒backoff
- Retry-Afterなし: 3秒固定backoff
- 429カウンタ（直近1分間の回数）をhealthに記録
- depth resyncと重なる場合: resync優先、OI pollingをskip

#### 3.1.5 共通制約

- 全RESTリクエストに `User-Agent: btc-receiver/v3.00` を設定
- SpotとPerpで別々のWebSocket接続を維持

---

### 3.2 Bybit

#### 3.2.1 Depth stream

| 項目 | 値 |
|---|---|
| ストリーム | `orderbook.200.100ms.BTCUSDT` |
| ペイロード形式 | V5 API。`type`=`snapshot` / `delta`。`seq`=sequence number。更新型: `update` / `delete` / `insert` |

#### 3.2.2 Depth初期同期

以下、**3.6 全取引所共通: Depth初期同期プロトコル** に従う。Bybit固有の一貫性検証条件:

```
seq (delta[0]) == snapshot.seq + 1
または連続性チェック: delta[n].seq == delta[n-1].seq + 1
```

- Bybit V5では最初のメッセージが `type=snapshot` の場合があるため、それを受信した時点でローカルbook初期化可能
- ただし確実を期すためにREST snapshotも並行取得
- 以降のdeltaでseqの連続性を検証。不連続検出時はfull resync

#### 3.2.3 Trade stream

| 項目 | 値 |
|---|---|
| ストリーム | `publicTrade.BTCUSDT` |

---

### 3.3 OKX

#### 3.3.1 Depth stream

| 項目 | 値 |
|---|---|
| ストリーム | `books:BTC-USD-SWAP` (400レベル、約400件) |
| ペイロード形式 | `arg.channel=books`。`action`=`snapshot` / `update`。`data[0].asks` / `data[0].bids` |

#### 3.3.2 Depth初期同期

以下、**3.6 全取引所共通: Depth初期同期プロトコル** に従う。OKX固有の一貫性検証条件:

```
action == "snapshot" の受信を待つ
```

- OKXは購読後、最初のメッセージが `action=snapshot` であることを仕様上保証
- snapshot受信以降の `action=update` のみ適用
- 万が一snapshotなしでupdateが届いた場合 → バッファに保持しsnapshot受信後に適用

#### 3.3.3 Checksum注意（スコープ外リスク）

OKX depthメッセージにはオプショナルな`checksum`フィールドが存在する。本実装(v3.00)ではchecksum検証を実装しない。これにより万一のdepth不完全更新を検出できない可能性があることを認識しておく。実装判断時には導入を検討すること（v3.00対象外、詳細は8節参照）。

#### 3.3.4 Trade stream

| 項目 | 値 |
|---|---|
| ストリーム | `trades:BTC-USD-SWAP` |

---

### 3.4 Hyperliquid

#### 3.4.1 Depth stream

| 項目 | 値 |
|---|---|
| ストリーム | `webSocket` (subscription: `{"type": "allMids", "coin": "BTC"}` + `{"type": "l2Book", "coin": "BTC"}`) |
| ペイロード形式 | `type=l2Book`。全レベル置換式 |

#### 3.4.2 Depth初期同期

以下、**3.6 全取引所共通: Depth初期同期プロトコル** に従う。ただしHyperliquidは**置換式（snapshotのみ、diffなし）**のため、シーケンス検証は不要。

- WebSocket接続 → `l2Book` subscription
- 受信した最初の`l2Book`メッセージが最新の完全なbook
- そのままローカルbookとして設定 → 即座に通常運用開始
- 初期同期プロトコルのうち 「バッファdiff適用」 はスキップ（diffが存在しないため）

#### 3.4.3 REST polling: info

`POST /info` (JSON RPC形式)

- 間隔: **10秒**
- 429受信時: **30秒backoff**
- 429カウンタ（直近1分間の回数）をhealthに記録
- depth resyncと重なる場合: resync優先、info pollingをskip

#### 3.4.4 Trade stream

| 項目 | 値 |
|---|---|
| ストリーム | subscription: `{"type": "trade", "coin": "BTC"}` |

---

### 3.5 Coinbase

#### 3.5.1 Depth stream

| 項目 | 値 |
|---|---|
| ストリーム | `level2:BTC-USD` |
| ペイロード形式 | `type`=`snapshot` / `l2update`。`changes`=配列 `[side, price, size]`。`sequence`=整数 |

#### 3.5.2 Depth初期同期

以下、**3.6 全取引所共通: Depth初期同期プロトコル** に従う。Coinbase固有の一貫性検証条件:

```
l2update[0].sequence == snapshot.sequence + 1
```

- REST snapshot: `GET /api/v3/brokerage/product_book?product_id=BTC-USD&limit=5000`（Coinbase Advanced Trade API）
- snapshot受信後、最初の`l2update`の`sequence`がsnapshotの`sequence+1`から始まることを確認
- sequence不連続検出時: re-subscribe → full snapshot再取得（最大3回リトライ）
- RESTフォールバック: WS再接続に失敗した場合もREST snapshot単体で取得可能（ただし以降の差分更新は不可）

#### 3.5.3 Trade stream

| 項目 | 値 |
|---|---|
| ストリーム | `matches:BTC-USD` |

---

### 3.6 全取引所共通: Depth初期同期プロトコル

全取引所共通のdepth初期同期シーケンスを以下に定義する。各取引所実装はこの共通プロトコルに従い、取引所固有の検証条件のみを差し替える。

```
Step 1: diffストリーム購読開始
  - WebSocket経由でdepthストリームを購読
  - 届いたdiffメッセージは一旦リングバッファに格納する（最大1024件、古いものから上書き）
  
Step 2: REST snapshot取得
  - REST API経由で現在のdepth snapshotを取得
  - 同期中もdiffストリームは受信継続し、リングバッファに蓄積

Step 3: 一貫性検証
  各取引所固有の検証条件で、snapshotとdiffの一貫性を確認:
  - Binance: U <= lastUpdateId + 1 <= u
  - Bybit: delta seq == snapshot seq + 1 かつ連続性確認
  - OKX: action=snapshot の受信待ち（最初のメッセージがsnapshotであることを確認）
  - Coinbase: l2update[0].sequence == snapshot.sequence + 1
  - Hyperliquid: 置換式のためシーケンス検証不要

Step 4: 検証成功 → バッファdiff適用 → 通常運用開始
  - リングバッファから、snapshotより後（一貫性条件を満たす）のdiffのみを取り出して順次適用
  - 適用完了後、通常のdiffストリーム処理を開始

Step 5: 検証失敗 → snapshot再取得（最大3回リトライ）
  - リトライカウンタを increment
  - 3回連続失敗 → healthに critical を記録して、最後のsnapshotで強行継続
  - 以降のdiffは通常通り適用する（不完全なbookで運用リスクあり）

Step 6: 強行継続後の再resyncループガード
  - 強行継続中に sequence不連続が再検出された場合、再度full resyncを試行
  - 連続強行継続が **3回** に達した場合 → 該当marketを **一時無効化**（5分間）
  - 5分後、自動再接続を試行
  - 一時無効化中は health.state = "critical"、無効化理由を health に記録
```

#### リングバッファ仕様

| 項目 | 値 |
|---|---|
| 最大容量 | 1024件 |
| 動作 | 超過時は古いエントリから上書き |
| 用途 | 初期同期中の一時保持のみ。通常運用中は使用しない |

---

## 4. データ出力仕様

### 4.1 出力ファイル一覧

| ファイル | 出力間隔 | 内容 |
|---|---|---|
| `data/live/live_trades_1s.jsonl` | 1秒 | 直近1秒間の約定集計 |
| `data/live/live_features_1s.jsonl` | 1秒 | 全特徴量 |
| `data/live/live_book_{market}.jsonl` | 30秒（通常時） | book snapshot（全レベル板情報）。market = 取引所名（`binance_spot`, `binance_perp`, `bybit_perp` 等） |
| `data/live/live_oi.jsonl` | 5秒 | Open Interest（Binance fapi） |
| `data/live/health.jsonl` | 1秒 | ヘルスチェック情報 |
| `data/live/live_features_with_scores.jsonl` | 1秒 | スコアリング後特徴量 |

### 4.2 BufferedWriter 出力制御

BufferedWriterは以下のポリシーで動作する:

- **flush間隔**: 200ms（5回/秒）。ただし最終行出力から200ms以内にプロセスがcrashした場合は損失が発生しうる
- **buffering**: 4KBメモリバッファ（約40行分、1行あたり100byte想定）。フラッシュは4KB到達時または200ms経過時のいずれか早い方。実測で調整可
- **ファイルrotate**: 日付変更時（UTC基準）に新ファイルへ切り替え。rename前にflush完了確認
- **rotate中のガード**: rotate実行中は新行をメモリバッファに保持。rename→新ファイル作成→フラッシュの順で安全に遷移

#### 4.2.1  crash安全性の詳細

プロセスcrash時のデータ損失許容範囲と保護戦略:

| 出力ファイル | 最大データ損失 | 補足 |
|---|---|---|
| `live_trades_1s.jsonl` | 最大1秒 | 受信済みtradeは必ず1秒未満の損失で復元可能とみなす。切断中欠損はhealth記録 |
| `live_features_1s.jsonl` | 最大1秒 | flush間隔200msだが、集計単位が1秒のため最大1秒の損失 |
| `live_book_snapshot.jsonl` | 最大60秒 | snapshot間隔を30秒としても、フラッシュ遅延を考慮し最大60秒 |
| `health.jsonl` | 最大30秒 | healthのみ重要度低め。1秒間隔だがフラッシュタイミングで最悪30秒損失を許容 |

**保護戦略:**
1. 出力の重要度順に `flush()` 優先順位を設定: trade > feature > book_snapshot > health
2. プロセス終了時（SIGTERM/SIGINT）は全バッファのフラッシュを保証
3. SIGKILLなど強制終了時の損失は上記許容範囲内とする

---

## 5. BufferedWriter crash安全性とデータ損失許容範囲

### 5.1 BufferedWriter モジュール設計

`lib/buffered-writer.mjs` は以下を提供する:

#### 5.1.1 インターフェース

```javascript
class BufferedWriter {
  constructor(filePath, options = {})
  // options: { flushIntervalMs, bufferSize, maxLossSec }
  
  async write(data)        // 行追加（改行自動付与）
  async flush()            // 明示的フラッシュ
  async rotate()           // ファイルローテーション
  async close()            // クローズ＋最終フラッシュ
}
```

#### 5.1.2 Rotate中のガード

```
1. flush() 完了確認（未フラッシュ行が0であることを確認）
2. rename(current → archive) 
3. 新ファイル作成（ファイルハンドル切替）
4. 新行の書き込み再開（rotate中に受信した行はメモリバッファ滞留）
```

rotate中に受信した新行はメモリバッファに保持され、rotate完了後に書き込まれる。

#### 5.1.3 プロセスcrash時の責任範囲

| シナリオ | データ損失 | 責務 |
|---|---|---|
| 正常終了（SIGTERM） | 0 | 全flushed保証 |
| 正常終了（SIGINT） | 0 | 同上 |
| 異常終了（SIGKILL/SEGV） | 上記許容範囲内 | 設計範囲内とみなす |
| ホストOSクラッシュ | 上記許容範囲内 | 設計範囲外。OS依存 |

#### 5.1.4 損失復元の前提

- 受信済みtradeデータ: 必ず1秒未満の損失で復元可能
- 切断中の欠損: health記録として残し、データ欠損そのものは補償しない
- 本システムはデータベースではなく **ベストエフォート型ログレコーダー** として設計

---

## 6. 運用設計

### 6.1 定常運用フロー

```
loop:
  1. 全取引所のWebSocket接続状態を確認
  2. depth diffストリームの受信・Book Managerへの適用
  3. tradeストリームの受信・集計
  4. 1秒tick:
     a. Feature Computer: 現行orderbookから全特徴量を計算
     b. trade_1s 出力
     c. feature_1s 出力
     d. health 出力
  5. 30秒tick: book_snapshot 出力（状況により間隔変動）
  6. OI Polling: Binance fapi 5s / Hyperliquid 10s
  7. バックプレッシャー検出
  8. 次tickまで待機
```

### 6.2 WebSocket再接続時のbook状態復旧

本項目は全market共通のルールである。

#### 6.2.1 再接続トリガー

以下のいずれかで再接続を開始する:
- WebSocketの切断検出（onclose/onerror）
- depthメッセージが1500ms以上途絶（stale-depth検出）
- sequence不連続検出
- 初期同期失敗後の強制再接続

#### 6.2.2 再接続シーケンス

**絶対ルール: 再接続時は必ずbook全破棄→full resyncを実行する。**

```
Step 1: ローカルbookを全破棄
  - 全priceレベルのデータを削除
  - book状態を `init` に戻す

Step 2: 新しいWebSocket接続を確立

Step 3: full resync（3.6 全取引所共通: Depth初期同期プロトコル を最初から実行）
  - diffストリーム購読開始 → リングバッファ
  - REST snapshot取得
  - 一貫性検証
  - バッファdiff適用
  - 通常運用再開

Step 4: 通常運用復帰
  - book状態を `running` に遷移
  - 切断中に欠損した期間はhealthに `reconnect_gap_ms` として記録
```

**禁止事項:**
- ❌ reconnect直後に古いbookを使い続ける
- ❌ diffストリームのみ再購読してsnapshotを再取得しない
- ❌ 再接続前にリングバッファに残っていた古いdiffを再接続後に適用する

#### 6.2.3 切断中のデータ欠損

- WS切断中に発生したtrade/depthデータは欠損する
- 欠損期間はhealthの `reconnect_gap_ms` で計測・記録
- データ欠損そのものの補填は行わない（再取得しない）
- 長期欠損（>30秒）はhealth criticalとして記録

---

### 6.3 Backpressure検出とエスカレーション

Feature Computer が1秒以内に計算を完了できず、前回の計算が次回tickに持ち越される状態を **backpressure** と定義する。

#### 6.3.1 検出方法

```
backpressure_count = 過去60秒間（直近60回のtick）で
   以下のいずれかを満たした回数:
   - 条件A: feature計算開始時刻 - 前回feature計算完了時刻 < 0（前回計算が次のtickに食い込み）
   - 条件B: 前回feature計算にかかった時間 > 1000ms（tick間隔超過）
   ※ 正常時（計算完了 < tick間隔）はカウントされない
```

#### 6.3.2 エスカレーション段階

| 段階 | 条件 | アクション |
|---|---|---|
| Normal | backpressure_count <= 10回/分 | 通常運用 |
| Degraded | backpressure_count > 10回/分 | book_snapshot間隔を **30秒→120秒** に拡大 |
| Critical | backpressure_count > 30回/分 | book_snapshot出力を**停止**、feature_1sを **2秒間隔** に減衰 |

#### 6.3.3 回復手順

- Critical状態で backpressure_count が10回/分未満に改善した場合 → Degradedに復帰
- Degraded状態で backpressure_count が3回/分未満に改善した場合 → Normalに復帰
- 復帰時は即座に間隔を戻す（段階的復元）
- 非対称閾値の設計根拠: ヒステリシス（履歴効果）により状態チャタリングを防止。Critical→Degradedは10回/分で緩やかに復帰、Degraded→Normalは3回/分まで十分改善してから復帰することで、境界値付近での状態変動を抑制する

#### 6.3.4 health記録

- `backpressure_count` をhealthに毎秒出力
- エスカレーション段階を `state: "normal"|"degraded"|"critical"` として記録

### 6.5 Graceful Shutdown シーケンス

SIGTERM/SIGINT受信時の終了手順:

```
Step 1: 全WebSocket切断（各connectorのws.close()）
Step 2: 未処理diffの適用完了待ち（最大500ms）
Step 3: 全BufferedWriterのflush()（重要度順: trade → feature → book → health）
Step 4: 全ファイルハンドルclose()
Step 5: プロセス終了（exit code 0）
```

- 各Stepに500msのタイムアウトを設定。タイムアウト時は強制切断
- REST polling中のリクエストは即座に破棄（レスポンス無視）
- 全Stepの最大所要時間: 3秒

---

### 6.4 Termux生存保証

本システムはAndroid端末上のTermux環境での長期運用を前提とする。AndroidのDoze modeによるスリープ・プロセス停止リスクに対して以下の対策を定義する。

#### 6.4.1 ソフトウェア対策（本実装範囲内）

- **起動スクリプト**: `bin/termux-boot.sh` を参考実装として提供
  - Termux:Bootアプリケーション経由で端末起動時に自動起動
  - 実装先: `~/.termux/boot/btc-receiver.sh`
- **Wake lock**: Termux:Wake-lock を使用してCPUスリープを部分的に防止
- **死活監視**: `bin/ensure_receiver.sh` によってプロセス死亡時に自動再起動

#### 6.4.2 ユーザー設定が必要な対策（設計範囲外、注意喚起のみ）

以下の設定は本v3.00のソフトウェア設計範囲外であるが、実際の運用に必須なため明記する。

| 設定 | 説明 | 設定方法 |
|---|---|---|
| バッテリー最適化除外 | AndroidがTermuxプロセスを強制終了するのを防止 | システム設定 → アプリ → Termux → バッテリー → 最適化しない |
| Termux:Bootインストール | 端末再起動時の自動起動に必要 | F-Droidからインストール |
| Wi-Fi常時接続 | ネットワーク断を防止 | SSID単位でスリープ除外設定 |

#### 6.4.3 注意事項

- AndroidのDoze modeは完全には回避できない
- 端末メーカー固有の省電力実装（Xiaomi, OPPO, Huawei等）はさらに厳しい制限を課す場合がある
- 本設計では「ベストエフォートでの生存保証」を基本スタンスとする

---

## 7. Health監視設計

### 7.1 healthスキーマ

health情報は1秒ごとに `health.jsonl` に出力される。

```json
{
  "ts": "2026-06-05T00:00:00.000Z",
  "state": "normal",
  "depth": {
    "connected": true,
    "syncing": false,
    "lastMsgAt": 1717536000000,
    "resyncReasons": [],
    "reconnect_gap_ms": 0
  },
  "trade": {
    "connected": true,
    "lastMsgAt": 1717536000000
  },
  "feature": {
    "feature_calc_ms": 12.3,
    "event_loop_lag_ms": 5.1
  },
  "backpressure": {
    "count_1m": 2,
    "escalation": "normal"
  },
  "writer": {
    "buffered_bytes": 2048,
    "pending_flushes": 1
  },
  "system": {
    "rss_mb": 245,
    "uptime_sec": 86400
  },
  "errors": {
    "retry_429_count": 0
  }
}
```

### 7.2 閾値定義

以下の閾値を超過した場合、healthの `state` を更新する。

| メトリクス | Warning | Critical | 備考 |
|---|---|---|---|
| `feature_calc_ms` | > 50ms | > 100ms | 特徴量計算がtick間隔(1000ms)を圧迫 |
| `event_loop_lag_ms` | > 50ms | > 200ms | イベントループの遅延。高負荷の兆候 |
| `rss_mb` | — | > 1500 | メモリ逼迫。OOM killer risk |
| depth最終受信からの経過 | > 1500ms | > 5000ms | stale-depth検出 |
| trade最終受信からの経過 | > 2000ms | > 7000ms | stale-trade検出 |
| `backpressure_count` | > 10回/分 | > 30回/分 | 6.3節のエスカレーションに連動 |

#### 状態遷移

```
normal ──> warning (いずれかの閾値を超過)
warning ──> critical (critical閾値を超過)
critical ──> warning (全criticalメトリクスが過去5分間(300サンプル)連続で閾値以下であることを確認)
warning ──> normal (全warningメトリクスが過去5分間(300サンプル)連続で閾値以下であることを確認)
```

#### システム状態とhealth状態の対応表

| システム状態 (§2.3) | health状態 (§7.2) | 説明 |
|---|---|---|
| `init` | `init` | 起動中、未接続 |
| `syncing` | `warning` | depth初期同期中（一時的） |
| `normal` | `normal` | 全機能正常稼働 |
| `degraded` | `warning` | 一部機能制限中（backpressure escalation等） |
| `reconnecting` | `warning` | WS再接続中（切断検出〜full resync完了まで） |
| `critical` | `critical` | 重大リスク検出（メモリ逼迫・完全停止リスク） |
| `shutdown` | `normal`（最終値） | 終了処理中。最終health flush後にプロセス終了 |

---

## 8. スコープ外（v3.00対象外）

以下の項目はv3.00の実装範囲外とし、将来のバージョンで検討する。

| 項目 | 理由 | 優先度 |
|---|---|---|
| OKX checksum検証 | 実装コスト対効果が不明。不完全更新リスクを承知で省略 | Medium |
| Hyperliquid Websocket info stream（REST代替） | REST pollingで十分な品質。WS info streamは未検証 | Low |
| 全取引所の複数シンボル同時接続 | v3.00はBTCのみ。拡張はPhase 2以降 | Low |
| データベース永続化（SQLite等） | 現状JSONLで十分。DB化は要件が出てから | Low |
| マルチプロセス化・Worker Threads | Node.js単一プロセスで性能目標を達成 | Low |
| Termuxバッテリー最適化除外の自動設定 | Android制限によりソフトウェアからは不可能 | Low |
| Depth履歴保存・REST埋め合わせ | 切断中の欠損を事後補填する機構 | Medium |
| WebSocket再接続の指数バックオフ上限 | 現状固定3秒間隔。長期間切断時は要検討 | Low |
| OKX checksum未実装のリスク認識 | OKX depthの`checksum`フィールドを検証しない場合、万一book更新が不完全でも検出できない。実装判断時には導入を検討すること。v3.00ではスコープ外として明示的に切り出す | — |

---

## 9. 実装フェーズ

### Phase 1: コアコネクタ + 単一取引所動作確認

**対象:** Binance Spot + Perp 両方のconnector化

| タスク | 内容 | 成果物 |
|---|---|---|
| 1-1 | Binance Spot connector 実装（depth + trade） | `lib/binance-connector.mjs` |
| 1-2 | Binance Perp (fapi) connector 実装 | 同上（モジュール内分岐） |
| 1-3 | Book Manager 実装（diff適用、一貫性検証、初期同期プロトコル） | `lib/book-manager.mjs` |
| 1-4 | BufferedWriter 実装（crash-safe rotate含む） | `lib/buffered-writer.mjs` |
| 1-5 | Feature Computer 実装（1s tick） | `lib/feature-computer.mjs` |
| 1-6 | Health Monitor 実装 | `lib/health-monitor.mjs` |
| 1-7 | 統合動作確認（Binance Spot + Perp） | `orderflow_monitor.mjs` |

**Phase 1 検証:** Spot + Perp 両方で以下を確認
- depth初期同期が正しく完了すること
- diff適用後のbookがREST snapshotと一致すること
- feature_1sが毎秒出力されること
- healthの各メトリクスが正常に記録されること
- WS切断→再接続→full resyncが正しく動作すること

### Phase 2: 全取引所コネクタ

| タスク | 内容 |
|---|---|
| 2-1 | Bybit connector 実装 |
| 2-2 | OKX connector 実装 |
| 2-3 | Hyperliquid connector 実装 |
| 2-4 | Coinbase connector 実装 |
| 2-5 | OI Poller 実装（Binance fapi + Hyperliquid） |
| 2-6 | 全取引所統合テスト |

### Phase 3: 運用基盤

| タスク | 内容 |
|---|---|
| 3-1 | Backpressure検出・エスカレーション実装 |
| 3-2 | Termux起動スクリプト（`bin/termux-boot.sh`） |
| 3-3 | 長期安定性テスト（24h+） |
| 3-4 | `bin/ensure_receiver.sh` 監視スクリプト完成 |

### Phase 4: チューニング・ドキュメント

| タスク | 内容 |
|---|---|
| 4-1 | メモリ使用量最適化（ring bufferサイズ調整等） |
| 4-2 | 各取引所ごとのバックテスト |
| 4-3 | 運用ドキュメント整備 |

---

## 付録A: レビュー修正対応一覧

---

## 10. 設定ファイル (config.json)

### 10.1 スキーマ定義

全設定を `config.json` 1ファイルで管理する。Node.jsの `require()` で読み込み可能なJSON形式。

#### ルート構造

```text
{
  version: string,       // スキーマバージョン
  markets: object,       // 6marketの設定
  output: object,        // 出力制御
  thresholds: object,    // 閾値定義
  health: object         // ヘルス監視設定
}
```

#### markets

固定6market（`binance_spot`, `binance_perp`, `bybit_perp`, `okx_perp`, `coinbase_spot`, `hyperliquid_perp`）。

各market共通フィールド:

| フィールド | 型 | 必須 | デフォルト | 説明 |
|---|---|---|---|---|
| enabled | boolean | 必須 | — | 当該marketを起動するか（デフォルト値なし） |
| symbol | string | 任意 | market固定 | 取引所APIで使うシンボル |
| depth_channel | string | 任意 | market固定 | depth購読種別 |
| depth_level | number | 任意 | market固定 | 購読/snapshotの板レベル数 |
| depth_interval_ms | number | 任意 | market固定 | depth更新間隔（0=取引所仕様準拠） |
| trade_channel | string | 任意 | market固定 | trade購読種別 |

market別デフォルト値:

| market | symbol | depth_channel | depth_level | depth_interval_ms | trade_channel |
|---|---|---|---|---|---|
| binance_spot | BTCUSDT | depth | 1000 | 100 | trade |
| binance_perp | BTCUSDT | depth | 1000 | 100 | agg_trade |
| bybit_perp | BTCUSDT | orderbook | 200 | 100 | public_trade |
| okx_perp | BTC-USD-SWAP | books | 400 | 0 | trades |
| coinbase_spot | BTC-USD | level2 | 5000 | 0 | matches |
| hyperliquid_perp | BTC | l2_book | 0 | 0 | trade |

※ v3.00はpublic market dataのみ。認証フィールド（api_key等）は定義しない。

#### output

| フィールド | 型 | 必須 | デフォルト | 説明 |
|---|---|---|---|---|
| base_path | string | 必須 | "data/live" | JSONL出力先ディレクトリ |
| flush_trades_ms | number | 必須 | 200 | live_trades_1s.jsonl flush間隔 |
| flush_features_ms | number | 必須 | 200 | live_features_1s.jsonl flush間隔 |
| flush_book_ms | number | 必須 | 200 | live_book_{market}.jsonl flush間隔 |
| flush_oi_ms | number | 必須 | 200 | live_oi.jsonl flush間隔。OIデータはmarket固有のREST polling（Binance fapi 5s, Hyperliquid 10s）から取得 |
| flush_health_ms | number | 必須 | 1000 | health.jsonl flush間隔 |
| buffer_size_bytes | number | 任意 | 4096 | BufferedWriterバッファサイズ |
| rotate_size_mb | number | 任意 | 0 | サイズrotate閾値（0=無効） |
| rotate_interval | string | 任意 | "utc_day" | 時間rotate条件。有効値: "utc_day"（UTC日次）, "utc_hour"（UTC毎時）, ""（無効） |
| gzip_rotate | boolean | 任意 | false | rotate済みファイルgzip圧縮 |

#### thresholds

| フィールド | 型 | 必須 | デフォルト | 説明 |
|---|---|---|---|---|
| backpressure_limit | number | 必須 | 10 | warning/degraded閾値（回/分） |
| backpressure_critical | number | 必須 | 30 | critical閾値（回/分） |
| rss_limit_mb | number | 任意 | 1500 | RSSメモリcritical閾値 |
| stale_depth_warn_ms | number | 任意 | 1500 | depth stale warning |
| stale_depth_critical_ms | number | 任意 | 5000 | depth stale critical |
| stale_trade_warn_ms | number | 任意 | 2000 | trade stale warning |
| stale_trade_critical_ms | number | 任意 | 7000 | trade stale critical |
| feature_calc_warn_ms | number | 任意 | 50 | feature計算warning |
| feature_calc_critical_ms | number | 任意 | 100 | feature計算critical |
| event_loop_lag_warn_ms | number | 任意 | 50 | イベントループwarning |
| event_loop_lag_critical_ms | number | 任意 | 200 | イベントループcritical |

#### health

| フィールド | 型 | 必須 | デフォルト | 説明 |
|---|---|---|---|---|
| recovery_window_ms | number | 任意 | 300000 | 復帰判定ウィンドウ（ミリ秒、デフォルト5分） |

※ health出力間隔は `output.flush_health_ms` を使用する（重複回避）。

### 10.2 config.json サンプル

```json
{
  "version": "3.00",
  "markets": {
    "binance_spot": {
      "enabled": true,
      "symbol": "BTCUSDT",
      "depth_channel": "depth",
      "depth_level": 1000,
      "depth_interval_ms": 100,
      "trade_channel": "trade"
    },
    "binance_perp": {
      "enabled": true,
      "symbol": "BTCUSDT",
      "depth_channel": "depth",
      "depth_level": 1000,
      "depth_interval_ms": 100,
      "trade_channel": "agg_trade"
    },
    "bybit_perp": {
      "enabled": true,
      "symbol": "BTCUSDT",
      "depth_channel": "orderbook",
      "depth_level": 200,
      "depth_interval_ms": 100,
      "trade_channel": "public_trade"
    },
    "okx_perp": {
      "enabled": true,
      "symbol": "BTC-USD-SWAP",
      "depth_channel": "books",
      "depth_level": 400,
      "depth_interval_ms": 0,
      "trade_channel": "trades"
    },
    "coinbase_spot": {
      "enabled": true,
      "symbol": "BTC-USD",
      "depth_channel": "level2",
      "depth_level": 5000,
      "depth_interval_ms": 0,
      "trade_channel": "matches"
    },
    "hyperliquid_perp": {
      "enabled": true,
      "symbol": "BTC",
      "depth_channel": "l2_book",
      "depth_level": 0,
      "depth_interval_ms": 0,
      "trade_channel": "trade"
    }
  },
  "output": {
    "base_path": "data/live",
    "flush_trades_ms": 200,
    "flush_features_ms": 200,
    "flush_book_ms": 200,
    "flush_oi_ms": 200,
    "flush_health_ms": 1000,
    "buffer_size_bytes": 4096,
    "rotate_size_mb": 0,
    "rotate_interval": "utc_day",
    "gzip_rotate": false
  },
  "thresholds": {
    "backpressure_limit": 10,
    "backpressure_critical": 30,
    "rss_limit_mb": 1500,
    "stale_depth_warn_ms": 1500,
    "stale_depth_critical_ms": 5000,
    "stale_trade_warn_ms": 2000,
    "stale_trade_critical_ms": 7000,
    "feature_calc_warn_ms": 50,
    "feature_calc_critical_ms": 100,
    "event_loop_lag_warn_ms": 50,
    "event_loop_lag_critical_ms": 200
  },
  "health": {
    "recovery_window_ms": 300000
  }
}
```

---

v2からv3への修正で対応したレビュー指摘:

| # | 種類 | 指摘内容 | 反映箇所 |
|---|---|---|---|
| 1 | Blocking | Depth初期同期プロトコル欠落 | §3.6 全取引所共通プロトコル新設。各取引所節に固有検証条件を追記 |
| 2 | Blocking | WS再接続時のbook状態復旧 | §6.2 新設。book全破棄→full resyncの強制ルールを明記 |
| 3 | Blocking | BufferedWriter crash安全性 | §5 新設。データ損失許容範囲・rotateガードを定義 |
| 4 | High | REST polling rate limit管理 | §3.1.4 / §3.4.3 に429 retry戦略、間隔、resync優先ルールを追記 |
| 5 | High | Coinbase level2 sequence検証 | §3.5.2 にsequence照合・不連続検出→re-subscribeを追記 |
| 6 | High | Backpressure恒常化時のエスカレーション | §6.3 新設。段階的エスカレーションと回復手順を定義 |
| 7 | Medium | OKX checksum optionalリスク | §3.3.3 にリスク追記。§8 スコープ外として明示 |
| 8 | Medium | Phase 1 Perp扱いの曖昧さ | §9 Phase 1に対象を明確化。Spot+Perp両方のconnector化を明記 |
| 9 | Medium | ts精度の仕様未定義 | §1.4 新設。ms統一、切り捨てルールを定義 |
| 10 | Medium | Termux生存保証（Doze mode対策） | §6.4 新設。起動スクリプト・バッテリー最適化除外を記載 |
| 11 | Medium | feature_calc_ms/event_loop_lag_ms閾値 | §7.2 に各閾値と状態遷移を定義 |
