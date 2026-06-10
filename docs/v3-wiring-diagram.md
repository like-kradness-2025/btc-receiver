# btc-receiver v3.00 multi-market receiver wiring diagram

## 1. Scope and source-of-truth files

対象は btc-receiver v3.00 の multi-market receiver 実行配線です。外部仕様ではなく、以下の実装ファイルを正として整理します。

- `orderflow_monitor.mjs`: CLI、config 読み込み、connector 生成、event listener、tick loop、writer、shutdown の親配線。
- `config.v3.json`: market 有効化、WS/REST URL、depthLimit、output base、flush/tick 間隔。
- `lib/base-connector.mjs`: connector 共通 state machine、WebSocket 接続、open 前 error/close の promise settle、reconnect、stale 検出、sync skeleton、event emit。
- `lib/binance-connector.mjs`: Binance spot/perp parser、REST snapshot sync、sequence validation。
- `lib/bybit-connector.mjs`: Bybit V5 linear parser、WS snapshot 待機、REST fallback。
- `lib/okx-connector.mjs`: OKX parser、ping/pong、WS snapshot 待機、REST fallback。
- `lib/coinbase-connector.mjs`: Coinbase Advanced Trade parser、WS snapshot 待機、REST fallback。
- `lib/hyperliquid-connector.mjs`: Hyperliquid l2Book full replace、WS-only sync。
- `lib/full-book.mjs`: in-memory full book、snapshot/diff 適用、best/mid/spread/imbalance、JSONL snapshot 出力。
- `lib/trade-aggregator.mjs`: 1秒 trade aggregation。
- `lib/feature-computer.mjs`: book + 直近集約 trade から feature row 生成。
- `lib/buffered-writer.mjs`: append JSONL buffered writer、auto flush、backpressure wait、close flush、rotate API。
- `lib/health-monitor.mjs`: connector stats の 1秒 health row 出力。
- `lib/events.mjs`: DepthEvent、TradeEvent、ConnectorStats、ConnectorState の typedef/event name。

この文書は markdown 追加のみです。push/deploy/restart は対象外です。

## 2. Top-level Mermaid flowchart

```mermaid
flowchart TD
  CLI[CLI args\n--config / --seconds / --markets / --output / --selfTestReconnectAfterMs]
  CFG[config.v3.json\nmarkets + output + tick]
  MAIN[orderflow_monitor.mjs]

  CLI --> MAIN
  CFG --> MAIN

  MAIN --> CLASSMAP[CONNECTOR_CLASSES\nmarket -> connector class]
  CLASSMAP --> CREATE[startConnector market]

  CREATE --> CONN[Connector instance\nBaseConnector subclass]
  CREATE --> AGG[TradeAggregator market, 1000ms]
  CREATE --> BOOKREF[books map -> connector.book FullBook]
  CREATE --> TW[BufferedWriter\noutputBase/trades/market.jsonl]
  CREATE --> BW[BufferedWriter\noutputBase/book/market.jsonl]
  MAIN --> FW[BufferedWriter\noutputBase/features.jsonl]
  MAIN --> HM[HealthMonitor\noutputBase/health.jsonl]

  CONN --> CONNECT[connect()]
  CONNECT --> WSOPEN[WS open]
  WSOPEN --> SUB[subscribe or URL pre-subscribed]
  WSOPEN --> SYNC[_syncBook()]
  SYNC --> WSSNAP[WS snapshot path\nBybit/OKX/Coinbase/Hyperliquid]
  SYNC --> REST[REST snapshot path\nBinance primary\nBybit/OKX/Coinbase fallback]
  WSSNAP --> RUNNING[state running]
  REST --> RUNNING

  CONN --> EVTDEPTH[emit depth]
  CONN --> EVTTRADE[emit trade]
  CONN --> EVTERR[emit error]
  CONN --> EVTSTATE[emit stateChange]

  EVTDEPTH --> BOOKAPPLIED[book update already applied inside connector]
  EVTTRADE --> AGG
  EVTERR --> STDERR[console.error]
  EVTSTATE --> HM

  MAIN --> TICK[setInterval tick\nfeature_ms default/config 1000ms]
  TICK --> AGGFLUSH[aggregator.flushIfDue]
  AGGFLUSH --> TW
  TICK --> FEAT[FeatureComputer.compute]
  BOOKREF --> FEAT
  AGGFLUSH --> FEAT
  FEAT --> FW
  TICK --> BOOKSNAP[every book_snapshot_ms 30000ms\nbook.toSnapshot]
  BOOKSNAP --> BW
  TICK --> HMUPDATE[healthMonitor.updateConnector]
  HMUPDATE --> HM
  HM --> HW[internal BufferedWriter\nhealth.jsonl]

  SIG[SIGINT/SIGTERM or --seconds timer] --> SHUT[shutdown]
  SHUT --> DISCONNECT[connector.disconnect]
  SHUT --> FLUSHNOW[aggregator.flushNow]
  FLUSHNOW --> TW
  SHUT --> CLOSEW[close all writers\ntrade/book/features/health]
  CLOSEW --> EXIT[process.exit 0]
```

## 3. Per-market wiring table

| market | connector class | WS endpoint/topic | REST snapshot | depth model | trade model | sync strategy | sequence validation | max levels | health expectations |
|---|---|---|---|---|---|---|---|---:|---|
| `binance_spot` | `BinanceSpotConnector` | `wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@depth@100ms`; combined stream; subscribe frameなし | `https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000` | `depthUpdate`; `b`/`a` diff; `U`/`u`; `FullBook.applyDiff` | `trade`; price=`p`, qty=`q`, side=`m ? sell : buy`, ts=`T`, tradeId=`t` | WS diff を syncing 中に ring buffer; REST snapshot 取得; snapshot `lastUpdateId` と buffer overlap 検証; snapshot 適用後 stale diff 破棄し valid diff 以降 replay | running: `u <= localSeq` は duplicate として無視; `U <= localSeq+1 <= u` 以外は `_handleSequenceGap` | 1000 | state が `running` なら normal 候補。stats: depth/trade count、lastSeq、resyncCount、reconnectCount 更新 |
| `binance_perp` | `BinancePerpConnector` | `wss://fstream.binance.com/stream?streams=btcusdt@trade/btcusdt@depth@100ms`; combined stream; subscribe frameなし | `https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000` | `depthUpdate`; `b`/`a` diff; `U`/`u`/`pu` | `trade` or `aggTrade`; price=`p`, qty=`q`, side=`m ? sell : buy`, ts=`T`, tradeId=`t` | Binance spot と同様に REST snapshot + ring buffer。ただし `_ringBufApplied` により sync 後最初の live diff を bridge 判定にするか strict `pu` にするか切替 | first running diff: `U <= localSeq <= u` を許容。通常: `event.pu === localSeq` 必須。違反は sequence gap | 1000 | `running` 期待。lastSeq は `u`。sequence gap 時 reconnect/resync が増える |
| `bybit_perp` | `BybitConnector` | `wss://stream.bybit.com/v5/public/linear`; subscribe args: `publicTrade.BTCUSDT`, `orderbook.200.BTCUSDT` | `https://api.bybit.com/v5/market/orderbook?category=linear&symbol=BTCUSDT&limit=200` | `orderbook.200.BTCUSDT`; `snapshot` は full replace、`delta` は diff; `data.b`/`data.a`; `seq` | `publicTrade.BTCUSDT`; array trades; price=`p`, qty=`v`, side=`S`, ts=`T`, tradeId=`i` | `_syncBook` は最初の WS snapshot を最大15秒待つ。snapshot 前 delta は ring buffer。timeout 時 REST fallback を最大3回試行 | 実装上、delta に対する gap 検証は strict ではない。`seq` を lastSeq に保存するが、欠落検出で `_handleSequenceGap` は呼ばない | 200 | `running` 期待。WS snapshot が来るか REST fallback 成功で resyncCount 増加。fallback 全失敗でも現実装は最終的に running へ進み得る点に注意 |
| `okx_perp` | `OkxConnector` | `wss://ws.okx.com:8443/ws/v5/public`; subscribe args: `{channel: trades, instId: BTC-USDT-SWAP}`, `{channel: books, instId: BTC-USDT-SWAP}` | `https://www.okx.com/api/v5/market/books?instId=BTC-USDT-SWAP&sz=400` | `books`; `action=snapshot/update`; levels `[px, sz, ...]`; `seqId`; raw `ping` は `pong` 応答 | `trades`; price=`px`, qty=`sz`, side=`side`, ts=`ts`, tradeId=`tradeId` | 最初の WS books snapshot を最大15秒待つ。snapshot 前 update は ring buffer。timeout 時 REST fallback 最大3回 | `seqId <= _wsSnapshotSeq` は stale として無視。`prevSeqId` 等による gap 検証は未実装 | 400 | `running` 期待。subscription error は error event。REST fallback 成功時は book snapshot を適用するが depth event emit はしない |
| `coinbase_spot` | `CoinbaseConnector` | `wss://advanced-trade-ws.coinbase.com`; subscribe frames: `level2`, `market_trades` for `BTC-USD` | `https://api.exchange.coinbase.com/products/BTC-USD/book?level=3` | Advanced Trade `l2_data`; events `snapshot/update`; updates with `side`, `price_level`, `new_quantity`; `sequence_num` | `market_trades`; price=`price`, qty=`size`, side=`BUY/SELL`, ts=`time`, tradeId=`trade_id` | 最初の WS l2_data snapshot を最大15秒待つ。snapshot 前 update は ring buffer。timeout 時 REST fallback 最大3回 | sequence_num は保存するが、gap 検証は未実装。ring buffer replay でも seq は applyDiff に渡していない箇所あり | 1000 | `running` 期待。WS error message は error event。fallback 全失敗でも running へ進み得る |
| `hyperliquid_perp` | `HyperliquidConnector` | `wss://api.hyperliquid.xyz/ws`; subscriptions: `{type: trades, coin: BTC}`, `{type: l2Book, coin: BTC}` | `restUrl` は空。`_fetchSnapshot()` は常に throw | `l2Book` は毎回 full snapshot replace; `levels[0]` bids, `levels[1]` asks; seq なし | `trades`; price=`px`, qty=`sz`, side=`B ? buy : sell`, ts=`time`, tradeId=`tid` | 最初の l2Book を最大15秒待つ。REST fallback なし。timeout は error event を出すが、その後 running へ進み得る | seq validation なし。full replace モデルで差分 gap ではなく次 snapshot で置換 | 100 | `running` 期待。ただし l2Book timeout 後も running になり得るため、book level count / depthMsgCount の監視が重要 |

## 4. State machine diagram and connect/reconnect wiring

```mermaid
stateDiagram-v2
  [*] --> init
  init --> connecting: connect()
  connecting --> connected: WS open / subscribe() / stale timer start / connect promise resolve
  connected --> syncing: _syncBook()
  syncing --> running: snapshot valid or WS snapshot received/fallback path completes
  syncing --> error: Base/Binance sync failed after 3 retries

  connecting --> reconnecting: WS close before open / promise reject / schedule reconnect
  connecting --> reconnecting: WS error before open / promise reject / schedule reconnect
  connected --> reconnecting: runtime close and not shutting down
  syncing --> reconnecting: runtime close or stale no-message > 30000ms
  running --> reconnecting: stale no-message > 30000ms
  running --> reconnecting: sequence gap where implemented
  reconnecting --> connecting: backoff timer -> _startReconnect() -> connect()
  reconnecting --> error: reconnectAttempt >= 30

  connected --> init: disconnect()
  syncing --> init: disconnect()
  running --> init: disconnect()
  reconnecting --> init: disconnect()
  error --> init: disconnect()
```

重要な固定済み挙動:

- `BaseConnector.connect()` は `settled` flag と `safeResolve` / `safeReject` を持つ。
- WS `open` 前に `close` が来た場合:
  - connect promise を `reject(new Error("<market>: WebSocket closed before open"))` で settle する。
  - shutdown 中でなければ state を `reconnecting` にし `_scheduleReconnect()`。
- WS `open` 前に `error` が来た場合:
  - `error` event を emit。
  - connect promise を `reject(new Error("<market>: WebSocket error before open: ..."))` で settle する。
  - shutdown 中でなければ state を `reconnecting` にし `_scheduleReconnect()`。
- これにより、open 前の bad WS で `await connector.connect()` が永遠に待ち続ける配線は避けられている。
- runtime `close` は promise settle 済みの場合のみ従来 reconnect path に入る。
- reconnect は指数 backoff: base 1000ms、max 30000ms、jitter 0-1000ms、最大30回。
- `_scheduleReconnect()` は既存 reconnect timer がある場合は重複 scheduling しない。

## 5. Event bus wiring

```mermaid
flowchart LR
  subgraph Connector[BaseConnector subclass]
    PARSE[WS message parse]
    DEPTHAPPLY[applySnapshot/applyDiff to FullBook]
    EMITD[emit depth]
    EMITT[emit trade]
    EMITE[emit error]
    EMITS[emit stateChange]
  end

  subgraph Main[orderflow_monitor.mjs listeners]
    LD[depth listener\nno-op; book already updated]
    LT[trade listener\nTradeAggregator.addTrade]
    LE[error listener\nconsole.error]
    LS[stateChange listener\nconsole.log + healthMonitor.updateConnector]
    TICK[tick loop\nhealthMonitor.updateConnector all connectors]
  end

  PARSE --> EMITD --> LD
  PARSE --> DEPTHAPPLY
  PARSE --> EMITT --> LT
  PARSE --> EMITE --> LE
  PARSE --> EMITS --> LS
  TICK --> HM[HealthMonitor]
  LS --> HM
  LT --> AGG[TradeAggregator]
  AGG --> WRTR[trades/market.jsonl on tick flush]
  LD -. no direct write .-> BOOK[FullBook]
  BOOK --> WBOOK[book/market.jsonl every 30s]
  BOOK --> FEAT[FeatureComputer]
  AGG --> FEAT
  FEAT --> WFEAT[features.jsonl every tick]
```

イベント別の実配線:

- `depth`: connector が `_emitDepth()`。book 更新は connector 内部で実施済みとして扱うが、実装順序はパスにより異なる。snapshot は `book.applySnapshot()` → `_emitDepth()`、update/delta は `_emitDepth()` → `book.applyDiff()`。main depth listener は no-op なので、この順序差で main 側の消費は変わらない。book snapshot は tick loop の 30秒周期で `book.toSnapshot()` を writer に渡す。
- `trade`: connector が `_emitTrade()`。main listener が `aggregator.addTrade(tradeEvent)`。raw trade は直接 JSONL 書き込みされない。`trades/{market}.jsonl` には tick loop で flush された `TradeAggregatedRow` が書かれる。
- `error`: main listener は stderr へ market error message を出す。health row へ error event 本文は直接入らない。state/stats 経由で間接反映される。
- `stateChange`: main listener は console log と `healthMonitor.updateConnector(market, connector.getStats())`。
- periodic health: tick loop でも毎秒全 connector の stats を `HealthMonitor` に更新。HealthMonitor 自体も1秒周期で `health.jsonl` に summary を書く。

## 6. Data structure I/O table

| structure | fields | producer | consumer / output |
|---|---|---|---|
| `DepthEvent` | `market`, `type` (`snapshot/update/delete` typedef上), `bids`, `asks`, `ts`, optional `seq` | `BaseConnector._emitDepth()` を各 connector parser が呼ぶ | main depth listener は no-op。stats 更新は `_emitDepth()` 内。book 更新は emit 前後に connector 内部で実施。直接ファイル出力なし |
| `TradeEvent` | `market`, `price`, `qty`, `side` (`buy/sell`), `ts`, optional `tradeId` | `BaseConnector._emitTrade()` を各 connector parser が呼ぶ | main trade listener -> `TradeAggregator.addTrade()`。raw trade JSONL 出力なし |
| `FullBook` snapshot / `BookSnapshot` | `market`, `ts`, optional `seq`, `bids`, `asks`, `bidLevelCount`, `askLevelCount` | `FullBook.toSnapshot(now)` in tick loop | `BufferedWriter` -> `outputBase/book/{market}.jsonl`。FeatureComputer も FullBook query を読む |
| `TradeAggregatedRow` | `ts`, `market`, `open`, `high`, `low`, `close`, `volume`, `buy_volume`, `sell_volume`, `trade_count`, `buy_count`, `sell_count`, `vwap` | `TradeAggregator.flushIfDue(now)` 毎 tick、shutdown 時 `flushNow()` | `outputBase/trades/{market}.jsonl`。同じ tick の `FeatureComputer.compute()` に `aggTrade` として渡る |
| `FeatureRow` | `ts`, `market`, `best_bid`, `best_ask`, `mid`, `spread`, `imbalance_1pct`, `trade_count_1s`, `buy_volume_1s`, `sell_volume_1s` | `FeatureComputer.compute(market, book, aggTrade, now)` | `outputBase/features.jsonl`。market ごとに毎 tick 1行書く。aggTrade が null の tick は trade fields が 0 |
| Health row | `ts`, `state`, `markets`。各 market: `state`, `connectedAt`, `lastDepthMsgAt`, `lastTradeMsgAt`, `depthMsgCount`, `tradeMsgCount`, `reconnectCount`, `resyncCount`, `lastSeq` | `HealthMonitor.getHealthSummary()` -> `_tick()` | `outputBase/health.jsonl`。overall `state`: any `error/reconnecting` => `critical`; any non-`running` => `warning`; all `running` => `normal` |
| `ConnectorStats` | `state`, `connectedAt`, `lastDepthMsgAt`, `lastTradeMsgAt`, `depthMsgCount`, `tradeMsgCount`, `reconnectCount`, `resyncCount`, `lastSeq` | `BaseConnector` internal stats; `_emitDepth`, `_emitTrade`, reconnect/sync/state transitions | `connector.getStats()` -> main -> `HealthMonitor.updateConnector()` |

## 7. File output wiring

Output base:

- default: `config.output.base_path` = `data/live_v3`
- override: CLI `--output <dir>`

Exact runtime files:

| file | writer creation | row type | write frequency | flush frequency | append behavior | shutdown behavior |
|---|---|---|---|---|---|---|
| `outputBase/trades/binance_spot.jsonl` | per enabled market in `startConnector()` | `TradeAggregatedRow` | tick 内で `aggregator.flushIfDue(now)` が non-null の時。window は 1000ms | `config.output.flush_trades_ms ?? 200` => config は 200ms | `fs.createWriteStream(... flags: 'a')`。既存ファイルに追記 | shutdown で `aggregator.flushNow()` 後、writer `close()` が final flush |
| `outputBase/trades/binance_perp.jsonl` | 同上 | 同上 | 同上 | 同上 | 同上 | 同上 |
| `outputBase/trades/bybit_perp.jsonl` | 同上 | 同上 | 同上 | 同上 | 同上 | 同上 |
| `outputBase/trades/okx_perp.jsonl` | 同上 | 同上 | 同上 | 同上 | 同上 | 同上 |
| `outputBase/trades/coinbase_spot.jsonl` | 同上 | 同上 | 同上 | 同上 | 同上 | 同上 |
| `outputBase/trades/hyperliquid_perp.jsonl` | 同上 | 同上 | 同上 | 同上 | 同上 | 同上 |
| `outputBase/book/{market}.jsonl` | per enabled market in `startConnector()` | `BookSnapshot` | `book_snapshot_ms` ごと。config は 30000ms | `config.output.flush_book_ms ?? 1000` => config は 1000ms | append | shutdown で writer `close()` final flush。shutdown 時に追加 book snapshot は作らない |
| `outputBase/features.jsonl` | main init | `FeatureRow` | tick ごと、market ごと。config tick は 1000ms | `config.output.flush_features_ms ?? 200` => config は 200ms | append | writer `close()` final flush |
| `outputBase/health.jsonl` | `HealthMonitor` constructor | Health row | `HealthMonitor.start()` 後 1000ms ごと | `HealthMonitor` 内部 writer は 1000ms hardcoded | append | `healthMonitor.close()` が timer stop + writer final flush |

補足:

- `config.output.flush_health_ms` は config にあるが、runtime では `HealthMonitor` の writer flush に渡されていない。現実装は hardcoded 1000ms。
- `BufferedWriter.rotate()` は存在するが、`orderflow_monitor.mjs` から呼ばれていない。日次 rotation/retention/gzip は runtime 未配線。
- `BufferedWriter.write()` は async だが、多くの呼び出し箇所では await されていない。buffer 上限到達時 flush が内部で走る可能性はあるが、通常 tick path は fire-and-forget になる。

## 8. Timing diagram

```mermaid
sequenceDiagram
  participant WS as WebSocket message handlers
  participant C as Connector/FullBook
  participant A as TradeAggregator
  participant T as Main tick loop
  participant Wt as trade writer flush 200ms
  participant Wf as features writer flush 200ms
  participant Wb as book writer flush 1000ms
  participant H as HealthMonitor 1000ms

  loop realtime
    WS->>C: depth/trade messages
    C->>C: apply book diffs/snapshots
    C->>A: trade event via main listener
  end

  loop every feature_ms = 1000ms
    T->>A: flushIfDue(now)
    alt aggregate exists
      A->>Wt: write TradeAggregatedRow
    end
    T->>C: read FullBook
    T->>Wf: write FeatureRow per market
    T->>H: updateConnector stats per market
  end

  loop every book_snapshot_ms = 30000ms
    T->>C: toSnapshot(now) per market
    T->>Wb: write BookSnapshot
  end

  loop writer timers
    Wt->>Wt: auto flush every 200ms
    Wf->>Wf: auto flush every 200ms
    Wb->>Wb: auto flush every 1000ms
    H->>H: write health row every 1000ms; internal writer flush every 1000ms
  end
```

実値:

- feature tick: `config.tick.feature_ms ?? 1000`。config は 1000ms。
- trade aggregation window: `new TradeAggregator(market, 1000)`。固定 1000ms。
- health row interval: `new HealthMonitor(..., { intervalMs: 1000 })`。固定 1000ms。
- book snapshots: `config.tick.book_snapshot_ms ?? 30000`。config は 30000ms。
- trade/features writer flush: config は 200ms。
- book/health writer flush: 1000ms。
- stale message check: 5000ms ごとに確認、last message から 30000ms 超で reconnect schedule。
- WS snapshot timeout: Bybit/OKX/Coinbase/Hyperliquid は 15000ms。
- REST snapshot fetch timeout: 10000ms。

## 9. Failure mode wiring

| failure mode | detection | wired response | blocker / non-blocker note |
|---|---|---|---|
| bad WS before open: `close` | `BaseConnector.connect()` の `close` handler で `settled === false` | connect promise reject、state `reconnecting`、`_scheduleReconnect()` | startup の `Promise.allSettled` が進むため全体 hang は避ける。connector は backoff reconnect 継続 |
| bad WS before open: `error` | `error` handler で `settled === false` | error event emit、connect promise reject、state `reconnecting`、`_scheduleReconnect()` | 同上。これが固定済み挙動 |
| runtime WS close | `close` handler で `settled === true` | shutdown 中でなければ state `reconnecting`、reconnect schedule | non-blocker。health は critical になり得る |
| stale no-message | stale timer 5秒周期。`running/connected/syncing` で `_lastMsgAt` から 30000ms 超 | error event emit、`_scheduleReconnect()` | non-blocker だが market の data freshness 欠損。health は reconnecting なら critical |
| Binance sequence gap | spot: `U <= localSeq+1 <= u` failure。perp: first bridge failure or `pu !== localSeq` | `_handleSequenceGap()`: book reset、error event、socket close、reconnect/resync | blocker for that market until resync。全プロセスは継続 |
| Bybit/OKX/Coinbase sequence gap | 実装上 strict gap 検出は限定的/未実装 | Bybit/Coinbase は seq 保存中心。OKX は stale seq を無視。gap で reconnect は基本起きない | non-blockerだが品質リスク。欠落検出は今後課題 |
| REST snapshot failure | `_fetchSnapshot()` の non-OK/timeout/例外 | Binance/Base sync は最大3回後 error。Bybit/OKX/Coinbase fallback は最大3回 error event | Binance は sync blocker。WS snapshot 系 fallback 全失敗でも現実装は running に進み得るため、book empty 監視が必要 |
| WS snapshot timeout | Bybit/OKX/Coinbase/Hyperliquid `_syncBook()` で 15000ms timeout | Bybit/OKX/Coinbase は REST fallback。Hyperliquid は error event のみ | Hyperliquid は REST fallback なし。timeout 後も running へ進み得る |
| ring buffer overflow/backpressure | ring buffer max 65536 messages。BufferedWriter は maxBufferLines 4096 / stream highWaterMark 64KiB | ring buffer は circular overwrite。writer は `flush()` 時に `drain` 待ち、5秒 timeout fallback | writer backpressure stats は `getStats()` にあるが health/metrics に露出していない |
| parse error / subscription error | JSON parse catch、connector-specific WS error/subscription error | error event emit、main が stderr 出力 | state が変わらないケースでは health state に直接反映されない |
| SIGINT/SIGTERM / `--seconds` | process signal or duration timer | tick stop、connectors disconnect、trade aggregator flushNow、all writers close、process exit 0 | graceful。book snapshot は shutdown 時に追加生成しない。pending writer buffers は close flush |
| self-test reconnect | `--selfTestReconnectAfterMs N` | N ms 後に全 connector socket close | smoke 用。通常運用では指定しない |

## 10. Known gaps / not yet wired

Blocker / correctness risk:

- Bybit/OKX/Coinbase の sequence gap validation は Binance ほど厳密ではない。欠落を検出して reconnect/resync する配線が未完成。
- Bybit/OKX/Coinbase/Hyperliquid は WS snapshot timeout または REST fallback 全失敗後でも、条件次第で `running` に進み得る。book が空でも health state だけでは検出できない可能性がある。
- Hyperliquid は REST snapshot fallback がない。l2Book timeout 時は error event のみで、book availability を別途見る必要がある。

Non-blocker / operational gap:

- rotation/retention/gzip は runtime 未配線。`BufferedWriter.rotate()` は存在するが呼ばれていない。日次 rotation があるとは主張しない。
- output schema version は JSONL row に埋め込まれていない。
- config validation は最小限。JSON parse と market class unknown の console error 程度で、必須 field や URL/depthLimit/tick 値の体系的検証はない。
- `config.output.flush_health_ms` は未使用。health writer flush は `HealthMonitor` 内部で 1000ms 固定。
- writer backpressure metrics (`backpressureHits`, `bufferedBytes`, `pendingFlushes`) は `BufferedWriter.getStats()` にあるが、health row や external metrics に露出していない。
- raw trade JSONL は出ていない。`trades/{market}.jsonl` は aggregate row。main の comment に “Direct trade write optional” とあるが未実装。
- error event 本文は `health.jsonl` に含まれない。state/stats のみ。
- shutdown 時に final book snapshot は生成しない。最後の book 出力は直近 30秒 tick に依存。
- `BufferedWriter.write()` は async だが caller が await しない箇所が多い。高負荷時の flush/backpressure 完了順序は writer 内部に委ねられる。
- docs/API として DepthEvent の `type='delete'` は typedef にはあるが、現 connector 実装の通常 emit は `snapshot` / `update`。

## 11. Verification evidence from parent

親実行での受領済み検証 evidence:

- `npm run check && npm test`: PASS、`115/115`。
- 35秒 all-market accumulation: `EXIT=0`。
- all markets running。
- reconnect `0`。
- JSONL は nonzero。

この文書では上記を「親からの検証 evidence」として記録する。実装ファイルから読み取れる配線と矛盾する主張は入れていない。

## 12. Acceptance checklist / review checklist

- [ ] source-of-truth は実装ファイルであり、外部仕様前提の記述をしていない。
- [ ] `orderflow_monitor.mjs` の CLI/config -> connector -> event -> tick -> writer -> shutdown 配線が追える。
- [ ] 全 6 market の connector class、WS endpoint/topic、REST snapshot、depth/trade model、sync strategy、sequence validation、max levels、health expectation が表にある。
- [ ] `BaseConnector.connect()` の open 前 error/close promise reject + reconnect schedule の固定済み挙動が明記されている。
- [ ] event bus は `trade/depth/error/stateChange` の main listener と producer/consumer が区別されている。
- [ ] DepthEvent / TradeEvent / FullBook snapshot / TradeAggregatedRow / FeatureRow / Health row の fields と I/O が明記されている。
- [ ] output files は `outputBase/trades/{market}.jsonl`, `outputBase/book/{market}.jsonl`, `outputBase/features.jsonl`, `outputBase/health.jsonl` として正確に記述されている。
- [ ] flush/write frequency は config と hardcoded の違いを区別している。
- [ ] rotation/retention/gzip が runtime 未配線であることを明記し、daily rotation が存在すると主張していない。
- [ ] failure mode は blocker と non-blocker / operational risk を区別している。
- [ ] 親 evidence: `npm run check && npm test PASS 115/115`、35秒 all-market accumulation `EXIT=0`、all markets running、reconnect 0、nonzero JSONL を含む。
