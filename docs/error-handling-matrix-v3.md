# Error Handling Matrix — btc-receiver v3.00

> **Status:** Design Document  
> **Date:** 2026-06-05  
> **Base Spec:** v3-design-spec.md (PASS 96/100), connector-interface-v3.md (PASS 95/100), data-structures-v3.md (PASS 97/100)

## Design Principles

1. **market isolation**: 1marketのエラーが他marketに影響しない
2. **no process.exit**: 致命的エラーでもプロセスは継続（**例外**: graceful shutdown完了後のexit(0)のみ）
3. **graceful degrade**: 可能な限り部分稼働を維持
4. **self-healing**: 可能なエラーは自動復帰する
5. **observability**: 全エラーはhealth.jsonlに記録（全エントリに `ts` を含む）
6. **fail-safe default**: 判断に迷う場合は「安全側」=接続維持・データ継続

## 用語定義

| 用語 | 定義 |
|------|------|
| **unsynced state** | connector state machine上の状態。depthが初期化されておらず、WS diffは破棄する。healthに `syncing:false` を記録。REST polling継続。解除条件: REST snapshot取得成功 |
| **safe mode** | 特定marketのみの緩衝モード。WS接続維持・受信継続だが、ファイル出力・feature計算を停止。解除条件: 手動リセットまたは30分後自動解除 |
| **graceful degrade** | 機能を段階的に縮退（RingBuffer縮小→REST polling間隔拡大→depth停止→subscribe解除） |
| **fair slowdown** | REST 429発生時、全marketのREST polling間隔を同一値に拡大（全market同一intervalに統一）。IPベース制限を考慮し、原因market特定不能な場合は一律減速 |

## WebSocket関連

| エラー種別 | 検出方法 | 即時動作 | 後続動作 | health記録 | 復帰条件 | 他marketへの影響 |
|---|---|---|---|---|---|---|
| **1. 接続失敗** | try/catch 内で ws.connect() 例外 | 該当marketのWSのみ閉鎖。即座にbackoff reconnect（1s→2s→4s... max30s） | reconnect中はREST pollingで代替（depth/OI） | `{"ts":{ts}, "type":"ws_connect_fail", "market":"{market}", "attempt":N, "nextRetryMs":N}` | WS再接続成功 | **なし** |
| **2. 予期切断** | ws.onclose / onerror | 即座にreconnect開始。全subscription情報は保持 | REST pollingでgap埋め。切断時間分のtrade欠損はhealth記録のみ | `{"ts":{ts}, "type":"ws_disconnect", "market":"{market}", "code":N, "reason":"...", "durationMs":N}` | WS再接続＋subscribe成功 | **なし** |
| **3. stale connection** | 30秒無応答検出（lastMsgAt監視） | WSソケット強制close → reconnect | 切断時と同じ後続動作 | `{"ts":{ts}, "type":"ws_stale", "market":"{market}", "idleSec":30}` | WS再接続＋subscribe成功 | **なし** |
| **4. シーケンス不連続** | depth seqNo 連続性チェック | diffをqueue保持、即REST snapshot取得。成功→queue適用。失敗→full resync | resyncループ防止: 短期間の再発は#12へ | `{"ts":{ts}, "type":"depth_gap", "market":"{market}", "expectedSeq":N, "actualSeq":N, "queueLen":N}` | REST snapshot取得＋queue適用完了 | **なし** |
| **5. subscribe 失敗** | subscribe応答確認＆5s timeout | 該当channelのみ再subscribe（最大3回） | 既存channelの受信は継続 | `{"ts":{ts}, "type":"subscribe_fail", "market":"{market}", "channel":"...", "attempts":N}` | subscribe応答確認 | **なし** |
| **6. WSパースエラー** | JSON.parse 例外（OKX pingは_preprocessRawで事前捕捉） | 1行スキップ。連続5回→stale扱いでreconnect | 該当メッセージ欠損。次から復帰 | `{"ts":{ts}, "type":"ws_parse_error", "market":"{market}", "rawPreview":"...", "count":N}` | 次の正常メッセージで復帰 | **なし** |
| **7. WSレート制限** | HTTP 429 or close with rate-limit code | backoff倍増（30s〜300s）、subscribe整理 | 復帰後再subscribe | `{"ts":{ts}, "type":"ws_rate_limit", "market":"{market}", "retryAfter":N}` | backoff経過後、subscribe数減らして再接続 | **なし** |

## REST API関連

| エラー種別 | 検出方法 | 即時動作 | 後続動作 | health記録 | 復帰条件 | 他marketへの影響 |
|---|---|---|---|---|---|---|
| **8. REST snapshot失敗** | fetch例外 or !response.ok。AbortController timeout(10s) | depthを**unsynced state**に。3回リトライ（1s→2s→4s） | 失敗→unsynced継続。REST polling 30s間隔 | `{"ts":{ts}, "type":"rest_snapshot_fail", "market":"{market}", "status":N, "attempt":N}` | 30s後の次回polling成功→depth再構築 | **なし** |
| **9. REST 429 rate limit** | HTTP 429。Retry-After読取り | 該当market polling間隔拡大（30s〜120s）。**全market同一intervalに一律減速**（fair slowdown） | 成功3回で通常間隔に段階復帰 | `{"ts":{ts}, "type":"rest_rate_limit", "market":"{market}", "retryAfter":N, "adjustedInterval":N}` | API制限解除後、成功応答3回 | **限定的（一律減速）** |
| **10. REST timeout** | AbortController timeout(10s) | 単発はスキップ（retryなし）。連続3回→#8 | 次回pollingで復帰期待 | `{"ts":{ts}, "type":"rest_timeout", "market":"{market}", "endpoint":"..."}` | 次回polling成功 | **なし** |

## depth/book関連

| エラー種別 | 検出方法 | 即時動作 | 後続動作 | health記録 | 復帰条件 | 他marketへの影響 |
|---|---|---|---|---|---|---|
| **11. 初期同期失敗** | checksum検証 or bid/ask empty確認。3回失敗 | graceful degrade: depth諦める。WS subscribe維持。OI/priceはREST継続。**unsynced state**へ | 30分後に自動resync | `{"ts":{ts}, "type":"sync_failed", "market":"{market}", "attempts":3, "degraded":true}` | 30分後の自動resync成功 | **なし** |
| **12. 再resyncループ** | 5分以内に3回以上のresync検出 | resync最低30分延期（**resync cooldown**）。WS diffは継続受信 | cooldown中は#13（空Map）が発生してもresync要求をブロック。cooldown優先 | `{"ts":{ts}, "type":"resync_loop_protection", "market":"{market}", "cooldownUntil":{ts}}` | 30分経過後にresync再試行 | **なし** |
| **13. 空Map** | _recalcBestAsk/Bidでasks/bids empty | depth無効化（best null）。即resync要求。ただし**cooldown中(#12)ならresync要求ブロック、WS diff継続** | WS diff継続受信（レベル追加に備える） | `{"ts":{ts}, "type":"book_empty", "market":"{market}", "side":"ask"}` | REST snapshot取得成功で復帰（cooldown中は待機） | **なし** |
| **14. 板サイズ異常** | 1回のupdate変更数が閾値超過 | 該当update破棄。次回REST polling待ち | 連続3回異常→resync | `{"ts":{ts}, "type":"book_anomaly", "market":"{market}", "action":"discarded"}` | 次回正常updateで復帰 | **なし** |

## BufferedWriter関連

| エラー種別 | 検出方法 | 即時動作 | 後続動作 | health記録 | 復帰条件 | 他marketへの影響 |
|---|---|---|---|---|---|---|
| **15. 書き込み失敗** | stream error / ENOSPC / EACCES | 該当marketの全writer停止。メモリバッファ保持 | 5分間隔で書き込み再試行 | `{"ts":{ts}, "type":"write_fail", "market":"{market}", "path":"...", "errno":"ENOSPC"}` | 書き込み再試行成功 | **なし**（writerはmarket独立） |
| **16. backpressure恒常化** | drain 30秒以上未発火 | BufferedWriter強制再作成。未drainデータは10MBまで保持 | 書き込み間隔動的拡大（200ms→500ms→1s） | `{"ts":{ts}, "type":"backpressure_stall", "market":"{market}", "stallDuration":N}` | drain発火 or 再作成後正常write | **なし** |
| **17. rotate失敗** | fs.rename() エラー（EXDEV含む） | rotateスキップ。現在のファイルに追記継続。EXDEV時はcopy+unlink | 連続5回失敗→health alert | `{"ts":{ts}, "type":"rotate_fail", "market":"{market}", "errno":"EXDEV", "skipCount":N}` | 次回rotate成功 | **なし** |
| **18. FD不足** | fs.open/write で EMFILE/ENFILE | 全BufferedWriter緊急close→メモリ書き込み継続 | 1秒後、同時open数16に制限して順次再open | `{"ts":{ts}, "type":"fd_exhausted", "market":"all", "action":"emergency_reopen"}` | 全marketファイル再open成功 | **全market波及**: 全ファイル出力一時停止（メモリ書き込み継続） |

## HealthMonitor関連

| エラー種別 | 検出方法 | 即時動作 | 後続動作 | health記録 | 復帰条件 | 他marketへの影響 |
|---|---|---|---|---|---|---|
| **19. メモリ逼迫** | RSS監視（300MB warning, 500MB critical） | critical: 全RingBuffer強制縮小（1/2）。緊急flush。GCヒント | 改善なければREST polling間隔拡大→depth停止→最悪subscribe解除 | `{"ts":{ts}, "type":"memory_critical", "rss":N, "heapUsed":N, "action":"ringbuffer_shrink"}` | RSS < 300MB **かつ30秒継続**（ヒステリシス） | **全market波及**: メモリは共有リソース |
| **20. event loop遅延** | 100ms timerの実遅延計測。500ms超を異常 | 該当tickスキップ。feature計算休止。連続10回→警告 | setImmediateで処理後回し。5秒後にfeature計算再開 | `{"ts":{ts}, "type":"event_loop_lag", "lagMs":N, "skippedTicks":N}` | 遅延<100msに改善 | **全market波及**: event loopは全処理共通 |
| **21. feature計算時間超過** | 実測時間がtick間隔超え | 高負荷featureから間引き。遅延持ち越し禁止 | 連続5tick超過→feature間隔2sに拡大 | `{"ts":{ts}, "type":"feature_overtime", "elapsed":N, "skippedFeatures":["oi_ratio"]}` | 計算時間がtick間隔以内に改善 | **全market波及**: feature計算は全market統合 |

## システム関連

| エラー種別 | 検出方法 | 即時動作 | 後続動作 | health記録 | 復帰条件 | 他marketへの影響 |
|---|---|---|---|---|---|---|
| **22. SIGTERM/SIGINT** | process.on | **→ 原則1の例外**。全WS切断→全BufferedWriter flush&close→最終health記録→exit(0)。10sタイムアウト→force exit | TermuxではSIGTERM到達が保証されない（AndroidはSIGKILL優先）。対策: 定期flush間隔短縮＋次回起動時整合性チェック | `{"ts":{ts}, "type":"shutdown", "signal":"SIGTERM", "durationMs":N}` | 手動再起動 | **全market停止** |
| **23. uncaughtException** | process.on('uncaughtException') | **強制継続。process.exitしない**。全WS維持。スタックトレース記録 | 同一例外1分3回→該当market safe mode | `{"ts":{ts}, "type":"uncaught_exception", "message":"...", "stack":"..."}` | 一時的例外なら自動復帰 | **限定的** |
| **24. unhandledRejection** | process.on('unhandledRejection') | 捕捉して無視。原因stackとcontext記録 | 連続10回→該当market safe mode | `{"ts":{ts}, "type":"unhandled_rejection", "message":"...", "stack":"..."}` | 非同期処理正常化で復帰 | **限定的** |
| **25. OOM killer** | 検知不可（事前予防のみ） | RSS>400MBで#19対応。全RingBuffer上限100MB。depth snapshot最大50levels | 起動時整合性チェック（最終行不完全な.jsonlの復旧考慮） | `{"ts":{ts}, "type":"oom_possible", "prevExitGap":N}` | 手動再起動 | **全market停止** |

## HealthMonitor 自身の障害対策

health.jsonl への書き込みが失敗した場合:
1. メモリ内に直近60件のhealthレコードをRingBuffer保持
2. 書き込み失敗時は `console.error()` にフォールバック（health情報のみstderr出力）
3. 5秒ごとに書き込み再試行
4. 5分以上書き込み不能→全コンポーネントに `health_degraded` 状態を通知（他コンポーネントは通常動作継続）

## カスケード障害・エッジケース

| シナリオ | 検出方法 | 即時動作 | 後続動作 | health記録 | 復帰条件 |
|---|---|---|---|---|---|
| **全取引所同時切断** | 全6market WSが10秒以内に切断 | 全market一律backoff（最小30s）。REST polling一時停止（10s） | 切断時間全データ欠損。market別jitterでreconnect競合防止 | `{"ts":{ts}, "type":"internet_outage", "marketCount":6}` | 1marketでもreconnect成功→他market順次reconnect |
| **OKX ping受信** | _preprocessRaw で"ping"文字列検出 | ws.send("pong")＋return true（JSON.parse回避） | なし | 記録不要 | － |
| **Coinbase 10制限** | subscribe error + subscriptions制限 | 現在のsubscription削減。別connection作成 | 最大2connectionまで自動管理 | `{"ts":{ts}, "type":"coinbase_sub_limit", "connectionCount":2}` | 新規WS接続成功 |
| **Binance 24h切断** | onclose code 1000, reason "bye" | 通常reconnectと同じ。特別対応不要 | REST pollingでgap埋め（最大24h追わない） | `{"ts":{ts}, "type":"binance_24h_close", "market":"binance_spot"}` | 通常reconnect成功 |
| **Hyperliquid l2Book巨大** | 受信時>5MBでwarning | JSON.parse非同期的に実行。メモリ監視 | 次回通常サイズで復帰 | `{"ts":{ts}, "type":"hl_snapshot_large", "sizeBytes":N}` | 次回正常sizeのsnapshot |

## 設計原則の充足状況

| 原則 | 実現方法 |
|------|---------|
| **market isolation** | 全エラーの95%はmarket単位で影響閉塞。全market波及はFD枯渇(#18)/メモリ逼迫(#19)/event loop遅延(#20)/REST 429(#9)のみ。波及時もmarket間のデータ分離は維持 |
| **no process.exit** | uncaughtException(#23)でもexitしない。OOMのみ回避不能。graceful shutdown(#22)のみ唯一のexit経路（設計上の例外） |
| **graceful degrade** | 最悪時もWS subscribeは維持(#11)。段階的機能縮退(#19: RingBuffer縮小→REST停止→depth停止) |
| **self-healing** | 全エラーに自動復帰条件を定義。WS自動reconnect、backoff付きリトライ、resyncループcooldown |
| **observability** | 全エラーをJSON形式でhealth.jsonlに記録（全エントリにts、型+コンテキスト付き） |
| **fail-safe default** | 判断困難なエラーは「接続維持・データ継続」を選択。空Map→depth無効化だがWS維持。例外→強行継続 |
