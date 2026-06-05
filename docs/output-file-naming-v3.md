# Output File Naming — btc-receiver v3.00

> **文書バージョン:** 1.0  
> **日付:** 2026-06-05  
> **状態:** 設計確定  
> **関連設計書:** `v3-design-spec.md` (§4, §10), `data-structures-v3.md` (§3 BufferedWriter), `cli-startup-design-v3.md` (§5)

---

## 目次

1. [概要](#1-概要)
2. [ディレクトリ構造（決定版）](#2-ディレクトリ構造決定版)
3. [命名規則](#3-命名規則)
4. [市場別 vs 集約ファイルの判断](#4-市場別-vs-集約ファイルの判断)
5. [ローテーション命名](#5-ローテーション命名)
6. [代替案比較と採用理由](#6-代替案比較と採用理由)
7. [既存 v2 との差分](#7-既存-v2-との差分)
8. [実装時の注意点](#8-実装時の注意点)

---

## 1. 概要

本ドキュメントは btc-receiver v3.00 の出力ファイル（JSONL）に関するディレクトリ構造・命名規則・ローテーション命名を定義する。

### 1.1 設計原則

1. **v2 との完全分離**: 出力先ディレクトリを `data/live_v3/` とし、v2 の `data/live/` と干渉しない
2. **カテゴリ別サブディレクトリ**: `trades/`, `book/` 等でデータ種別を分離
3. **`live_` プレフィックス廃止**: ディレクトリ自体が live データであることを示すため、ファイル名にプレフィックス不要
4. **市場名はディレクトリ or ファイル名**: 市場別ファイルの場合はディレクトリ分離を基本とする
5. **データ特性に応じた集約/分離**: データ量・スキーマ共通性・後段処理を考慮して判断

### 1.2 出力データ種別一覧

| カテゴリ | 出力間隔 | 内容 | v3.00 対象market数 |
|---------|:--------:|------|:------------------:|
| trade_1s | 1秒 | 直近1秒間の約定集計（market別） | 6 |
| feature_1s | 1秒 | 特徴量（集約） | 6 |
| book_snapshot | 30秒〜120秒 | book snapshot（全レベル板情報、market別） | 6 |
| oi | 5秒 / 10秒 | Open Interest（集約、一部marketのみ） | 2 (Binance fapi + Hyperliquid) |
| health | 1秒 | ヘルスチェック情報（集約） | 1 (全market統合) |

---

## 2. ディレクトリ構造（決定版）

### 2.1 完全ツリー

```
data/live_v3/                       ← v3 出力先ルート（config: output.base_path）
│
├── trades/                         ← [市場別] trade_1s（6market分）
│   ├── binance_spot.jsonl
│   ├── binance_perp.jsonl
│   ├── bybit_perp.jsonl
│   ├── okx_perp.jsonl
│   ├── coinbase_spot.jsonl
│   └── hyperliquid_perp.jsonl
│
├── features.jsonl                  ← [集約] feature_1s（全market 1ファイル、marketフィールドで識別）
│
├── book/                           ← [市場別] book_snapshot（6market分）
│   ├── binance_spot.jsonl
│   ├── binance_perp.jsonl
│   ├── bybit_perp.jsonl
│   ├── okx_perp.jsonl
│   ├── coinbase_spot.jsonl
│   └── hyperliquid_perp.jsonl
│
├── oi.jsonl                        ← [集約] Open Interest（Binance + Hyperliquid、marketフィールドで識別）
│
├── health.jsonl                    ← [集約] Health（全market状態、marketごとに個別行）
│
└── archive/                        ← ローテーション済みファイル
    ├── trades/                     ← trade_1s アーカイブ
    │   ├── binance_spot_2026-06-05.jsonl.gz
    │   ├── binance_perp_2026-06-05.jsonl.gz
    │   ├── bybit_perp_2026-06-05.jsonl.gz
    │   ├── okx_perp_2026-06-05.jsonl.gz
    │   ├── coinbase_spot_2026-06-05.jsonl.gz
    │   └── hyperliquid_perp_2026-06-05.jsonl.gz
    │
    ├── features_2026-06-05.jsonl.gz        ← feature_1s アーカイブ
    │
    ├── book/                               ← book_snapshot アーカイブ
    │   ├── binance_spot_2026-06-05.jsonl.gz
    │   ├── binance_perp_2026-06-05.jsonl.gz
    │   ├── bybit_perp_2026-06-05.jsonl.gz
    │   ├── okx_perp_2026-06-05.jsonl.gz
    │   ├── coinbase_spot_2026-06-05.jsonl.gz
    │   └── hyperliquid_perp_2026-06-05.jsonl.gz
    │
    ├── oi_2026-06-05.jsonl.gz              ← OI アーカイブ
    │
    └── health_2026-06-05.jsonl.gz          ← health アーカイブ
```

### 2.2 冗長性を排除したファイル総数

**通常稼働時（ライブファイル）: 15 ファイル**

| カテゴリ | ファイル数 | 内訳 |
|---------|:---------:|------|
| trades | 6 | 6market × 1 |
| features | 1 | 集約 |
| book | 6 | 6market × 1 |
| oi | 1 | 集約 |
| health | 1 | 集約 |
| **合計** | **15** | |

**1日あたり最大ファイル数（ローテーション含む）: 30 ファイル**

---

## 3. 命名規則

### 3.1 ライブファイル名

| パターン | 種別 | 形式 | 例 |
|---------|:----:|------|----|
| **市場別** | trades, book | `{market}.jsonl` | `binance_spot.jsonl` |
| **集約** | features, oi, health | `{category}.jsonl` | `features.jsonl` |

規則:
- 拡張子は `.jsonl`（JSON Lines）
- `live_` プレフィックスは付けない（`data/live_v3/` ディレクトリが live を示す）
- 市場名はパス（ディレクトリ）で分離し、ファイル名には含めない
- 集約ファイルはカテゴリ名のみ

### 3.2 Canonical Market 名一覧

本設計で使用する market 名は `v3-design-spec.md §1.3` および config の market キーに従う:

| market名 | 取引所 | 種別 |
|-----------|--------|:----:|
| `binance_spot` | Binance | Spot |
| `binance_perp` | Binance Perp (fapi) | Perp |
| `bybit_perp` | Bybit | Perp |
| `okx_perp` | OKX | Perp |
| `coinbase_spot` | Coinbase | Spot |
| `hyperliquid_perp` | Hyperliquid | Perp |

### 3.3 集約ファイルの行内識別

集約ファイル（features, oi, health）では各行に `market` フィールドを含め、どの market のデータかを識別する。

```json
// features.jsonl の各行
{"ts": 1717536000000, "market": "binance_spot", "spread": 12.5, "bid_depth": 125.3, ...}
{"ts": 1717536000000, "market": "binance_perp", "spread": 11.8, "bid_depth": 130.1, ...}
```

```json
// oi.jsonl の各行
{"ts": 1717536000000, "market": "binance_perp", "oi": 125.4, "oi_usd": 8475000000, ...}
{"ts": 1717536005000, "market": "hyperliquid_perp", "oi": 42.1, "oi_usd": 2840000000, ...}
```

```json
// health.jsonl の各行（全market状態を1行で表現する場合はmarket省略可）
{"ts": 1717536000000, "state": "normal", "markets": {"binance_spot": {...}, "binance_perp": {...}, ...}}
```

---

## 4. 市場別 vs 集約ファイルの判断

### 4.1 判断基準マトリクス

| 判断基準 | trade_1s | feature_1s | book_snapshot | oi | health |
|---------|:--------:|:----------:|:-------------:|:--:|:------:|
| データ量が多い | ❌ (~300MB/日) | ✅ (~60MB/日) | ❌ (~大) | ✅ (~小) | ✅ (~小) |
| 市場間でスキーマが異なる | ✅ (共通) | ✅ (共通) | ❌ (レベル数等が異なる) | ✅ (共通) | ✅ (共通) |
| 後段でmarket別に処理する | ❌ (基本market別) | ✅ (横断分析) | ❌ (基本market別) | ✅ (基本横断) | ✅ (基本横断) |
| ファイル数削減したい | ✅ (6ファイルで十分) | ❌ (1ファイルにしたい) | ✅ (6ファイルで十分) | ❌ (1ファイルで十分) | ❌ (1ファイルで十分) |
| スキーマが全market共通 | ✅ | ✅ | ❌ (共通部分あるが細部が異なる) | ✅ | ✅ |

凡例: ✅ = 集約に好都合, ❌ = 市場別にすべき理由

### 4.2 各カテゴリの判断

#### trade_1s — **市場別** ✅

| 項目 | 評価 |
|------|------|
| **データ量** | 1marketあたり ~50MB/日。6market合計 ~300MB/日。単一ファイルでは管理不能 |
| **後段処理** | 各marketのtradeは個別に分析されることが多い。market間で結合することは稀 |
| **スキーマ** | 共通（ts, market, price, qty, side 等）。ただしmarket別管理で問題ない |
| **判断** | 市場別ファイル |

#### feature_1s — **集約** ✅

| 項目 | 評価 |
|------|------|
| **データ量** | 1marketあたり ~10MB/日。6market合計 ~60MB/日。単一ファイルでも現実的 |
| **後段処理** | 特徴量はmarket間比較・横断分析が主用途。1ファイルに全marketあると便利 |
| **スキーマ** | 全marketで完全に共通（同一feature computerを共用） |
| **ファイル数** | 6ファイル→1ファイルに削減できる |
| **判断** | 集約ファイル |

#### book_snapshot — **市場別** ✅

| 項目 | 評価 |
|------|------|
| **データ量** | 1スナップショットあたり数KB〜数十KB、30秒間隔。market間でレベル数が異なりサイズが不均等 |
| **後段処理** | 各marketのorderbookを個別に再現する用途が主。横断分析はfeature側で対応 |
| **スキーマ** | market間で微妙に異なる（レベル数、price精度、bid/ask配列の長さ等） |
| **判断** | 市場別ファイル |

#### oi — **集約** ✅

| 項目 | 評価 |
|------|------|
| **データ量** | 2marketのみ（Binance fapi 5s + Hyperliquid 10s）。合計でも ~1MB/日未満 |
| **後段処理** | OIは全market横断で比較することが多い |
| **スキーマ** | 共通（ts, market, oi, oi_usd） |
| **市場数** | 6market中2marketのみ。市場別に作ると大半が空か非対象 |
| **判断** | 集約ファイル |

#### health — **集約** ✅

| 項目 | 評価 |
|------|------|
| **データ量** | 1秒1行、6market分でも極小 |
| **後段処理** | 全marketの状態を一覧したい。market別に分ける理由がない |
| **スキーマ** | 共通（ts, state, depth/trade/feature/writer/system metrics） |
| **判断** | 集約ファイル |

### 4.3 判断サマリ

| カテゴリ | 判断 | 根拠 |
|---------|:----:|------|
| trade_1s | **市場別** | データ量が大きく（~300MB/日）、market別処理が主用途 |
| feature_1s | **集約** | データ量が中程度（~60MB/日）、横断分析が主用途、スキーマ共通 |
| book_snapshot | **市場別** | データ量が大きく、スキーマがmarket間で異なる、market別構築が主用途 |
| oi | **集約** | 対象marketが限定（2/6）、データ量が極小、横断比較が主用途 |
| health | **集約** | データ量が極小、全market一覧が主用途、market分離の利点なし |

---

## 5. ローテーション命名

### 5.1 基本形式

```
archive/{category_path}/{filename_base}_{YYYY-MM-DD}.jsonl.gz
```

### 5.2 カテゴリ別アーカイブパス

| カテゴリ | archive_path | filename_base | 例 |
|---------|-------------|---------------|----|
| trades (市場別) | `archive/trades/` | `{market}` | `archive/trades/binance_spot_2026-06-05.jsonl.gz` |
| features (集約) | `archive/` | `features` | `archive/features_2026-06-05.jsonl.gz` |
| book (市場別) | `archive/book/` | `{market}` | `archive/book/binance_spot_2026-06-05.jsonl.gz` |
| oi (集約) | `archive/` | `oi` | `archive/oi_2026-06-05.jsonl.gz` |
| health (集約) | `archive/` | `health` | `archive/health_2026-06-05.jsonl.gz` |

### 5.3 日付形式

- **UTC 日付**: `YYYY-MM-DD`（ISO 8601 日付形式）
- **rotate トリガー**: UTC 日付変更（00:00:00 UTC）
- **理由**: marketデータの日次集計・バックアップが UTC 基準で行われるため

### 5.4 圧縮

- ローテーション完了時点で **gzip 圧縮**（`.jsonl.gz`）
- 圧縮タイミング: rename 後、gzip を非同期実行
- 圧縮中の新規書き込みはライブファイルに対して行われるため競合しない
- **同時rotate負荷対策**: UTC 00:00 に最大9ファイル（trades×6 + book×3程度 + features/oi/health）が同時rotateする可能性がある。以下の対策を実装:
  1. rotate開始時に各BufferedWriter間で1秒のstagger（`setTimeout(cb, index * 1000)`）を入れ、CPU負荷を分散
  2. gzip圧縮はrename後に非同期で逐次実行（同時実行数は2に制限）
  3. 圧縮失敗してもライブファイルの書き込みに影響しない（圧縮はarchiveファイルに対して行う）
- 同一日内の複数回rotate（再起動・エラー復帰時）: 既存ファイル存在チェックを行い、衝突時は `{base}_{date}_{seq}.jsonl.gz` とする（seq=00から開始）

### 5.5 BufferedWriter rotate() 実装との整合

現在の `data-structures-v3.md §3` の `rotate()` 実装では:
- タイムスタンプ: `now.toISOString().replace(/[:.]/g, '-').slice(0, 19)` → `2026-06-05T00-00-00` 形式
- アーカイブパス: 同ディレクトリに `{basename}_{timestamp}{ext}` として保存

**v3 命名規則に合わせて以下の変更が必要:**

```javascript
// 変更前（data-structures-v3.md 現行）
const timestamp = now.toISOString().replace(/[:.]/g, '-').slice(0, 19);
const ext = path.extname(this._filePath);
const base = this._filePath.slice(0, -ext.length);
const archivePath = `${base}_${timestamp}${ext}`;

// 変更後
const dateStr = now.toISOString().slice(0, 10);  // "2026-06-05"
const ext = path.extname(this._filePath);          // ".jsonl"
const base = path.basename(this._filePath, ext);   // e.g. "binance_spot"
const dir = path.dirname(this._filePath);           // e.g. "data/live_v3/trades"
const basePath = this._basePath || path.dirname(dir); // data/live_v3
const category = path.basename(dir);                // e.g. "trades" or null
// 集約ファイル（dir === basePath）: archive/直下
// 市場別ファイル（dir !== basePath）: archive/{category}/
const archiveDir = (category && category !== path.basename(basePath))
  ? path.join(basePath, 'archive', category)
  : path.join(basePath, 'archive');
const archivePath = path.join(archiveDir, `${base}_${dateStr}.jsonl.gz`);
await fsp.mkdir(archiveDir, { recursive: true });
```

**Replace または新規メソッドとして `getArchivePath()` を定義することを推奨。**

---

## 6. 代替案比較と採用理由

### 6.1 代替案A vs B: ディレクトリ構造

| 比較項目 | **案A（採用）: 市場別サブディレクトリ** | 案B: フラット + market名接尾辞 |
|---------|:-------------------------------------:|:------------------------------:|
| 構造 | `trades/binance_spot.jsonl` | `binance_spot_trades.jsonl` |
| `ls` での視認性 | `ls trades/` → market一覧がクリア | `ls` → 30ファイルが混在し見づらい |
| `grep` 特定market | `grep X trades/binance_spot.jsonl` (明確) | `grep X binance_spot_trades.jsonl` (同じ) |
| `grep` 全trades | `cat trades/*.jsonl \| grep X` (簡単) | `ls *.jsonl` からtradesだけ抽出が面倒 |
| `scp` 特定market全種別 | `scp -r data/live_v3/*/binance_spot.* server:` (可能) | ファイル名パターンが不統一 |
| `scp` 全book | `scp data/live_v3/book/ server:target/` (ディレクトリ単位) | 個別指定が必要 |
| 集約ファイルとの混在 | 目視で区別しやすい | `features.jsonl` vs `binance_spot_trades.jsonl` で命名が不統一 |
| ファイル数増加時の拡張性 | ディレクトリ分離で影響限定 | 全ファイルが同一階層に増える |
| Termux 操作性 | ✅ 明確に優れる | ⚠️ 許容範囲だが劣る |

**Termux 運用における具体的なメリット:**
- `ls trades/` で全marketのtradesファイルを一目で確認
- `ls book/` でbookスナップショットのみ確認
- `scp -r weed420@termux:data/live_v3/book/ ./` でbookデータのみ転送
- `watch -n 60 'ls -la data/live_v3/*/*.jsonl | wc -l'` で全カテゴリのファイル数を監視

**→ 案A（市場別サブディレクトリ）を採用。**

### 6.2 サブディレクトリ vs フラット（集約ファイル）

集約ファイル（features, oi, health）はディレクトリを作らず、`data/live_v3/` 直下に配置する。

| 比較 | サブディレクトリ作成 | 直置き（採用） |
|-----|:-------------------:|:--------------:|
| 例 | `features/features.jsonl` | `features.jsonl` |
| パスの冗長性 | カテゴリ名がディレクトリとファイル名で重複 | 簡潔 |
| archiveパス | `archive/features/features_2026-06-05.jsonl.gz`（2重） | `archive/features_2026-06-05.jsonl.gz`（簡潔） |
| 今後の市場別分割 | 拡張可能 | 困難 |
| 判断 | 過剰設計。集約ファイルは1ファイル固定で分割予定なし | ✅ 簡潔さを優先 |

**→ 集約ファイルは `data/live_v3/` 直置き。**

---

## 7. 既存 v2 との差分

### 7.1 ファイル名対応表

| データ種別 | v2 (data/live/) | v3 (data/live_v3/) | 差分 |
|-----------|-----------------|-------------------|------|
| trade_1s | `live_trades_1s.jsonl` | `trades/{market}.jsonl` | market別、プレフィックス廃止 |
| feature_1s | `live_features_1s.jsonl` | `features.jsonl` | 集約は同じ、命名統一 |
| book_snapshot | `live_book_{sourceTag}.jsonl` | `book/{market}.jsonl` | market名統一、プレフィックス廃止 |
| oi | `live_oi.jsonl` | `oi.jsonl` | プレフィックス廃止のみ |
| health | `health.jsonl` | `health.jsonl` | 変更なし |

### 7.2 主な変更点

| # | 変更項目 | v2 | v3 | 理由 |
|---|---------|----|----|------|
| 1 | 出力ルート | `data/live/` | `data/live_v3/` | v2との完全分離 |
| 2 | 市場分離 | 全market統合ファイル | market別サブディレクトリ（trades/book） | 複数market対応 |
| 3 | プレフィックス | `live_` 付き | プレフィックスなし | ディレクトリがliveを示す |
| 4 | book命名 | `live_book_{sourceTag}.jsonl` | `book/{market}.jsonl` | 命名ルール統一 |
| 5 | 集約/分離 | 全て統合ファイル | データ特性に応じて最適化 | 6marketでのスケーラビリティ |
| 6 | archive | 同ディレクトリにrename | `archive/` サブツリーにgzip | 整理・圧縮 |

---

## 8. 実装時の注意点

### 8.1 Config 変更が必要な箇所

**`v3-design-spec.md §10` の config スキーマ・サンプルを更新:**

```diff
- "base_path": "data/live"
+ "base_path": "data/live_v3"
```

合わせて、flush設定のフィールド説明も v2 ファイル名から v3 に変更:

| フィールド | 現行の説明 | 変更後の説明 |
|-----------|-----------|-------------|
| `flush_trades_ms` | `live_trades_1s.jsonl flush間隔` | `trades/{market}.jsonl flush間隔` |
| `flush_features_ms` | `live_features_1s.jsonl flush間隔` | `features.jsonl flush間隔` |
| `flush_book_ms` | `live_book_{market}.jsonl flush間隔` | `book/{market}.jsonl flush間隔` |
| `flush_oi_ms` | `live_oi.jsonl flush間隔` | `oi.jsonl flush間隔` |
| `flush_health_ms` | `health.jsonl flush間隔` | `health.jsonl flush間隔`（変更なし） |

### 8.2 BufferedWriter 実装修正点

現行 `data-structures-v3.md §3` の `rotate()` メソッドは以下を修正する必要がある:

1. **アーカイブパス生成ロジック**:
   - 現状: 同ディレクトリに `{basename}_{timestamp}{ext}`
   - 変更: `archive/{category}/` に移動 + gzip 圧縮

2. **日付形式**:
   - 現状: `2026-06-05T00-00-00`（ISO 8601 時刻形式）
   - 変更: `2026-06-05`（UTC 日付のみ）

3. **gzip 圧縮**:
   - 現状: 非対応（`gzip_rotate: false` がデフォルト）
   - 変更: archive 時に非同期 gzip 圧縮を実行

4. **ディレクトリ作成**:
   - `archive/trades/`, `archive/book/` 等のディレクトリを `mkdir({recursive: true})` で自動生成

### 8.3 BufferedWriter インスタンス生成

market別ファイルと集約ファイルで BufferedWriter の生成方法が異なる:

```javascript
// market別: BufferedWriter を market × カテゴリ ごとに生成
const tradeWriters = new Map();
for (const market of enabledMarkets) {
  const filePath = path.join(basePath, 'trades', `${market}.jsonl`);
  tradeWriters.set(market, new BufferedWriter(filePath, options));
}

// 集約: 単一の BufferedWriter
const featuresWriter = new BufferedWriter(
  path.join(basePath, 'features.jsonl'), options
);
const oiWriter = new BufferedWriter(
  path.join(basePath, 'oi.jsonl'), options
);
const healthWriter = new BufferedWriter(
  path.join(basePath, 'health.jsonl'), options
);
```

### 8.4 市場名の決定タイミング

Canonical market 名は config のキー名から取得する:

```javascript
// config.markets のキー名をそのまま market 名として使用
// config.v3.json:
//   "markets": {
//     "binance_spot": { ... },
//     "binance_perp": { ... },
//     ...
//   }
const marketName = marketKey;  // e.g. "binance_spot"
```

Config の market キーとファイル名用の market 名は同一とする。

### 8.5 マイグレーション手順

**v2 → v3 移行時の注意:**

1. **v2 と v3 の並行稼働**:
   - v3 起動後、最低 1 週間は v2 も継続稼働させ、データ品質を比較検証する
   - 出力ディレクトリが分離されているため、ファイル名の衝突は発生しない

2. **v2 ファイル退避**（Phase 3）:
   ```
   mkdir -p data/archive_v2
   mv data/live data/archive_v2/live_$(date +%Y%m%d_%H%M%S)
   ```

3. **後段ツールのパス更新**:
   - 可視化ツール・分析スクリプトが v2 の `data/live/` パスを参照している場合、`data/live_v3/` に更新
   - 特に `live_` プレフィックスに依存する glob パターン（`data/live/live_trades_*` 等）を修正

### 8.6 後方互換性

v3 では以下の非互換変更が発生する:

| 変更 | 影響 | 対応 |
|------|------|------|
| パス変更 `data/live/` → `data/live_v3/` | 全後段ツールのパス指定 | 各ツールのconfig/引数で base_path を更新 |
| `live_` プレフィックス廃止 | ファイル名パターンに依存するスクリプト | `data/live_v3/*/*.jsonl` にglob変更 |
| trade の market別分割 | 全market統合ファイルを想定した処理 | market別ループまたは `cat` で結合 |
| archive が別ディレクトリに移動 | 過去のバックアップスクリプト | archiveパスを更新 |
| book 命名: `{sourceTag}` → `{market}` | 後段ツールの book ファイル名参照 | market名への読み替え |

**具体的な影響を受けるツール/スクリプト一覧（要確認・更新）:**

| # | ツール/スクリプト | ファイル | 想定パス | 修正内容 |
|---|-------------------|----------|---------|---------|
| 1 | chartProt3_orig.py | `vendor/orderflow_pack/chartProt3_orig.py` | `data/live/` | `data/live_v3/` に更新、ファイル名パターン修正 |
| 2 | chartProt3_ws_compat.py | `vendor/orderflow_pack/orderflow/chartProt3_ws_compat.py` | `data/live/` | 同上 |
| 3 | run_orderflow_once.sh | `bin/run_orderflow_once.sh` | `data/live/` | パス更新 |
| 4 | send_orderflow.sh | `bin/send_orderflow.sh` | `data/live/` | パス更新 |
| 5 | BTC footprint chart | `btc-footprint` リポジトリ | `data/live/` | パス更新（別リポジトリ） |
| 6 | analysis Python scripts | `/home/weed420/orderflow_research/` 以下 | `data/live/` glob | glob パターン修正 |

※ 上記は既存 v2 のツール群。新しい v3 用ツールは最初から v3 パスを参照する。

**互換性レイヤーは提供しない。** v2 は十分なアナウンス期間（Phase 1 並行稼働）を取った上で停止する。

---

## 付録A: Termux 運用コマンド集

### A.1 ファイル確認

```bash
# 全marketのtradesファイルを確認
ls -la data/live_v3/trades/

# 全カテゴリのファイル数を監視（集約ファイル + 市場別ファイル）
watch -n 60 'find data/live_v3 -maxdepth 2 -name "*.jsonl" | wc -l'

# 特定marketの全データを確認
ls -la data/live_v3/*/binance_spot.*

# アーカイブサイズ確認
du -sh data/live_v3/archive/
```

### A.2 データ抽出

```bash
# 全marketのtradesから特定条件をgrep
grep '"side":"buy"' data/live_v3/trades/*.jsonl

# 特定marketの全件数をカウント
wc -l data/live_v3/trades/binance_spot.jsonl

# featuresから特定marketのみ抽出
grep '"market":"binance_perp"' data/live_v3/features.jsonl
```

### A.3 転送

```bash
# bookデータのみscp転送
scp -r data/live_v3/book/ user@server:~/analysis/

# 全marketのtradesを転送
scp data/live_v3/trades/*.jsonl user@server:~/analysis/trades/

# 圧縮転送（推奨）
tar czf - data/live_v3/trades/ | ssh user@server 'tar xzf - -C ~/analysis/'
```

### A.4 ローテーション確認

```bash
# アーカイブファイル一覧
ls -la data/live_v3/archive/*/
ls -la data/live_v3/archive/*.gz

# アーカイブから特定marketの履歴を抽出
zcat data/live_v3/archive/trades/binance_spot_2026-06-05.jsonl.gz | head -10
```

---

> **本設計書の変更履歴:**
> - v1.0 (2026-06-05): 初版作成。市場別 vs 集約の判断確定、ディレクトリ構造決定、rotate命名確定。
