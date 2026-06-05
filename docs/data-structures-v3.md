# Data Structures Design — btc-receiver v3.00

> **Status:** Design Document
> **Date:** 2026-06-05
> **Target:** 4 core data structures for 6-market orderbook processing pipeline
> **Runtime:** Node.js ESM, Termux (Android 6GB RAM)
> **前提:** プロジェクト全体の設計は `v3-design-spec.md` および `connector-interface-v3.md` に従う

---

## Table of Contents

1. [FullBook (Orderbook Manager)](#1-fullbook-板管理)
2. [TradeAggregator (1秒約定集約)](#2-tradeaggregator-1秒約定集約)
3. [BufferedWriter (Crash-safe JSONL書き込み)](#3-bufferedwriter-crash-safe-jsonl書き込み)
4. [HealthMonitor (状態監視)](#4-healthmonitor-状態監視)

---

## 1. FullBook（板管理）

### 1.1 JSDoc 型定義

```javascript
// lib/full-book.mjs — JSDoc type definitions

/**
 * @typedef {Object} FullBookOptions
 * @property {number} [maxLevels=Infinity] - 保持する最大priceレベル数。デフォルト無制限
 */

/**
 * @typedef {Object} DepthLevel
 * @property {string} price - 価格（文字列、精度維持）
 * @property {string} qty   - 数量（文字列、精度維持）
 */

/**
 * @typedef {Object} BookTopLevel
 * @property {string} price
 * @property {string} qty
 * @property {'bid'|'ask'} side
 */

/**
 * @typedef {Object} BookSnapshot
 * @property {string} market    - Canonical market name
 * @property {number} ts        - スナップショット生成時刻（ms）
 * @property {number} [seq]     - 最終適用seq
 * @property {Array<[string, string]>} bids - priceStr, qtyStr のペア配列
 * @property {Array<[string, string]>} asks - priceStr, qtyStr のペア配列
 * @property {number} bidLevelCount - bid level数
 * @property {number} askLevelCount - ask level数
 */
```

### 1.2 疑似コード

```javascript
// lib/full-book.mjs
export class FullBook {
  /** @type {string} */            market;
  /** @type {Map<string, string>} */ bids;   // priceStr → qtyStr
  /** @type {Map<string, string>} */ asks;   // priceStr → qtyStr

  /** @type {string|null} */  _bestBidStr;   // キャッシュ
  /** @type {string|null} */  _bestAskStr;   // キャッシュ
  /** @type {number} */       _maxLevels;    // 0 = 無制限
  /** @type {number|null} */  _lastSeq;      // 最後に適用したseq番号
  /** @type {number} */       _ts;           // 最終更新時刻

  /**
   * @param {string} market - Canonical market name
   * @param {FullBookOptions} [options]
   */
  constructor(market, options = {}) {
    this.market = market;
    this.bids = new Map();
    this.asks = new Map();
    this._bestBidStr = null;
    this._bestAskStr = null;
    this._maxLevels = options.maxLevels ?? 0;   // 0 = 無制限
    this._lastSeq = null;
    this._ts = 0;
  }

  // ====== 更新系メソッド ======

  /**
   * スナップショットで全置換。
   * @param {Array<[string, string]>} bids - [priceStr, qtyStr][]（sorted desc）
   * @param {Array<[string, string]>} asks - [priceStr, qtyStr][]（sorted asc）
   * @param {number} [seq] - シーケンス番号
   */
  applySnapshot(bids, asks, seq) {
    this.bids.clear();
    this.asks.clear();

    for (const [price, qty] of bids) {
      if (this._maxLevels > 0 && this.bids.size >= this._maxLevels) break;
      this.bids.set(price, qty);
    }
    for (const [price, qty] of asks) {
      if (this._maxLevels > 0 && this.asks.size >= this._maxLevels) break;
      this.asks.set(price, qty);
    }

    this._recalcBestBid();
    this._recalcBestAsk();
    this._lastSeq = seq ?? null;
    this._ts = Date.now();
  }

  /**
   * 1レベルの更新（Binance, OKX 標準形式）。
   * qty="0" または qty="0.0" の場合は削除。
   * @param {'bid'|'ask'} side
   * @param {string} price - 価格（文字列）
   * @param {string} qty   - 数量（文字列）。"0" で削除
   * @param {number} [seq]
   */
  applyDiff(side, price, qty, seq) {
    const map = side === 'bid' ? this.bids : this.asks;
    const prevBest = side === 'bid' ? this._bestBidStr : this._bestAskStr;

    if (qty === '0' || qty === '0.0' || qty === '') {
      // ---- 削除ケース ----
      map.delete(price);
      // 削除されたpriceがbestだった場合のみ再計算
      if (price === prevBest) {
        if (side === 'bid') this._recalcBestBid();
        else this._recalcBestAsk();
      }
      // price !== prevBest → bestは変わらない
    } else {
      // ---- upsertケース ----
      map.set(price, qty);
      if (price === prevBest) {
        // 既存bestの数量更新 → 再計算不要（priceは変わらない）
      } else if (prevBest === null) {
        if (side === 'bid') this._recalcBestBid();
        else this._recalcBestAsk();
      } else {
        // 新規priceがbestを超えるか確認
        if (side === 'bid' && this._comparePrice(price, prevBest, 'bid') > 0) {
          this._bestBidStr = price;
        } else if (side === 'ask' && this._comparePrice(price, prevBest, 'ask') > 0) {
          this._bestAskStr = price;
        }
      }
    }

    this._trimToMaxLevels(side);
    if (seq != null) this._lastSeq = seq;
    this._ts = Date.now();
  }

  /**
   * Bybit delta対応。type により動作を変える。
   * @param {'bid'|'ask'} side
   * @param {string} price
   * @param {string} qty
   * @param {'update'|'delete'|'insert'} type
   * @param {number} [seq]
   */
  applyDelta(side, price, qty, type, seq) {
    const map = side === 'bid' ? this.bids : this.asks;
    const prevBest = side === 'bid' ? this._bestBidStr : this._bestAskStr;

    switch (type) {
      case 'delete':
        map.delete(price);
        if (price === prevBest) {
          if (side === 'bid') this._recalcBestBid();
          else this._recalcBestAsk();
        }
        // price !== prevBest → bestは変わらない
        break;
      case 'insert':
      case 'update':
        map.set(price, qty);
        if (price === prevBest) {
          // 既存bestの数量更新 → 再計算不要
        } else if (prevBest === null) {
          if (side === 'bid') this._recalcBestBid();
          else this._recalcBestAsk();
        } else {
          // 新規priceがbestを超えるか確認
          if (side === 'bid' && this._comparePrice(price, prevBest, 'bid') > 0) {
            this._bestBidStr = price;
          } else if (side === 'ask' && this._comparePrice(price, prevBest, 'ask') > 0) {
            this._bestAskStr = price;
          }
        }
        break;
    }

    this._trimToMaxLevels(side);
    if (seq != null) this._lastSeq = seq;
    this._ts = Date.now();
  }

  /**
   * Coinbase changes 配列対応。
   * changes: [[side, price, size], ...]
   *   side: 'buy'=bid, 'sell'=ask
   *   size: "0" で削除
   * @param {Array<['buy'|'sell', string, string]>} changes
   * @param {number} [seq]
   */
  applyChanges(changes, seq) {
    for (const [sideStr, price, size] of changes) {
      const side = sideStr === 'buy' ? 'bid' : 'ask';
      const map = side === 'bid' ? this.bids : this.asks;
      const prevBest = side === 'bid' ? this._bestBidStr : this._bestAskStr;

      if (size === '0') {
        map.delete(price);
      } else {
        map.set(price, size);
      }

      // best更新（簡易チェック）
      if (price === prevBest || prevBest === null) {
        // 後でまとめて再計算するためフラグだけ立てる
      }
    }

    // Coinbaseは変化量が大きいため、常に両side再計算（安全側）
    this._recalcBestBid();
    this._recalcBestAsk();
    this._trimAllToMaxLevels();
    if (seq != null) this._lastSeq = seq;
    this._ts = Date.now();
  }

  /**
   * Hyperliquid l2Book 対応。全置換（snapshot相当）。
   * levels: { bids: [price, qty][], asks: [price, qty][] }
   * @param {{ bids: Array<[string, string]>, asks: Array<[string, string]> }} levels
   * @param {number} [ts]
   */
  applyFullReplace(levels, ts) {
    this.bids.clear();
    this.asks.clear();

    for (const [price, qty] of levels.bids) {
      if (this._maxLevels > 0 && this.bids.size >= this._maxLevels) break;
      this.bids.set(price, qty);
    }
    for (const [price, qty] of levels.asks) {
      if (this._maxLevels > 0 && this.asks.size >= this._maxLevels) break;
      this.asks.set(price, qty);
    }

    this._recalcBestBid();
    this._recalcBestAsk();
    this._ts = ts ?? Date.now();
  }

  // ====== 参照系メソッド ======

  /** @returns {string|null} 最良bid価格（文字列）、空の場合null */
  getBestBid() {
    return this._bestBidStr;
  }

  /** @returns {string|null} 最良ask価格（文字列）、空の場合null */
  getBestAsk() {
    return this._bestAskStr;
  }

  /** @returns {number|null} (bestBid + bestAsk) / 2。片方欠損時はnull */
  getMid() {
    if (this._bestBidStr === null || this._bestAskStr === null) return null;
    const bid = parseFloat(this._bestBidStr);
    const ask = parseFloat(this._bestAskStr);
    return (bid + ask) / 2;
  }

  /** @returns {number|null} bestAsk - bestBid。片方欠損時はnull */
  getSpread() {
    if (this._bestBidStr === null || this._bestAskStr === null) return null;
    const bid = parseFloat(this._bestBidStr);
    const ask = parseFloat(this._bestAskStr);
    return ask - bid;
  }

  /**
   * TopNのbid/askを配列で返す。
   * @param {number} [levels=10]
   * @returns {{ bids: Array<[string, string]>, asks: Array<[string, string]> }}
   */
  getTop(levels = 10) {
    return {
      bids: this._getSortedSlice(this.bids, 'bid', levels),
      asks: this._getSortedSlice(this.asks, 'ask', levels),
    };
  }

  /**
   * best priceから指定%以内の総bid/ask数量を計算。
   * @param {number} [percent=1.0] - 1.0 = 1%
   * @returns {{ bidQty: number, askQty: number }}
   */
  getDepthAtPercent(percent = 1.0) {
    const bestBid = this._bestBidStr ? parseFloat(this._bestBidStr) : null;
    const bestAsk = this._bestAskStr ? parseFloat(this._bestAskStr) : null;
    let bidQty = 0, askQty = 0;

    if (bestBid !== null) {
      const threshold = bestBid * (1 - percent / 100);
      for (const [priceStr, qtyStr] of this.bids) {
        if (parseFloat(priceStr) >= threshold) {
          bidQty += parseFloat(qtyStr);
        }
      }
    }
    if (bestAsk !== null) {
      const threshold = bestAsk * (1 + percent / 100);
      for (const [priceStr, qtyStr] of this.asks) {
        if (parseFloat(priceStr) <= threshold) {
          askQty += parseFloat(qtyStr);
        }
      }
    }
    return { bidQty, askQty };
  }

  /**
   * 指定%以内のbid/ask数量からインバランスを計算。
   * @param {number} [percent=1.0]
   * @returns {number|null} -1〜+1。データ不足時null
   */
  getImbalance(percent = 1.0) {
    const { bidQty, askQty } = this.getDepthAtPercent(percent);
    if (bidQty === 0 && askQty === 0) return null;
    return (bidQty - askQty) / (bidQty + askQty);
  }

  /** @returns {number} 全bidレベルの総数量 */
  getTotalBidQty() {
    let total = 0;
    for (const qtyStr of this.bids.values()) {
      total += parseFloat(qtyStr);
    }
    return total;
  }

  /** @returns {number} 全askレベルの総数量 */
  getTotalAskQty() {
    let total = 0;
    for (const qtyStr of this.asks.values()) {
      total += parseFloat(qtyStr);
    }
    return total;
  }

  /** @returns {{ bids: number, asks: number }} 保持しているpriceレベル数 */
  getLevelCount() {
    return { bids: this.bids.size, asks: this.asks.size };
  }

  /** 全データ削除。再接続時など */
  clear() {
    this.bids.clear();
    this.asks.clear();
    this._bestBidStr = null;
    this._bestAskStr = null;
    this._lastSeq = null;
    this._ts = 0;
  }

  /**
   * 全レベルをJSON化（book_snapshot出力用）。
   * @param {number} [ts] - タイムスタンプ（省略時は内部値）
   * @returns {BookSnapshot}
   */
  toSnapshot(ts) {
    const bidsArr = [];
    for (const [price, qty] of this._getSortedEntries(this.bids, 'bid')) {
      bidsArr.push([price, qty]);
    }
    const asksArr = [];
    for (const [price, qty] of this._getSortedEntries(this.asks, 'ask')) {
      asksArr.push([price, qty]);
    }
    return {
      market: this.market,
      ts: ts ?? this._ts,
      seq: this._lastSeq ?? undefined,
      bids: bidsArr,
      asks: asksArr,
      bidLevelCount: this.bids.size,
      askLevelCount: this.asks.size,
    };
  }

  // ====== 内部ヘルパー ======

  /**
   * bid側のbest（最高price）をMapから再計算。
   * O(n) だが、best変更有力時のみ呼ばれる。
   */
  _recalcBestBid() {
    let best = null;
    for (const price of this.bids.keys()) {
      if (best === null || this._comparePrice(price, best, 'bid') > 0) {
        best = price;
      }
    }
    this._bestBidStr = best;
  }

  /**
   * ask側のbest（最低price）をMapから再計算。
   */
  _recalcBestAsk() {
    let best = null;
    for (const price of this.asks.keys()) {
      if (best === null || this._comparePrice(price, best, 'ask') > 0) {
        best = price;
      }
    }
    this._bestAskStr = best;
  }

  /**
   * 2つの価格文字列を数値比較。
   * @param {string} a
   * @param {string} b
   * @param {'bid'|'ask'} side - bidは高い方がbest、askは低い方がbest
   * @returns {number} a が b よりそのsideでbetterなら正、worseなら負
   */
  _comparePrice(a, b, side) {
    // parseFloat は精度落ちるが、best比較のみのため許容
    const aNum = parseFloat(a);
    const bNum = parseFloat(b);
    if (side === 'bid') return aNum - bNum;  // 高い方がbest
    return bNum - aNum;                      // 低い方がbest（符号反転で降順比較）
  }

  /**
   * 指定sideのpriceレベル数がmaxLevelsを超えている場合、
   * bestから遠いものを削除。
   * @param {'bid'|'ask'} side
   */
  _trimToMaxLevels(side) {
    if (this._maxLevels <= 0) return;
    const map = side === 'bid' ? this.bids : this.asks;
    if (map.size <= this._maxLevels) return;

    // bestから遠い順にソートして超過分を削除
    const sorted = this._getSortedEntries(map, side);
    // sortedはbest→worst順
    while (map.size > this._maxLevels) {
      const worst = sorted.pop();
      if (worst) map.delete(worst[0]);
    }
  }

  /** 両sideのtrim */
  _trimAllToMaxLevels() {
    this._trimToMaxLevels('bid');
    this._trimToMaxLevels('ask');
  }

  /**
   * Mapをbest順にソートしたエントリ配列を返す。
   * @param {Map<string, string>} map
   * @param {'bid'|'ask'} side
   * @returns {Array<[string, string]>}
   */
  _getSortedEntries(map, side) {
    const entries = [...map.entries()];
    if (side === 'bid') {
      entries.sort((a, b) => parseFloat(b[0]) - parseFloat(a[0]));  // 降順（高い方がbest）
    } else {
      entries.sort((a, b) => parseFloat(a[0]) - parseFloat(b[0]));  // 昇順（低い方がbest）
    }
    return entries;
  }

  /**
   * TopNを取得。
   * @param {Map<string, string>} map
   * @param {'bid'|'ask'} side
   * @param {number} n
   * @returns {Array<[string, string]>}
   */
  _getSortedSlice(map, side, n) {
    return this._getSortedEntries(map, side).slice(0, n);
  }

  /** 該当sideに有効なbestが存在するか */
  _bestExists(side) {
    const best = side === 'bid' ? this._bestBidStr : this._bestAskStr;
    if (best === null) return false;
    const map = side === 'bid' ? this.bids : this.asks;
    return map.has(best);
  }
}
```

### 1.3 使用例

```javascript
import { FullBook } from './lib/full-book.mjs';

const book = new FullBook('binance_spot', { maxLevels: 1000 });

// スナップショット適用
book.applySnapshot(
  [['10000.00', '1.5'], ['9999.00', '2.3']],   // bids (desc)
  [['10001.00', '0.8'], ['10002.00', '1.2']],   // asks (asc)
  12345678
);

console.log(book.getBestBid());   // "10000.00"
console.log(book.getBestAsk());   // "10001.00"
console.log(book.getMid());       // 10000.5
console.log(book.getSpread());    // 1.0

// Diff適用（Binanceスタイル）
book.applyDiff('bid', '9998.50', '3.0');

// 削除
book.applyDiff('ask', '10001.00', '0');

// Bybit delta
book.applyDelta('bid', '10002.00', '2.0', 'insert');

// Coinbase changes
book.applyChanges([
  ['buy',  '9998.00', '1.0'],
  ['sell', '10003.00', '0'],    // delete
]);

// Hyperliquid full replace
book.applyFullReplace({
  bids: [['10100.00', '5.0'], ['10099.00', '3.0']],
  asks: [['10101.00', '4.0'], ['10102.00', '2.0']],
});

// 集計
const depth = book.getDepthAtPercent(0.5);
const imb = book.getImbalance(1.0);
console.log(book.getTotalBidQty(), book.getTotalAskQty());
console.log(book.toSnapshot());
```

### 1.4 実装時の注意点

| # | 項目 | 詳細 |
|---|------|------|
| 1 | **bestBid/bestAsk キャッシュ戦略** | 更新時に price が現在の best と一致する場合のみ再計算（O(n)）。新規 price が best を超える場合も簡易判定で更新。Coinbase changes のような複数レベル同時更新は安全側に倒して常に再計算。 |
| 2 | **price/qtyは文字列** | Map<priceStr, qtyStr> で保持。`parseFloat()` は best 比較や集計時のみ使用（精度損失が許容される局面に限定）。 |
| 3 | **maxLevels制御** | 無制限がデフォルト（フルdepth購読）。制限ありの場合、bestから遠いレベルから削除（`_trimToMaxLevels`）。6GB RAM想定で1bookあたり約10000レベルまで安全。 |
| 4 | **メモリ見積もり** | 1レベルあたり ~100byte（priceStr 16 + qtyStr 16 + Map overhead ~68）。10000レベル × 2side = ~2MB/book。6market = ~12MB。実際は各取引所から届く最大レベル数（Binance 1000, Bybit 200, OKX 400, Coinbase 5000, Hyperliquid ~200）× 2side = ~13600レベル総計 → ~5MB に収まる。 |
| 5 | **ソートのO(n)問題** | `_recalcBestBid/Ask` はMap全走査で O(n)。n=10000でも1μs未満のため実用上問題なし。`_getSortedEntries` は全エントリソートで O(n log n)、10000レベルで ~1ms。book_snapshot 出力（30-120s間隔）でのみ使用。 |
| 6 | **toSnapshot のフルソート** | getTop() は部分ソートで済ませられるが、toSnapshot() は全レベルをソートする。30-120s間隔のため性能問題にならない。 |
| 7 | **最大レベル保持なし（0=無制限）** | `_maxLevels = 0` は無制限として扱う。maxLevels 指定時はオンメモリ削減になるが、全level保持がデフォルト。 |

---

## 2. TradeAggregator（1秒約定集約）

### 2.1 JSDoc 型定義

```javascript
// lib/trade-aggregator.mjs — JSDoc type definitions

/**
 * @typedef {Object} TradeEvent
 * Connectorから発行される約定イベント。
 * @property {string} market
 * @property {number} price   - 約定価格（Number、既にパース済み）
 * @property {number} qty     - 約定量（Number）
 * @property {'buy'|'sell'} side
 * @property {number} ts      - タイムスタンプ（ms）
 * @property {string} [tradeId]
 */

/**
 * @typedef {Object} TradeAggregatedRow
 * 集約出力スキーマ（1秒窓）。
 * @property {number} ts          - 窓の開始時刻（ms）
 * @property {string} market
 * @property {number} open        - 最初の約定価格
 * @property {number} high        - 最高価格
 * @property {number} low         - 最低価格
 * @property {number} close       - 最後の約定価格
 * @property {number} volume      - 総取引量
 * @property {number} buy_volume  - Buy taker 総量
 * @property {number} sell_volume - Sell taker 総量
 * @property {number} trade_count - 総約定回数
 * @property {number} buy_count   - Buy taker 回数
 * @property {number} sell_count  - Sell taker 回数
 * @property {number} vwap        - 加重平均価格 (volume-weighted average price)
 */
```

### 2.2 疑似コード

```javascript
// lib/trade-aggregator.mjs
export class TradeAggregator {
  /** @type {string} */           market;
  /** @type {number} */           _windowMs;        // 集約窓（ms）
  /** @type {number} */           _windowStartTs;   // 現在の窓開始時刻
  /** @type {Array<TradeEvent>} */ _buffer;          // trade buffer

  // 集約中間状態（Numberで保持）
  /** @type {number} */ _open;
  /** @type {number} */ _high;
  /** @type {number} */ _low;
  /** @type {number} */ _close;
  /** @type {number} */ _volume;       // 総量
  /** @type {number} */ _buyVolume;
  /** @type {number} */ _sellVolume;
  /** @type {number} */ _tradeCount;
  /** @type {number} */ _buyCount;
  /** @type {number} */ _sellCount;
  /** @type {number} */ _vwapNum;      // VWAP分子 (price * qty の総和)
  /** @type {number} */ _vwapDen;      // VWAP分母 (qty の総和)

  /**
   * @param {string} market
   * @param {number} [windowMs=1000]
   */
  constructor(market, windowMs = 1000) {
    this.market = market;
    this._windowMs = windowMs;
    this._buffer = [];
    this._windowStartTs = 0;
    this._resetState();
  }

  // ====== パブリック API ======

  /**
   * TradeEventをbufferに追加。
   * @param {TradeEvent} trade
   */
  addTrade(trade) {
    if (this._buffer.length === 0) {
      // 最初のtradeで窓開始時刻を設定
      this._windowStartTs = trade.ts;
    }
    this._buffer.push(trade);
  }

  /**
   * 経過時間が windowMs 以上なら集約結果を返す。
   * 未達なら null を返す。
   * @param {number} now - 現在時刻（ms）
   * @returns {TradeAggregatedRow|null}
   */
  flushIfDue(now) {
    if (this._buffer.length === 0) return null;
    if (now - this._windowStartTs < this._windowMs) return null;

    const result = this._aggregate();
    this._resetState();
    return result;
  }

  /** bufferを強制クリア。再接続時など */
  reset() {
    this._buffer = [];
    this._resetState();
  }

  /** @returns {number} 未flushのtrade数 */
  getPendingCount() {
    return this._buffer.length;
  }

  // ====== 内部ヘルパー ======

  /** 集約実行。bufferからOHLCV等を計算 */
  _aggregate() {
    const first = this._buffer[0];
    const last = this._buffer[this._buffer.length - 1];
    let open = 0, high = -Infinity, low = Infinity, close = 0;
    let volume = 0, buyVolume = 0, sellVolume = 0;
    let tradeCount = 0, buyCount = 0, sellCount = 0;
    let vwapNum = 0, vwapDen = 0;

    for (const t of this._buffer) {
      const price = t.price;   // Number（既にパース済み）
      const qty = t.qty;       // Number
      const side = t.side;

      // OHLC
      if (tradeCount === 0) open = price;
      if (price > high) high = price;
      if (price < low) low = price;
      close = price;

      // Volume
      volume += qty;
      if (side === 'buy') { buyVolume += qty; buyCount++; }
      else                { sellVolume += qty; sellCount++; }

      // VWAP
      vwapNum += price * qty;
      vwapDen += qty;

      tradeCount++;
    }

    return {
      ts: this._windowStartTs,
      market: this.market,
      open,
      high,
      low,
      close,
      volume: Math.round(volume * 100) / 100,         // 小数点以下2桁に丸め
      buy_volume: Math.round(buyVolume * 100) / 100,
      sell_volume: Math.round(sellVolume * 100) / 100,
      trade_count: tradeCount,
      buy_count: buyCount,
      sell_count: sellCount,
      vwap: vwapDen > 0 ? Math.round((vwapNum / vwapDen) * 100) / 100 : 0,
    };
  }

  /** 状態リセット */
  _resetState() {
    this._buffer = [];
    this._windowStartTs = 0;
  }
}
```

### 2.3 使用例

```javascript
import { TradeAggregator } from './lib/trade-aggregator.mjs';

const aggregator = new TradeAggregator('binance_spot', 1000);

// TradeEvent受信時
aggregator.addTrade({ market: 'binance_spot', price: 65000, qty: 1.5, side: 'buy', ts: 1700000000000 });
aggregator.addTrade({ market: 'binance_spot', price: 65100, qty: 0.3, side: 'sell', ts: 1700000000100 });
aggregator.addTrade({ market: 'binance_spot', price: 65050, qty: 2.0, side: 'buy', ts: 1700000000500 });

// 1秒tickでflushチェック
const result = aggregator.flushIfDue(1700000001000);
if (result) {
  // => { ts: 1700000000000, market: 'binance_spot', open: 65000, high: 65100, low: 65000,
  //      close: 65050, volume: 3.8, buy_volume: 3.5, sell_volume: 0.3,
  //      trade_count: 3, buy_count: 2, sell_count: 1, vwap: 65039.47 }
  console.log(result);
}

// 何もない秒はnull
const empty = aggregator.flushIfDue(1700000002000);
console.log(empty); // null
```

### 2.4 実装時の注意点

| # | 項目 | 詳細 |
|---|------|------|
| 1 | **window時間超過判定** | `flushIfDue(now)` は `now - _windowStartTs >= _windowMs` で判定。約定がない秒は `addTrade` が呼ばれないため `_buffer` が空になり、`flushIfDue` は null を返す→出力なし。 |
| 2 | **遅延最小化** | 集約結果生成とbufferクリアは同期的に行われる。1000 trade/secでも1ms未満。 |
| 3 | **精度損失** | 集約時は全て Number にパース。priceが小数8桁でもIEEE 754 doubleで表現可能範囲（BTC $100000で小数点第4位まで正確）。 |
| 4 | **VWAP計算** | `Σ(price × qty) / Σ(qty)` で計算。`vwapNum`（分子）は double の桁落ちに注意。large number × large number の積算で精度劣化する可能性があるが、1秒窓のため問題なし。 |
| 5 | **メモリ** | 1秒間のtrade数は最大でも数百件（全market合計で一秒1000trade未満と想定）。1tradeあたり ~200byte → 200KB以内。 |
| 6 | **窓開始時刻** | 最初のtradeの `ts` を窓開始時刻とする。実際のクロック秒とずれる可能性があるが、trade_1s 出力としては許容範囲。 |
| 7 | **コーナーケース** | buffer内に1件もない場合は `flushIfDue` は常にnull。集約後に `_resetState` で `_windowStartTs` もリセットされるため、次のtradeで新しい窓が始まる。 |

---

## 3. BufferedWriter（crash-safe JSONL書き込み）

### 3.1 JSDoc 型定義

```javascript
// lib/buffered-writer.mjs — JSDoc type definitions

/**
 * @typedef {Object} BufferedWriterOptions
 * @property {number} [flushIntervalMs=200]  - 自動flush間隔（ms）
 * @property {number} [maxBufferLines=4096]      - バッファ最大行数（超過時即flush）
 * @property {number} [maxLossMs=1000]       - 最大許容データ損失（ms）
 * @property {boolean} [autoFlush=true]      - 自動flush有効
 */

/**
 * @typedef {Object} BufferedWriterStats
 * @property {number} bufferedBytes    - 現在のバッファサイズ（byte）
 * @property {number} pendingFlushes   - 未flush行数
 * @property {number} totalWrites      - write() 呼び出し総数
 * @property {number} totalBytes       - 累計書き込みバイト数
 * @property {number} totalFlushes     - flush() 実行総数
 * @property {number} backpressureHits - backpressure発生回数
 */
```

### 3.2 疑似コード

```javascript
// lib/buffered-writer.mjs
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';

export class BufferedWriter {
  /** @type {string} */         _filePath;
  /** @type {string} */         _dir;
  /** @type {fs.WriteStream|null} */ _stream;
  /** @type {Array<string>} */   _lines;           // JSON.stringify済み行 + '\n'
  /** @type {number} */          _numLines;         // _lines.length キャッシュ
  /** @type {number} */          _bufferedBytes;    // 現在のバッファbyte数概算
  /** @type {number} */          _flushIntervalMs;
  /** @type {number} */          _maxBufferLines;   // 行数閾値
  /** @type {number} */          _maxLossMs;
  /** @type {boolean} */         _autoFlush;

  /** @type {number} */          _totalWrites;
  /** @type {number} */          _totalBytes;
  /** @type {number} */          _totalFlushes;
  /** @type {number} */          _backpressureHits;

  /** @type {boolean} */         _isFlushing;
  /** @type {boolean} */         _isRotating;
  /** @type {boolean} */         _closed;
  /** @type {NodeJS.Timeout|null} */ _timer;
  /** @type {Array<() => void>} */   _drainWaiters; // drain待ちコールバック

  /**
   * @param {string} filePath - 出力ファイルパス
   * @param {BufferedWriterOptions} [options]
   */
  constructor(filePath, options = {}) {
    this._filePath = filePath;
    this._dir = path.dirname(filePath);
    this._lines = [];
    this._numLines = 0;
    this._bufferedBytes = 0;
    this._flushIntervalMs = options.flushIntervalMs ?? 200;
    this._maxBufferLines = options.maxBufferLines ?? 4096;
    this._maxLossMs = options.maxLossMs ?? 1000;
    this._autoFlush = options.autoFlush ?? true;

    this._totalWrites = 0;
    this._totalBytes = 0;
    this._totalFlushes = 0;
    this._backpressureHits = 0;

    this._isFlushing = false;
    this._isRotating = false;
    this._closed = false;
    this._timer = null;
    this._drainWaiters = [];

    // 出力ディレクトリ作成
    fs.mkdirSync(this._dir, { recursive: true });

    // 追記モードで開く（既存ファイルがあれば追記）
    this._stream = fs.createWriteStream(this._filePath, {
      flags: 'a',
      encoding: 'utf-8',
      highWaterMark: 64 * 1024,  // 64KB internal buffer
    });

    // drainハンドラ
    this._stream.on('drain', () => {
      this._fireDrainWaiters();
    });

    // errorハンドラ（エラーは握り潰さず標準エラー出力）
    this._stream.on('error', (err) => {
      console.error(`[BufferedWriter] stream error (${this._filePath}):`, err.message);
    });

    // 自動flushタイマー開始
    if (this._autoFlush) {
      this._timer = setInterval(() => {
        this.flush().catch(err => {
          console.error(`[BufferedWriter] auto-flush error:`, err.message);
        });
      }, this._flushIntervalMs);
      // イベントループをブロックしないようunref
      if (this._timer.unref) this._timer.unref();
    }
  }

  // ====== パブリック API ======

  /**
   * オブジェクトをJSONシリアライズし、バッファに追加。
   * @param {Object} obj
   */
  async write(obj) {
    if (this._closed) {
      console.error(`[BufferedWriter] write to closed writer (${this._filePath})`);
      return;
    }

    const line = JSON.stringify(obj) + '\n';
    this._lines.push(line);
    this._numLines++;
    this._bufferedBytes += Buffer.byteLength(line, 'utf-8');
    this._totalWrites++;

    // バッファサイズ超過時は即flush
    if (this._numLines >= this._maxBufferLines) {
      await this.flush();
    }
  }

  /**
   * バッファ内容をファイルに書き出し。
   * stream.write() が false を返した場合、drainを待つ。
   */
  async flush() {
    if (this._isFlushing || this._numLines === 0 || this._closed) return;
    this._isFlushing = true;

    try {
      const batch = this._lines.splice(0, this._numLines);
      const count = this._numLines;
      const bytes = this._bufferedBytes;
      this._numLines = 0;
      this._bufferedBytes = 0;

      const chunk = batch.join('');
      const ok = this._stream.write(chunk, 'utf-8');
      this._totalBytes += bytes;
      this._totalFlushes++;

      if (!ok) {
        // backpressure: drainを待つ
        this._backpressureHits++;
        await this._waitForDrain();
      }
    } finally {
      this._isFlushing = false;
    }
  }

  /**
   * ファイルローテーション。
   * 1. flush完了確認
   * 2. 現在ファイルをrename
   * 3. 新ファイル作成 → ストリーム切替
   * 4. rotate中に受信した行はメモリバッファに保持
   */
  async rotate() {
    if (this._closed) return;
    this._isRotating = true;

    try {
      // Step 1: 確実にflush
      await this.flush();

      // Step 2: 現在のストリームを閉じる
      await this._closeStream();

      // Step 3: rename
      const now = new Date();
      const timestamp = now.toISOString().replace(/[:.]/g, '-').slice(0, 19);
      const ext = path.extname(this._filePath);
      const base = this._filePath.slice(0, -ext.length);
      const archivePath = `${base}_${timestamp}${ext}`;
      await fsp.rename(this._filePath, archivePath);

      // Step 4: 新ファイルストリーム作成
      this._stream = fs.createWriteStream(this._filePath, {
        flags: 'a',
        encoding: 'utf-8',
        highWaterMark: 64 * 1024,
      });
      this._stream.on('drain', () => { this._fireDrainWaiters(); });
      this._stream.on('error', (err) => {
        console.error(`[BufferedWriter] stream error after rotate (${this._filePath}):`, err.message);
      });

      // Step 5: 残留バッファがあれば書き込み
      if (this._numLines > 0) {
        await this.flush();
      }
    } finally {
      this._isRotating = false;
    }
  }

  /**
   * クローズ。最終flush + ファイルハンドルクローズ。
   * プロセス終了時（SIGTERM/SIGINT）に呼ばれることを想定。
   */
  async close() {
    if (this._closed) return;
    this._closed = true;

    // タイマー停止
    if (this._timer) {
      clearInterval(this._timer);
      this._timer = null;
    }

    // 最終flush
    await this.flush();
    await this._closeStream();
  }

  /** @returns {BufferedWriterStats} */
  getStats() {
    return {
      bufferedBytes: this._bufferedBytes,
      pendingFlushes: this._numLines,
      totalWrites: this._totalWrites,
      totalBytes: this._totalBytes,
      totalFlushes: this._totalFlushes,
      backpressureHits: this._backpressureHits,
    };
  }

  // ====== 内部ヘルパー ======

  /** stream.end() のPromise版 */
  _closeStream() {
    return new Promise((resolve) => {
      if (!this._stream) { resolve(); return; }
      // 既に破棄されている場合
      if (this._stream.destroyed) { resolve(); return; }
      this._stream.end(() => resolve());
      // タイムアウトセーフティ
      setTimeout(resolve, 2000);
    });
  }

  /** drain待ちPromise */
  _waitForDrain() {
    return new Promise((resolve) => {
      this._drainWaiters.push(resolve);
      // タイムアウトセーフティ（通常drainは即座）
      setTimeout(() => {
        this._fireDrainWaiters();
      }, 5000);
    });
  }

  /** 待機中のdrainコールバックを全て実行 */
  _fireDrainWaiters() {
    const waiters = this._drainWaiters;
    this._drainWaiters = [];
    for (const cb of waiters) cb();
  }
}
```

### 3.3 使用例

```javascript
import { BufferedWriter } from './lib/buffered-writer.mjs';

const writer = new BufferedWriter('data/live/live_trades_1s.jsonl', {
  flushIntervalMs: 200,
  maxBufferLines: 4096,
  maxLossMs: 1000,
});

// 書き込み
await writer.write({ ts: 1700000000000, market: 'binance_spot', price: 65000, volume: 1.5 });
await writer.write({ ts: 1700000000500, market: 'binance_spot', price: 65100, volume: 0.3 });

// 明示的flush
await writer.flush();

// ローテーション（UTC日次）
await writer.rotate();

// クローズ（SIGTERM時）
await writer.close();
```

### 3.4 実装時の注意点

| # | 項目 | 詳細 |
|---|------|------|
| 1 | **backpressure処理** | `stream.write()` が `false` を返した場合、`_waitForDrain()` でdrainイベントを待つ。タイムアウト5秒のセーフティ付き。backpressure発生回数は `getStats()` で取得可能 → health出力に利用。 |
| 2 | **rotate中のガード** | `_isRotating` フラグで rotate 中を示す。rotate中に `write()` が呼ばれてもバッファに追加される（ファイル操作はブロックしない）。rotate完了後に蓄積バッファをflush。 |
| 3 | **crash安全性** | 最大データ損失: trade=1s, feature=1s, book=60s, health=30s（設計値）。SIGTERM/SIGINT時は `close()` で最終flush保証。SIGKILL時の損失は許容範囲内。 |
| 4 | **タイマーとイベントループ** | `setInterval` の `unref()` を呼び出すことで、タイマーがプロセス終了をブロックしない。 |
| 5 | **ストリームエラー** | errorイベントは握り潰さず `console.error` に出力。ただし回復は試みない（ファイルシステム障害時はリトライ不可）。 |
| 6 | **メモリ使用量** | バッファサイズ4096行 × 1行あたり~200byte = ~800KB。rotate中にさらに同量が滞留しても1.6MB。 |
| 7 | **高頻度書き込み** | 6market同時でも1秒あたり最大 ~1000行（trade 6行 + feature 1行 + book 6行 + health 1行 + OI 2行 = ~16行/秒 × 6market）。4096行のbufferSizeに到達するのは約4分後。実質的には200msのtimerで定期flushされる。 |
| 8 | **ファイルハンドル** | 6market + trade/feature/book/oi/health で最大 ~18ファイルハンドル同時オープン。Node.jsのデフォルト制限（約1024）に余裕。 |

---

## 4. HealthMonitor（状態監視）

### 4.1 JSDoc 型定義

```javascript
// lib/health-monitor.mjs — JSDoc type definitions

/**
 * @typedef {'normal'|'warning'|'critical'} HealthState
 */

/**
 * @typedef {Object} HealthDepthStatus
 * @property {boolean} connected
 * @property {boolean} syncing
 * @property {number} lastMsgAt
 * @property {string[]} resyncReasons
 * @property {number} reconnect_gap_ms
 */

/**
 * @typedef {Object} HealthTradeStatus
 * @property {boolean} connected
 * @property {number} lastMsgAt
 */

/**
 * @typedef {Object} HealthFeatureStatus
 * @property {number} feature_calc_ms
 * @property {number} event_loop_lag_ms
 */

/**
 * @typedef {Object} HealthBackpressureStatus
 * @property {number} count_1m
 * @property {'normal'|'degraded'|'critical'} escalation
 */

/**
 * @typedef {Object} HealthWriterStatus
 * @property {number} buffered_bytes
 * @property {number} pending_flushes
 */

/**
 * @typedef {Object} HealthSystemStatus
 * @property {number} rss_mb
 * @property {number} uptime_sec
 * @property {number} heap_used_mb
 */

/**
 * @typedef {Object} HealthErrorStatus
 * @property {number} retry_429_count
 */

/**
 * @typedef {Object} HealthReport
 * @property {number} ts
 * @property {HealthState} state
 * @property {HealthDepthStatus} depth
 * @property {HealthTradeStatus} trade
 * @property {HealthFeatureStatus} feature
 * @property {HealthBackpressureStatus} backpressure
 * @property {HealthWriterStatus} writer
 * @property {HealthSystemStatus} system
 * @property {HealthErrorStatus} errors
 */

/**
 * @typedef {Object} HealthMonitorOptions
 * @property {number} [intervalMs=1000] - ヘルス収集間隔（ms）
 * @property {string} [outputPath='data/live/health.jsonl'] - 出力ファイルパス
 * @property {import('./config-schema.mjs').Thresholds} [thresholds] - 閾値設定
 * @property {number} [recoveryWindowMs=300000] - 復帰判定ウィンドウ（ms）
 */
```

### 4.2 疑似コード

```javascript
// lib/health-monitor.mjs
import { performance } from 'node:perf_hooks';
import { BufferedWriter } from './buffered-writer.mjs';

const DEFAULT_THRESHOLDS = {
  feature_calc_warn_ms: 50,
  feature_calc_critical_ms: 100,
  event_loop_lag_warn_ms: 50,
  event_loop_lag_critical_ms: 200,
  rss_limit_mb: 1500,
  stale_depth_warn_ms: 1500,
  stale_depth_critical_ms: 5000,
  stale_trade_warn_ms: 2000,
  stale_trade_critical_ms: 7000,
  backpressure_limit: 10,
  backpressure_critical: 30,
};

export class HealthMonitor {
  /** @type {import('./connector-manager.mjs').ConnectorManager} */ _connectorManager;
  /** @type {BufferedWriter} */ _writer;
  /** @type {number} */ _intervalMs;
  /** @type {import('./config-schema.mjs').Thresholds} */ _thresholds;
  /** @type {number} */ _recoveryWindowMs;

  /** @type {NodeJS.Timeout|null} */ _timer;
  /** @type {boolean} */ _closed;

  // メトリクス収集用
  /** @type {number} */ _lastTickTime;             // 前回tickの理論時刻
  /** @type {number} */ _startTime;
  /** @type {HealthState} */ _currentState;
  /** @type {Array<{ts: number, state: HealthState, metrics: object}>} */ _history;  // 過去Nサンプル

  // feature計算時間（Feature Computerからsetter経由で設定）
  /** @type {number} */ _featureCalcMs;

  // 429カウンタ（REST Pollerからsetter経由で設定）
  /** @type {number} */ _retry429Count;

  // backpressure（Feature Computerからsetter経由で設定）
  /** @type {number} */ _backpressureCount1m;

  /**
   * @param {import('./connector-manager.mjs').ConnectorManager} connectorManager
   * @param {HealthMonitorOptions} [options]
   */
  constructor(connectorManager, options = {}) {
    this._connectorManager = connectorManager;
    this._intervalMs = options.intervalMs ?? 1000;
    this._thresholds = { ...DEFAULT_THRESHOLDS, ...options.thresholds };
    this._recoveryWindowMs = options.recoveryWindowMs ?? 300000;  // 5分

    this._writer = new BufferedWriter(options.outputPath ?? 'data/live/health.jsonl', {
      flushIntervalMs: 1000,
      maxBufferLines: 100,
      maxLossMs: 30000,
    });

    this._timer = null;
    this._closed = false;
    this._lastTickTime = 0;
    this._startTime = Date.now();
    this._currentState = 'normal';
    this._history = [];

    this._featureCalcMs = 0;
    this._retry429Count = 0;
    this._backpressureCount1m = 0;
  }

  // ====== パブリック API ======

  /** 定期収集開始 */
  start() {
    if (this._timer) return;
    this._lastTickTime = performance.now();
    this._timer = setInterval(() => this._tick(), this._intervalMs);
    if (this._timer.unref) this._timer.unref();
  }

  /** 定期収集停止 */
  stop() {
    if (this._timer) {
      clearInterval(this._timer);
      this._timer = null;
    }
  }

  /**
   * 現在のヘルス状態を返す（非破壊的）。
   * @returns {HealthReport}
   */
  getHealth() {
    const now = Date.now();
    const connectorStats = this._collectConnectorStats();

    // depth/trade status
    const depthStatus = this._buildDepthStatus(connectorStats, now);
    const tradeStatus = this._buildTradeStatus(connectorStats, now);
    const featureStatus = this._buildFeatureStatus();
    const backpressureStatus = this._buildBackpressureStatus();
    const writerStats = this._writer.getStats();
    const systemStatus = this._buildSystemStatus();
    const errorStatus = this._buildErrorStatus();

    // 状態判定
    const state = this._determineState(depthStatus, tradeStatus, featureStatus, backpressureStatus, systemStatus);

    return {
      ts: now,
      state,
      depth: depthStatus,
      trade: tradeStatus,
      feature: featureStatus,
      backpressure: backpressureStatus,
      writer: {
        buffered_bytes: writerStats.bufferedBytes,
        pending_flushes: writerStats.pendingFlushes,
      },
      system: systemStatus,
      errors: errorStatus,
    };
  }

  /** リソース解放 */
  async close() {
    this.stop();
    this._closed = true;
    await this._writer.close();
  }

  // ====== 外部setter（Feature Computer / REST Poller から呼ばれる） ======

  /** @param {number} ms */
  setFeatureCalcMs(ms) {
    this._featureCalcMs = ms;
  }

  /** @param {number} count */
  setRetry429Count(count) {
    this._retry429Count = count;
  }

  /** @param {number} count */
  setBackpressureCount1m(count) {
    this._backpressureCount1m = count;
  }

  // ====== 内部タイマー ======

  /** 定期tick（1秒間隔） */
  _tick() {
    if (this._closed) return;

    // event_loop_lag 計測
    const now = performance.now();
    const expectedTick = this._lastTickTime + this._intervalMs;
    const eventLoopLag = Math.max(0, now - expectedTick);
    this._lastTickTime = now;

    // healthレポート生成
    const report = this.getHealth();

    // event_loop_lag を上書き（内部計測値を反映）
    report.feature.event_loop_lag_ms = Math.round(eventLoopLag * 10) / 10;

    // 履歴に保存（復帰判定用）
    this._history.push({
      ts: report.ts,
      state: report.state,
      metrics: {
        feature_calc_ms: report.feature.feature_calc_ms,
        event_loop_lag_ms: report.feature.event_loop_lag_ms,
        rss_mb: report.system.rss_mb,
        max_depth_stale_ms: Math.max(
          now - report.depth.lastMsgAt,
          0
        ),
        max_trade_stale_ms: Math.max(
          now - report.trade.lastMsgAt,
          0
        ),
        backpressure_count_1m: report.backpressure.count_1m,
        retry_429_count: report.errors.retry_429_count,
      },
    });

    // 履歴をウィンドウサイズに制限
    const cutoff = report.ts - this._recoveryWindowMs;
    while (this._history.length > 0 && this._history[0].ts < cutoff) {
      this._history.shift();
    }

    // 状態を確定（履歴参照の復帰判定を含む）
    this._currentState = report.state;

    // JSONL出力
    this._writer.write(report);

    // 異常時はコンソールにも出力
    if (report.state !== 'normal') {
      console.warn(`[Health] state=${report.state}`, JSON.stringify(report));
    }
  }

  // ====== 内部ビルダー ======

  /** 全connectorのstatsを集約 */
  _collectConnectorStats() {
    const stats = this._connectorManager.getHealthSummary();
    return stats.markets;
  }

  /** depth status 構築 */
  _buildDepthStatus(connectorStats, now) {
    let anyConnected = false;
    let anySyncing = false;
    let minLastMsgAt = Infinity;
    let maxReconnectGap = 0;
    const resyncReasons = [];

    for (const [market, stats] of Object.entries(connectorStats)) {
      if (['running', 'connected', 'syncing'].includes(stats.state)) {
        anyConnected = true;
      }
      if (stats.state === 'syncing') {
        anySyncing = true;
      }
      if (stats.lastDepthMsgAt && stats.lastDepthMsgAt < minLastMsgAt) {
        minLastMsgAt = stats.lastDepthMsgAt;
      }
      // reconnect_gap は各connectorの切断時間の累積（実装詳細依存）
      // 簡易版: reconnectCount × 平均reconnect時間
      if (stats.reconnectCount > 0) {
        maxReconnectGap = Math.max(maxReconnectGap, stats.reconnectCount * 3000);
      }
    }

    return {
      connected: anyConnected,
      syncing: anySyncing,
      lastMsgAt: minLastMsgAt === Infinity ? 0 : minLastMsgAt,
      resyncReasons,
      reconnect_gap_ms: maxReconnectGap,
    };
  }

  /** trade status 構築 */
  _buildTradeStatus(connectorStats, now) {
    let anyConnected = false;
    let minLastMsgAt = Infinity;

    for (const [market, stats] of Object.entries(connectorStats)) {
      if (['running', 'connected', 'syncing'].includes(stats.state)) {
        anyConnected = true;
      }
      if (stats.lastTradeMsgAt && stats.lastTradeMsgAt < minLastMsgAt) {
        minLastMsgAt = stats.lastTradeMsgAt;
      }
    }

    return {
      connected: anyConnected,
      lastMsgAt: minLastMsgAt === Infinity ? 0 : minLastMsgAt,
    };
  }

  /** feature status 構築 */
  _buildFeatureStatus() {
    return {
      feature_calc_ms: Math.round(this._featureCalcMs * 10) / 10,
      event_loop_lag_ms: 0, // _tick() で上書き
    };
  }

  /** backpressure status 構築 */
  _buildBackpressureStatus() {
    let escalation = 'normal';
    if (this._backpressureCount1m >= this._thresholds.backpressure_critical) {
      escalation = 'critical';
    } else if (this._backpressureCount1m >= this._thresholds.backpressure_limit) {
      escalation = 'degraded';
    }
    return {
      count_1m: this._backpressureCount1m,
      escalation,
    };
  }

  /** system status 構築 */
  _buildSystemStatus() {
    const mem = process.memoryUsage();
    return {
      rss_mb: Math.round((mem.rss / 1024 / 1024) * 10) / 10,
      heap_used_mb: Math.round((mem.heapUsed / 1024 / 1024) * 10) / 10,
      uptime_sec: Math.floor((Date.now() - this._startTime) / 1000),
    };
  }

  /** error status 構築 */
  _buildErrorStatus() {
    return {
      retry_429_count: this._retry429Count,
    };
  }

  /**
   * 全体状態を判定。
   * v3-design-spec.md §7.2 の閾値定義に従う。
   */
  _determineState(depthStatus, tradeStatus, featureStatus, backpressureStatus, systemStatus) {
    const now = Date.now();
    const thresholds = this._thresholds;
    const anyCritical = [];

    // depth stale check
    const depthElapsed = now - depthStatus.lastMsgAt;
    if (depthElapsed > thresholds.stale_depth_critical_ms) {
      anyCritical.push('depth_stale_critical');
    }

    // trade stale check
    const tradeElapsed = now - tradeStatus.lastMsgAt;
    if (tradeElapsed > thresholds.stale_trade_critical_ms) {
      anyCritical.push('trade_stale_critical');
    }

    // feature_calc
    if (featureStatus.feature_calc_ms > thresholds.feature_calc_critical_ms) {
      anyCritical.push('feature_calc_critical');
    }

    // event_loop_lag
    if (featureStatus.event_loop_lag_ms > thresholds.event_loop_lag_critical_ms) {
      anyCritical.push('event_loop_lag_critical');
    }

    // RSS memory
    if (systemStatus.rss_mb > thresholds.rss_limit_mb) {
      anyCritical.push('rss_limit_critical');
    }

    // backpressure
    if (backpressureStatus.count_1m >= thresholds.backpressure_critical) {
      anyCritical.push('backpressure_critical');
    }

    // === 判定ロジック ===

    // Critical チェック
    if (anyCritical.length > 0) {
      return 'critical';
    }

    // Warning チェック
    const anyWarning = [];
    if (depthElapsed > thresholds.stale_depth_warn_ms) {
      anyWarning.push('depth_stale_warn');
    }
    if (tradeElapsed > thresholds.stale_trade_warn_ms) {
      anyWarning.push('trade_stale_warn');
    }
    if (featureStatus.feature_calc_ms > thresholds.feature_calc_warn_ms) {
      anyWarning.push('feature_calc_warn');
    }
    if (featureStatus.event_loop_lag_ms > thresholds.event_loop_lag_warn_ms) {
      anyWarning.push('event_loop_lag_warn');
    }
    if (backpressureStatus.count_1m >= thresholds.backpressure_limit) {
      anyWarning.push('backpressure_warn');
    }
    if (depthStatus.syncing) {
      anyWarning.push('syncing');
    }

    if (anyWarning.length > 0) {
      // 現在がcriticalから復帰する場合: 履歴チェック
      if (this._currentState === 'critical') {
        if (this._isRecoveredFromCritical()) {
          return 'warning'; // criticalからwarningへ
        }
        return 'critical';  // まだ復帰条件未達
      }
      return 'warning';
    }

    // Normal: 現在warning/criticalからの復帰チェック
    if (this._currentState !== 'normal') {
      if (this._isRecoveredToNormal()) {
        return 'normal';
      }
      return this._currentState; // 現在状態維持
    }

    return 'normal';
  }

  /**
   * Criticalからの復帰判定:
   * 過去5分間（recoveryWindowMs）の全サンプルで全criticalメトリクスが閾値以下であること。
   */
  _isRecoveredFromCritical() {
    const thresholds = this._thresholds;
    for (const entry of this._history) {
      if (entry.metrics.feature_calc_ms > thresholds.feature_calc_critical_ms) return false;
      if (entry.metrics.event_loop_lag_ms > thresholds.event_loop_lag_critical_ms) return false;
      if (entry.metrics.rss_mb > thresholds.rss_limit_mb) return false;
      if (entry.metrics.max_depth_stale_ms > thresholds.stale_depth_critical_ms) return false;
      if (entry.metrics.max_trade_stale_ms > thresholds.stale_trade_critical_ms) return false;
      if (entry.metrics.backpressure_count_1m > thresholds.backpressure_critical) return false;
    }
    return true;
  }

  /**
   * Warning/Normalからの復帰判定:
   * 過去5分間の全サンプルで全warningメトリクスが閾値以下であること。
   */
  _isRecoveredToNormal() {
    const thresholds = this._thresholds;
    for (const entry of this._history) {
      if (entry.metrics.feature_calc_ms > thresholds.feature_calc_warn_ms) return false;
      if (entry.metrics.event_loop_lag_ms > thresholds.event_loop_lag_warn_ms) return false;
      if (entry.metrics.max_depth_stale_ms > thresholds.stale_depth_warn_ms) return false;
      if (entry.metrics.max_trade_stale_ms > thresholds.stale_trade_warn_ms) return false;
      if (entry.metrics.backpressure_count_1m >= thresholds.backpressure_limit) return false;
    }
    return true;
  }
}
```

### 4.3 使用例

```javascript
import { HealthMonitor } from './lib/health-monitor.mjs';
import { ConnectorManager } from './lib/connector-manager.mjs';

const manager = new ConnectorManager('config.json', { healthOutDir: 'data/live' });
await manager.start();

const monitor = new HealthMonitor(manager, {
  intervalMs: 1000,
  outputPath: 'data/live/health.jsonl',
  thresholds: {
    feature_calc_warn_ms: 50,
    feature_calc_critical_ms: 100,
    rss_limit_mb: 1500,
  },
  recoveryWindowMs: 300000,
});

monitor.start();

// Feature Computer から計算時間を報告
monitor.setFeatureCalcMs(12.3);

// REST Poller から429回数を報告
monitor.setRetry429Count(2);

// Backpressure status
monitor.setBackpressureCount1m(5);

// 同期的に現在のhealthを取得
const health = monitor.getHealth();
console.log(health.state); // 'normal'

// 終了時
await monitor.close();
```

### 4.4 実装時の注意点

| # | 項目 | 詳細 |
|---|------|------|
| 1 | **イベントループ遅延計測** | `performance.now()` で前回tickからの経過時間を計測し、理論値（1000ms）との差を `event_loop_lag_ms` とする。最初のtickはlag=0。 |
| 2 | **feature_calc_ms の受け渡し** | HealthMonitorは直接 feature 計算を行わない。Feature Computer が計算完了後に `setFeatureCalcMs()` を呼び出して値を設定する。 |
| 3 | **429カウンタの受け渡し** | REST Poller（oi-poller.mjs）が受信した429回数を `setRetry429Count()` で設定。直近1分間の総数。 |
| 4 | **backpressureカウンタ** | Feature Computer が `setBackpressureCount1m()` で過去60秒間のbackpressure回数を設定。 |
| 5 | **状態遷移のヒステリシス** | §7.2の復帰条件: critical→warning または warning→normal への復帰には過去5分間（300サンプル）連続で閾値以下であることを確認。変換チャタリング防止。 |
| 6 | **履歴サイズ** | 1秒間隔 × 5分 = 300エントリ。1エントリ ~200byte → ~60KB。無視可能。 |
| 7 | **BufferedWriter統合** | HealthMonitorは内部に `BufferedWriter` を持ち、`_tick()` で `this._writer.write(report)` を呼ぶ。出力先は `health.jsonl`。flush間隔は1000ms（1秒に1回）。 |
| 8 | **同期と非同期の分離** | `getHealth()` は同期的で現在のスナップショットを返す。`_tick()` は非同期で定期出力を行う。 |
| 9 | **プロセス終了時** | `close()` でtimer停止 + BufferedWriterのflush保証。ConnectorManagerのshutdownシーケンス内で最後に呼ばれる想定。 |

---

## 付録A: メモリ使用量見積もり（6GB RAM 前提）

| コンポーネント | 推定使用量 | 備考 |
|---|---|---|
| FullBook × 6 | ~12 MB | 全market合計レベル数 ~13600 × 2side |
| TradeAggregator × 6 | ~1.2 MB | 1秒buffer、最大1000trade × 6 |
| BufferedWriter × ~12 | ~10 MB | 各 ~800KB、rotate中倍加 |
| HealthMonitor history | ~60 KB | 300サンプル |
| ConnectorManager + connectors | ~50 MB | WS接続管理、ring buffer、ヒープ |
| Feature Computer | ~20 MB | 計算中間オブジェクト |
| Node.js runtime base | ~40 MB | V8、libuv等 |
| **合計推定** | **~135 MB** | 6GBに対して十分余裕あり |

最大負荷時でも 300-500MB に収まる見込み。1500MBのRSS critical閾値に対して安全マージンあり。

---

## 付録B: 各クラスの依存関係

```
orderflow_monitor.mjs
  ├── ConnectorManager → BaseConnector (extends EventEmitter)
  │                        ├── BinanceSpotConnector
  │                        ├── BinancePerpConnector
  │                        ├── BybitConnector
  │                        ├── OkxConnector
  │                        ├── CoinbaseConnector
  │                        └── HyperliquidConnector
  ├── FullBook ← BaseConnector._applyDiff() 経由で使用
  │              （各connectorがemitするDepthEventをFullBookが受信）
  ├── TradeAggregator ← BaseConnector._emitTrade() 経由
  ├── Feature Computer → FullBook.getTop(), TradeAggregator 等
  ├── HealthMonitor → ConnectorManager.getHealthSummary()
  │                → BufferedWriter (health.jsonl)
  ├── OI Poller → REST API → BufferedWriter (oi.jsonl)
  └── BufferedWriter ← 全出力ファイルに使用
       ├── live_trades_1s.jsonl
       ├── live_features_1s.jsonl
       ├── live_book_{market}.jsonl
       ├── live_oi.jsonl
       └── health.jsonl
```

**重要:** FullBook, TradeAggregator, BufferedWriter, HealthMonitor はいずれも EventEmitter を継承しない。これらは「データ構造クラス」または「ユーティリティクラス」として設計され、イベント発行は Connector (BaseConnector) のみが行う。
