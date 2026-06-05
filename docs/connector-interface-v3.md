# Connector Interface Design — btc-receiver v3.00

> **Status:** Design Document  
> **Date:** 2026-06-05  
> **Target:** 5 exchanges, 6 markets, modular connector architecture  
> **Runtime:** Node.js ESM + `ws` library, Termux (Android 6GB RAM)

---

## Table of Contents

1. [Event Type Definitions (JSDoc)](#1-event-type-definitions-jsdoc)
2. [BaseConnector Class](#2-baseconnector-class)
3. [Exchange Connector Differences](#3-exchange-connector-differences)
4. [ConnectorManager](#4-connectormanager)
5. [Config Integration](#5-config-integration)
6. [Implementation Checklist](#6-implementation-checklist)

---

## 1. Event Type Definitions (JSDoc)

These types are shared across all connectors. Define in `lib/events.mjs` and import everywhere.

```javascript
// lib/events.mjs

/**
 * @typedef {Object} DepthEvent
 * Emitted by connectors when orderbook data arrives.
 * @property {string} market       - Canonical market name, e.g. 'binance_spot', 'bybit_perp'
 * @property {'snapshot'|'update'|'delete'} type - Update kind.
 *   'snapshot': complete book replacement (used in init sync, Hyperliquid always)
 *   'update':   incremental diff (price-level upsert, qty=0 means delete for Binance/Bybit)
 *   'delete':   explicit price-level removal (Bybit delta type='delete', OKX qty=0)
 * @property {Array<[string, string]>} bids - Array of [priceString, qtyString] pairs.
 *   Prices and quantities are string-encoded to preserve precision.
 * @property {Array<[string, string]>} asks - Same format as bids.
 * @property {number} ts - Event timestamp in milliseconds (exchange ts or local arrival if unavailable).
 * @property {number} [seq] - Exchange sequence number, if available, for ordering/validation.
 */

/**
 * @typedef {Object} TradeEvent
 * Emitted by connectors when a trade arrives.
 * @property {string} market  - Canonical market name.
 * @property {number} price   - Trade price as number (parsed from string).
 * @property {number} qty     - Trade quantity as number.
 * @property {'buy'|'sell'} side - Taker side.
 * @property {number} ts      - Trade timestamp in milliseconds.
 * @property {string} [tradeId] - Exchange trade ID, if available.
 */

/**
 * @typedef {'init'|'connecting'|'connected'|'syncing'|'running'|'reconnecting'|'error'} ConnectorState
 */

/**
 * @typedef {Function} StateChangeCallback
 * @param {ConnectorState} from
 * @param {ConnectorState} to
 */

/**
 * @typedef {Object} ConnectorStats
 * @property {ConnectorState} state
 * @property {number} connectedAt       - Timestamp of last successful connect
 * @property {number} lastDepthMsgAt    - Timestamp of last depth message received
 * @property {number} lastTradeMsgAt    - Timestamp of last trade message received
 * @property {number} depthMsgCount     - Total depth messages received since connect
 * @property {number} tradeMsgCount     - Total trade messages received since connect
 * @property {number} reconnectCount    - Total reconnect attempts
 * @property {number} resyncCount       - Total full resyncs performed
 * @property {number} lastSeq           - Last known sequence number
 */

export const EVENTS = {
  DEPTH: 'depth',
  TRADE: 'trade',
  ERROR: 'error',
  STATE_CHANGE: 'stateChange',
  HEALTH: 'health',
};
```

---

## 2. BaseConnector Class

### 2.1 Pseudo-code

```javascript
// lib/base-connector.mjs
import { EventEmitter } from 'node:events';
import WebSocket from 'ws';

const RECONNECT_BASE_MS = 1000;      // 1 second initial backoff
const RECONNECT_MAX_MS  = 30000;     // 30 seconds cap
const MAX_RECONNECT_ATTEMPTS = 30;    // max reconnects before giving up
const STALE_MSG_THRESHOLD_MS = 30000; // 30s no message → reconnect
const RING_BUF_MAX = 65536;           // 64K entries for init sync diff buffer

export class BaseConnector extends EventEmitter {
  /**
   * @param {import('./config-schema.mjs').MarketConfig} config
   * @param {Object} options
   * @param {string} options.market  - Canonical market name
   * @param {string} options.wsUrl   - WebSocket endpoint URL
   * @param {string} options.restUrl - REST snapshot URL (override by subclass)
   */
  constructor(config, { market, wsUrl, restUrl }) {
    super();
    this.config = config;
    this.market = market;
    this.wsUrl = wsUrl;
    this.restUrl = restUrl;

    // --- Internal state machine ---
    this._state = 'init';
    this._ws = null;
    this._reconnectAttempt = 0;
    this._reconnectTimer = null;
    this._staleTimer = null;
    this._isShuttingDown = false;

    // --- Ring buffer for init sync ---
    this._ringBuf = [];
    this._ringBufPos = 0;

    // --- Heartbeat ---
    this._lastMsgAt = 0;

    // --- Stats ---
    this._stats = {
      state: 'init',
      connectedAt: 0,
      lastDepthMsgAt: 0,
      lastTradeMsgAt: 0,
      depthMsgCount: 0,
      tradeMsgCount: 0,
      reconnectCount: 0,
      resyncCount: 0,
      lastSeq: 0,
    };
  }

  // ------ Public API ------

  /** Connect to WebSocket. Returns Promise that resolves on 'connected' or rejects on failure. */
  connect() {
    this._setState('connecting');
    return new Promise((resolve, reject) => {
      this._ws = new WebSocket(this.wsUrl, { perMessageDeflate: false });

      this._ws.on('open', () => {
        this._reconnectAttempt = 0;
        this._stats.connectedAt = Date.now();
        this._lastMsgAt = Date.now();
        this._setState('connected');
        this._startStaleTimer();
        this._onOpen();  // hook for subclass (e.g. subscribe)
        resolve();
      });

      this._ws.on('message', (raw) => {
        this._lastMsgAt = Date.now();
        // Subclass hook for non-JSON messages (OKX "ping" string, etc.)
        if (this._preprocessRaw(raw)) return;
        try {
          const data = JSON.parse(raw.toString());
          this._onMessage(data);  // dispatch to subclass
        } catch (err) {
          this.emit('error', { market: this.market, message: `parse error: ${err.message}`, raw: raw.toString() });
        }
      });

      this._ws.on('close', (code, reason) => {
        this._setState('reconnecting');
        this._scheduleReconnect();
      });

      this._ws.on('error', (err) => {
        this.emit('error', { market: this.market, message: err.message });
        if (this._ws.readyState !== WebSocket.OPEN && this._ws.readyState !== WebSocket.CONNECTING) {
          this._setState('reconnecting');
          this._scheduleReconnect();
        }
      });
    });
  }

  /** Gracefully disconnect. Clears all timers, closes WS, resets state. */
  disconnect() {
    this._isShuttingDown = true;
    this._clearTimers();
    if (this._ws) {
      this._ws.close(1000, 'shutdown');
      this._ws = null;
    }
    this._setState('init');
  }

  /**
   * Subscribe to depth and trade channels.
   * Subclasses MUST override this to send exchange-specific subscribe frames.
   * Called by _onOpen() after WS connection is established.
   * @param {string} [depthChannel] - Channel name for depth (if relevant)
   * @param {string} [tradeChannel] - Channel name for trades (if relevant)
   */
  subscribe(depthChannel, tradeChannel) {
    throw new Error(`${this.market}: subscribe() must be overridden`);
  }

  /** @returns {ConnectorState} current state */
  getState() {
    return this._state;
  }

  /** @returns {ConnectorStats} snapshot of current stats */
  getStats() {
    return { ...this._stats, state: this._state };
  }

  // ------ Internal helpers ------

  /** Override to send subscribe frames after WS open */
  _onOpen() {
    this.subscribe();
  }

  /**
   * Override to handle incoming JSON messages.
   * Should route to _handleDepth(data) / _handleTrade(data) / _handlePing(data).
   */
  _onMessage(data) {
    throw new Error(`${this.market}: _onMessage() must be overridden`);
  }

  /** Common init-sync protocol (section 3.6). Subclass provides _validateSync(). */
  async _syncBook() {
    this._setState('syncing');
    this._ringBuf = [];
    this._ringBufPos = 0;

    // Step 1: diff streaming already active (messages buffered in ring)
    // Step 2: fetch REST snapshot
    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        const snapshot = await this._fetchSnapshot();
        // Step 3: validate consistency
        const valid = this._validateSync(snapshot);
        if (valid) {
          // Step 4: apply buffered diffs, enter running
          this._applyRingBuf(snapshot);
          this._setState('running');
          this._ringBuf = [];
          return;
        }
        // Step 5: retry
      } catch (err) {
        this.emit('error', { market: this.market, message: `sync attempt ${attempt} failed: ${err.message}` });
      }
    }
    // 3 failures → force running with last snapshot
    this._setState('running');
    this.emit('error', { market: this.market, message: 'init sync failed after 3 retries, forcing running' });
  }

  /** Subclass must return snapshot data from REST API */
  async _fetchSnapshot() {
    throw new Error(`${this.market}: _fetchSnapshot() must be overridden`);
  }

  /**
   * Subclass must validate consistency between buffered diffs and snapshot.
   * @param {Object} snapshot - Raw snapshot data from REST
   * @returns {boolean} true if consistent
   */
  _validateSync(snapshot) {
    throw new Error(`${this.market}: _validateSync() must be overridden`);
  }

  /** Apply ring-buffered messages after snapshot (overridable) */
  _applyRingBuf(snapshot) {
    // Default: apply all buffered messages in order
    for (const msg of this._ringBuf) {
      this._applyDiff(msg);
    }
  }

  /** Apply a single diff message to local book (subclass responsibility) */
  _applyDiff(msg) {
    throw new Error(`${this.market}: _applyDiff() must be overridden`);
  }

  /** Push incoming message to ring buffer during sync */
  _bufferMsg(msg) {
    if (this._ringBuf.length < RING_BUF_MAX) {
      this._ringBuf.push(msg);
    } else {
      this._ringBuf[this._ringBufPos % RING_BUF_MAX] = msg;
      this._ringBufPos++;
    }
  }

  /** Emit standardized DepthEvent */
  _emitDepth(type, bids, asks, ts, seq) {
    this._stats.lastDepthMsgAt = Date.now();
    this._stats.depthMsgCount++;
    this.emit('depth', { market: this.market, type, bids, asks, ts, seq });
  }

  /** Emit standardized TradeEvent */
  _emitTrade(price, qty, side, ts, tradeId) {
    this._stats.lastTradeMsgAt = Date.now();
    this._stats.tradeMsgCount++;
    this.emit('trade', { market: this.market, price, qty, side, ts, tradeId });
  }

  // ------ State machine ------

  _setState(newState) {
    const old = this._state;
    this._state = newState;
    this.emit('stateChange', old, newState);
  }

  // ------ Reconnect logic (exponential backoff + jitter) ------

  _scheduleReconnect() {
    if (this._isShuttingDown) return;
    // Max reconnect attempts reached → permanent error
    if (this._reconnectAttempt >= MAX_RECONNECT_ATTEMPTS) {
      this._setState('error');
      this.emit('error', { market: this.market, message: `reconnect failed after ${MAX_RECONNECT_ATTEMPTS} attempts` });
      return;
    }
    this._clearTimers();
    this._stats.reconnectCount++;
    this._setState('reconnecting');

    const delay = this._backoffDelay();
    this._reconnectTimer = setTimeout(() => {
      this._startReconnect();
    }, delay);
  }

  _backoffDelay() {
    this._reconnectAttempt++;
    const base = Math.min(
      RECONNECT_BASE_MS * Math.pow(2, this._reconnectAttempt - 1),
      RECONNECT_MAX_MS
    );
    const jitter = Math.random() * 1000;  // 0–1000ms jitter
    return Math.round(base + jitter);
  }

  async _startReconnect() {
    if (this._isShuttingDown) return;
    // Full book discard before reconnect
    this._resetBook();
    try {
      await this.connect();
      // After connected, _onOpen → subscribe → _syncBook
      await this._syncBook();
    } catch (err) {
      this.emit('error', { market: this.market, message: `reconnect failed: ${err.message}` });
      this._scheduleReconnect();
    }
  }

  /** Subclass hook to handle non-JSON messages (OKX "ping" string, etc.). Return true if handled. */
  _preprocessRaw(raw) {
    return false;
  }

  /** Subclass must clear all local book data */
  _resetBook() {
    throw new Error(`${this.market}: _resetBook() must be overridden`);
  }

  // ------ Heartbeat / stale detection ------

  _startStaleTimer() {
    this._clearStaleTimer();
    this._staleTimer = setInterval(() => {
      if (this._state === 'running' || this._state === 'connected' || this._state === 'syncing') {
        const elapsed = Date.now() - this._lastMsgAt;
        if (elapsed > STALE_MSG_THRESHOLD_MS) {
          this.emit('error', { market: this.market, message: `no message for ${elapsed}ms, reconnecting` });
          this._scheduleReconnect();
        }
      }
    }, 5000); // check every 5s
  }

  _clearStaleTimer() {
    if (this._staleTimer) {
      clearInterval(this._staleTimer);
      this._staleTimer = null;
    }
  }

  _clearTimers() {
    this._clearStaleTimer();
    if (this._reconnectTimer) {
      clearTimeout(this._reconnectTimer);
      this._reconnectTimer = null;
    }
  }

  /** Subclass can override for exchange-specific ping frames (e.g. OKX sends "ping") */
  _handlePing(data) {
    // default: no-op. Override if exchange sends ping frames.
  }
}
```

### 2.2 State Machine Diagram

```
                   ┌──────────┐
        connect()  │          │
    ┌─────────────→│   init   │←──────────┐
    │              │          │           │
    │              └─────┬────┘           │
    │                    │                │
    │                    ↓                │
    │              ┌──────────┐           │
    │              │connecting│           │
    │              └─────┬────┘           │
    │                    │                │
    │               WS open               │
    │                    │                │
    │                    ↓                │
    │              ┌──────────┐           │
    │              │connected │           │
    │              └─────┬────┘           │
    │                    │                │
    │               subscribe()           │
    │                    │                │
    │                    ↓                │
    │              ┌──────────┐           │
    │              │ syncing  │───────────┤
    │              └─────┬────┘  sync fail│
    │                    │                │
    │              sync ok                │
    │                    │                │
    │                    ↓                │
    │              ┌──────────┐           │
    │              │ running  │───────────┤
    │              └──────────┘  WS close │
    │                    │     /error     │
    │                    │                │
    │              WS close/error         │
    │                    │                │
    │                    ↓                │
    │              ┌──────────────┐       │
    │              │ reconnecting │───────┘
    │              └──────┬───────┘
    │                     │
    │                ┌────┴────┐
    │                │         │
    │            success    max retries
    │                │         │
    └────────────────┘         ↓
                          ┌───────┐
                          │ error │
                          └───────┘
```

---

## 3. Exchange Connector Differences

### 3.1 Binance Spot + Perp

```javascript
// lib/binance-connector.mjs
import { BaseConnector } from './base-connector.mjs';

export class BinanceSpotConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'binance_spot',
      wsUrl: 'wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@depth@100ms',
      restUrl: 'https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000',
    });
  }

  subscribe() {
    // Combined stream: already subscribed via URL param. No subscribe frame needed.
    // For Perp (separate WS), send subscribe frame on _onOpen:
    // this._ws.send(JSON.stringify({ method: "SUBSCRIBE", params: ["btcusdt@depth@100ms", "btcusdt@aggTrade"], id: 1 }));
  }

  _onMessage(data) {
    // Spot combined: data.stream contains stream name, data.data contains event.
    // Perp: direct event object.
    const event = data.data || data;
    if (event.e === 'depthUpdate') this._handleDepth(event);
    else if (event.e === 'trade' || event.e === 'aggTrade') this._handleTrade(event);
  }

  _handleDepth(event) {
    // U = first updateId, u = last updateId, pu = previous last updateId
    // Validate: U <= lastUpdateId + 1 <= u
    if (this._state === 'syncing') { this._bufferMsg(event); return; }
    // Convert to DepthEvent and emit
    const bids = event.b.map(([p, q]) => [p, q]);
    const asks = event.a.map(([p, q]) => [p, q]);
    this._emitDepth('update', bids, asks, event.E, event.u);
  }

  _handleTrade(event) {
    this._emitTrade(
      parseFloat(event.p),
      parseFloat(event.q),
      event.m ? 'sell' : 'buy',  // m = isBuyerMaker
      event.T,
      event.t
    );
  }

  _fetchSnapshot() {
    const res = await fetch(this.restUrl, { headers: { 'User-Agent': 'btc-receiver/v3.00' } });
    return res.json();
  }

  _validateSync(snapshot) {
    // Binance: U <= lastUpdateId + 1 <= u
    const lastUpdateId = snapshot.lastUpdateId;
    for (const msg of this._ringBuf) {
      const U = msg.U, u = msg.u;
      if (!(U <= lastUpdateId + 1 && lastUpdateId + 1 <= u)) return false;
    }
    return true;
  }
}
```

**Key differences:**
- Spot uses combined stream URL (`/stream?streams=...`), no subscribe frame needed
- Perp uses separate WS (`/ws`), sends JSON-RPC subscribe on connect
- Both use `depthUpdate` event with `U/u/pu` for sequence validation
- Trade: Spot uses `e: "trade"`, Perp uses `e: "aggTrade"` with `p/q/T/m/t` fields
- REST snapshot endpoints differ: `/api/v3/depth` (spot) vs `/fapi/v1/depth` (perp)

---

### 3.2 Bybit

```javascript
// lib/bybit-connector.mjs
import { BaseConnector } from './base-connector.mjs';

export class BybitConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'bybit_perp',
      wsUrl: 'wss://stream.bybit.com/v5/public/linear',
      restUrl: 'https://api.bybit.com/v5/market/orderbook?category=linear&symbol=BTCUSDT&limit=200',
    });
  }

  subscribe() {
    this._ws.send(JSON.stringify({
      op: 'subscribe',
      args: ['publicTrade.BTCUSDT', 'orderbook.200.100ms.BTCUSDT'],
    }));
  }

  _onMessage(data) {
    if (data.op === 'pong') return;  // heartbeat response
    if (data.type === 'snapshot' || data.type === 'delta') this._handleDepth(data);
    else if (data.topic === 'publicTrade.BTCUSDT') this._handleTrade(data);
  }

  _handleDepth(data) {
    if (data.type === 'snapshot') {
      // Full replace
      this._emitDepth('snapshot', data.data.b, data.data.a, data.ts, data.data.seq);
    } else if (data.type === 'delta') {
      // Check seq continuity
      if (this._state === 'syncing') { this._bufferMsg(data); return; }
      // Convert: update/insert → 'update', delete → 'delete'
      const bids = data.data.b.map(([p, q]) => [p, q]);
      const asks = data.data.a.map(([p, q]) => [p, q]);
      // Note: Bybit delta has separate update/delete/insert per level
      // Simplified: emit both arrays with type='update' (qty=0 means delete)
      this._emitDepth('update', bids, asks, data.ts, data.data.seq);
    }
  }

  _validateSync(snapshot) {
    // seq (delta[0]) == snapshot.seq + 1
    const snapSeq = snapshot.data?.seq || snapshot.seq;
    if (this._ringBuf.length === 0) return true;
    return this._ringBuf[0].data?.seq === snapSeq + 1;
  }
}
```

**Key differences:**
- V5 WebSocket: `op: "subscribe"` with array `args`
- Depth messages have `type: "snapshot"` (full replace) or `type: "delta"` (with `update/delete/insert` per level)
- Sequence validation: delta seq must follow snapshot seq consecutively
- REST snapshot: 200 levels from V5 market orderbook endpoint

---

### 3.3 OKX

```javascript
// lib/okx-connector.mjs
import { BaseConnector } from './base-connector.mjs';

export class OkxConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'okx_perp',
      wsUrl: 'wss://ws.okx.com:8443/ws/v5/public',
      restUrl: 'https://www.okx.com/api/v5/market/books?instId=BTC-USDT-SWAP&sz=400',
    });
  }

  subscribe() {
    this._ws.send(JSON.stringify({
      op: 'subscribe',
      args: [
        { channel: 'trades', instId: 'BTC-USDT-SWAP' },
        { channel: 'books', instId: 'BTC-USDT-SWAP' },
      ],
    }));
  }

  // OKX sends raw "ping" string (not JSON) — intercept before JSON.parse
  _preprocessRaw(raw) {
    const str = raw.toString();
    if (str === 'ping') {
      this._ws.send('pong');
      return true;
    }
    return false;
  }

  _onMessage(data) {
    if (data.event === 'subscribe') return; // subscription confirmation
    if (data.arg?.channel === 'books') this._handleDepth(data);
    else if (data.arg?.channel === 'trades') this._handleTrade(data);
  }

  _handleDepth(data) {
    if (data.action === 'snapshot') {
      this._emitDepth('snapshot',
        data.data[0].bids.map(l => [l[0], l[1]]),
        data.data[0].asks.map(l => [l[0], l[1]]),
        data.data[0].ts, data.data[0].seqId
      );
    } else if (data.action === 'update') {
      if (this._state === 'syncing') { this._bufferMsg(data); return; }
      this._emitDepth('update',
        data.data[0].bids.map(l => [l[0], l[1]]),
        data.data[0].asks.map(l => [l[0], l[1]]),
        data.data[0].ts, data.data[0].seqId
      );
    }
  }

  _handleTrade(data) {
    for (const t of data.data) {
      this._emitTrade(
        parseFloat(t.px), parseFloat(t.sz),
        t.side === 'buy' ? 'buy' : 'sell',
        t.ts, t.tradeId
      );
    }
  }
}
```

**Key differences:**
- Subscription: array of `{channel, instId}` objects
- Ping/pong: exchange sends raw string `"ping"`, must reply `"pong"`
- Depth levels are 4-element arrays `[price, qty, _, _]` — only first two used
- `action: "snapshot"` is the first message (guaranteed by OKX spec)
- `action: "update"` for subsequent diff messages (price-level replace)
- No sequence validation needed beyond `action=snapshot` arrival

---

### 3.4 Coinbase

```javascript
// lib/coinbase-connector.mjs
import { BaseConnector } from './base-connector.mjs';

export class CoinbaseConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'coinbase_spot',
      wsUrl: 'wss://ws-feed.exchange.coinbase.com',
      restUrl: 'https://api.coinbase.com/api/v3/brokerage/product_book?product_id=BTC-USD&limit=5000',
    });
  }

  subscribe() {
    this._ws.send(JSON.stringify({
      type: 'subscribe',
      product_ids: ['BTC-USD'],
      channels: ['matches', 'level2', 'ticker'],
    }));
  }

  _onMessage(data) {
    if (data.type === 'snapshot' || data.type === 'l2update') this._handleDepth(data);
    else if (data.type === 'match') this._handleTrade(data);
  }

  _handleDepth(data) {
    if (data.type === 'snapshot') {
      this._emitDepth('snapshot',
        data.bids.map(([p, q]) => [p, q]),
        data.asks.map(([p, q]) => [p, q]),
        Date.parse(data.time), data.sequence
      );
    } else if (data.type === 'l2update') {
      if (this._state === 'syncing') { this._bufferMsg(data); return; }
      // Validate sequence: l2update[0].sequence == snapshot.sequence + 1
      const seq = data.sequence;
      // Convert changes array [side, price, size] to DepthEvent
      const bids = [], asks = [];
      for (const [side, price, size] of data.changes) {
        (side === 'buy' ? bids : asks).push([price, size]);
      }
      this._emitDepth('update', bids, asks, Date.now(), seq);
    }
  }

  _validateSync(snapshot) {
    // l2update[0].sequence == snapshot.sequence + 1
    if (this._ringBuf.length === 0) return true;
    return this._ringBuf[0].sequence === snapshot.sequence + 1;
  }
}
```

**Key differences:**
- Subscription uses `product_ids: ["BTC-USD"]` and `channels: ["matches", "level2", "ticker"]`
- Depth: `type: "snapshot"` (initial full book) + `type: "l2update"` (changes array)
- Changes format: `[side, price, size]` where side is `"buy"` (bid) or `"sell"` (ask), size=0 means delete
- Sequence validation: first l2update sequence must equal snapshot sequence + 1
- REST: Advanced Trade API at `/api/v3/brokerage/product_book`

---

### 3.5 Hyperliquid

```javascript
// lib/hyperliquid-connector.mjs
import { BaseConnector } from './base-connector.mjs';

export class HyperliquidConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'hyperliquid_perp',
      wsUrl: 'wss://api.hyperliquid.xyz/ws',
      restUrl: '', // No REST snapshot needed; l2Book is full replace
    });
  }

  subscribe() {
    this._ws.send(JSON.stringify({
      method: 'subscribe',
      subscription: { type: 'trades', coin: 'BTC' },
    }));
    this._ws.send(JSON.stringify({
      method: 'subscribe',
      subscription: { type: 'l2Book', coin: 'BTC' },
    }));
  }

  _onMessage(data) {
    if (data.channel === 'l2Book') this._handleDepth(data);
    else if (data.channel === 'trades') this._handleTrade(data);
  }

  _handleDepth(data) {
    // Hyperliquid l2Book is always a full snapshot (replace, not diff)
    const book = data.data;
    const bids = book.levels[0].map(l => [String(l.px), String(l.sz)]);
    const asks = book.levels[1].map(l => [String(l.px), String(l.sz)]);
    this._emitDepth('snapshot', bids, asks, data.data.time || Date.now());
  }

  _handleTrade(data) {
    for (const t of data.data) {
      this._emitTrade(
        t.px, t.sz,
        t.side === 'B' ? 'buy' : 'sell',
        t.time, t.tid
      );
    }
  }

  // Override: l2Book is always full snapshot, no init sync needed
  async _syncBook() {
    // Wait for first l2Book message which is the current full book
    // Ring buffer not needed (no diffs to buffer)
    this._setState('running');
  }
}
```

**Key differences:**
- Subscription: `method: "subscribe"` with `subscription: {type, coin}` objects (one per channel)
- l2Book is **full snapshot always** — no incremental diffs, no sequence validation
- Book data: `levels[0]` = bids, `levels[1]` = asks (sorted by price)
- Init sync is trivial: wait for first l2Book message → immediate running state
- OI/Funding: handled by separate `oi-poller.mjs` via REST polling (10s interval), not in connector

---

## 4. ConnectorManager

### 4.1 Pseudo-code

```javascript
// lib/connector-manager.mjs
import { readFileSync, appendFileSync, mkdirSync } from 'node:fs';
import path from 'node:path';
import { BinanceSpotConnector } from './binance-connector.mjs';
import { BinancePerpConnector } from './binance-connector.mjs';   // shared file, separate class
import { BybitConnector } from './bybit-connector.mjs';
import { OkxConnector } from './okx-connector.mjs';
import { CoinbaseConnector } from './coinbase-connector.mjs';
import { HyperliquidConnector } from './hyperliquid-connector.mjs';

const CONNECTOR_MAP = {
  binance_spot:    BinanceSpotConnector,
  binance_perp:    BinancePerpConnector,
  bybit_perp:      BybitConnector,
  okx_perp:        OkxConnector,
  coinbase_spot:   CoinbaseConnector,
  hyperliquid_perp: HyperliquidConnector,
};

export class ConnectorManager {
  /**
   * @param {string} configPath - Path to config JSON/YAML
   * @param {Object} options
   * @param {string} options.healthOutDir - Directory for health output
   */
  constructor(configPath, { healthOutDir }) {
    this.config = this._loadConfig(configPath);
    this.healthOutDir = healthOutDir;
    /** @type {Map<string, BaseConnector>} market → connector instance */
    this.connectors = new Map();
    this._healthTimer = null;
    this._isShuttingDown = false;
  }

  /** Load config, instantiate enabled connectors, start them. */
  async start() {
    for (const [market, cfg] of Object.entries(this.config.markets)) {
      if (!cfg.enabled) continue;
      const ConnectorClass = CONNECTOR_MAP[market];
      if (!ConnectorClass) {
        console.error(`[manager] unknown market: ${market}`);
        continue;
      }
      const connector = new ConnectorClass(cfg);
      this._wireEvents(connector, market);
      this.connectors.set(market, connector);

      // Start connection (non-blocking startup)
      connector.connect().catch(err => {
        console.error(`[manager] ${market} initial connect failed:`, err.message);
      });
    }

    // Start periodic health aggregation (1s interval)
    this._healthTimer = setInterval(() => this._writeHealth(), 1000);
  }

  /** Graceful shutdown: disconnect all connectors, flush health. */
  async shutdown() {
    this._isShuttingDown = true;
    console.log('[manager] shutting down...');
    if (this._healthTimer) clearInterval(this._healthTimer);

    const tasks = [];
    for (const [market, conn] of this.connectors) {
      tasks.push(new Promise((resolve) => {
        conn.once('stateChange', (from, to) => {
          if (to === 'init') resolve();
        });
        conn.disconnect();
        // Timeout safety
        setTimeout(resolve, 2000);
      }));
    }
    await Promise.all(tasks);
    console.log('[manager] all connectors disconnected');

    // Final health write
    this._writeHealth();
  }

  /** Get aggregated health status across all connectors. */
  getHealthSummary() {
    const summary = {
      ts: Date.now(),
      markets: {},
      overall: 'ok',
    };
    for (const [market, conn] of this.connectors) {
      summary.markets[market] = conn.getStats();
      if (conn.getState() !== 'running') {
        summary.overall = 'degraded';
      }
    }
    return summary;
  }

  // ------ Internal ------

  _loadConfig(configPath) {
    try {
      const raw = readFileSync(configPath, 'utf-8');
      return JSON.parse(raw);
    } catch (err) {
      console.error(`[ConnectorManager] Failed to load config from ${configPath}: ${err.message}`);
      process.exit(1);
    }
  }

  _wireEvents(connector, market) {
    connector.on('depth', (data) => {
      // Forward to BookManager for orderbook processing
      // (BookManager subscribes to connector 'depth' events)
    });
    connector.on('trade', (data) => {
      // Forward to TradeCollector
    });
    connector.on('error', ({ message }) => {
      console.error(`[${market}] error:`, message);
    });
    connector.on('stateChange', (from, to) => {
      console.log(`[${market}] state: ${from} → ${to}`);
      // If any connector goes critical, escalate
    });
  }

  _writeHealth() {
    const health = this.getHealthSummary();
    const filePath = path.join(this.healthOutDir, 'health.jsonl');
    const line = JSON.stringify(health) + '\n';
    try {
      mkdirSync(this.healthOutDir, { recursive: true });
      appendFileSync(filePath, line);
    } catch (err) {
      console.error('[health] write failed:', err.message);
    }
  }
}
```

### 4.2 Graceful Shutdown Sequence (SIGTERM/SIGINT)

```
1. SIGTERM/SIGINT received
2. setImmediate() for next tick
3. ConnectorManager.shutdown():
   a. Clear health timer
   b. For each connector:
      - Remove event listeners
      - Call disconnect() → WS close(1000), clear timers, state → init
   c. Wait up to 2s per connector for graceful close
4. Flush all BufferedWriter instances
5. Write final health.jsonl
6. process.exit(0)
```

---

## 5. Config Integration

### 5.1 Market Config Schema (reference)

```javascript
// config-schema.mjs — Type/interface for MarketConfig
/**
 * @typedef {Object} MarketConfig
 * @property {boolean} enabled       - Whether this market is active
 * @property {string} symbol         - Trading pair symbol, e.g. 'BTCUSDT'
 * @property {string} wsUrl          - WebSocket endpoint (can be overridden)
 * @property {string} restUrl        - REST snapshot endpoint (can be overridden)
 * @property {number} [depthLimit]   - Depth levels for snapshot, e.g. 1000
 * @property {string} [exchangeType] - 'spot' | 'perp' | 'linear' (exchange-specific)
 */

// config.json example:
{
  "markets": {
    "binance_spot": {
      "enabled": true,
      "symbol": "BTCUSDT",
      "wsUrl": "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@depth@100ms",
      "restUrl": "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=1000",
      "depthLimit": 1000,
      "exchangeType": "spot"
    },
    "binance_perp": {
      "enabled": true,
      "symbol": "BTCUSDT",
      "wsUrl": "wss://fstream.binance.com/ws",
      "restUrl": "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000",
      "depthLimit": 1000,
      "exchangeType": "perp"
    },
    "bybit_perp": {
      "enabled": true,
      "symbol": "BTCUSDT",
      "wsUrl": "wss://stream.bybit.com/v5/public/linear",
      "restUrl": "https://api.bybit.com/v5/market/orderbook?category=linear&symbol=BTCUSDT&limit=200",
      "depthLimit": 200,
      "exchangeType": "linear"
    },
    "okx_perp": {
      "enabled": true,
      "symbol": "BTC-USDT-SWAP",
      "wsUrl": "wss://ws.okx.com:8443/ws/v5/public",
      "restUrl": "https://www.okx.com/api/v5/market/books?instId=BTC-USDT-SWAP&sz=400",
      "depthLimit": 400,
      "exchangeType": "perp"
    },
    "coinbase_spot": {
      "enabled": true,
      "symbol": "BTC-USD",
      "wsUrl": "wss://ws-feed.exchange.coinbase.com",
      "restUrl": "https://api.coinbase.com/api/v3/brokerage/product_book?product_id=BTC-USD&limit=5000",
      "depthLimit": 5000,
      "exchangeType": "spot"
    },
    "hyperliquid_perp": {
      "enabled": true,
      "symbol": "BTC",
      "wsUrl": "wss://api.hyperliquid.xyz/ws",
      "restUrl": "",
      "depthLimit": 200,
      "exchangeType": "perp"
    }
  }
}
```

---

## 6. Implementation Checklist

| # | Item | Status |
|---|------|--------|
| 1 | `lib/events.mjs` — Shared JSDoc typedefs + EVENTS constant | ☐ |
| 2 | `lib/base-connector.mjs` — BaseConnector class with state machine, reconnect, stale detection | ☐ |
| 3 | `lib/binance-connector.mjs` — BinanceSpotConnector + BinancePerpConnector | ☐ |
| 4 | `lib/bybit-connector.mjs` — BybitConnector (V5, delta/snapshot, seq validation) | ☐ |
| 5 | `lib/okx-connector.mjs` — OkxConnector (ping/pong, books/trades channels) | ☐ |
| 6 | `lib/coinbase-connector.mjs` — CoinbaseConnector (level2 snapshot/l2update, sequence) | ☐ |
| 7 | `lib/hyperliquid-connector.mjs` — HyperliquidConnector (l2Book full replace, no sync) | ☐ |
| 8 | `lib/connector-manager.mjs` — ConnectorManager (config, lifecycle, health aggregation) | ☐ |
| 9 | Integration test: all 6 connectors connect, subscribe, receive messages | ☐ |
| 10 | Integration test: reconnect on WS close, full resync, state machine transitions | ☐ |
| 11 | Integration test: graceful shutdown (SIGTERM → all connectors disconnect) | ☐ |

---

## Appendix: v2.3 → v3.00 Migration Notes

### What changes from v2.3 (monolithic Binance Perp `orderflow_monitor.mjs`)

| v2.3 (monolith) | v3.00 (modular) |
|---|---|
| Single `state` object with bids/asks Maps | Per-connector book state encapsulated in each connector |
| `depthSocket` + `tradeSocket` raw `ws` variables | Managed by `BaseConnector._ws`, with reconnect logic |
| Manual reconnect in global scope | `BaseConnector._scheduleReconnect()` with exponential backoff |
| `setLevel(side, priceStr, qtyStr)` inline | `_applyDiff()` per connector, emits `DepthEvent` |
| Combined depth+trade in one file | Separate `_handleDepth()` / `_handleTrade()` per connector |
| Direct `fs.writeFileSync` health | `ConnectorManager._writeHealth()` aggregated JSONL |
| Single Binance Perp market | 6 market configs, enabled/disabled per market |
| Global `resyncInFlight` flag | Per-connector state machine with `_syncBook()` |

### Files to create in `lib/`

```
lib/
├── events.mjs                  # JSDoc typedefs + EVENTS constant
├── base-connector.mjs          # BaseConnector (abstract class)
├── binance-connector.mjs       # BinanceSpotConnector + BinancePerpConnector
├── bybit-connector.mjs         # BybitConnector
├── okx-connector.mjs           # OkxConnector
├── coinbase-connector.mjs      # CoinbaseConnector
├── hyperliquid-connector.mjs   # HyperliquidConnector
├── connector-manager.mjs       # ConnectorManager
├── book-manager.mjs            # (separate design — book state aggregation)
├── feature-computer.mjs        # (separate design)
├── buffered-writer.mjs         # (separate design)
└── health-monitor.mjs          # (separate design)
```
