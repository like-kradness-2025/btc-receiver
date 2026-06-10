// lib/bybit-connector.mjs — Bybit V5 linear perpetual connector for btc-receiver v3.00

import { BaseConnector } from './base-connector.mjs';
import { FullBook } from './full-book.mjs';

const WS_SNAPSHOT_TIMEOUT_MS = 15000;

export class BybitConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'bybit_perp',
      wsUrl: config.wsUrl || 'wss://stream.bybit.com/v5/public/linear',
      restUrl: config.restUrl || 'https://api.bybit.com/v5/market/orderbook?category=linear&symbol=BTCUSDT&limit=1000',
    });
    /** @type {FullBook} */
    this.book = new FullBook('bybit_perp', { maxLevels: config.depthLimit || 1000 });
    this._wsSnapshotReceived = false;
    this._wsSnapshotSeq = null;
    this._wsSnapshotResolver = null;
  }

  subscribe() {
    this._ws.send(JSON.stringify({
      op: 'subscribe',
      args: ['publicTrade.BTCUSDT', 'orderbook.1000.BTCUSDT', 'allLiquidation.BTCUSDT'],
    }));
  }

  _handlePong(data) {
    // 'pong' response — heartbeat acknowledgment, ignore
  }

  _onMessage(data) {
    // Handle op responses
    if (data.op === 'pong') return;
    if (data.op === 'subscribe') return; // subscription ack

    // Route by topic
    if (data.topic === 'publicTrade.BTCUSDT') {
      this._handleTrade(data);
    } else if (data.topic === 'orderbook.1000.BTCUSDT') {
      this._handleDepth(data);
    } else if (data.topic === 'allLiquidation.BTCUSDT') {
      this._handleLiquidation(data);
    }
  }

  _handleDepth(data) {
    if (data.type === 'snapshot') {
      const seq = data.data?.seq || data.seq;
      const ts = data.data?.ts || data.ts || Date.now();
      const bids = (data.data?.b || []).map(([p, q]) => [String(p), String(q)]);
      const asks = (data.data?.a || []).map(([p, q]) => [String(p), String(q)]);

      this.book.applySnapshot(bids, asks, seq);
      this._emitDepth('snapshot', bids, asks, ts, seq);

      if (!this._wsSnapshotReceived) {
        this._wsSnapshotReceived = true;
        this._wsSnapshotSeq = seq;
        // Replay any buffered deltas after snapshot
        this._replayRingBufAfterSnapshot(seq);
        this._ringBuf = [];
        if (this._wsSnapshotResolver) {
          this._wsSnapshotResolver();
          this._wsSnapshotResolver = null;
        }
      }
      return;
    }

    if (data.type === 'delta') {
      if (this._state === 'syncing' && !this._wsSnapshotReceived) {
        this._bufferMsg(data);
        return;
      }
      if (this._state === 'reconnecting') return;

      // Sequence validation
      const seq = data.data?.seq || data.seq;
      const ts = data.data?.ts || data.ts || Date.now();

      // Bybit delta entries: [price, qty, updateType] (V5 format)
      const rawBids = data.data?.b || [];
      const rawAsks = data.data?.a || [];
      const bids = rawBids.map(([p, q]) => [String(p), String(q)]);
      const asks = rawAsks.map(([p, q]) => [String(p), String(q)]);

      this._emitDepth('update', bids, asks, ts, seq);
      for (const [p, q] of bids) this.book.applyDiff('bid', p, q, seq);
      for (const [p, q] of asks) this.book.applyDiff('ask', p, q, seq);
      if (seq != null) this.book.setLastSeq(seq);
    }
  }

  _handleTrade(data) {
    const trades = data.data || [];
    for (const t of trades) {
      this._emitTrade(
        parseFloat(t.p),
        parseFloat(t.v),
        t.S === 'Buy' ? 'buy' : 'sell',
        t.T || Date.now(),
        String(t.i || '')
      );
    }
  }

  /**
   * Handle liquidation event from Bybit V5 public channel.
   * Supports both allLiquidation (data is array) and liquidation (data is object) formats.
   * Flexible field names: price/p, size/sz/v, side/S, symbol/s, updatedTime/T.
   */
  _handleLiquidation(data) {
    const raw = data.data;
    if (!raw) return;

    const items = Array.isArray(raw) ? raw : [raw];

    for (const liq of items) {
      if (!liq) continue;

      // Flexible field mapping
      const price = liq.price ?? liq.p;
      const qty = liq.size ?? liq.sz ?? liq.v;
      const side = liq.side ?? liq.S;
      const symbol = liq.symbol ?? liq.s;
      const updatedTime = liq.updatedTime ?? liq.T;

      if (price == null || qty == null || side == null) continue;

      const parsedPrice = parseFloat(price);
      const parsedQty = parseFloat(qty);

      this._emitLiquidation({
        exchange: 'bybit',
        symbol: symbol || 'BTCUSDT',
        side: String(side).toLowerCase() === 'sell' ? 'sell' : 'buy',
        price: parsedPrice,
        qty: parsedQty,
        notional: parsedPrice * parsedQty,
        raw_type: 'liquidation',
        trade_id: null,
        source_ts: updatedTime || Date.now(),
      });
    }
  }

  /** Replay ring buffer deltas whose seq is after snapshot seq */
  _replayRingBufAfterSnapshot(snapSeq) {
    for (const msg of this._ringBuf) {
      const msgSeq = msg.data?.seq || msg.seq;
      if (msgSeq != null && this._wsSnapshotSeq != null && msgSeq <= this._wsSnapshotSeq) {
        continue; // stale
      }
      if (msg.type !== 'delta') continue;
      const rawBids = msg.data?.b || [];
      const rawAsks = msg.data?.a || [];
      for (const [p, q] of rawBids) this.book.applyDiff('bid', String(p), String(q), msgSeq);
      for (const [p, q] of rawAsks) this.book.applyDiff('ask', String(p), String(q), msgSeq);
    }
  }

  /** Override: wait for WS snapshot, fallback to REST on timeout */
  async _syncBook() {
    this._setState('syncing');
    this._ringBuf = [];
    this._ringBufPos = 0;

    if (this._wsSnapshotReceived) {
      this._stats.resyncCount++;
      this._firstRunningDiff = true;
      this._setState('running');
      return;
    }

    // Wait for first WS snapshot
    try {
      await new Promise((resolve, reject) => {
        this._wsSnapshotResolver = resolve;
        setTimeout(() => reject(new Error('ws snapshot timeout')), WS_SNAPSHOT_TIMEOUT_MS);
      });
    } catch (err) {
      // REST fallback
      for (let attempt = 0; attempt < 3; attempt++) {
        try {
          const snapshot = await this._fetchSnapshot();
          const bids = (snapshot.result?.b || []).map(([p, q]) => [String(p), String(q)]);
          const asks = (snapshot.result?.a || []).map(([p, q]) => [String(p), String(q)]);
          const seq = snapshot.result?.seq || 0;
          this.book.applySnapshot(bids, asks, seq);
          this._emitDepth('snapshot', bids, asks, Date.now(), seq);
          break;
        } catch (restErr) {
          this.emit('error', { market: this.market, message: `sync REST fallback attempt ${attempt} failed: ${restErr.message}` });
        }
      }
    }

    if (this._state !== 'running' && this._state !== 'error') {
      this._stats.resyncCount++;
      this._firstRunningDiff = true;
      this._setState('running');
    }
  }

  async _fetchSnapshot() {
    const res = await fetch(this.restUrl, {
      headers: { 'User-Agent': 'btc-receiver/v3.00' },
      signal: AbortSignal.timeout(10000),
    });
    if (!res.ok) throw new Error(`REST snapshot ${res.status}`);
    return res.json();
  }

  _resetBook() {
    this.book.clear();
    this._wsSnapshotReceived = false;
    this._wsSnapshotSeq = null;
  }
}
