// lib/coinbase-connector.mjs — Coinbase spot connector for btc-receiver v3.00
// Uses Coinbase Advanced Trade WebSocket (public, no auth required for level2 / market_trades)

import { BaseConnector } from './base-connector.mjs';
import { FullBook } from './full-book.mjs';

const WS_SNAPSHOT_TIMEOUT_MS = 15000;

export class CoinbaseConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'coinbase_spot',
      wsUrl: config.wsUrl || 'wss://advanced-trade-ws.coinbase.com',
      restUrl: config.restUrl || 'https://api.exchange.coinbase.com/products/BTC-USD/book?level=3',
    });
    /** @type {FullBook} */
    this.book = new FullBook('coinbase_spot', { maxLevels: config.depthLimit || 1000 });
    this._wsSnapshotReceived = false;
    this._wsSnapshotSeq = null;
    this._wsSnapshotResolver = null;
  }

  subscribe() {
    // Advanced Trade WS: send two individual subscribe frames
    // (channel as string, not array — array form caused auth failure)
    this._ws.send(JSON.stringify({
      type: 'subscribe',
      product_ids: ['BTC-USD'],
      channel: 'level2',
    }));
    this._ws.send(JSON.stringify({
      type: 'subscribe',
      product_ids: ['BTC-USD'],
      channel: 'market_trades',
    }));
  }

  _onMessage(data) {
    // Handle error messages (old Exchange endpoint sent level2-auth errors)
    if (data.type === 'error') {
      this.emit('error', { market: this.market, message: `WS error: ${data.message || data.reason || JSON.stringify(data)}` });
      return;
    }
    // Subscription ack
    if (data.channel === 'subscriptions') return;

    if (data.channel === 'l2_data') {
      this._handleDepth(data);
    } else if (data.channel === 'market_trades') {
      this._handleTrade(data);
    }
  }

  _handleDepth(data) {
    const seq = data.sequence_num != null ? data.sequence_num : null;
    const ts = Date.now(); // Advanced Trade l2_data has no top-level timestamp

    const events = data.events || [];
    for (const event of events) {
      if (event.type === 'snapshot') {
        const updates = event.updates || [];
        const bids = [];
        const asks = [];
        for (const u of updates) {
          if (u.side === 'bid') {
            bids.push([String(u.price_level), String(u.new_quantity)]);
          } else if (u.side === 'ask' || u.side === 'offer') {
            asks.push([String(u.price_level), String(u.new_quantity)]);
          }
        }

        this.book.applySnapshot(bids, asks, seq);
        this._emitDepth('snapshot', bids, asks, ts, seq);

        if (!this._wsSnapshotReceived) {
          this._wsSnapshotReceived = true;
          this._wsSnapshotSeq = seq;
          this._replayRingBufAfterSnapshot(seq);
          this._ringBuf = [];
          if (this._wsSnapshotResolver) {
            this._wsSnapshotResolver();
            this._wsSnapshotResolver = null;
          }
        }
        // Snapshot is the first/only event in the initial l2_data message
        return;
      }

      if (event.type === 'update') {
        if (this._state === 'syncing' && !this._wsSnapshotReceived) {
          this._bufferMsg(data);
          return;
        }
        if (this._state === 'reconnecting') return;

        const updates = event.updates || [];
        const bids = [];
        const asks = [];
        for (const u of updates) {
          if (u.side === 'bid') {
            bids.push([String(u.price_level), String(u.new_quantity)]);
          } else if (u.side === 'ask' || u.side === 'offer') {
            asks.push([String(u.price_level), String(u.new_quantity)]);
          }
        }

        this._emitDepth('update', bids, asks, ts, seq);
        for (const [p, q] of bids) this.book.applyDiff('bid', p, q, seq);
        for (const [p, q] of asks) this.book.applyDiff('ask', p, q, seq);
        if (seq != null) this.book.setLastSeq(seq);
      }
    }
  }

  _handleTrade(data) {
    // Advanced Trade market_trades format
    const events = data.events || [];
    for (const event of events) {
      const trades = event.trades || [];
      for (const t of trades) {
        this._emitTrade(
          parseFloat(t.price),
          parseFloat(t.size),
          t.side === 'BUY' ? 'buy' : 'sell',
          Date.parse(t.time) || Date.now(),
          String(t.trade_id || '')
        );
      }
    }
  }

  /** Replay ring buffer l2_data updates after snapshot */
  _replayRingBufAfterSnapshot(snapSeq) {
    for (const msg of this._ringBuf) {
      const events = msg.events || [];
      for (const event of events) {
        if (event.type !== 'update') continue;
        const updates = event.updates || [];
        for (const u of updates) {
          const qty = u.new_quantity;
          const price = u.price_level;
          if (u.side === 'bid') {
            this.book.applyDiff('bid', String(price), String(qty));
          } else if (u.side === 'ask' || u.side === 'offer') {
            this.book.applyDiff('ask', String(price), String(qty));
          }
        }
      }
    }
  }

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

    // Wait for first WS snapshot (initial l2_data is guaranteed snapshot)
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
          // Coinbase REST returns {bids: [[price, qty, orderCount], ...], asks: [[price, qty, orderCount], ...], sequence}
          const bids = (snapshot.bids || []).map(([p, q]) => [String(p), String(q)]);
          const asks = (snapshot.asks || []).map(([p, q]) => [String(p), String(q)]);
          const seq = snapshot.sequence || 0;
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
