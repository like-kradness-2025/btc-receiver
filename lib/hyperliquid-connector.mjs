// lib/hyperliquid-connector.mjs — Hyperliquid perpetual connector for btc-receiver v3.00
// NOTE: Hyperliquid does not provide a public liquidation/forceOrder stream.
//       Liquidation tracking for Hyperliquid is not implemented.
//       No stub is left — the `liquidation` event is never emitted.

import { BaseConnector } from './base-connector.mjs';
import { FullBook } from './full-book.mjs';

const WS_SNAPSHOT_TIMEOUT_MS = 15000;

export class HyperliquidConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'hyperliquid_perp',
      wsUrl: config.wsUrl || 'wss://api.hyperliquid.xyz/ws',
      restUrl: '', // No REST snapshot needed; l2Book is full replace via WS
    });
    /** @type {FullBook} */
    this.book = new FullBook('hyperliquid_perp', { maxLevels: config.depthLimit || 100 });
    this._wsSnapshotReceived = false;
    this._wsSnapshotResolver = null;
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
    if (data.channel === 'l2Book') {
      this._handleDepth(data);
    } else if (data.channel === 'trades') {
      this._handleTrade(data);
    }
    // subscription ack: { type: 'subscriptionResponse', ... } — ignore
  }

  _handleDepth(data) {
    // Hyperliquid l2Book is always a full snapshot (replace, not diff)
    const bookData = data.data;
    if (!bookData || !bookData.levels) return;

    // levels[0] = bids, levels[1] = asks
    // Each level: { px: number, sz: number, n: number }
    const rawBids = bookData.levels[0] || [];
    const rawAsks = bookData.levels[1] || [];
    const bids = rawBids.map(l => [String(l.px), String(l.sz)]);
    const asks = rawAsks.map(l => [String(l.px), String(l.sz)]);
    const ts = bookData.time || Date.now();

    this.book.applySnapshot(bids, asks);
    this._emitDepth('snapshot', bids, asks, ts);

    if (!this._wsSnapshotReceived) {
      this._wsSnapshotReceived = true;
      if (this._wsSnapshotResolver) {
        this._wsSnapshotResolver();
        this._wsSnapshotResolver = null;
      }
    }
  }

  _handleTrade(data) {
    const trades = data.data || [];
    for (const t of trades) {
      // Hyperliquid side: 'B' = buy, 'A' = sell
      this._emitTrade(
        parseFloat(t.px),
        parseFloat(t.sz),
        t.side === 'B' ? 'buy' : 'sell',
        t.time || Date.now(),
        String(t.tid || '')
      );
    }
  }

  /** Override: l2Book is always full snapshot, no init sync needed */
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

    // Wait for first l2Book message which is the current full book
    try {
      await new Promise((resolve, reject) => {
        this._wsSnapshotResolver = resolve;
        setTimeout(() => reject(new Error('ws l2Book timeout')), WS_SNAPSHOT_TIMEOUT_MS);
      });
    } catch (err) {
      this.emit('error', { market: this.market, message: `l2Book not received within ${WS_SNAPSHOT_TIMEOUT_MS}ms: ${err.message}` });
    }

    if (this._state !== 'running' && this._state !== 'error') {
      this._stats.resyncCount++;
      this._firstRunningDiff = true;
      this._setState('running');
    }
  }

  /** Hyperliquid has no REST snapshot endpoint needed, but provide fallback */
  async _fetchSnapshot() {
    throw new Error('Hyperliquid uses WS l2Book only, no REST snapshot');
  }

  _resetBook() {
    this.book.clear();
    this._wsSnapshotReceived = false;
  }
}
