// lib/okx-connector.mjs — OKX perpetual swap connector for btc-receiver v3.00

import { BaseConnector } from './base-connector.mjs';
import { FullBook } from './full-book.mjs';

const WS_SNAPSHOT_TIMEOUT_MS = 15000;

export class OkxConnector extends BaseConnector {
  constructor(config) {
    super(config, {
      market: 'okx_perp',
      wsUrl: config.wsUrl || 'wss://ws.okx.com:8443/ws/v5/public',
      restUrl: config.restUrl || 'https://www.okx.com/api/v5/market/books?instId=BTC-USDT-SWAP&sz=400',
    });
    /** @type {FullBook} */
    this.book = new FullBook('okx_perp', { maxLevels: config.depthLimit || 400 });
    this._wsSnapshotReceived = false;
    this._wsSnapshotSeq = null;
    this._wsSnapshotResolver = null;
  }

  subscribe() {
    this._ws.send(JSON.stringify({
      op: 'subscribe',
      args: [
        { channel: 'trades', instId: 'BTC-USDT-SWAP' },
        { channel: 'books', instId: 'BTC-USDT-SWAP' },
        { channel: 'liquidation-orders', instType: 'SWAP', instId: 'BTC-USDT-SWAP' },
      ],
    }));
  }

  /** OKX sends raw 'ping' string — intercept before JSON parse */
  _preprocessRaw(raw) {
    const str = raw.toString();
    if (str === 'ping') {
      this._ws.send('pong');
      return true;
    }
    return false;
  }

  _onMessage(data) {
    // Ignore subscription confirmation events
    if (data.event === 'subscribe') return;
    if (data.event === 'error') {
      this.emit('error', { market: this.market, message: `subscription error: ${data.msg || JSON.stringify(data)}` });
      return;
    }

    const channel = data.arg?.channel;
    if (channel === 'books') {
      this._handleDepth(data);
    } else if (channel === 'trades') {
      this._handleTrade(data);
    } else if (channel === 'liquidation-orders') {
      this._handleLiquidation(data);
    }
  }

  _handleDepth(data) {
    const action = data.action; // 'snapshot' | 'update'
    const dataArr = data.data || [];
    if (dataArr.length === 0) return;

    const first = dataArr[0];
    // OKX level format: [px, sz, lv1, lv2] — only first two used
    const rawBids = first.bids || [];
    const rawAsks = first.asks || [];
    const ts = parseInt(first.ts, 10) || Date.now();
    const seqId = first.seqId || 0;

    if (action === 'snapshot') {
      const bids = rawBids.map(([p, q]) => [String(p), String(q)]);
      const asks = rawAsks.map(([p, q]) => [String(p), String(q)]);

      this.book.applySnapshot(bids, asks, seqId);
      this._emitDepth('snapshot', bids, asks, ts, seqId);

      if (!this._wsSnapshotReceived) {
        this._wsSnapshotReceived = true;
        this._wsSnapshotSeq = seqId;
        this._replayRingBufAfterSnapshot(seqId);
        this._ringBuf = [];
        if (this._wsSnapshotResolver) {
          this._wsSnapshotResolver();
          this._wsSnapshotResolver = null;
        }
      }
      return;
    }

    if (action === 'update') {
      if (this._state === 'syncing' && !this._wsSnapshotReceived) {
        this._bufferMsg(data);
        return;
      }
      if (this._state === 'reconnecting') return;

      // Sequence validation: reject stale updates
      if (this._wsSnapshotSeq != null && seqId != null && seqId <= this._wsSnapshotSeq) {
        return; // stale
      }
      // If prevSeqId exists, we could validate gap; ignore for simplicity

      const bids = rawBids.map(([p, q]) => [String(p), String(q)]);
      const asks = rawAsks.map(([p, q]) => [String(p), String(q)]);

      this._emitDepth('update', bids, asks, ts, seqId);
      for (const [p, q] of bids) this.book.applyDiff('bid', p, q, seqId);
      for (const [p, q] of asks) this.book.applyDiff('ask', p, q, seqId);
      if (seqId != null) this.book.setLastSeq(seqId);
    }
  }

  _handleTrade(data) {
    const trades = data.data || [];
    for (const t of trades) {
      this._emitTrade(
        parseFloat(t.px),
        parseFloat(t.sz),
        t.side === 'buy' ? 'buy' : 'sell',
        parseInt(t.ts, 10) || Date.now(),
        String(t.tradeId || '')
      );
    }
  }

  /**
   * Handle liquidation-orders event from OKX public channel.
   * OKX liquidation-orders format:
   *   { arg: { channel: 'liquidation-orders', instType: 'SWAP', instId: 'BTC-USDT-SWAP' },
   *     data: [{ instType, instId, side, sz, ts, fillSz, fillPx, tdMode, uly }] }
   */
  _handleLiquidation(data) {
    const items = data.data || [];
    for (const liq of items) {
      if (!liq.side || !liq.sz) continue;

      const price = liq.fillPx ? parseFloat(liq.fillPx) : null;
      const qty = parseFloat(liq.sz);
      // If no fill price is available, we can still record the attempted liquidation
      if (!price) continue;

      this._emitLiquidation({
        exchange: 'okx',
        symbol: liq.instId || 'BTC-USDT-SWAP',
        side: liq.side === 'buy' ? 'buy' : 'sell',
        price,
        qty,
        notional: price * qty,
        raw_type: 'liquidation-orders',
        trade_id: null,
        source_ts: parseInt(liq.ts, 10) || Date.now(),
      });
    }
  }

  /** Replay ring buffer updates after snapshot */
  _replayRingBufAfterSnapshot(snapSeq) {
    for (const msg of this._ringBuf) {
      if (msg.action !== 'update') continue;
      const dataArr = msg.data || [];
      if (dataArr.length === 0) continue;
      const first = dataArr[0];
      const msgSeq = first.seqId || 0;
      if (this._wsSnapshotSeq != null && msgSeq != null && msgSeq <= this._wsSnapshotSeq) {
        continue; // stale
      }
      const rawBids = first.bids || [];
      const rawAsks = first.asks || [];
      for (const [p, q] of rawBids) this.book.applyDiff('bid', String(p), String(q), msgSeq);
      for (const [p, q] of rawAsks) this.book.applyDiff('ask', String(p), String(q), msgSeq);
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

    // Wait for first WS snapshot (first books message is guaranteed snapshot by OKX spec)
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
          if (snapshot.data && snapshot.data.length > 0) {
            const d = snapshot.data[0];
            const sbids = (d.bids || d[0] || []).map(l => [String(l[0]), String(l[1])]);
            const sasks = (d.asks || d[1] || []).map(l => [String(l[0]), String(l[1])]);
            this.book.applySnapshot(sbids, sasks, snapshot.seqId || 0);
          }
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
