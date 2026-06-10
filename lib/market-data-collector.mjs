// lib/market-data-collector.mjs — REST-based market data collector for btc-receiver v3.00
//
// Collects additional free data from all exchanges at configurable intervals:
//   - OHLCV  (1m candles)      → data/live_v3/ohlcv/{market}.jsonl
//   - 24h Ticker               → data/live_v3/ticker/{market}.jsonl
//   - Long/Short Ratio         → data/live_v3/lsratio/{market}.jsonl      (perp only)
//   - Taker Buy/Sell Volume    → data/live_v3/takervol/{market}.jsonl     (perp only)
//   - Premium Index            → data/live_v3/premium/coinbase_premium.jsonl
//
// All data is fetched via REST (no auth required) and written as JSONL.

import { BufferedWriter } from './buffered-writer.mjs';

const FETCH_TIMEOUT_MS = 10000;

/**
 * @typedef {Object} MarketDataRow
 * @property {number} ts        — UNIX ms
 * @property {string} market    — e.g. 'binance_spot'
 * @property {string} type      — 'ohlcv' | 'ticker' | 'lsratio' | 'takervol' | 'premium'
 */

export class MarketDataCollector {
  /**
   * @param {string} outputBase - base directory
   * @param {Object} [options]
   * @param {number} [options.intervalMs=60000]
   */
  constructor(outputBase, options = {}) {
    this._intervalMs = options.intervalMs ?? 60000;
    /** @type {Map<string, BufferedWriter>} */
    this._writers = new Map();
    /** @type {Array<{market: string, type: string, fetchFn: () => Promise<Object>}>} */
    this._fetchers = [];
    this._timer = null;
    this._closed = false;
    this._outputBase = outputBase;
  }

  /**
   * Register a market for OHLCV + Ticker collection.
   * @param {string} market
   * @param {Object} cfg
   * @param {'spot'|'perp'} cfg.type
   * @param {Object} cfg.urls
   * @param {string} [cfg.urls.ohlcv]   - OHLCV REST URL
   * @param {string} [cfg.urls.ticker]  - 24h ticker REST URL
   */
  registerMarket(market, cfg) {
    // ── OHLCV ──
    if (cfg.urls?.ohlcv) {
      const writer = this._getWriter(`ohlcv/${market}.jsonl`);
      switch (market) {
        case 'binance_spot':
        case 'binance_perp':
          this._addFetcher('ohlcv', market, () => this._fetchBinanceKlines(cfg.urls.ohlcv));
          break;
        case 'bybit_perp':
          this._addFetcher('ohlcv', market, () => this._fetchBybitKlines(cfg.urls.ohlcv));
          break;
        case 'okx_perp':
          this._addFetcher('ohlcv', market, () => this._fetchOkxCandles(cfg.urls.ohlcv));
          break;
        case 'coinbase_spot':
          this._addFetcher('ohlcv', market, () => this._fetchCoinbaseCandles(cfg.urls.ohlcv));
          break;
        case 'hyperliquid_perp':
          this._addFetcher('ohlcv', market, () => this._fetchHyperliquidCandles(cfg.urls.ohlcv));
          break;
      }
    }

    // ── 24h Ticker ──
    if (cfg.urls?.ticker) {
      switch (market) {
        case 'binance_spot':
        case 'binance_perp':
          this._addFetcher('ticker', market, () => this._fetchBinanceTicker(cfg.urls.ticker));
          break;
        case 'coinbase_spot':
          this._addFetcher('ticker', market, () => this._fetchCoinbaseTicker(cfg.urls.ticker));
          break;
        case 'bybit_perp':
        case 'okx_perp':
        case 'hyperliquid_perp':
          this._addFetcher('ticker', market, () => this._fetchGenericTicker(cfg.urls.ticker));
          break;
      }
    }

    // ── Long/Short Ratio (perp only) ──
    if (cfg.collect?.lsratio) {
      switch (market) {
        case 'binance_perp':
          this._addFetcher('lsratio', market, () => this._fetchBinanceLSRatio(cfg.urls.lsratio));
          break;
        case 'bybit_perp':
          this._addFetcher('lsratio', market, () => this._fetchBybitLSRatio(cfg.urls.lsratio));
          break;
        case 'okx_perp':
          this._addFetcher('lsratio', market, () => this._fetchOkxLSRatio(cfg.urls.lsratio));
          break;
      }
    }

    // ── Taker Buy/Sell Volume (perp only) ──
    if (cfg.collect?.takervol) {
      switch (market) {
        case 'binance_perp':
          this._addFetcher('takervol', market, () => this._fetchBinanceTakerVol(cfg.urls.takervol));
          break;
        case 'bybit_perp':
          this._addFetcher('takervol', market, () => this._fetchBybitTakerVol(cfg.urls.takervol));
          break;
      }
    }
  }

  /**
   * Register the Coinbase Premium Index fetcher.
   * Depends on ticker data from binance_spot + coinbase_spot being registered.
   */
  registerPremium() {
    // Premium is computed in _tick() from last-fetched values
    this._doPremium = true;
  }

  /** Start periodic collection. */
  start() {
    if (this._timer) return;
    // Fire immediately on start, then repeat
    this._tick();
    this._timer = setInterval(() => this._tick(), this._intervalMs);
    if (this._timer.unref) this._timer.unref();
  }

  /** Stop periodic collection. */
  stop() {
    if (this._timer) {
      clearInterval(this._timer);
      this._timer = null;
    }
  }

  async close() {
    this.stop();
    this._closed = true;
    const promises = [];
    for (const writer of this._writers.values()) {
      promises.push(writer.close());
    }
    await Promise.allSettled(promises);
  }

  // ── Internal ──

  _getWriter(subpath) {
    if (!this._writers.has(subpath)) {
      const writer = new BufferedWriter(
        `${this._outputBase}/${subpath}`,
        { flushIntervalMs: 1000, maxBufferLines: 100 },
      );
      this._writers.set(subpath, writer);
    }
    return this._writers.get(subpath);
  }

  _addFetcher(type, market, fetchFn) {
    this._fetchers.push({ type, market, fetchFn });
  }

  async _tick() {
    if (this._closed) return;
    const now = Date.now();
    const promises = [];

    for (const fetcher of this._fetchers) {
      promises.push(
        this._executeFetcher(fetcher, now).catch(err => {
          console.error(`[market-data] ${fetcher.market}/${fetcher.type} error: ${err.message}`);
        }),
      );
    }

    await Promise.allSettled(promises);

    // ── Premium Index (Coinbase - Binance) ──
    if (this._doPremium) {
      await this._computePremium(now).catch(err => {
        console.error(`[market-data] premium error: ${err.message}`);
      });
    }
  }

  async _executeFetcher(fetcher, now) {
    const row = await fetcher.fetchFn();
    if (!row) return;
    row.ts = now;
    row.market = fetcher.market;
    row.type = fetcher.type;
    const writer = this._getWriter(`${fetcher.type}/${fetcher.market}.jsonl`);
    await writer.write(row);
  }

  // ── Premium computation ──
  // Stores last ticker values in memory
  _lastTickers = {};

  async _computePremium(now) {
    const binanceSpot = this._lastTickers['binance_spot'];
    const coinbase = this._lastTickers['coinbase_spot'];
    if (!binanceSpot?.last_price || !coinbase?.last_price) return;

    const premium = coinbase.last_price - binanceSpot.last_price;
    const premiumBps = binanceSpot.last_price > 0
      ? (premium / binanceSpot.last_price) * 10000
      : 0;

    const writer = this._getWriter('premium/coinbase_premium.jsonl');
    await writer.write({
      ts: now,
      type: 'premium',
      market: 'coinbase_spot',
      binance_price: binanceSpot.last_price,
      coinbase_price: coinbase.last_price,
      premium,
      premium_bps: Math.round(premiumBps * 100) / 100,
      binance_vol_24h: binanceSpot.volume_24h,
      coinbase_vol_24h: coinbase.volume_24h,
    });
  }

  // ======================================================================
  // Exchange-specific OHLCV fetchers
  // ======================================================================

  async _fetchBinanceKlines(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (!Array.isArray(data) || data.length === 0) return null;
    const k = data[0];
    return {
      open_time: k[0],
      open: parseFloat(k[1]),
      high: parseFloat(k[2]),
      low: parseFloat(k[3]),
      close: parseFloat(k[4]),
      volume: parseFloat(k[5]),
      quote_vol: parseFloat(k[7]),
      taker_buy_vol: parseFloat(k[9]),
      taker_buy_quote: parseFloat(k[10]),
    };
  }

  async _fetchBybitKlines(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (data.retCode !== 0 || !data.result?.list?.length) return null;
    const k = data.result.list[0];
    return {
      open_time: parseInt(k[0]),
      open: parseFloat(k[1]),
      high: parseFloat(k[2]),
      low: parseFloat(k[3]),
      close: parseFloat(k[4]),
      volume: parseFloat(k[5]),
      turnover: parseFloat(k[6]),
    };
  }

  async _fetchOkxCandles(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (!data.data?.length) return null;
    const k = data.data[0];
    return {
      open_time: parseInt(k[0]),
      open: parseFloat(k[1]),
      high: parseFloat(k[2]),
      low: parseFloat(k[3]),
      close: parseFloat(k[4]),
      vol: parseFloat(k[5]),
      vol_currency: parseFloat(k[6]),
      vol_currency_pair: parseFloat(k[7]),
      confirm: k[8],
    };
  }

  async _fetchCoinbaseCandles(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (!Array.isArray(data) || data.length === 0) return null;
    const k = data[0];
    return {
      open_time: k[0] * 1000,
      low: parseFloat(k[1]),
      high: parseFloat(k[2]),
      open: parseFloat(k[3]),
      close: parseFloat(k[4]),
      volume: parseFloat(k[5]),
    };
  }

  async _fetchHyperliquidCandles(url) {
    const res = await fetch(url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        type: 'candleSnapshot',
        req: { coin: 'BTC', interval: '1m' },
      }),
      signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
    });
    if (!res.ok) return null;
    const data = await res.json();
    if (!data?.[0]) return null;
    const k = data[0];
    return {
      open_time: parseInt(k.t),
      open: parseFloat(k.o),
      high: parseFloat(k.h),
      low: parseFloat(k.l),
      close: parseFloat(k.c),
      volume: parseFloat(k.v),
    };
  }

  // ======================================================================
  // Exchange-specific Ticker fetchers
  // ======================================================================

  async _fetchBinanceTicker(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const d = await res.json();
    const row = {
      last_price: parseFloat(d.lastPrice),
      volume_24h: parseFloat(d.volume),
      quote_vol_24h: parseFloat(d.quoteVolume),
      high_24h: parseFloat(d.highPrice),
      low_24h: parseFloat(d.lowPrice),
      price_change_24h: parseFloat(d.priceChange),
      price_change_pct: parseFloat(d.priceChangePercent),
    };
    this._lastTickers[d.market || 'binance_spot'] = row;
    return row;
  }

  async _fetchCoinbaseTicker(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const d = await res.json();
    const row = {
      last_price: parseFloat(d.price),
      volume_24h: parseFloat(d.volume),
      high_24h: parseFloat(d.high),
      low_24h: parseFloat(d.low),
      open_24h: parseFloat(d.open),
    };
    this._lastTickers['coinbase_spot'] = row;
    return row;
  }

  async _fetchGenericTicker(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const d = await res.json();
    return { raw: d };
  }

  // ======================================================================
  // Long/Short Ratio fetchers (perp only)
  // ======================================================================

  async _fetchBinanceLSRatio(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (!Array.isArray(data) || data.length === 0) return null;
    const r = data[0];
    return {
      long_account_ratio: parseFloat(r.longAccount),
      short_account_ratio: parseFloat(r.shortAccount),
      long_short_ratio: parseFloat(r.longShortRatio),
      period: r.period || '1h',
    };
  }

  async _fetchBybitLSRatio(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (data.retCode !== 0 || !data.result?.list?.length) return null;
    const r = data.result.list[0];
    return {
      long_account_ratio: parseFloat(r.longAccountRatio),
      short_account_ratio: parseFloat(r.shortAccountRatio),
      long_short_ratio: parseFloat(r.longShortRatio),
      period: r.period || '1h',
    };
  }

  async _fetchOkxLSRatio(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (!data.data?.length) return null;
    const r = data.data[0];
    return {
      long_short_ratio: parseFloat(r.longShortRatio),
      long_account_ratio: parseFloat(r.longAccount) || null,
      short_account_ratio: parseFloat(r.shortAccount) || null,
      period: r.period || '1h',
      ts_str: r.ts,
    };
  }

  // ======================================================================
  // Taker Buy/Sell Volume fetchers (perp only)
  // ======================================================================

  async _fetchBinanceTakerVol(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (!Array.isArray(data) || data.length === 0) return null;
    const r = data[0];
    return {
      buy_vol_24h: parseFloat(r.buyVol),
      sell_vol_24h: parseFloat(r.sellVol),
      buy_sell_ratio: parseFloat(r.buySellRatio),
      period: r.period || '1h',
    };
  }

  async _fetchBybitTakerVol(url) {
    const res = await fetch(url, { signal: AbortSignal.timeout(FETCH_TIMEOUT_MS) });
    if (!res.ok) return null;
    const data = await res.json();
    if (data.retCode !== 0 || !data.result?.list?.length) return null;
    const r = data.result.list[0];
    return {
      buy_vol_24h: parseFloat(r.buyVolume),
      sell_vol_24h: parseFloat(r.sellVolume),
      buy_sell_ratio: parseFloat(r.buySellRatio),
      period: r.period || '1h',
    };
  }
}
