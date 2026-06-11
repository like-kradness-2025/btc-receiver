#!/usr/bin/env node
/**
 * Candidate heatmap receiver for safe migration.
 * - Keeps legacy monitor untouched
 * - Writes to isolated outputs by default
 * - Detects depth sequence gaps and stale feeds, then resyncs
 * - Emits simple health state for promotion decisions
 */

import fs from 'node:fs';
import path from 'node:path';
import { once } from 'node:events';

function arg(name, def = '') {
  const p = process.argv.find((a) => a.startsWith(`--${name}=`));
  return p ? p.split('=').slice(1).join('=') : def;
}

function createJsonlSink(filePath) {
  if (!filePath) return null;
  try {
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
  } catch {}
  try {
    return new JsonlAppendSink(filePath);
  } catch (e) {
    console.error(`[io] sink open failed: ${filePath} :: ${e.message}`);
    return null;
  }
}

function writeLine(sink, filePath, line) {
  if (sink && typeof sink.writeLine === 'function') {
    sink.writeLine(line);
    return;
  }
  if (sink && typeof sink.write === 'function') {
    sink.write(line + '\n');
    return;
  }
  if (filePath) {
    try {
      fs.appendFileSync(filePath, line + '\n');
    } catch {}
  }
}

function fileSizeSafe(path) {
  if (!path) return 0;
  try {
    return fs.statSync(path).size;
  } catch {
    return 0;
  }
}

function trimFileToTailBytes(path, keepBytes) {
  if (!path || keepBytes <= 0) return;
  let size = 0;
  try {
    size = fs.statSync(path).size;
  } catch {
    return;
  }
  if (size <= keepBytes) return;

  const fd = fs.openSync(path, 'r');
  try {
    const start = Math.max(0, size - keepBytes);
    const buf = Buffer.alloc(size - start);
    fs.readSync(fd, buf, 0, buf.length, start);

    let from = 0;
    while (from < buf.length && buf[from] !== 0x0a) from++;
    if (from < buf.length) from += 1;

    fs.writeFileSync(path, buf.subarray(from));
  } finally {
    fs.closeSync(fd);
  }
}

// ── JsonlAppendSink ─────────────────────────────────────────────────
const WRITE_HWM_BYTES = 4 * 1024 * 1024;
const BATCH_MAX_BYTES = 1 * 1024 * 1024;
const DEFAULT_FLUSH_MS = 1000;

class JsonlAppendSink {
  constructor(filePath, {
    highWaterMark = WRITE_HWM_BYTES,
    flushEveryMs = DEFAULT_FLUSH_MS,
    maxBatchBytes = BATCH_MAX_BYTES,
  } = {}) {
    this.filePath = filePath;
    this.maxBatchBytes = maxBatchBytes;
    this.pending = [];
    this.pendingBytes = 0;
    this.draining = false;
    this.closed = false;
    this.writeErrors = 0;
    this.backpressureCount = 0;

    this.stream = fs.createWriteStream(filePath, {
      flags: 'a',
      encoding: 'utf8',
      highWaterMark,
    });

    this.stream.on('error', (err) => {
      this.writeErrors++;
      console.error(`[jsonl-sink:error] ${filePath}:`, err.message);
    });

    this.timer = setInterval(() => {
      this.flush();
    }, flushEveryMs);

    this.timer.unref();
  }

  writeLine(line) {
    if (this.closed) return;
    const s = line.endsWith('\n') ? line : line + '\n';
    this.pending.push(s);
    this.pendingBytes += Buffer.byteLength(s);
    if (this.pendingBytes >= this.maxBatchBytes) {
      this.flush();
    }
  }

  writeObject(obj) {
    this.writeLine(JSON.stringify(obj));
  }

  flush() {
    if (this.closed || this.draining || this.pendingBytes <= 0) return;
    let bytes = 0;
    let n = 0;
    while (n < this.pending.length && bytes < this.maxBatchBytes) {
      bytes += Buffer.byteLength(this.pending[n]);
      n++;
    }
    const chunk = this.pending.splice(0, n).join('');
    this.pendingBytes -= bytes;
    const ok = this.stream.write(chunk);
    if (!ok) {
      this.draining = true;
      this.backpressureCount++;
      this.stream.once('drain', () => {
        this.draining = false;
        this.flush();
      });
    } else if (this.pendingBytes >= this.maxBatchBytes) {
      setImmediate(() => this.flush());
    }
  }

  stats() {
    return {
      pendingLines: this.pending.length,
      pendingBytes: this.pendingBytes,
      draining: this.draining,
      backpressureCount: this.backpressureCount,
      writeErrors: this.writeErrors,
      writableLength: this.stream.writableLength,
      writableHighWaterMark: this.stream.writableHighWaterMark,
    };
  }

  async close(timeoutMs = 3000) {
    this.closed = true;
    clearInterval(this.timer);
    const deadline = Date.now() + timeoutMs;
    while (this.pendingBytes > 0 && Date.now() < deadline) {
      this.flush();
      if (this.draining) {
        const race = await Promise.race([
          once(this.stream, 'drain').then(() => 'drain'),
          new Promise((r) => setTimeout(() => r('timeout'), deadline - Date.now())),
        ]);
        if (race === 'timeout') break;
      } else {
        await new Promise((r) => setImmediate(r));
      }
    }
    await Promise.race([
      new Promise((resolve, reject) => {
        this.stream.end((err) => {
          if (err) reject(err);
          else resolve();
        });
      }),
      new Promise((r) => setTimeout(r, 2000)),
    ]);
  }
}

const symbol = arg('symbol', 'btcusdt').toLowerCase();
const seconds = Number(arg('seconds', '0'));
const sourceTag = arg('sourceTag', 'candidate');
const outFile = arg('out', '');
const bookOutFile = arg('bookOut', '');
const bookRawOutFile = arg('bookRawOut', '');
const bookBucketOutFile = arg('bookBucketOut', '');
const tradeOutFile = arg('tradeOut', '');
const tradeCompactOutFile = arg('tradeCompactOut', '');
const liquidationOutFile = arg('liquidationOut', '');
const forceOrderOutFile = arg('forceOrderOut', '');
const featureOutFile = arg('featureOut', '');
const oiOutFile = arg('oiOut', '');
const healthOutFile = arg('healthOut', '');
const alertWebhook = arg('alertWebhook', process.env.DISCORD_ALERT_WEBHOOK || '');
const alertCooldownSec = Number(arg('alertCooldownSec', '20'));
const pressureAlertTh = Number(arg('pressureAlertTh', '0.45'));
const alertMode = arg('alertMode', 'all');
const absorptionMinNotional = Number(arg('absorptionMinNotional', '250000'));
const absorptionMaxMoveBps = Number(arg('absorptionMaxMoveBps', '0.45'));
const absorptionMinTrades = Number(arg('absorptionMinTrades', '5'));
const btHorizonSec = Number(arg('btHorizonSec', '5'));
const bucketSizeUsd = Number(arg('bucketSizeUsd', '10'));
const bookWriteEverySec = Math.max(5, Number(arg('bookWriteEverySec', '120')));
const featureWriteEverySec = Math.max(1, Number(arg('featureWriteEverySec', '1')));
const oiPollEverySec = Math.max(2, Number(arg('oiPollEverySec', '5')));
const rawTopLevelsToSave = Math.max(50, Number(arg('rawTopLevels', '200')));
const trimCheckEverySec = Number(arg('trimCheckEverySec', '120'));
const loopEveryMs = Math.max(500, Number(arg('loopEveryMs', '1000')));
const enableBookRaw = arg('enableBookRaw', bookRawOutFile ? '0' : '0') === '1';
const trimTargetRatio = Number(arg('trimTargetRatio', '0.85'));
const staleDepthMs = Math.max(1500, Number(arg('staleDepthMs', '5000')));
const staleTradeMs = Math.max(1500, Number(arg('staleTradeMs', '7000')));
const maxResyncPerMin = Math.max(1, Number(arg('maxResyncPerMin', '6')));
const strictSeq = arg('strictSeq', '0') === '1';
const midWindowSec = Math.max(5, Number(arg('midWindowSec', '5')));
const largeTradeMinNotional = Number(arg('largeTradeMinNotional', '100000'));

const maxOutBytes = Math.floor(Number(arg('maxOutMB', '256')) * 1024 * 1024);
const maxBookBytes = Math.floor(Number(arg('maxBookMB', '512')) * 1024 * 1024);
const maxBookRawBytes = Math.floor(Number(arg('maxBookRawMB', '1536')) * 1024 * 1024);
const maxBookBucketBytes = Math.floor(Number(arg('maxBookBucketMB', '2048')) * 1024 * 1024);
const maxTradeBytes = Math.floor(Number(arg('maxTradeMB', '1536')) * 1024 * 1024);
const maxTradeCompactBytes = Math.floor(Number(arg('maxTradeCompactMB', '512')) * 1024 * 1024);
const maxFeatureBytes = Math.floor(Number(arg('maxFeatureMB', '512')) * 1024 * 1024);
const maxOiBytes = Math.floor(Number(arg('maxOiMB', '256')) * 1024 * 1024);
const tradeCompactIntervalSec = Math.max(10, Number(arg('tradeCompactIntervalSec', '60')));
const tradeCompactPriceBucketUsd = Number(arg('tradeCompactPriceBucketUsd', '10'));

const outSink = createJsonlSink(outFile);
const bookSink = createJsonlSink(bookOutFile);
const bookRawSink = createJsonlSink(bookRawOutFile);
const bookBucketSink = createJsonlSink(bookBucketOutFile);
const tradeSink = createJsonlSink(tradeOutFile);
const tradeCompactSink = createJsonlSink(tradeCompactOutFile);
const liquidationSink = createJsonlSink(liquidationOutFile);
const forceOrderSink = createJsonlSink(forceOrderOutFile);
const featureSink = createJsonlSink(featureOutFile);
const oiSink = createJsonlSink(oiOutFile);

const DEPTH_WS = `wss://fstream.binance.com/ws/${symbol}@depth@100ms`;
const TRADE_WS = `wss://fstream.binance.com/ws/${symbol}@trade`;
const LIQUIDATION_WS = `wss://fstream.binance.com/ws/${symbol}@liquidation`;
const FORCEORDER_WS = `wss://fstream.binance.com/ws/${symbol}@forceOrder`;
const SNAPSHOT_URL = `https://fapi.binance.com/fapi/v1/depth?symbol=${symbol.toUpperCase()}&limit=1000`;
const OI_URL = `https://fapi.binance.com/fapi/v1/openInterest?symbol=${symbol.toUpperCase()}`;

const state = {
  lastUpdateId: 0,
  bookReady: false,
  syncing: false,
  bids: new Map(),
  asks: new Map(),
  depthBuffer: [],
  prevBestBid: null,
  prevBestAsk: null,
  prevBestBidQty: null,
  prevBestAskQty: null,
  prevMid: null,
  prevDepthBid5: null,
  prevDepthAsk5: null,
  lastFeatureWriteMs: 0,
  midHistory: [],
  ofi: 0,
  addNotional: 0,
  cancelNotional: 0,
  addBidNotional: 0,
  addAskNotional: 0,
  cancelBidNotional: 0,
  cancelAskNotional: 0,
  tradeBuyQty: 0,
  tradeSellQty: 0,
  tradeBuyNotional: 0,
  tradeSellNotional: 0,
  tradeCount: 0,
  tradeEvents: [],
  tradeCompact: new Map(),
  liquidationBuyQty: 0,
  liquidationSellQty: 0,
  liquidationBuyNotional: 0,
  liquidationSellNotional: 0,
  liquidationBuyCount: 0,
  liquidationSellCount: 0,
  forceOrderBuyQty: 0,
  forceOrderSellQty: 0,
  forceOrderBuyNotional: 0,
  forceOrderSellNotional: 0,
  forceOrderBuyCount: 0,
  forceOrderSellCount: 0,
  liquidationEvents: [],
  forceOrderEvents: [],
  liquidationCompact: new Map(),
  forceOrderCompact: new Map(),
  liquidationConnected: false,
  forceOrderConnected: false,
  startedAt: Date.now(),
  lastAlertAt: 0,
  lastBookWriteMs: 0,
  lastDepthMsgAt: 0,
  lastTradeMsgAt: 0,
  liquidationLastMsgAt: 0,
  forceOrderLastMsgAt: 0,
  liquidationWriteStats: { buyQty: 0, sellQty: 0, buyNotional: 0, sellNotional: 0, buyCount: 0, sellCount: 0 },
  forceOrderWriteStats: { buyQty: 0, sellQty: 0, buyNotional: 0, sellNotional: 0, buyCount: 0, sellCount: 0 },
  lastHealthWriteAt: 0,
  reconnecting: false,
  resyncReasons: [],
  oi: {
    value: null,
    prevValue: null,
    delta: null,
    deltaPct: null,
    notionalUsd: null,
    sourceTsMs: null,
    observedTsMs: null,
    fetchErrorCount: 0,
  },
  bt: {
    horizonSec: btHorizonSec,
    queue: [],
    n: 0,
    sumX: 0,
    sumY: 0,
    sumXX: 0,
    sumYY: 0,
    sumXY: 0,
    hit: 0,
  },
};

let depthSocket;
let tradeSocket;
let liquidationSocket;
let forceOrderSocket;
let stopTimer;
let loopTimer;
let watchTimer;
let oiTimer;
let lastTrimCheckMs = 0;
let depthReconnectTimer = null;
let tradeReconnectTimer = null;
let liquidationReconnectTimer = null;
let forceOrderReconnectTimer = null;
let isShuttingDown = false;
let depthSocketSeq = 0;
let activeDepthSeq = 0;
let tradeSocketSeq = 0;
let activeTradeSeq = 0;
let liquidationSocketSeq = 0;
let activeLiquidationSeq = 0;
let forceOrderSocketSeq = 0;
let activeForceOrderSeq = 0;
let resyncInFlight = false;
let lastResyncAt = 0;

function safeWriteHealth(reason = '') {
  if (!healthOutFile) return;
  const now = Date.now();
  if (!reason && now - state.lastHealthWriteAt < 5000) return;
  state.lastHealthWriteAt = now;
  fs.mkdirSync(path.dirname(healthOutFile), { recursive: true });
  const payload = {
    ts: new Date(now).toISOString(),
    sourceTag,
    symbol: symbol.toUpperCase(),
    bookReady: state.bookReady,
    syncing: state.syncing,
    lastUpdateId: state.lastUpdateId,
    depthBuffer: state.depthBuffer.length,
    lastDepthMsgAt: state.lastDepthMsgAt ? new Date(state.lastDepthMsgAt).toISOString() : null,
    lastTradeMsgAt: state.lastTradeMsgAt ? new Date(state.lastTradeMsgAt).toISOString() : null,
    liquidationConnected: state.liquidationConnected,
    liquidationLastMsgAt: state.liquidationLastMsgAt ? new Date(state.liquidationLastMsgAt).toISOString() : null,
    forceOrderConnected: state.forceOrderConnected,
    forceOrderLastMsgAt: state.forceOrderLastMsgAt ? new Date(state.forceOrderLastMsgAt).toISOString() : null,
    liquidationWriteStats: state.liquidationWriteStats,
    forceOrderWriteStats: state.forceOrderWriteStats,
    oiObservedAt: state.oi.observedTsMs ? new Date(state.oi.observedTsMs).toISOString() : null,
    oiSourceAt: state.oi.sourceTsMs ? new Date(state.oi.sourceTsMs).toISOString() : null,
    oiFetchErrorCount: state.oi.fetchErrorCount,
    resyncCount1m: state.resyncReasons.length,
    reason,
    writeSinks: {
      out: outSink?.stats(),
      book: bookSink?.stats(),
      bookRaw: bookRawSink?.stats(),
      bookBucket: bookBucketSink?.stats(),
      trade: tradeSink?.stats(),
      tradeCompact: tradeCompactSink?.stats(),
      liquidation: liquidationSink?.stats(),
      forceOrder: forceOrderSink?.stats(),
      feature: featureSink?.stats(),
      oi: oiSink?.stats(),
    },
  };
  try {
    fs.writeFileSync(healthOutFile, JSON.stringify(payload, null, 2));
  } catch (e) {
    console.error('[health] write failed', e.message);
  }
}

function setLevel(side, priceStr, qtyStr) {
  const p = Number(priceStr);
  const q = Number(qtyStr);
  const book = side === 'b' ? state.bids : state.asks;
  const prev = book.get(p) || 0;

  const delta = q - prev;
  const notionalDelta = Math.abs(delta * p);
  if (delta > 0) {
    state.addNotional += notionalDelta;
    if (side === 'b') state.addBidNotional += notionalDelta;
    else state.addAskNotional += notionalDelta;
  } else if (delta < 0) {
    state.cancelNotional += notionalDelta;
    if (side === 'b') state.cancelBidNotional += notionalDelta;
    else state.cancelAskNotional += notionalDelta;
  }

  if (q === 0) book.delete(p);
  else book.set(p, q);
}

function bestBid() {
  let max = -Infinity;
  let qty = 0;
  for (const [p, q] of state.bids) {
    if (p > max) {
      max = p;
      qty = q;
    }
  }
  return Number.isFinite(max) ? [max, qty] : [null, null];
}

function bestAsk() {
  let min = Infinity;
  let qty = 0;
  for (const [p, q] of state.asks) {
    if (p < min) {
      min = p;
      qty = q;
    }
  }
  return Number.isFinite(min) ? [min, qty] : [null, null];
}

function depthWindowNotional(side, mid, bps = 10) {
  if (!mid) return 0;
  const low = mid * (1 - bps / 10000);
  const high = mid * (1 + bps / 10000);
  const book = side === 'bid' ? state.bids : state.asks;
  let total = 0;
  for (const [p, q] of book) {
    if (p >= low && p <= high) total += p * q;
  }
  return total;
}

function imbalanceRatio(a, b) {
  const denom = a + b;
  return denom > 0 ? (a - b) / denom : 0;
}

function topLevels(side, n = 40) {
  const arr = [...(side === 'bid' ? state.bids : state.asks).entries()];
  arr.sort((a, b) => (side === 'bid' ? b[0] - a[0] : a[0] - b[0]));
  return arr.slice(0, n);
}

function aggregateToBuckets(side, mid, bucketSize = 10) {
  const src = side === 'bid' ? state.bids : state.asks;
  const out = new Map();

  for (const [p, q] of src.entries()) {
    if (side === 'bid' && p > mid) continue;
    if (side === 'ask' && p < mid) continue;

    const key = side === 'ask'
      ? Math.ceil(p / bucketSize) * bucketSize
      : Math.floor(p / bucketSize) * bucketSize;
    out.set(key, (out.get(key) || 0) + q);
  }

  const arr = [...out.entries()].sort((a, b) => (side === 'bid' ? b[0] - a[0] : a[0] - b[0]));
  return Object.fromEntries(arr.map(([k, v]) => [String(k), v]));
}

function pushMidSample(nowMs, mid) {
  state.midHistory.push({ tsMs: nowMs, mid });
  const cutoffMs = nowMs - midWindowSec * 1000;
  while (state.midHistory.length && state.midHistory[0].tsMs < cutoffMs) state.midHistory.shift();
}

function midWindowStats(mid) {
  const hist = state.midHistory;
  if (!hist.length) {
    return { midMoveWindowBps: 0, midRangeWindowBps: 0, realizedVolWindowBps: 0 };
  }

  const firstMid = hist[0]?.mid || mid;
  let high = -Infinity;
  let low = Infinity;
  let ss = 0;
  let n = 0;

  for (let i = 0; i < hist.length; i++) {
    const sample = hist[i];
    if (sample.mid > high) high = sample.mid;
    if (sample.mid < low) low = sample.mid;
    if (i > 0) {
      const prev = hist[i - 1];
      const retBps = ((sample.mid / prev.mid) - 1) * 10000;
      ss += retBps * retBps;
      n += 1;
    }
  }

  return {
    midMoveWindowBps: firstMid ? ((mid / firstMid) - 1) * 10000 : 0,
    midRangeWindowBps: low > 0 ? ((high - low) / low) * 10000 : 0,
    realizedVolWindowBps: n > 0 ? Math.sqrt(ss / n) : 0,
  };
}

function applyDepthEvent(msg) {
  for (const [p, q] of msg.b || []) setLevel('b', p, q);
  for (const [p, q] of msg.a || []) setLevel('a', p, q);
  state.lastUpdateId = msg.u;
}

async function initSnapshotAndSync() {
  state.syncing = true;
  state.bookReady = false;
  safeWriteHealth('snapshot-sync-start');

  const res = await fetch(SNAPSHOT_URL);
  if (!res.ok) throw new Error(`snapshot http ${res.status}`);
  const snap = await res.json();

  state.lastUpdateId = snap.lastUpdateId;
  state.bids.clear();
  state.asks.clear();
  for (const [p, q] of snap.bids) setLevel('b', p, q);
  for (const [p, q] of snap.asks) setLevel('a', p, q);

  let progressed = false;
  for (let pass = 0; pass < 5; pass++) {
    const pending = state.depthBuffer
      .filter((e) => e.u > state.lastUpdateId)
      .sort((a, b) => a.u - b.u);

    let start = pending.findIndex((e) => e.U <= state.lastUpdateId + 1 && e.u >= state.lastUpdateId + 1);
    if (start === -1) {
      start = pending.findIndex((e) => e.pu === state.lastUpdateId);
    }

    if (start === -1) break;

    const before = state.lastUpdateId;
    for (let i = start; i < pending.length; i++) {
      const e = pending[i];
      if (e.pu !== undefined && e.pu !== state.lastUpdateId) break;
      applyDepthEvent(e);
      progressed = true;
    }

    state.depthBuffer = state.depthBuffer.filter((e) => e.u > state.lastUpdateId);
    if (state.lastUpdateId === before) break;
  }

  if (!progressed && state.depthBuffer.length) {
    state.depthBuffer = state.depthBuffer.filter((e) => e.u > state.lastUpdateId);
  }
  state.bookReady = true;
  state.syncing = false;
  safeWriteHealth('snapshot-sync-done');
}

function rememberResync(reason) {
  const now = Date.now();
  state.resyncReasons.push({ ts: now, reason });
  state.resyncReasons = state.resyncReasons.filter((x) => now - x.ts < 60_000);
}

async function resyncDepth(reason) {
  if (state.syncing || resyncInFlight || isShuttingDown) return;

  const now = Date.now();
  const minResyncIntervalMs = 1200;
  if (now - lastResyncAt < minResyncIntervalMs) return;
  lastResyncAt = now;

  resyncInFlight = true;
  state.syncing = true;
  rememberResync(reason);
  safeWriteHealth(reason);
  console.error(`[depth] resync reason=${reason}`);
  if (state.resyncReasons.length > maxResyncPerMin) {
    console.error(`[depth] resync storm ${state.resyncReasons.length}/min`);
  }

  try {
    state.depthBuffer.length = 0;
    try { depthSocket?.close(); } catch {}
    connectDepth();
    await initSnapshotAndSync();
  } catch (e) {
    console.error('[depth] resync failed', e.message);
  } finally {
    state.syncing = false;
    resyncInFlight = false;
  }
}

function updateBacktest(nowMs, mid, pressure) {
  const hMs = state.bt.horizonSec * 1000;
  while (state.bt.queue.length && nowMs - state.bt.queue[0].tsMs >= hMs) {
    const old = state.bt.queue.shift();
    const retBps = ((mid / old.mid) - 1) * 10000;
    const x = old.pressure;
    const y = retBps;

    state.bt.n += 1;
    state.bt.sumX += x;
    state.bt.sumY += y;
    state.bt.sumXX += x * x;
    state.bt.sumYY += y * y;
    state.bt.sumXY += x * y;

    if (Math.sign(x) === Math.sign(y) && Math.sign(x) !== 0) state.bt.hit += 1;
  }

  state.bt.queue.push({ tsMs: nowMs, mid, pressure });

  if (state.bt.n < 10) {
    return { n: state.bt.n, corr: null, hitRate: null, horizonSec: state.bt.horizonSec };
  }

  const n = state.bt.n;
  const cov = n * state.bt.sumXY - state.bt.sumX * state.bt.sumY;
  const varX = n * state.bt.sumXX - state.bt.sumX * state.bt.sumX;
  const varY = n * state.bt.sumYY - state.bt.sumY * state.bt.sumY;
  const corr = varX > 0 && varY > 0 ? cov / Math.sqrt(varX * varY) : 0;

  return { n, corr, hitRate: state.bt.hit / Math.max(n, 1), horizonSec: state.bt.horizonSec };
}

async function sendAlert(message) {
  if (!alertWebhook) return;
  const now = Date.now();
  if (now - state.lastAlertAt < alertCooldownSec * 1000) return;
  state.lastAlertAt = now;
  try {
    await fetch(alertWebhook, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ content: message }),
    });
  } catch (e) {
    console.error('[alert] send failed', e.message);
  }
}

async function pollOpenInterest() {
  try {
    const observedTsMs = Date.now();
    const res = await fetch(OI_URL);
    if (!res.ok) throw new Error(`openInterest http ${res.status}`);
    const data = await res.json();
    const value = Number(data?.openInterest);
    if (!Number.isFinite(value)) throw new Error('openInterest parse failed');

    const prevValue = state.oi.value;
    const delta = Number.isFinite(prevValue) ? value - prevValue : null;
    const deltaPct = Number.isFinite(prevValue) && prevValue !== 0 ? delta / prevValue : null;
    const [bb] = bestBid();
    const [ba] = bestAsk();
    const mid = bb && ba ? (bb + ba) / 2 : null;
    const notionalUsd = mid ? value * mid : null;
    const sourceTsMs = Number.isFinite(Number(data?.time)) ? Number(data.time) : observedTsMs;

    state.oi.prevValue = prevValue;
    state.oi.value = value;
    state.oi.delta = delta;
    state.oi.deltaPct = deltaPct;
    state.oi.notionalUsd = notionalUsd;
    state.oi.sourceTsMs = sourceTsMs;
    state.oi.observedTsMs = observedTsMs;
    state.oi.fetchErrorCount = 0;

    if (oiOutFile) {
      writeLine(oiSink, oiOutFile, JSON.stringify({
        ts: new Date(observedTsMs).toISOString(),
        symbol: symbol.toUpperCase(),
        sourceTag,
        oi: value,
        oi_delta: delta,
        oi_delta_pct: deltaPct,
        oi_notional_usd: notionalUsd,
        oi_source_ts: new Date(sourceTsMs).toISOString(),
        oi_age_ms: observedTsMs - sourceTsMs,
      }));
    }
  } catch (e) {
    state.oi.fetchErrorCount += 1;
    console.error('[oi] poll failed', e.message);
  }
}

function enforceStorageCapMaybe(nowMs) {
  if (nowMs - lastTrimCheckMs < trimCheckEverySec * 1000) return;
  lastTrimCheckMs = nowMs;

  const ratio = Math.min(Math.max(trimTargetRatio, 0.5), 0.98);
  const specs = [
    { name: 'out', path: outFile, cap: maxOutBytes },
    { name: 'book', path: bookOutFile, cap: maxBookBytes },
    { name: 'bookRaw', path: bookRawOutFile, cap: maxBookRawBytes },
    { name: 'bookBucket', path: bookBucketOutFile, cap: maxBookBucketBytes },
    { name: 'trade', path: tradeOutFile, cap: maxTradeBytes },
    { name: 'tradeCompact', path: tradeCompactOutFile, cap: maxTradeCompactBytes },
    { name: 'feature', path: featureOutFile, cap: maxFeatureBytes },
    { name: 'oi', path: oiOutFile, cap: maxOiBytes },
  ].filter((x) => !!x.path && Number.isFinite(x.cap) && x.cap > 0);

  for (const s of specs) {
    const sz = fileSizeSafe(s.path);
    if (sz <= s.cap) continue;
    trimFileToTailBytes(s.path, Math.floor(s.cap * ratio));
  }
}

function compactMinuteKey(tsMs, side, price) {
  const bucketMs = tradeCompactIntervalSec * 1000;
  const bucketTsMs = Math.floor(tsMs / bucketMs) * bucketMs;
  const priceBucket = Math.round(price / tradeCompactPriceBucketUsd) * tradeCompactPriceBucketUsd;
  return `${bucketTsMs}|${side}|${priceBucket.toFixed(2)}`;
}

function flushTradeCompact(nowMs, force = false) {
  if (!tradeCompactOutFile || state.tradeCompact.size === 0) return;
  const cutoffBucketMs = Math.floor(nowMs / (tradeCompactIntervalSec * 1000)) * (tradeCompactIntervalSec * 1000);
  for (const [key, row] of [...state.tradeCompact.entries()]) {
    if (!force && row.bucketTsMs >= cutoffBucketMs) continue;
    writeLine(tradeCompactSink, tradeCompactOutFile, JSON.stringify({
      ts: new Date(row.bucketTsMs).toISOString(),
      symbol: row.symbol,
      side: row.side,
      intervalSec: tradeCompactIntervalSec,
      priceBucketUsd: tradeCompactPriceBucketUsd,
      price_bucket: row.price_bucket,
      qty_sum: row.qty_sum,
      notional_sum: row.notional_sum,
      trade_count: row.trade_count,
      max_qty: row.max_qty,
      max_notional: row.max_notional,
      vwap_price: row.notional_sum / Math.max(row.qty_sum, 1e-9),
      high_price: row.high_price,
      low_price: row.low_price,
    }));
    state.tradeCompact.delete(key);
  }
}

function computeAndFlush() {
  const [bb, bbQty] = bestBid();
  const [ba, baQty] = bestAsk();
  if (!bb || !ba || ba <= bb) return;

  const nowMs = Date.now();
  const mid = (bb + ba) / 2;
  const ts = new Date(nowMs).toISOString();
  const symbolUpper = symbol.toUpperCase();

  pushMidSample(nowMs, mid);
  const midStats = midWindowStats(mid);

  const spread = ba - bb;
  const spreadBps = mid > 0 ? (spread / mid) * 10000 : 0;
  const micropriceDenom = bbQty + baQty;
  const microprice = micropriceDenom > 0 ? ((ba * bbQty) + (bb * baQty)) / micropriceDenom : mid;
  const micropriceOffsetBps = mid > 0 ? ((microprice / mid) - 1) * 10000 : 0;

  const depthBid5 = depthWindowNotional('bid', mid, 5);
  const depthAsk5 = depthWindowNotional('ask', mid, 5);
  const depthBid10 = depthWindowNotional('bid', mid, 10);
  const depthAsk10 = depthWindowNotional('ask', mid, 10);
  const depthBid25 = depthWindowNotional('bid', mid, 25);
  const depthAsk25 = depthWindowNotional('ask', mid, 25);

  const tradeNotionalTotal = state.tradeBuyNotional + state.tradeSellNotional;
  const netAddCancelNotional = state.addNotional - state.cancelNotional;
  const netBidAddCancelNotional = state.addBidNotional - state.cancelBidNotional;
  const netAskAddCancelNotional = state.addAskNotional - state.cancelAskNotional;
  const tradeImbalanceNotional = imbalanceRatio(state.tradeBuyNotional, state.tradeSellNotional);
  const tradeImbalanceQty = imbalanceRatio(state.tradeBuyQty, state.tradeSellQty);
  const largeTradeCount = state.tradeEvents.filter((t) => t.notional >= largeTradeMinNotional).length;
  const vwap = tradeNotionalTotal > 0
    ? tradeNotionalTotal / Math.max(state.tradeBuyQty + state.tradeSellQty, 1e-9)
    : mid;
  const oiAgeMs = state.oi.observedTsMs ? nowMs - state.oi.observedTsMs : null;
  const bestBidQtyDelta = Number.isFinite(state.prevBestBidQty) ? bbQty - state.prevBestBidQty : null;
  const bestAskQtyDelta = Number.isFinite(state.prevBestAskQty) ? baQty - state.prevBestAskQty : null;
  const depthBid5Delta = Number.isFinite(state.prevDepthBid5) ? depthBid5 - state.prevDepthBid5 : null;
  const depthAsk5Delta = Number.isFinite(state.prevDepthAsk5) ? depthAsk5 - state.prevDepthAsk5 : null;

  if (nowMs - state.lastBookWriteMs >= bookWriteEverySec * 1000) {
    const bookRawRow = {
      ts,
      symbol: symbolUpper,
      sourceTag,
      mid,
      bids: topLevels('bid', rawTopLevelsToSave),
      asks: topLevels('ask', rawTopLevelsToSave),
    };

    const bookBucketRow = {
      ts,
      symbol: symbolUpper,
      sourceTag,
      mid,
      bucketSizeUsd,
      bids_bucketed: aggregateToBuckets('bid', mid, bucketSizeUsd),
      asks_bucketed: aggregateToBuckets('ask', mid, bucketSizeUsd),
    };

    if (bookOutFile) writeLine(bookSink, bookOutFile, JSON.stringify({ ...bookRawRow, ...bookBucketRow }));
    if (enableBookRaw && bookRawOutFile) writeLine(bookRawSink, bookRawOutFile, JSON.stringify(bookRawRow));
    if (bookBucketOutFile) writeLine(bookBucketSink, bookBucketOutFile, JSON.stringify(bookBucketRow));
    state.lastBookWriteMs = nowMs;
  }

  if (featureOutFile && nowMs - state.lastFeatureWriteMs >= featureWriteEverySec * 1000) {
    writeLine(featureSink, featureOutFile, JSON.stringify({
      ts,
      symbol: symbolUpper,
      sourceTag,
      mid,
      spread,
      spread_bps: spreadBps,
      best_bid: bb,
      best_bid_qty: bbQty,
      best_ask: ba,
      best_ask_qty: baQty,
      best_bid_qty_delta_window: bestBidQtyDelta,
      best_ask_qty_delta_window: bestAskQtyDelta,
      microprice,
      microprice_offset_bps: micropriceOffsetBps,
      depth_bid_notional_5bps: depthBid5,
      depth_ask_notional_5bps: depthAsk5,
      depth_bid_notional_10bps: depthBid10,
      depth_ask_notional_10bps: depthAsk10,
      depth_bid_notional_25bps: depthBid25,
      depth_ask_notional_25bps: depthAsk25,
      depth_bid_notional_5bps_delta_window: depthBid5Delta,
      depth_ask_notional_5bps_delta_window: depthAsk5Delta,
      book_imbalance_5bps: imbalanceRatio(depthBid5, depthAsk5),
      book_imbalance_10bps: imbalanceRatio(depthBid10, depthAsk10),
      book_imbalance_25bps: imbalanceRatio(depthBid25, depthAsk25),
      add_notional_window: state.addNotional,
      cancel_notional_window: state.cancelNotional,
      add_bid_notional_window: state.addBidNotional,
      add_ask_notional_window: state.addAskNotional,
      cancel_bid_notional_window: state.cancelBidNotional,
      cancel_ask_notional_window: state.cancelAskNotional,
      net_add_cancel_notional_window: netAddCancelNotional,
      net_bid_add_cancel_notional_window: netBidAddCancelNotional,
      net_ask_add_cancel_notional_window: netAskAddCancelNotional,
      bid_replenish_notional_window: netBidAddCancelNotional,
      ask_replenish_notional_window: netAskAddCancelNotional,
      buy_qty_window: state.tradeBuyQty,
      sell_qty_window: state.tradeSellQty,
      buy_notional_window: state.tradeBuyNotional,
      sell_notional_window: state.tradeSellNotional,
      net_trade_notional_window: state.tradeBuyNotional - state.tradeSellNotional,
      trade_imbalance_notional_window: tradeImbalanceNotional,
      trade_imbalance_qty_window: tradeImbalanceQty,
      trade_count_window: state.tradeCount,
      large_trade_count_window: largeTradeCount,
      vwap_window: vwap,
      oi: state.oi.value,
      oi_delta: state.oi.delta,
      oi_delta_pct: state.oi.deltaPct,
      oi_notional_usd: state.oi.notionalUsd,
      oi_source_ts: state.oi.sourceTsMs ? new Date(state.oi.sourceTsMs).toISOString() : null,
      oi_age_ms: oiAgeMs,
      oi_fetch_error_count: state.oi.fetchErrorCount,
      last_depth_age_ms: state.lastDepthMsgAt ? nowMs - state.lastDepthMsgAt : null,
      last_trade_age_ms: state.lastTradeMsgAt ? nowMs - state.lastTradeMsgAt : null,
      resync_count_1m: state.resyncReasons.length,
      mid_move_window_bps: midStats.midMoveWindowBps,
      mid_range_window_bps: midStats.midRangeWindowBps,
      realized_vol_window_bps: midStats.realizedVolWindowBps,
      window_sec: featureWriteEverySec,
      mid_window_sec: midWindowSec,
      oi_poll_every_sec: oiPollEverySec,
      large_trade_min_notional: largeTradeMinNotional,
    }));
    state.lastFeatureWriteMs = nowMs;
  }

  flushTradeCompact(nowMs);

  if (tradeOutFile && state.tradeEvents.length) {
    const batch = state.tradeEvents.map((t) => JSON.stringify({ ...t, sourceTag })).join('\n');
    writeLine(tradeSink, null, batch);
  }

  const liquidationSummary = {
    buyQty: state.liquidationBuyQty,
    sellQty: state.liquidationSellQty,
    buyNotional: state.liquidationBuyNotional,
    sellNotional: state.liquidationSellNotional,
    buyCount: state.liquidationBuyCount,
    sellCount: state.liquidationSellCount,
  };
  const forceOrderSummary = {
    buyQty: state.forceOrderBuyQty,
    sellQty: state.forceOrderSellQty,
    buyNotional: state.forceOrderBuyNotional,
    sellNotional: state.forceOrderSellNotional,
    buyCount: state.forceOrderBuyCount,
    sellCount: state.forceOrderSellCount,
  };
  state.liquidationWriteStats = liquidationSummary;
  state.forceOrderWriteStats = forceOrderSummary;
  if (liquidationOutFile) {
    writeLine(liquidationSink, liquidationOutFile, JSON.stringify({
      ts,
      symbol: symbolUpper,
      sourceTag,
      ...liquidationSummary,
      interval_sec: 1,
    }));
  }
  if (forceOrderOutFile) {
    writeLine(forceOrderSink, forceOrderOutFile, JSON.stringify({
      ts,
      symbol: symbolUpper,
      sourceTag,
      ...forceOrderSummary,
      interval_sec: 1,
    }));
  }

  enforceStorageCapMaybe(nowMs);
  safeWriteHealth();

  state.addNotional = 0;
  state.cancelNotional = 0;
  state.addBidNotional = 0;
  state.addAskNotional = 0;
  state.cancelBidNotional = 0;
  state.cancelAskNotional = 0;
  state.tradeBuyQty = 0;
  state.tradeSellQty = 0;
  state.tradeBuyNotional = 0;
  state.tradeSellNotional = 0;
  state.tradeCount = 0;
  state.tradeEvents = [];
  state.liquidationBuyQty = 0;
  state.liquidationSellQty = 0;
  state.liquidationBuyNotional = 0;
  state.liquidationSellNotional = 0;
  state.liquidationBuyCount = 0;
  state.liquidationSellCount = 0;
  state.forceOrderBuyQty = 0;
  state.forceOrderSellQty = 0;
  state.forceOrderBuyNotional = 0;
  state.forceOrderSellNotional = 0;
  state.forceOrderBuyCount = 0;
  state.forceOrderSellCount = 0;
  state.liquidationEvents = [];
  state.forceOrderEvents = [];
  state.prevBestBid = bb;
  state.prevBestAsk = ba;
  state.prevBestBidQty = bbQty;
  state.prevBestAskQty = baQty;
  state.prevDepthBid5 = depthBid5;
  state.prevDepthAsk5 = depthAsk5;
  state.prevMid = mid;
}

function handleDepth(msg) {
  if (typeof msg?.u !== 'number') return;
  state.lastDepthMsgAt = Date.now();

  if (!state.bookReady || state.syncing) {
    state.depthBuffer.push(msg);
    if (state.depthBuffer.length > 8000) state.depthBuffer.shift();
    return;
  }

  if (msg.u <= state.lastUpdateId) return;
  const hasGap = (msg.pu !== undefined && msg.pu !== state.lastUpdateId) || msg.U > state.lastUpdateId + 1;
  if (hasGap) {
    const reason = `sequence-gap last=${state.lastUpdateId} pu=${msg.pu} U=${msg.U} u=${msg.u}`;
    if (strictSeq) {
      void resyncDepth(reason);
      return;
    }
    safeWriteHealth('tolerated-gap');
  }

  applyDepthEvent(msg);
}

function handleTrade(msg) {
  state.lastTradeMsgAt = Date.now();
  const price = Number(msg.p);
  const qty = Number(msg.q);
  const notional = price * qty;
  state.tradeCount += 1;
  const side = msg.m ? 'sell' : 'buy';

  if (msg.m) {
    state.tradeSellQty += qty;
    state.tradeSellNotional += notional;
  } else {
    state.tradeBuyQty += qty;
    state.tradeBuyNotional += notional;
  }

  const tradeTsMs = msg.T || Date.now();
  const tradeSymbol = symbol.toUpperCase();
  state.tradeEvents.push({
    ts: new Date(tradeTsMs).toISOString(),
    symbol: tradeSymbol,
    side,
    price,
    qty,
    notional,
  });

  const compactKey = compactMinuteKey(tradeTsMs, side, price);
  const priceBucket = Math.round(price / tradeCompactPriceBucketUsd) * tradeCompactPriceBucketUsd;
  const prev = state.tradeCompact.get(compactKey) || {
    bucketTsMs: Math.floor(tradeTsMs / (tradeCompactIntervalSec * 1000)) * (tradeCompactIntervalSec * 1000),
    symbol: tradeSymbol,
    side,
    price_bucket: priceBucket,
    qty_sum: 0,
    notional_sum: 0,
    trade_count: 0,
    max_qty: 0,
    max_notional: 0,
    high_price: price,
    low_price: price,
  };
  prev.qty_sum += qty;
  prev.notional_sum += notional;
  prev.trade_count += 1;
  prev.max_qty = Math.max(prev.max_qty, qty);
  prev.max_notional = Math.max(prev.max_notional, notional);
  prev.high_price = Math.max(prev.high_price, price);
  prev.low_price = Math.min(prev.low_price, price);
  state.tradeCompact.set(compactKey, prev);
}

function getForceOrderSide(msg) {
  const order = msg?.o || msg?.order || msg;
  const side = String(order?.S || order?.side || order?.ps || '').toLowerCase();
  if (side === 'buy' || side === 'sell') return side;
  return order?.m ? 'sell' : 'buy';
}

function getForceOrderOrder(msg) {
  return msg?.o || msg?.order || msg || {};
}

function normalizeForcedOrderMessage(msg, source) {
  const order = getForceOrderOrder(msg);
  const side = getForceOrderSide(msg);
  const price = Number(order?.p ?? order?.ap ?? order?.price ?? 0);
  const qty = Number(order?.q ?? order?.q ?? order?.origQty ?? order?.quantity ?? order?.l ?? 0);
  const notional = price * qty;
  const tsMs = Number(order?.T ?? msg?.T ?? msg?.E ?? Date.now());
  return {
    ts: new Date(Number.isFinite(tsMs) ? tsMs : Date.now()).toISOString(),
    ts_ms: Number.isFinite(tsMs) ? tsMs : Date.now(),
    symbol: String(order?.s || msg?.s || symbol).toUpperCase(),
    sourceTag,
    source,
    side,
    price,
    qty,
    notional,
    status: order?.X || order?.status || null,
    order_type: order?.o || order?.ot || order?.type || null,
    raw: msg,
  };
}

function recordForcedOrder(statePrefix, row) {
  const qtyKey = `${statePrefix}${row.side === 'buy' ? 'Buy' : 'Sell'}Qty`;
  const notionalKey = `${statePrefix}${row.side === 'buy' ? 'Buy' : 'Sell'}Notional`;
  const countKey = `${statePrefix}${row.side === 'buy' ? 'Buy' : 'Sell'}Count`;
  state[qtyKey] += row.qty;
  state[notionalKey] += row.notional;
  state[countKey] += 1;
}

function appendForcedOrderEvent(statePrefix, listName, compactName, row, stream, outFile) {
  state[listName].push(row);
  const compactKey = `${Math.floor(row.ts_ms / 1000)}|${row.side}|${Math.round(row.price / 10) * 10}`;
  const prev = state[compactName].get(compactKey) || {
    tsMs: Math.floor(row.ts_ms / 1000) * 1000,
    symbol: row.symbol,
    side: row.side,
    qty_sum: 0,
    notional_sum: 0,
    trade_count: 0,
    min_price: row.price,
    max_price: row.price,
  };
  prev.qty_sum += row.qty;
  prev.notional_sum += row.notional;
  prev.trade_count += 1;
  prev.min_price = Math.min(prev.min_price, row.price);
  prev.max_price = Math.max(prev.max_price, row.price);
  state[compactName].set(compactKey, prev);
  if (outFile) writeLine(stream, outFile, JSON.stringify(row));
}

import { WebSocket } from 'ws';

function connectDepth() {
  const seq = ++depthSocketSeq;
  activeDepthSeq = seq;
  const ws = new WebSocket(DEPTH_WS);
  depthSocket = ws;

  ws.onopen = () => {
    if (seq !== activeDepthSeq) return;
    console.error('[depth] connected');
  };

  ws.onmessage = (ev) => {
    if (seq !== activeDepthSeq) return;
    try {
      handleDepth(JSON.parse(ev.data.toString()));
    } catch (e) {
      console.error('[depth] parse', e.message);
    }
  };

  ws.onclose = () => {
    if (seq !== activeDepthSeq) return;
    if (isShuttingDown) return;
    if (depthReconnectTimer) clearTimeout(depthReconnectTimer);
    console.error('[depth] closed, reconnecting in 1s');
    depthReconnectTimer = setTimeout(() => {
      if (!state.syncing && !resyncInFlight && !isShuttingDown) connectDepth();
    }, 1000);
  };

  ws.onerror = (e) => {
    if (seq !== activeDepthSeq) return;
    console.error('[depth] error', e.message || e.type || e);
  };
}

function connectTrade() {
  const seq = ++tradeSocketSeq;
  activeTradeSeq = seq;
  const ws = new WebSocket(TRADE_WS);
  tradeSocket = ws;

  if (tradeReconnectTimer) {
    clearTimeout(tradeReconnectTimer);
    tradeReconnectTimer = null;
  }

  ws.onopen = () => {
    if (seq !== activeTradeSeq) return;
    state.lastTradeMsgAt = 0;
    console.error('[trade] connected');
  };

  ws.onmessage = (ev) => {
    if (seq !== activeTradeSeq) return;
    try {
      handleTrade(JSON.parse(ev.data.toString()));
    } catch (e) {
      console.error('[trade] parse', e.message);
    }
  };

  ws.onclose = () => {
    if (seq !== activeTradeSeq) return;
    if (isShuttingDown) return;
    if (tradeReconnectTimer) clearTimeout(tradeReconnectTimer);
    console.error('[trade] closed, reconnecting in 1s');
    tradeReconnectTimer = setTimeout(() => {
      if (!isShuttingDown && seq === activeTradeSeq) connectTrade();
    }, 1000);
  };

  ws.onerror = (e) => {
    if (seq !== activeTradeSeq) return;
    console.error('[trade] error', e.message || e.type || e);
  };
}

function connectForcedOrder(kind, url, socketRefSetter, timerRefGetter, timerRefSetter, seqRefGetter, seqRefSetter, statePrefix, listName, compactName, outFile, stream) {
  const seq = seqRefSetter();
  const ws = new WebSocket(url);
  socketRefSetter(ws);
  if (timerRefGetter()) {
    clearTimeout(timerRefGetter());
    timerRefSetter(null);
  }

  ws.onopen = () => {
    if (seq !== seqRefGetter()) return;
    state[`${kind}LastMsgAt`] = 0;
    state[`${kind}Connected`] = true;
    console.error(`[${kind}] connected`);
  };

  ws.onmessage = (ev) => {
    if (seq !== seqRefGetter()) return;
    try {
      const msg = JSON.parse(ev.data.toString());
      const row = normalizeForcedOrderMessage(msg, kind);
      state[`${kind}LastMsgAt`] = Date.now();
      recordForcedOrder(statePrefix, row);
      appendForcedOrderEvent(statePrefix, listName, compactName, row, stream, outFile);
    } catch (e) {
      console.error(`[${kind}] parse`, e.message);
    }
  };

  ws.onclose = () => {
    if (seq !== seqRefGetter()) return;
    if (isShuttingDown) return;
    if (timerRefGetter()) clearTimeout(timerRefGetter());
    state[`${kind}Connected`] = false;
    console.error(`[${kind}] closed, reconnecting in 1s`);
    timerRefSetter(setTimeout(() => {
      if (!isShuttingDown && seq === seqRefGetter()) {
        connectForcedOrder(kind, url, socketRefSetter, timerRefGetter, timerRefSetter, seqRefGetter, seqRefSetter, statePrefix, listName, compactName, outFile, stream);
      }
    }, 1000));
  };

  ws.onerror = (e) => {
    if (seq !== seqRefGetter()) return;
    console.error(`[${kind}] error`, e.message || e.type || e);
  };
}

function connectLiquidation() {
  const seq = ++liquidationSocketSeq;
  activeLiquidationSeq = seq;
  return connectForcedOrder('liquidation', LIQUIDATION_WS, (ws) => { liquidationSocket = ws; }, () => liquidationReconnectTimer, (v) => { liquidationReconnectTimer = v; }, () => activeLiquidationSeq, () => seq, 'liquidation', 'liquidationEvents', 'liquidationCompact', liquidationOutFile, liquidationSink);
}

function connectForceOrder() {
  const seq = ++forceOrderSocketSeq;
  activeForceOrderSeq = seq;
  return connectForcedOrder('forceOrder', FORCEORDER_WS, (ws) => { forceOrderSocket = ws; }, () => forceOrderReconnectTimer, (v) => { forceOrderReconnectTimer = v; }, () => activeForceOrderSeq, () => seq, 'forceOrder', 'forceOrderEvents', 'forceOrderCompact', forceOrderOutFile, forceOrderSink);
}

function reconnectTrade(reason) {
  if (isShuttingDown) return;
  if (tradeReconnectTimer) {
    clearTimeout(tradeReconnectTimer);
    tradeReconnectTimer = null;
  }
  state.lastTradeMsgAt = 0;
  activeTradeSeq = ++tradeSocketSeq;
  try {
    if (typeof tradeSocket?.terminate === 'function') tradeSocket.terminate();
    else tradeSocket?.close();
  } catch {}
  console.error(`[trade] reconnect reason=${reason} at ${new Date().toISOString()}`);
  connectTrade();
}

function watchdog() {
  const now = Date.now();
  if (state.bookReady && state.lastDepthMsgAt && now - state.lastDepthMsgAt > staleDepthMs) {
    void resyncDepth(`stale-depth ${now - state.lastDepthMsgAt}ms`);
  }
  if (state.lastTradeMsgAt && now - state.lastTradeMsgAt > staleTradeMs) {
    console.error(`[trade] stale ${now - state.lastTradeMsgAt}ms`);
    reconnectTrade(`stale ${now - state.lastTradeMsgAt}ms`);
    safeWriteHealth('trade-reconnect');
  }
  if (state.liquidationLastMsgAt && now - state.liquidationLastMsgAt > staleTradeMs) {
    if (!isShuttingDown && !liquidationReconnectTimer) {
      console.error(`[liquidation] stale ${now - state.liquidationLastMsgAt}ms`);
      if (typeof liquidationSocket?.terminate === 'function') liquidationSocket.terminate(); else liquidationSocket?.close();
      liquidationReconnectTimer = setTimeout(() => { if (!isShuttingDown) connectLiquidation(); }, 1000);
    }
  }
  if (state.forceOrderLastMsgAt && now - state.forceOrderLastMsgAt > staleTradeMs) {
    if (!isShuttingDown && !forceOrderReconnectTimer) {
      console.error(`[forceOrder] stale ${now - state.forceOrderLastMsgAt}ms`);
      if (typeof forceOrderSocket?.terminate === 'function') forceOrderSocket.terminate(); else forceOrderSocket?.close();
      forceOrderReconnectTimer = setTimeout(() => { if (!isShuttingDown) connectForceOrder(); }, 1000);
    }
  }
}


function shutdown() {
  isShuttingDown = true;
  try { flushTradeCompact(Date.now(), true); } catch {}
  if (depthReconnectTimer) clearTimeout(depthReconnectTimer);
  if (tradeReconnectTimer) clearTimeout(tradeReconnectTimer);
  if (liquidationReconnectTimer) clearTimeout(liquidationReconnectTimer);
  if (forceOrderReconnectTimer) clearTimeout(forceOrderReconnectTimer);
  if (oiTimer) clearInterval(oiTimer);
  state.liquidationConnected = false;
  state.forceOrderConnected = false;
  try { depthSocket?.close(); } catch {}
  try { tradeSocket?.close(); } catch {}
  try { liquidationSocket?.close(); } catch {}
  try { forceOrderSocket?.close(); } catch {}
  if (loopTimer) clearInterval(loopTimer);
  if (watchTimer) clearInterval(watchTimer);
  if (stopTimer) clearTimeout(stopTimer);
  void Promise.allSettled([
    outSink?.close(),
    bookSink?.close(),
    bookRawSink?.close(),
    bookBucketSink?.close(),
    tradeSink?.close(),
    tradeCompactSink?.close(),
    liquidationSink?.close(),
    forceOrderSink?.close(),
    featureSink?.close(),
    oiSink?.close(),
  ].filter(Boolean)).then(() => {
    safeWriteHealth('shutdown');
    process.exit(0);
  });
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

connectDepth();
connectTrade();
connectLiquidation();
connectForceOrder();
await initSnapshotAndSync();
await pollOpenInterest();

oiTimer = setInterval(() => {
  void pollOpenInterest();
}, oiPollEverySec * 1000);

loopTimer = setInterval(() => {
  if (state.bookReady) computeAndFlush();
}, loopEveryMs);

watchTimer = setInterval(watchdog, 1000);

if (seconds > 0) {
  stopTimer = setTimeout(() => {
    console.error(`[main] stop after ${seconds}s`);
    shutdown();
  }, seconds * 1000);
}
