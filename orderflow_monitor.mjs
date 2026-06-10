#!/usr/bin/env node
/**
 * orderflow_monitor.mjs — btc-receiver v3.00 main entry point
 *
 * Usage:
 *   node orderflow_monitor.mjs --help
 *   node orderflow_monitor.mjs --config config.v3.json --seconds 5 --markets binance_spot,binance_perp
 *   node orderflow_monitor.mjs --config config.v3.json --seconds 5 --markets binance_spot,binance_perp --output data/live_v3_smoke
 */

import fs from 'node:fs';
import path from 'node:path';
import { BinanceSpotConnector, BinancePerpConnector } from './lib/binance-connector.mjs';
import { BybitConnector } from './lib/bybit-connector.mjs';
import { OkxConnector } from './lib/okx-connector.mjs';
import { CoinbaseConnector } from './lib/coinbase-connector.mjs';
import { HyperliquidConnector } from './lib/hyperliquid-connector.mjs';
import { TradeAggregator } from './lib/trade-aggregator.mjs';
import { FeatureComputer } from './lib/feature-computer.mjs';
import { BufferedWriter } from './lib/buffered-writer.mjs';
import { HealthMonitor } from './lib/health-monitor.mjs';
import { DerivativesHelper } from './lib/derivatives-helper.mjs';
import { MarketDataCollector } from './lib/market-data-collector.mjs';

// ====== Arg parser ======

function help() {
  console.log(`
btc-receiver v3.00 — BTC orderbook & trade receiver

Usage:
  node orderflow_monitor.mjs --config <path> [options]

Options:
  --help                          Show this help
  --config <path>                 Config JSON file (required)
  --seconds <N>                   Run for N seconds then exit (0 = run indefinitely)
  --markets <list>                Comma-separated market list (default: from config)
  --output <dir>                  Override output base path
  --selfTestReconnectAfterMs <N>  Close sockets after N ms for reconnect smoke test
`);
  process.exit(0);
}

function arg(name, def) {
  const idx = process.argv.indexOf(`--${name}`);
  if (idx >= 0 && idx + 1 < process.argv.length) return process.argv[idx + 1];
  // Also support --name=value
  for (const a of process.argv) {
    if (a.startsWith(`--${name}=`)) return a.slice(`--${name}=`.length);
  }
  return def;
}

function hasFlag(name) {
  return process.argv.includes(`--${name}`);
}

if (hasFlag('help')) help();

// ====== Load config ======
const configPath = arg('config', 'config.v3.json');
let config;
try {
  const raw = fs.readFileSync(configPath, 'utf-8');
  config = JSON.parse(raw);
} catch (err) {
  console.error(`[main] Failed to load config from ${configPath}: ${err.message}`);
  process.exit(1);
}

const outputBase = arg('output', config.output.base_path);
const seconds = parseInt(arg('seconds', '0'), 10);
const marketsArg = arg('markets', '');
const enabledMarkets = marketsArg
  ? marketsArg.split(',').map(s => s.trim()).filter(Boolean)
  : Object.keys(config.markets).filter(m => config.markets[m].enabled);
const selfTestReconnectAfterMs = parseInt(arg('selfTestReconnectAfterMs', '0'), 10);

// ====== Connector class map ======
const CONNECTOR_CLASSES = {
  binance_spot: BinanceSpotConnector,
  binance_perp: BinancePerpConnector,
  bybit_perp: BybitConnector,
  okx_perp: OkxConnector,
  coinbase_spot: CoinbaseConnector,
  hyperliquid_perp: HyperliquidConnector,
};

// ====== Initialize components ======
const connectors = new Map();
const aggregators = new Map();
const books = new Map();

// Writers: trades/{market}.jsonl, book/{market}.jsonl, liquidations/{market}.jsonl, features.jsonl, health.jsonl
const tradeWriters = new Map();
const bookWriters = new Map();
const liquidationWriters = new Map();
const featuresWriter = new BufferedWriter(path.join(outputBase, 'features.jsonl'), {
  flushIntervalMs: config.output.flush_features_ms ?? 200,
});
const healthMonitor = new HealthMonitor(path.join(outputBase, 'health.jsonl'), {
  intervalMs: 1000,
});

const derivativesHelper = new DerivativesHelper(outputBase, {
  intervalMs: 5000,
});

const marketDataCollector = new MarketDataCollector(outputBase, {
  intervalMs: config.tick?.market_data_ms ?? 60000,
});

const featureComputer = new FeatureComputer();

// ====== Start connectors ======
async function startConnector(market) {
  const ConnectorClass = CONNECTOR_CLASSES[market];
  if (!ConnectorClass) {
    console.error(`[main] unknown market: ${market}`);
    return;
  }
  const cfg = config.markets[market];
  const connector = new ConnectorClass(cfg);

  // Create aggregator and book ref
  const aggregator = new TradeAggregator(market, 1000);
  aggregators.set(market, aggregator);
  books.set(market, connector.book);

  // Create writers
  const basePath = outputBase;
  tradeWriters.set(market, new BufferedWriter(path.join(basePath, 'trades', `${market}.jsonl`), {
    flushIntervalMs: config.output.flush_trades_ms ?? 200,
  }));
  bookWriters.set(market, new BufferedWriter(path.join(basePath, 'book', `${market}.jsonl`), {
    flushIntervalMs: config.output.flush_book_ms ?? 1000,
  }));
  liquidationWriters.set(market, new BufferedWriter(path.join(basePath, 'liquidations', `${market}.jsonl`), {
    flushIntervalMs: config.output.flush_liquidations_ms ?? 200,
  }));

  // Wire events
  connector.on('trade', async (tradeEvent) => {
    aggregator.addTrade(tradeEvent);
    // Direct trade write (optional — also writes aggregated)
  });

  connector.on('depth', async (depthEvent) => {
    // Book updates are applied inside connector — nothing extra needed here.
    // Periodically we write book snapshots in the tick loop.
  });

  connector.on('liquidation', async (row) => {
    liquidationWriters.get(market)?.write(row);
  });

  connector.on('error', ({ message }) => {
    console.error(`[${market}] error:`, message);
  });

  connector.on('stateChange', (from, to) => {
    console.log(`[${market}] state: ${from} → ${to}`);
    healthMonitor.updateConnector(market, connector.getStats());
  });

  connectors.set(market, connector);
  healthMonitor.updateConnector(market, connector.getStats());

  // Connect
  try {
    await connector.connect();
    await connector._syncBook();
  } catch (err) {
    console.error(`[main] ${market} initial connect failed:`, err.message);
  }
}

// ====== Main loop ======
async function main() {
  console.log(`[main] btc-receiver v3.00 starting with markets: ${enabledMarkets.join(', ')}`);
  console.log(`[main] output base: ${outputBase}`);

  // Start all connectors
  const startPromises = enabledMarkets.map(m => startConnector(m));
  await Promise.allSettled(startPromises);

  // Register perp markets for auxiliary data collection
  const PERP_MARKETS = ['binance_perp', 'bybit_perp', 'okx_perp', 'hyperliquid_perp'];
  for (const market of enabledMarkets) {
    if (PERP_MARKETS.includes(market)) {
      derivativesHelper.registerMarket(market, {});
    }
  }

  // Register all markets for REST market data collection
  let hasCoinbase = false;
  for (const market of enabledMarkets) {
    const md = config.markets[market]?.marketData;
    if (!md) continue;
    const type = PERP_MARKETS.includes(market) ? 'perp' : 'spot';
    const collect = {};
    if (md.lsratio) collect.lsratio = true;
    if (md.takervol) collect.takervol = true;
    marketDataCollector.registerMarket(market, { type, urls: md, collect });
    if (market === 'coinbase_spot') hasCoinbase = true;
  }
  // Coinbase Premium Index (needs binance_spot + coinbase_spot both registered)
  if (hasCoinbase && enabledMarkets.includes('binance_spot')) {
    marketDataCollector.registerPremium();
  }

  // Start health monitor
  healthMonitor.start();

  // Start derivatives helper
  derivativesHelper.start();

  // Start market data collector
  marketDataCollector.start();

  // Self-test reconnect trigger
  if (selfTestReconnectAfterMs > 0) {
    setTimeout(() => {
      for (const [market, conn] of connectors) {
        console.log(`[main] self-test: closing ${market} socket`);
        if (conn._ws) {
          try { conn._ws.close(1000, 'self-test reconnect'); } catch {}
        }
      }
    }, selfTestReconnectAfterMs);
  }

  // Tick loop
  const tickMs = config.tick?.feature_ms ?? 1000;
  const bookSnapshotMs = config.tick?.book_snapshot_ms ?? 30000;
  let lastBookSnapshot = 0;

  const tick = () => {
    const now = Date.now();

    // Flush trade aggregators (always, preserves buffer during reconnect)
    for (const [market, aggregator] of aggregators) {
      const aggTrade = aggregator.flushIfDue(now);
      if (aggTrade) {
        // Write aggregated trade row
        tradeWriters.get(market)?.write(aggTrade);
      }

      // Compute feature — skip if connector is not running or book is empty
      // Prevents silent bad-data rows during reconnect (empty book after _resetBook)
      const connector = connectors.get(market);
      const book = books.get(market);
      if (connector && connector.getState() === 'running' && book && !book.isEmpty()) {
        const feature = featureComputer.compute(market, book, aggTrade, now);
        featuresWriter.write(feature);
      }
    }

    // Book snapshot — skip for non-running connectors or empty books
    if (now - lastBookSnapshot >= bookSnapshotMs) {
      lastBookSnapshot = now;
      for (const [market, book] of books) {
        const connector = connectors.get(market);
        if (connector && connector.getState() === 'running' && !book.isEmpty()) {
          const snap = book.toSnapshot(now);
          bookWriters.get(market)?.write(snap);
        }
      }
    }

    // Update health
    for (const [market, conn] of connectors) {
      healthMonitor.updateConnector(market, conn.getStats());
    }
  };

  // Run tick every tickMs
  const tickTimer = setInterval(tick, tickMs);

  // Graceful shutdown
  const shutdown = async () => {
    console.log('[main] shutting down...');
    clearInterval(tickTimer);

    for (const [, conn] of connectors) {
      conn.disconnect();
    }

    // Flush remaining trade aggregator buffers before closing writers
    for (const [market, aggregator] of aggregators) {
      const aggTrade = aggregator.flushNow();
      if (aggTrade) {
        tradeWriters.get(market)?.write(aggTrade);
      }
    }

    // Flush all writers
    const writerFlushPromises = [];
    for (const w of tradeWriters.values()) writerFlushPromises.push(w.close());
    for (const w of bookWriters.values()) writerFlushPromises.push(w.close());
    for (const w of liquidationWriters.values()) writerFlushPromises.push(w.close());
    writerFlushPromises.push(featuresWriter.close());
    writerFlushPromises.push(healthMonitor.close());
    writerFlushPromises.push(derivativesHelper.close());
    writerFlushPromises.push(marketDataCollector.close());
    await Promise.allSettled(writerFlushPromises);

    console.log('[main] shutdown complete');
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  // Duration limit
  if (seconds > 0) {
    setTimeout(shutdown, seconds * 1000);
  }
}

main().catch(err => {
  console.error('[main] fatal error:', err);
  process.exit(1);
});
