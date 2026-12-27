'use strict';

const http = require('node:http');
const express = require('express');
const { Server } = require('socket.io');
const ccxt = require('ccxt').pro;

const PORT = Number(process.env.PORT) || 10000;
const FRONTEND_ORIGIN = (process.env.FRONTEND_ORIGIN || '*').split(',').map(v => v.trim()).filter(Boolean);
const EXCHANGES = ['binance', 'bybit', 'bitget', 'mexc', 'kucoin'];
const TIMEFRAMES = ['1m', '3m', '5m', '15m', '30m', '1h', '4h', '1d'];
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

const app = express();
app.disable('x-powered-by');
app.get('/', (_req, res) => res.json({ name: 'CCXT Pro Market Data Test API', status: 'ok', endpoints: ['/health', '/api/exchanges'] }));
app.get('/health', (_req, res) => res.json({ status: 'ok', timestamp: Date.now() }));
app.get('/api/exchanges', (_req, res) => {
  const data = EXCHANGES.map(id => {
    const Exchange = ccxt[id];
    if (!Exchange) return { id, available: false };
    const instance = new Exchange();
    return {
      id,
      available: true,
      capabilities: {
        ticker: Boolean(instance.has.watchTicker),
        ohlcv: Boolean(instance.has.watchOHLCV),
        trades: Boolean(instance.has.watchTrades),
        orderBook: Boolean(instance.has.watchOrderBook)
      }
    };
  });
  res.json(data);
});

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: FRONTEND_ORIGIN.includes('*') ? '*' : FRONTEND_ORIGIN, methods: ['GET', 'POST'] },
  transports: ['websocket', 'polling']
});

function validText(value, max = 40) {
  return typeof value === 'string' && value.length > 0 && value.length <= max;
}

io.on('connection', socket => {
  console.log(`[socket] connected ${socket.id}`);
  let activeSession = null;

  async function stopSession() {
    const session = activeSession;
    activeSession = null;
    if (!session) return;
    session.running = false;
    if (session.exchange) {
      try { await session.exchange.close(); }
      catch (error) { console.warn('[ccxt] close:', error.message); }
    }
    socket.emit('market:stopped');
  }

  function sendError(stream, error, retrying = true) {
    socket.emit('market:error', {
      stream,
      message: error && error.message ? error.message : String(error),
      retrying,
      timestamp: Date.now()
    });
  }

  async function runStream(session, stream, method, transform) {
    let failures = 0;
    while (session.running && activeSession === session) {
      try {
        const result = await method();
        if (!session.running || activeSession !== session) break;
        failures = 0;
        const data = transform(result);
        if (data !== undefined && data !== null) {
          socket.emit('market:data', {
            exchange: session.exchangeId,
            symbol: session.symbol,
            stream,
            timestamp: Date.now(),
            data
          });
        }
      } catch (error) {
        if (!session.running || activeSession !== session) break;
        failures += 1;
        sendError(stream, error, true);
        await sleep(Math.min(1000 * (2 ** Math.min(failures, 5)), 30000));
      }
    }
  }

  socket.on('market:subscribe', async (request = {}) => {
    try {
      await stopSession();
      const exchangeId = String(request.exchange || '').toLowerCase();
      const symbol = String(request.symbol || '').trim().toUpperCase();
      const timeframe = String(request.timeframe || '1m');

      if (!EXCHANGES.includes(exchangeId)) throw new Error('Choose one of the supported exchanges.');
      if (!validText(symbol, 30) || !/^[A-Z0-9]+\/[A-Z0-9]+(?::[A-Z0-9]+)?$/.test(symbol)) {
        throw new Error('Enter a symbol in CCXT format, for example BTC/USDT.');
      }
      if (!TIMEFRAMES.includes(timeframe)) throw new Error('Unsupported timeframe for this test app.');

      const Exchange = ccxt[exchangeId];
      if (!Exchange) throw new Error(`CCXT exchange ${exchangeId} is unavailable in this installation.`);
      const exchange = new Exchange({ enableRateLimit: true, timeout: 30000 });
      const session = { exchange, exchangeId, symbol, timeframe, running: true };
      activeSession = session;

      socket.emit('market:status', { status: 'loading-markets', exchange: exchangeId, symbol });
      await exchange.loadMarkets();
      if (!session.running || activeSession !== session) {
        await exchange.close();
        return;
      }
      if (!exchange.markets[symbol]) throw new Error(`${symbol} is not listed on ${exchangeId}. Check the exchange's CCXT unified symbol.`);

      const checks = [
        ['ticker', 'watchTicker'], ['candles', 'watchOHLCV'],
        ['trades', 'watchTrades'], ['orderbook', 'watchOrderBook']
      ];
      const supported = checks.filter(([, capability]) => Boolean(exchange.has[capability]));
      socket.emit('market:status', {
        status: 'subscribed', exchange: exchangeId, symbol,
        capabilities: Object.fromEntries(checks.map(([name, key]) => [name, Boolean(exchange.has[key])])),
        message: 'Markets loaded. Starting supported WebSocket streams.'
      });

      const tasks = [];
      if (exchange.has.watchTicker) {
        tasks.push(runStream(session, 'ticker', () => exchange.watchTicker(symbol), value => value));
      }
      if (exchange.has.watchOHLCV) {
        tasks.push(runStream(session, 'candles', () => exchange.watchOHLCV(symbol, timeframe), rows => rows));
      }
      if (exchange.has.watchTrades) {
        tasks.push(runStream(session, 'trades', () => exchange.watchTrades(symbol), rows => rows.slice(-10)));
      }
      if (exchange.has.watchOrderBook) {
        tasks.push(runStream(session, 'orderbook', () => exchange.watchOrderBook(symbol, 10), book => ({
          timestamp: book.timestamp,
          datetime: book.datetime,
          nonce: book.nonce,
          bids: (book.bids || []).slice(0, 10),
          asks: (book.asks || []).slice(0, 10)
        })));
      }
      if (!supported.length) throw new Error('This exchange exposes none of the requested CCXT Pro watch methods.');
      session.tasks = tasks;
    } catch (error) {
      sendError('subscription', error, false);
      if (activeSession) {
        activeSession.running = false;
        try { await activeSession.exchange.close(); } catch (_) {}
        activeSession = null;
      }
      socket.emit('market:status', { status: 'error', message: error.message });
    }
  });

  socket.on('market:unsubscribe', () => { stopSession().catch(error => sendError('unsubscribe', error, false)); });
  socket.on('disconnect', () => {
    console.log(`[socket] disconnected ${socket.id}`);
    stopSession().catch(error => console.warn('[socket] cleanup:', error.message));
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`CCXT Pro test backend listening on 0.0.0.0:${PORT}`);
  console.log(`Allowed frontend origins: ${FRONTEND_ORIGIN.join(', ')}`);
});

async function shutdown(signal) {
  console.log(`[server] ${signal}; shutting down`);
  io.close(() => server.close(() => process.exit(0)));
  setTimeout(() => process.exit(0), 10000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
