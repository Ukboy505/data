'use strict';

(() => {
  const $ = id => document.getElementById(id);
  const state = { socket: null, connected: false };
  const savedUrl = localStorage.getItem('ccxt-test-backend-url');
  if (savedUrl) $('backendUrl').value = savedUrl;

  function log(message, kind = 'muted') {
    const row = document.createElement('div');
    row.className = `log-entry ${kind}`;
    const time = document.createElement('span');
    time.className = 'time';
    time.textContent = new Date().toLocaleTimeString();
    row.append(time, document.createTextNode(message));
    $('eventLog').prepend(row);
    while ($('eventLog').children.length > 150) $('eventLog').lastChild.remove();
  }

  function badge(status, label) {
    $('connectionBadge').className = `badge ${status}`;
    $('connectionBadge').querySelector('span').textContent = label;
  }

  function status(message) { $('statusText').textContent = message; }
  function format(value, digits = 8) {
    if (value === null || value === undefined || value === '') return '—';
    const n = Number(value);
    return Number.isFinite(n) ? n.toLocaleString(undefined, { maximumFractionDigits: digits }) : String(value);
  }
  function time(value) {
    if (!value) return '—';
    const date = new Date(value);
    return Number.isNaN(date.getTime()) ? '—' : date.toLocaleTimeString();
  }
  function markStream(name) {
    const el = $(`${name}State`);
    if (el) { el.textContent = 'LIVE'; el.classList.add('live'); }
  }
  function resetStreams() {
    for (const name of ['ticker', 'candles', 'trades', 'orderbook']) {
      const el = $(`${name}State`);
      el.textContent = 'Waiting'; el.classList.remove('live');
    }
  }
  function renderTicker(ticker) {
    $('lastPrice').textContent = format(ticker.last);
    $('change24h').textContent = ticker.percentage == null ? '—' : `${format(ticker.percentage, 3)}%`;
    $('change24h').className = ticker.percentage > 0 ? 'positive' : ticker.percentage < 0 ? 'negative' : '';
    $('baseVolume').textContent = format(ticker.baseVolume, 4);
    $('lastUpdate').textContent = time(ticker.timestamp);
    $('priceChange').textContent = `Bid ${format(ticker.bid)} · Ask ${format(ticker.ask)}`;
    $('tickerData').textContent = JSON.stringify(ticker, null, 2);
    $('exchangeLabel').textContent = `${$('exchange').value} · ${$('symbol').value.toUpperCase()}`;
    markStream('ticker');
  }
  function renderCandles(rows) {
    const valid = Array.isArray(rows) ? rows.slice(-12).reverse() : [];
    $('candlesData').replaceChildren();
    if (!valid.length) { $('candlesData').innerHTML = '<tr><td colspan="6" class="empty">No candle rows received.</td></tr>'; return; }
    for (const row of valid) {
      const tr = document.createElement('tr');
      const values = [time(row[0]), ...row.slice(1, 6).map((v, i) => format(v, i === 4 ? 5 : 8))];
      for (const value of values) { const td = document.createElement('td'); td.textContent = value; tr.append(td); }
      $('candlesData').append(tr);
    }
    markStream('candles');
  }
  function renderTrades(trades) {
    const rows = Array.isArray(trades) ? trades.slice(-10).reverse() : [];
    $('tradesData').replaceChildren();
    if (!rows.length) { $('tradesData').innerHTML = '<tr><td colspan="4" class="empty">No trades received.</td></tr>'; return; }
    for (const trade of rows) {
      const tr = document.createElement('tr');
      const values = [time(trade.timestamp), trade.side || '—', format(trade.price), format(trade.amount)];
      values.forEach((value, i) => { const td = document.createElement('td'); td.textContent = value; if (i === 1) td.className = trade.side === 'buy' ? 'positive' : trade.side === 'sell' ? 'negative' : ''; tr.append(td); });
      $('tradesData').append(tr);
    }
    markStream('trades');
  }
  function renderBook(book) {
    const bids = book.bids || [], asks = book.asks || [];
    $('orderbookData').replaceChildren();
    for (let i = 0; i < Math.max(bids.length, asks.length, 1); i++) {
      const row = document.createElement('div'); row.className = 'book-row';
      const values = [bids[i] ? format(bids[i][0]) : '—', bids[i] ? format(bids[i][1]) : '—', asks[i] ? format(asks[i][0]) : '—', asks[i] ? format(asks[i][1]) : '—'];
      values.forEach((value, index) => { const span = document.createElement('span'); span.textContent = value; if (index < 2) span.className = 'bid'; if (index >= 2) span.className = 'ask'; row.append(span); });
      $('orderbookData').append(row);
    }
    markStream('orderbook');
  }

  function disconnect() {
    if (state.socket) {
      state.socket.emit('market:unsubscribe');
      state.socket.disconnect();
      state.socket = null;
    }
    state.connected = false;
    badge('offline', 'Disconnected');
    $('connectBtn').disabled = false;
    $('disconnectBtn').disabled = true;
    resetStreams();
  }

  function connect() {
    const backendUrl = $('backendUrl').value.trim().replace(/\/$/, '');
    if (!/^https?:\/\//i.test(backendUrl)) { status('Enter a valid backend URL, including https://'); return; }
    disconnect();
    localStorage.setItem('ccxt-test-backend-url', backendUrl);
    badge('connecting', 'Connecting');
    status('Connecting to backend…');
    $('connectBtn').disabled = true;
    const socket = io(backendUrl, { transports: ['websocket', 'polling'], reconnection: true, reconnectionAttempts: Infinity, timeout: 20000 });
    state.socket = socket;

    socket.on('connect', () => {
      state.connected = true;
      badge('online', 'Backend connected');
      $('disconnectBtn').disabled = false;
      $('connectBtn').disabled = false;
      status('Backend connected. Subscribing to exchange…');
      log(`Connected to ${backendUrl}`, 'success');
      socket.emit('market:subscribe', {
        exchange: $('exchange').value,
        symbol: $('symbol').value.trim().toUpperCase(),
        timeframe: $('timeframe').value
      });
    });
    socket.on('connect_error', error => {
      badge('offline', 'Connection error');
      status(error.message);
      $('connectBtn').disabled = false;
      log(`Socket connection error: ${error.message}`, 'error');
    });
    socket.on('disconnect', reason => {
      state.connected = false;
      badge('offline', 'Disconnected');
      status(`Backend disconnected: ${reason}`);
      $('connectBtn').disabled = false;
      $('disconnectBtn').disabled = true;
      log(`Disconnected: ${reason}`, 'error');
    });
    socket.on('market:status', info => {
      status(info.message || info.status);
      if (info.capabilities) {
        $('capabilities').replaceChildren();
        for (const [key, supported] of Object.entries(info.capabilities)) {
          const tag = document.createElement('span');
          tag.className = `capability ${supported ? 'yes' : ''}`;
          tag.textContent = `${key}: ${supported ? 'supported' : 'not supported'}`;
          $('capabilities').append(tag);
        }
      }
      log(info.message || `Subscription status: ${info.status}`, info.status === 'error' ? 'error' : 'success');
    });
    socket.on('market:data', packet => {
      if (packet.stream === 'ticker') renderTicker(packet.data);
      else if (packet.stream === 'candles') renderCandles(packet.data);
      else if (packet.stream === 'trades') renderTrades(packet.data);
      else if (packet.stream === 'orderbook') renderBook(packet.data);
    });
    socket.on('market:error', error => {
      log(`${error.stream}: ${error.message}`, 'error');
      status(`${error.stream}: ${error.message}`);
    });
  }

  $('connectBtn').addEventListener('click', connect);
  $('disconnectBtn').addEventListener('click', () => { disconnect(); status('Disconnected by user.'); log('Disconnected by user.'); });
  $('clearLog').addEventListener('click', () => { $('eventLog').replaceChildren(); });
  window.addEventListener('beforeunload', disconnect);
})();
