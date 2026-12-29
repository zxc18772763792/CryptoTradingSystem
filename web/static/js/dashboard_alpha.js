// Display-only. Never merge browser-entered quantities into trading or risk snapshots.
window.dashboardAlpha = (() => {
  'use strict';
  const key = 'dashboard.binanceAlpha.v1';
  const byId = id => document.getElementById(id);
  const editor = byId('alpha-editor');
  const input = byId('alpha-input');
  const status = byId('alpha-status');
  const message = byId('alpha-message');
  const form = byId('alpha-form');
  const quotes = new Map();
  let saved = [];
  let lastRefresh = 0;
  let pending = false;

  function readSaved() {
    saved = [];
    try {
      const data = JSON.parse(localStorage.getItem(key) || '[]');
      if (!Array.isArray(data)) throw Error();
      const ids = new Set();
      for (const item of data) {
        if (!/^ALPHA_\d+$/.test(item.id) || ids.has(item.id) ||
            !Number.isFinite(item.qty) || item.qty <= 0) throw Error();
        ids.add(item.id);
      }
      saved = data;
    } catch {
      message.textContent = '无法读取本地记录，请重新录入。';
    }
    input.value = saved.map(item => `${item.id} ${item.qty}`).join('\n');
    lastRefresh = 0;
  }

  async function parsePositions(text) {
    if (!text.trim()) return [];
    const lines = text.split(/\n/).map(line => line.trim()).filter(Boolean).map(line => line.split(/[\s,，]+/));
    const needCatalog = lines.some(([symbol]) => !/^ALPHA_?\d+$/i.test(symbol));
    const catalog = needCatalog ? await api('/altcoin/radar/universe?exchange=binance') : null;
    const tokens = Object.values(catalog?.symbol_meta || {});
    const result = [];
    for (const [raw, amount, extra] of lines) {
      const symbol = raw.toUpperCase();
      const qty = Number(amount);
      if (extra || !Number.isFinite(qty) || qty <= 0) throw Error('每行请填写一个币种和正数数量。');
      let id = symbol.replace(/^ALPHA_?(\d+)$/, 'ALPHA_$1');
      if (!/^ALPHA_\d+$/.test(id)) {
        const matches = tokens.filter(token => token.display_symbol?.toUpperCase() === symbol);
        if (matches.length !== 1) throw Error(`${symbol} 未找到或有重名，请使用 Alpha ID。`);
        id = matches[0].alpha_id;
      }
      if (!/^ALPHA_\d+$/.test(id)) throw Error('无法识别 Alpha ID。');
      if (result.some(item => item.id === id)) throw Error(`${id} 重复，请合并数量。`);
      result.push({id, qty});
    }
    return result;
  }

  async function refreshQuotes(positions) {
    await Promise.all(positions.map(async ({id}) => {
      try {
        const symbol = id.replace('_','') + '/USDT';
        const ticker = await api('/data/ticker?exchange=binance_alpha&symbol=' + encodeURIComponent(symbol), {timeoutMs: 5000});
        const price = Number(ticker.last);
        const time = Date.parse(ticker.timestamp);
        if (ticker.alpha_id !== id || !Number.isFinite(price) || price <= 0 || !Number.isFinite(time)) return;
        quotes.set(id, {price, time, symbol: ticker.display_symbol || id});
      } catch {
        // Keep the last quote only while it is still fresh.
      }
    }));
  }

  function freshQuote(id) {
    const quote = quotes.get(id);
    if (quote && Date.now() - quote.time <= 30 * 60_000) return quote;
  }

  function redraw() {
    // A quote can finish while the original summary request is still rendering.
    Promise.resolve(summaryLoadPromise).then(() => loadSummary());
  }

  form.addEventListener('submit', async event => {
    event.preventDefault();
    const button = form.querySelector('button');
    button.disabled = true;
    input.readOnly = true;
    message.textContent = '正在核对行情…';
    try {
      const entries = await parsePositions(input.value);
      await refreshQuotes(entries);
      const missing = entries.find(item => !freshQuote(item.id));
      if (missing) throw Error(`${missing.id} 暂无近期报价，未保存。`);
      if (entries.length) localStorage.setItem(key, JSON.stringify(entries));
      else localStorage.removeItem(key);
      saved = entries;
      lastRefresh = Date.now();
      message.textContent = entries.length ? '已保存' : '已清除';
      editor.open = false;
      redraw();
    } catch (error) {
      message.textContent = error.message || '保存失败';
    } finally {
      button.disabled = false;
      input.readOnly = false;
    }
  });
  readSaved();
  window.addEventListener('storage', event => {
    if (event.key !== key && event.key !== null) return;
    readSaved();
    redraw();
  });

  function summary(mode, balance) {
    const totalNote = byId('alpha-inclusion');
    const countNote = byId('alpha-count');
    totalNote.hidden = countNote.hidden = true;
    const section = byId('alpha-holdings');
    section.hidden = mode !== 'live';
    if (section.hidden) return null;
    const list = byId('alpha-balances');
    list.replaceChildren();
    const exchanges = balance.exchanges || {};
    const binance = exchanges.binance;
    if (!saved.length) {
      status.textContent = '录入持仓';
      return null;
    }
    totalNote.hidden = false;
    totalNote.textContent = '未含手动 Alpha';
    if (!binance?.connected || (balance.mode || balance.active_account_type) !== 'live' || balance.display_equity_fallback_source) {
      status.textContent = '等待实盘快照，暂未计入';
      return null;
    }
    if (exchanges.binance_alpha || binance.wallet_components?.alpha != null ||
        binance.balances?.some(row => row.wallet_source === 'alpha' || /^ALPHA_\d+$/.test(row.currency))) {
      status.textContent = '检测到账户内 Alpha 资产，未叠加手动记录';
      return null;
    }
    if (!pending && Date.now() - lastRefresh >= 60_000) {
      pending = true;
      lastRefresh = Date.now();
      refreshQuotes(saved).finally(() => { pending = false; redraw(); });
    }
    const rows = [];
    let value = 0;
    for (const {id, qty} of saved) {
      const quote = freshQuote(id);
      const usd = qty * quote?.price;
      if (!Number.isFinite(usd)) {
        status.textContent = pending ? '正在更新行情…' : '报价不完整，暂未计入';
        return null;
      }
      value += usd;
      rows.push({currency: `${quote.symbol} · Alpha`, total: qty, usd_value: usd});
    }
    const count = rows.filter(visibleDashboardHolding).length;
    rows.sort((a,b) => b.usd_value - a.usd_value);
    list.innerHTML = dashboardBalanceRows(rows);
    status.textContent = `${fmt(value)} · 手动录入`;
    totalNote.textContent = '含 Alpha 录入值';
    countNote.textContent = `含 Alpha ${count}`;
    countNote.hidden = !count;
    return {rows, value, count};
  }
  return {summary};
})();
