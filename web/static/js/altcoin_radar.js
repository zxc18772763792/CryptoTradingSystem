(function () {
  const DEFAULT_UNIVERSE = [
    'LINK/USDT',
    'AVAX/USDT',
    'DOT/USDT',
    'ATOM/USDT',
    'FIL/USDT',
    'TAO/USDT',
    'RENDER/USDT',
    'FET/USDT',
    'GALA/USDT',
    'AAVE/USDT',
    'MKR/USDT',
    'UNI/USDT',
    'NEAR/USDT',
    'INJ/USDT',
    'RUNE/USDT',
    'ARB/USDT',
    'OP/USDT',
    'SUI/USDT',
    'APT/USDT',
    'PYTH/USDT',
    'JTO/USDT',
    'JUP/USDT',
    'PEPE/USDT',
    'WIF/USDT',
    'BONK/USDT',
    'FLOKI/USDT',
    'ORDI/USDT',
    'SATS/USDT',
    'IMX/USDT',
    'CRV/USDT',
  ];
  // Keep in sync with ALTCOIN_WATCHLIST in
  // core/research/altcoin_radar_universe.py — used as offline fallback when the
  // /altcoin/radar/watchlist API call fails (cold-start, network blip).
  const DEFAULT_WATCHLIST = [
    'SOL/USDT', 'AVAX/USDT', 'NEAR/USDT', 'APT/USDT', 'SUI/USDT', 'INJ/USDT', 'SEI/USDT', 'TIA/USDT',
    'ORDI/USDT', 'SATS/USDT', 'RATS/USDT', 'STX/USDT',
    'PEPE/USDT', 'FLOKI/USDT', 'BONK/USDT', 'WIF/USDT', 'BOME/USDT', 'MEME/USDT', 'NEIRO/USDT', 'TURBO/USDT', 'POPCAT/USDT', 'MEW/USDT', 'PNUT/USDT', 'GOAT/USDT',
    'TAO/USDT', 'FET/USDT', 'AGIX/USDT', 'RENDER/USDT', 'AKT/USDT', 'OCEAN/USDT', 'WLD/USDT', 'AI16Z/USDT', 'VIRTUAL/USDT', 'ARKM/USDT',
    'ONDO/USDT', 'HNT/USDT', 'IOTX/USDT', 'GRT/USDT', 'POL/USDT',
    'GMX/USDT', 'GNS/USDT', 'JOE/USDT', 'AAVE/USDT', 'UNI/USDT', 'MKR/USDT', 'CRV/USDT', 'PENDLE/USDT', 'DYDX/USDT', 'ENA/USDT', 'ETHFI/USDT',
    'AXS/USDT', 'SAND/USDT', 'MANA/USDT', 'GALA/USDT', 'IMX/USDT', 'BEAM/USDT', 'PIXEL/USDT',
    'PYTH/USDT', 'JTO/USDT', 'JUP/USDT', 'W/USDT', 'KMNO/USDT', 'DRIFT/USDT',
    'BGB/USDT', 'GT/USDT', 'OKB/USDT', 'BNB/USDT',
    'ARB/USDT', 'OP/USDT', 'STRK/USDT', 'MANTA/USDT', 'ALT/USDT', 'ZETA/USDT', 'ZK/USDT', 'BLAST/USDT',
    'PYUSD/USDT', 'EIGEN/USDT', 'REZ/USDT', 'IO/USDT', 'ZRO/USDT', 'OMNI/USDT', 'USUAL/USDT', 'MOVE/USDT', 'ME/USDT', 'VANA/USDT',
  ];

  // The page only scans Binance 4h in combined mode. OKX/Gate have no local K-lines
  // (0 rows), 15m/1h cold scans outlive any sensible request timeout, and the
  // perp-only mode is a row filter that returns nothing without derivatives data.
  const FIXED_SCAN = Object.freeze({
    exchange: 'binance',
    timeframe: '4h',
    radarMode: 'combined',
    excludeRetired: true,
  });
  // A cold scan takes 16-60s and a forced one ~57s; the old 60s limit tripped on both.
  const SCAN_TIMEOUT_MS = 120000;
  const FORCE_SCAN_TIMEOUT_MS = 180000;
  const RISK_METER_TIMEOUT_MS = 120000;
  const RISK_METER_REFRESH_MS = 3600000;

  const PRESET_BY_KIND = {
    anomaly: '点火预警',
    accumulation: '跃升预警',
    control: '拥挤预警',
    narrative: '叙事预警',
  };

  const SORT_OPTIONS = new Set(['priority', 'alert', 'daily', 'relative', 'volume', 'turnover']);
  const FILTER_OPTIONS = new Set(['all', 'anomaly', 'watchlist', 'liquid', 'alerted', 'clean', 'entered', 'exited']);
  const UNIVERSE_SCOPES = new Set(['research', 'watchlist', 'alpha']);
  const UNIVERSE_SCOPE_LABELS = {
    research: '研究池',
    alpha: 'Binance Alpha',
    watchlist: 'Watchlist 收藏列表',
  };
  const SCAN_DEBOUNCE_MS = 250;
  const BACKGROUND_REFRESH_POLL_MS = 4500;
  const BACKGROUND_REFRESH_MAX_POLLS = 28;
  const ALTCOIN_RADAR_PREFS_KEY = 'altcoinRadar.controls.v1';

  const state = {
    bound: false,
    dom: Object.create(null),
    universeLoadedFor: '',
    universeCatalog: null,
    universeSymbols: [],
    scan: null,
    detail: null,
    selectedSymbol: '',
    filteredRows: [],
    screen: 'all',
    evidence: '',
    watchlistReady: false,
    alphaSymbols: [],
    scanSeq: 0,
    detailSeq: 0,
    eventSeq: 0,
    watchlist: DEFAULT_WATCHLIST.slice(),
    eventTimelineBySymbol: new Map(),
    scanDebounceTimer: 0,
    backgroundRefreshTimer: 0,
    backgroundRefreshKey: '',
    backgroundRefreshPolls: 0,
    scanInFlight: false,
    researchProposalInFlight: new Set(),
    preferencesLoaded: false,
    savedControls: {},
    riskMeter: null,
    riskMeterLoadedAt: 0,
  };

  function q(id) {
    if (!id) return null;
    const cached = state.dom[id];
    if (cached && cached.isConnected) return cached;
    const node = document.getElementById(id);
    if (node) state.dom[id] = node;
    return node;
  }

  function safeLocalStorage() {
    try {
      if (typeof window === 'undefined' || !window.localStorage) return null;
      return window.localStorage;
    } catch (_) {
      return null;
    }
  }

  function normalizeSort(value) {
    const text = String(value || 'priority').trim().toLowerCase();
    return SORT_OPTIONS.has(text) ? text : 'priority';
  }

  function normalizeFilter(value) {
    const text = String(value || 'all').trim().toLowerCase();
    return FILTER_OPTIONS.has(text) ? text : 'all';
  }

  function normalizeUniverseScope(value) {
    const text = String(value || 'research').trim().toLowerCase();
    return UNIVERSE_SCOPES.has(text) ? text : 'research';
  }

  function loadSavedControls() {
    if (state.preferencesLoaded) return state.savedControls || {};
    state.preferencesLoaded = true;
    const storage = safeLocalStorage();
    if (!storage) return {};
    try {
      const raw = storage.getItem(ALTCOIN_RADAR_PREFS_KEY);
      const parsed = raw ? JSON.parse(raw) : {};
      state.savedControls = parsed && typeof parsed === 'object' ? parsed : {};
      return state.savedControls;
    } catch (error) {
      state.savedControls = {};
      try { console.warn('[altcoin-radar] failed to load saved controls:', error); } catch (_) {}
      return {};
    }
  }

  function applySavedControls() {
    const saved = loadSavedControls();
    const setSelectValue = (id, value) => {
      const el = q(id);
      if (!(el instanceof HTMLSelectElement)) return;
      const text = String(value || '').trim();
      if (!text) return;
      // Values saved by older versions of the page (sorts, filters, scopes that no
      // longer exist) simply fail this check and fall back to the defaults.
      const hasOption = Array.from(el.options || []).some((opt) => String(opt.value || '') === text);
      if (hasOption) el.value = text;
    };
    setSelectValue('altcoin-radar-sort', saved.sortBy);
    setSelectValue('altcoin-radar-filter', saved.filter);
    setSelectValue('altcoin-radar-universe-scope', saved.filter === 'alpha' ? 'alpha' : normalizeUniverseScope(saved.universeScope));
    if (Object.hasOwn(SCREENS, saved.screen)) state.screen = saved.screen;
    state.selectedSymbol = String(saved.selectedSymbol || state.selectedSymbol || '').trim().toUpperCase();
  }

  function saveControls(extra = {}) {
    const storage = safeLocalStorage();
    if (!storage) return;
    const controls = readControls();
    const payload = {
      sortBy: controls.sortBy,
      filter: controls.filter,
      screen: state.screen,
      universeScope: controls.universeScope,
      savedAt: new Date().toISOString(),
      ...extra,
      selectedSymbol: String(extra.selectedSymbol || state.selectedSymbol || '').trim().toUpperCase(),
    };
    try {
      storage.setItem(ALTCOIN_RADAR_PREFS_KEY, JSON.stringify(payload));
      state.savedControls = payload;
    } catch (error) {
      try { console.warn('[altcoin-radar] failed to save controls:', error); } catch (_) {}
    }
  }

  function escapeHtml(value) {
    return String(value == null ? '' : value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function toNumber(value, fallback = 0) {
    // Number(null) is 0, which would turn "no data" into a real-looking zero.
    if (value === null || value === undefined || value === '') return fallback;
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : fallback;
  }

  function toPercent(value, digits = 0) {
    const num = toNumber(value, NaN);
    if (!Number.isFinite(num)) return '--';
    return `${(num * 100).toFixed(digits)}%`;
  }

  function shortPercent(value) {
    const num = toNumber(value, NaN);
    if (!Number.isFinite(num)) return '--';
    return num.toFixed(2);
  }

  function fmtAge(seconds) {
    const sec = Math.max(0, Math.round(toNumber(seconds, 0)));
    if (sec < 60) return `${sec}s`;
    if (sec < 3600) return `${Math.round(sec / 60)}m`;
    if (sec < 86400) return `${Math.round(sec / 3600)}h`;
    return `${Math.round(sec / 86400)}d`;
  }

  function fmtDateTime(value) {
    if (!value) return '--';
    // Local parquet timestamps without an offset are UTC.
    const raw = String(value);
    const date = new Date(/^\d{4}-\d\d-\d\d[T ]\d\d:\d\d(:\d\d(\.\d+)?)?$/.test(raw) ? raw + 'Z' : value);
    if (Number.isNaN(date.getTime())) return String(value);
    return date.toLocaleString('zh-CN', { hour12: false });
  }

  function normalizeSymbols(values) {
    const out = [];
    const seen = new Set();
    (Array.isArray(values) ? values : [values]).forEach((item) => {
      let text = String(item || '').trim().toUpperCase();
      if (text.includes('/')) {
        text = text.split('/', 1)[0];
      } else {
        const suffix = ['-USDT-SWAP', '-USD-SWAP', '_USDT', '_USD', '-USDT', '-USD', 'USDT', 'PERP']
          .find((candidate) => text.endsWith(candidate) && text.length > candidate.length);
        if (suffix) text = text.slice(0, -suffix.length);
      }
      text = text.replace(/[^A-Z0-9]/g, '');
      if (text === 'RNDR') text = 'RENDER';
      if (text === 'MATIC') text = 'POL';
      if (text) text = `${text}/USDT`;
      if (!text || seen.has(text)) return;
      seen.add(text);
      out.push(text);
    });
    return out;
  }

  function readControls() {
    return {
      exchange: FIXED_SCAN.exchange,
      timeframe: FIXED_SCAN.timeframe,
      radarMode: FIXED_SCAN.radarMode,
      excludeRetired: FIXED_SCAN.excludeRetired,
      sortBy: normalizeSort(q('altcoin-radar-sort')?.value),
      filter: normalizeFilter(q('altcoin-radar-filter')?.value),
      universeScope: normalizeUniverseScope(q('altcoin-radar-universe-scope')?.value || 'research'),
      universeSymbols: q('altcoin-radar-universe-scope')?.value === 'alpha' ? state.alphaSymbols : state.universeSymbols,
    };
  }

  function scanControlKey(controls = readControls()) {
    return JSON.stringify({
      universeSymbols: controls.universeSymbols,
      universeScope: controls.universeScope,
    });
  }

  function clearBackgroundRefreshPoll() {
    if (state.backgroundRefreshTimer) {
      window.clearTimeout(state.backgroundRefreshTimer);
      state.backgroundRefreshTimer = 0;
    }
  }

  function setScanBusy(isBusy) {
    state.scanInFlight = Boolean(isBusy);
    ['btn-altcoin-radar-refresh', 'btn-altcoin-radar-force-refresh'].forEach((id) => {
      const btn = q(id);
      if (btn) btn.disabled = state.scanInFlight;
    });
  }

  function scheduleScan(refresh = false, options = {}) {
    if (state.scanDebounceTimer) {
      window.clearTimeout(state.scanDebounceTimer);
      state.scanDebounceTimer = 0;
    }
    const delay = Math.max(0, Number(options.delayMs ?? SCAN_DEBOUNCE_MS));
    state.scanDebounceTimer = window.setTimeout(() => {
      state.scanDebounceTimer = 0;
      scanRadar(refresh, options).catch((error) => {
        if (typeof notify === 'function' && options.notifyMessage) {
          notify(`${options.notifyMessage}: ${error.message}`, true);
        }
      });
    }, delay);
  }

  function scheduleBackgroundRefreshPoll(cache = {}, controls = readControls()) {
    clearBackgroundRefreshPoll();
    if (!cache?.refreshing) {
      state.backgroundRefreshKey = '';
      state.backgroundRefreshPolls = 0;
      return;
    }
    const key = `${String(cache.cache_key || '')}|${scanControlKey(controls)}`;
    if (state.backgroundRefreshKey !== key) {
      state.backgroundRefreshKey = key;
      state.backgroundRefreshPolls = 0;
    }
    if (state.backgroundRefreshPolls >= BACKGROUND_REFRESH_MAX_POLLS) {
      setStatus('后台计算较久，请稍后刷新', 'warn');
      state.backgroundRefreshPolls = 0;
      return;
    }
    state.backgroundRefreshPolls += 1;
    state.backgroundRefreshTimer = window.setTimeout(() => {
      state.backgroundRefreshTimer = 0;
      const nextControls = readControls();
      const nextKey = `${String(cache.cache_key || '')}|${scanControlKey(nextControls)}`;
      if (nextKey !== key || document.hidden) return;
      scanRadar(false, {
        backgroundPoll: true,
        preserveStatus: true,
        notifyMessage: '',
      }).catch(() => {});
    }, BACKGROUND_REFRESH_POLL_MS);
  }

  function normalizeWatchlistSymbolInput(symbol) {
    const raw = String(symbol || '').trim().toUpperCase().replace(/\s+/g, '');
    if (!raw) return '';
    if (raw === 'RNDR' || raw === 'RNDRUSDT' || raw === 'RNDR-USDT' || raw === 'RNDR/USDT') return 'RENDER/USDT';
    if (raw.includes('/')) return raw;
    if (raw.includes('-')) return raw.replace('-', '/');
    if (raw.endsWith('USDT') && raw.length > 4) return `${raw.slice(0, -4)}/USDT`;
    return `${raw}/USDT`;
  }

  function universeScopeLabel(scope) {
    return UNIVERSE_SCOPE_LABELS[scope] || UNIVERSE_SCOPE_LABELS.research;
  }

  function buildSelectionPlaceholder(symbol) {
    const normalized = normalizeWatchlistSymbolInput(symbol);
    if (!normalized) return null;
    const inWatchlist = normalizeSymbols(state.watchlist || []).includes(normalized);
    const scopeLabel = universeScopeLabel(readControls().universeScope);
    return {
      symbol: normalized,
      tags: inWatchlist ? ['Watchlist', '榜外观察'] : ['榜外观察'],
      in_watchlist: inWatchlist,
      sector: inWatchlist ? 'watchlist' : '',
      reasons_proxy: [
        `${normalized} 当前不在本次 ${scopeLabel} 榜单中。`,
        '可以继续等待详情补载，或把币池切到 Watchlist 收藏列表。',
      ],
      data_quality: {},
      metrics: {},
      placeholder_reason: `${normalized} 当前不在本次 ${scopeLabel} 榜单中，先展示 Watchlist 占位信息。`,
    };
  }

  function resolveSelectedRow(symbol) {
    const normalized = String(symbol || '').trim().toUpperCase();
    if (!normalized) return null;
    return findRow(normalized) || buildSelectionPlaceholder(normalized);
  }

  function shouldKeepSelectedSymbol(rows, symbol) {
    const normalized = String(symbol || '').trim().toUpperCase();
    if (!normalized) return false;
    return rows.some(row => row.symbol === normalized);
  }

  function currentUniverseSymbols() {
    const controls = readControls();
    const used = normalizeSymbols(state.scan?.scan_meta?.symbols_used || state.scan?.summary?.symbols_used || []);
    if (used.length) return used;
    return controls.universeScope === 'watchlist' ? state.watchlist : controls.universeSymbols;
  }

  function alertRulesForRow(row) {
    return Array.isArray(row?.alert_rules) ? row.alert_rules : [];
  }

  function alertKindsForRow(row) {
    return new Set(
      alertRulesForRow(row)
        .map((item) => String(item?.kind || '').trim())
        .filter(Boolean)
    );
  }

  function syncRowAlertState(target, alertRules) {
    if (!target || typeof target !== 'object') return target;
    const normalizedRules = Array.isArray(alertRules) ? alertRules.map((item) => ({ ...(item || {}) })) : [];
    const tags = Array.isArray(target.tags) ? target.tags.filter((tag) => tag !== '已建预警') : [];
    if (normalizedRules.length) tags.push('已建预警');
    return {
      ...target,
      has_alert_rule: normalizedRules.length > 0,
      alert_rules: normalizedRules,
      tags,
    };
  }

  function updateSymbolAlertRules(symbol, alertRules) {
    const normalized = String(symbol || '').trim().toUpperCase();
    if (!normalized) return;
    if (Array.isArray(state.scan?.rows)) {
      state.scan.rows = state.scan.rows.map((row) => {
        if (String(row?.symbol || '').trim().toUpperCase() !== normalized) return row;
        return syncRowAlertState(row, alertRules);
      });
    }
    if (state.detail?.selected_row && String(state.detail.selected_row.symbol || '').trim().toUpperCase() === normalized) {
      state.detail.selected_row = syncRowAlertState(state.detail.selected_row, alertRules);
    }
  }

  function upsertAlertRuleForSymbol(symbol, rule) {
    const normalized = String(symbol || '').trim().toUpperCase();
    if (!normalized) return;
    const currentRow = findRow(normalized) || state.detail?.selected_row || {};
    const existing = alertRulesForRow(currentRow)
      .filter((item) => String(item?.id || '').trim() !== String(rule?.id || '').trim());
    existing.push({ ...(rule || {}) });
    updateSymbolAlertRules(normalized, existing);
  }

  function removeAlertRulesForSymbol(symbol, removedRules = [], kind = '') {
    const normalized = String(symbol || '').trim().toUpperCase();
    if (!normalized) return;
    const removedIds = new Set((Array.isArray(removedRules) ? removedRules : []).map((item) => String(item?.id || '').trim()).filter(Boolean));
    const currentRow = findRow(normalized) || state.detail?.selected_row || {};
    let nextRules = alertRulesForRow(currentRow);
    if (removedIds.size) {
      nextRules = nextRules.filter((item) => !removedIds.has(String(item?.id || '').trim()));
    } else if (kind) {
      nextRules = nextRules.filter((item) => String(item?.kind || '').trim() !== String(kind || '').trim());
    } else {
      nextRules = [];
    }
    updateSymbolAlertRules(normalized, nextRules);
  }

  function rerenderAlertState(symbol) {
    const normalized = String(symbol || state.selectedSymbol || '').trim().toUpperCase();
    const selectedRow = normalized ? findRow(normalized) : findRow(state.selectedSymbol);
    if (state.scan && readControls().filter === 'alerted') updateBoard();
    else if (state.scan) renderScan(state.scan);
    if (normalized && String(state.selectedSymbol || '').trim().toUpperCase() === normalized) {
      if (state.detail) {
        renderInspector({
          ...state.detail,
          selected_row: selectedRow || state.detail.selected_row || null,
        });
      } else if (selectedRow) {
        renderInspector({ selected_row: selectedRow });
      } else {
        updateInspectorButtonState(findRow(state.selectedSymbol));
      }
      return;
    }
    updateInspectorButtonState(findRow(state.selectedSymbol));
  }

  function renderUniverseManager() {
    const controls = readControls();
    const summaryEl = q('altcoin-radar-universe-summary');
    const watchlistSummary = q('altcoin-radar-watchlist-summary');
    const watchlistCount = state.watchlist.length;
    if (summaryEl) {
      const pool = controls.universeScope === 'watchlist' ? watchlistCount : controls.universeSymbols.length;
      summaryEl.textContent = `${universeScopeLabel(controls.universeScope)} · ${pool} 个请求标的 · 排除停更及退市币种 · Binance 4h`;
    }
    if (watchlistSummary) {
      watchlistSummary.textContent = `自选 ${watchlistCount} 币${state.watchlistReady ? '' : '（暂用预设）'}`;
    }
  }

  function tagTone(tag) {
    const text = String(tag || '').trim();
    if (!text) return 'muted';
    if (text.includes('吸筹')) return 'layout';
    if (text.includes('异动')) return 'anomaly';
    if (text.includes('高控盘')) return 'control';
    if (text.includes('派发') || text.includes('风险')) return 'danger';
    if (text.includes('预警')) return 'control';
    if (text.includes('Alpha')) return 'narrative';
    if (text.includes('上行')) return 'ignition';
    if (text === 'degraded') return 'danger';
    if (text === 'fresh') return 'layout';
    return 'muted';
  }

  function marketSourceLabel(row) {
    const freshness = row?.freshness || {};
    const dataQuality = row?.data_quality || {};
    const source = String(freshness.market_source || dataQuality.market_source || '').trim();
    const sourceType = String(freshness.market_source_type || dataQuality.market_source_type || '').trim();
    if (source.includes('binance_alpha') || row?.is_alpha) return 'Binance Alpha';
    if (source.includes('binance_futures')) return '币安合约快照';
    if (source.includes('binance_spot')) return '币安现货快照';
    if (source.includes('coinglass')) return 'CoinGlass';
    if (sourceType === 'local_kline' || source === 'local_kline') return '本地 K 线';
    if (sourceType === 'live_snapshot') return source || 'snapshot';
    return source || '--';
  }

  function pickDefaultPreset(row) {
    if (String(row?.signal_source || '').trim() === 'perp_ignition') return 'anomaly';
    if (String(row?.signal_source || '').trim().startsWith('narrative_')) return 'narrative';
    if (toNumber(row?.rank_jump_score, 0) >= 0.30) return 'accumulation';
    if (toNumber(row?.crowding_late_score, 0) >= 0.65) return 'control';
    const stateText = String(row?.signal_state || '').trim();
    if (stateText.includes('异动')) return 'anomaly';
    if (stateText.includes('吸筹')) return 'accumulation';
    if (stateText.includes('高控盘') || stateText.includes('派发')) return 'control';
    return 'anomaly';
  }

  function setStatus(text, tone = 'neutral') {
    const el = q('altcoin-radar-status-note');
    if (!el) return;
    el.dataset.tone = tone;
    el.textContent = text;
  }

  function emptyScanPayload() {
    return { rows: [], summary: {}, scan_meta: {}, warnings: [] };
  }

  function refreshCurrentScan() {
    renderScan(state.scan || emptyScanPayload());
  }

  function syncSelectedRankingRow() {
    const tbody = q('altcoin-radar-ranking-body');
    if (!tbody) return;
    const selectedSymbol = String(state.selectedSymbol || '').trim().toUpperCase();
    Array.from(tbody.querySelectorAll('tr[data-symbol]')).forEach((row) => {
      const rowSymbol = String(row.dataset.symbol || '').trim().toUpperCase();
      const active = !!selectedSymbol && rowSymbol === selectedSymbol;
      row.classList.toggle('is-selected', active);
      row.querySelector('.rd-symbol')?.setAttribute('aria-pressed', String(active));
    });
  }

  function cacheTimelineEvents(symbol, events) {
    const normalized = String(symbol || '').trim().toUpperCase();
    if (!normalized || !Array.isArray(events)) return;
    state.eventTimelineBySymbol.set(normalized, events.map((event) => ({ ...(event || {}) })));
  }

  function getCachedTimelineEvents(symbol) {
    const normalized = String(symbol || '').trim().toUpperCase();
    if (!normalized || !state.eventTimelineBySymbol.has(normalized)) return null;
    return state.eventTimelineBySymbol.get(normalized) || [];
  }

  function requireApi() {
    if (typeof api !== 'function') {
      throw new Error('altcoin radar requires global api() helper');
    }
    return api;
  }

  async function loadUniverseOptions(force = false) {
    const controls = readControls();
    const cacheKey = `${controls.exchange}`;
    if (!force && state.universeLoadedFor === cacheKey && state.universeSymbols.length) return;
    const apiFetch = requireApi();
    let finalSymbols = DEFAULT_UNIVERSE.slice();
    let defaultCount = Math.min(12, finalSymbols.length);
    try {
      let resp;
      try {
        resp = await apiFetch(`/altcoin/radar/universe?exchange=${encodeURIComponent(controls.exchange)}&refresh=${force ? 'true' : 'false'}`, {
          timeoutMs: 20000,
        });
      } catch (primaryError) {
        // Keep the older research endpoint as an offline/backward-compatible
        // fallback when the backend has not reloaded the new Alpha route yet.
        resp = await apiFetch(`/data/research/symbols?exchange=${encodeURIComponent(controls.exchange)}&include_major=false`, {
          timeoutMs: 15000,
        });
      }
      state.alphaSymbols = normalizeSymbols(resp?.alpha_symbols || []).slice(0, 60);
      const symbols = normalizeSymbols(resp?.symbols || []).filter(s => !/^ALPHA\d+\//.test(s));
      if (symbols.length) finalSymbols = symbols.slice(0, resp.research_count || 60);
      defaultCount = Math.max(1, Math.min(finalSymbols.length, toNumber(resp?.default_count, Math.min(12, finalSymbols.length))));
      state.universeCatalog = {
        source: String(resp?.source || '').trim(),
        fallbackSource: String(resp?.fallback_source || '').trim(),
        warning: String(resp?.warning || '').trim(),
        warnings: resp?.warnings || [],
        count: finalSymbols.length,
        alphaCount: toNumber(resp?.alpha_count, Array.isArray(resp?.alpha_symbols) ? resp.alpha_symbols.length : 0),
      };
      if (resp?.warning) {
        setStatus(`候选列表加载提示：${resp.warning}`, 'warn');
      }
    } catch (error) {
      console.warn('loadUniverseOptions failed', error?.message || error);
      state.universeCatalog = {
        source: 'client_default',
        fallbackSource: 'client_default',
        warning: String(error?.message || error || '').trim(),
        count: finalSymbols.length,
        alphaCount: 0,
      };
      setStatus(`候选列表加载失败，已回退到默认列表：${error.message}`, 'warn');
    }
    state.universeSymbols = finalSymbols.slice(0, Math.min(60, Math.max(defaultCount, 1)));
    state.universeLoadedFor = cacheKey;
    renderUniverseManager();
  }

  function renderWatchlist() {
    const listEl = q('altcoin-radar-watchlist-list');
    const noteEl = q('altcoin-radar-watchlist-note');
    const selectedSymbol = String(state.selectedSymbol || '').trim().toUpperCase();
    if (noteEl) {
      if (!selectedSymbol) {
        noteEl.textContent = '当前未选中候选';
      } else if (state.watchlist.includes(selectedSymbol)) {
        noteEl.textContent = `${selectedSymbol} 已在 Watchlist 中`;
      } else {
        noteEl.textContent = `${selectedSymbol} 当前不在 Watchlist 中`;
      }
    }
    if (!listEl) return;
    if (!Array.isArray(state.watchlist) || !state.watchlist.length) {
      listEl.innerHTML = '<div class="altcoin-radar-watchlist-empty">暂无 Watchlist 成员</div>';
      renderUniverseManager();
      return;
    }
    listEl.innerHTML = state.watchlist
      .map((symbol) => {
        const active = symbol === selectedSymbol;
        return `<button type="button" class="altcoin-radar-watchlist-chip${active ? ' is-active' : ''}" data-watchlist-symbol="${escapeHtml(symbol)}" aria-pressed="${active ? 'true' : 'false'}">${escapeHtml(symbol)}</button>`;
      })
      .join('');
    renderUniverseManager();
  }

  async function loadWatchlist() {
    const apiFetch = requireApi();
    // Bumped 10s→20s: cold-start of /altcoin/* on first hit can take >10s while
    // FastAPI imports the chain (web.api.data ~7K lines + CoinGlass/DB deps).
    // On hard failure we fall back to the bundled DEFAULT_WATCHLIST instead of
    // leaving the dashboard with an empty rail.
    try {
      const resp = await apiFetch('/altcoin/radar/watchlist', { timeoutMs: 20000 });
      const symbols = normalizeSymbols(resp?.symbols || []);
      state.watchlist = symbols.length ? symbols : DEFAULT_WATCHLIST.slice();
      state.watchlistReady = Boolean(symbols.length);
    } catch (err) {
      state.watchlistReady = false;
      state.watchlist = DEFAULT_WATCHLIST.slice();
      try { console.warn('[altcoin-radar] watchlist API failed, using static fallback:', err); } catch (_) {}
    }
    renderWatchlist();
    if (state.scan && readControls().filter === 'watchlist') updateBoard();
    else if (state.scan) refreshCurrentScan();
    updateInspectorButtonState(findRow(state.selectedSymbol) || state.detail?.selected_row);
    return state.watchlist;
  }

  async function mutateWatchlist(action, symbol) {
    const normalized = normalizeWatchlistSymbolInput(symbol || state.selectedSymbol || '');
    if (!normalized) {
      throw new Error('请先选择一个候选币种');
    }
    const apiFetch = requireApi();
    let resp = null;
    if (action === 'add') {
      resp = await apiFetch('/altcoin/radar/watchlist', {
        method: 'POST',
        timeoutMs: 15000,
        body: JSON.stringify({ symbol: normalized }),
      });
    } else {
      resp = await apiFetch(`/altcoin/radar/watchlist?symbol=${encodeURIComponent(normalized)}`, {
        method: 'DELETE',
        timeoutMs: 15000,
      });
    }
    const updated = normalizeSymbols(resp?.symbols || []);
    if (updated.length) {
      state.watchlistReady = true;
      state.watchlist = updated;
      renderWatchlist();
    } else {
      await loadWatchlist();
    }
    return normalized;
  }

  function buildScanQuery(options, refresh = false) {
    const params = new URLSearchParams();
    params.set('exchange', options.exchange);
    params.set('timeframe', options.timeframe);
    params.set('view', options.timeframe);
    params.set('sort_by', 'priority');
    params.set('limit', options.universeScope === 'watchlist' ? '400' : '60');
    params.set('exclude_retired', options.excludeRetired ? 'true' : 'false');
    params.set('refresh', refresh ? 'true' : 'false');
    params.set('mode', options.radarMode || 'combined');
    params.set('universe_scope', options.universeScope || 'research');
    if (options.universeSymbols.length && options.universeScope !== 'watchlist') {
      params.set('symbols', options.universeSymbols.join(','));
    }
    return params.toString();
  }

  function buildDetailQuery(symbol, refresh = false) {
    const options = readControls();
    const params = new URLSearchParams();
    params.set('exchange', options.exchange);
    params.set('timeframe', options.timeframe);
    params.set('view', options.timeframe);
    params.set('mode', options.radarMode || 'combined');
    params.set('universe_scope', options.universeScope || 'research');
    params.set('symbol', symbol);
    params.set('exclude_retired', options.excludeRetired ? 'true' : 'false');
    params.set('refresh', refresh ? 'true' : 'false');
    // Match the scan cache key and cross-section exactly. Reordering and truncating to
    // 30 coins used to trigger a cold scan and recompute the selected coin's scores.
    if (!findRow(symbol)) {
      params.set('watchlist_focus', 'true');
      params.set('symbols', symbol);
    } else if (options.universeScope !== 'watchlist' && options.universeSymbols.length) {
      params.set('symbols', options.universeSymbols.join(','));
    }
    return params.toString();
  }

  const SCREENS = {
    all: { title: '全部币种' },
    breakout: {
      title: '放量突破',
      rule: '收盘高于此前 20 根最高价，成交量至少为此前 20 根均量的 1.5 倍。',
    },
    pullback: {
      title: '缩量回踩',
      rule: 'MA20 高于 24h 前，收跌且量比低于 1，最低价不高于 MA20 的 101%，收盘守住均线。',
    },
    strength: {
      title: '相对强势',
      rule: '24h 上涨，超过达标币涨幅中位数至少 2 个百分点，收盘高于 MA20。',
    },
    risk: { title: '风险排查' },
  };
  const SETUPS = ['breakout', 'pullback', 'strength'];
  const QUALITY_LABELS = {
    security_event: '安全事件', spread_too_wide: '价差过宽', liquidity_thin: '成交偏薄',
    market_data_stale: '行情过期', snapshot_missing: '快照缺项', snapshot_stale: '快照过期',
    derivatives_missing: '无衍生品数据',
  };

  function signed(value, suffix = '%') {
    const num = toNumber(value, NaN);
    return Number.isFinite(num) ? `${num > 0 ? '+' : ''}${(num * 100).toFixed(2)}${suffix}` : '—';
  }

  function priceText(value) {
    const num = toNumber(value, NaN);
    return num > 0 ? num.toLocaleString('en-US', { maximumSignificantDigits: 6 }) : '—';
  }

  function changeCell(value, suffix) {
    const tone = value > 0 ? 'up' : value < 0 ? 'down' : '';
    return `<span class="rd-${tone}">${signed(value, suffix)}</span>`;
  }

  function inFavorites(row) {
    return state.watchlistReady ? state.watchlist.includes(row.symbol) : Boolean(row.in_watchlist);
  }

  function riskFlags(row) {
    const reasons = row.data_quality?.degraded_reason || [];
    const flags = [];
    if (reasons.includes('security_event')) flags.push('安全事件');
    if (reasons.includes('spread_too_wide')) flags.push('价差过宽');
    if (row.freshness?.market_label === 'stale' || reasons.includes('market_data_stale')) flags.push('行情过期');
    if (row.screen ? !row.screen.liquid : reasons.includes('liquidity_thin')) flags.push('成交偏薄');
    if (row.freshness?.derivatives_label === 'fresh') {
      if (row.crowding_late_score >= 0.65 || row.derivatives_context?.crowded_long) flags.push('拥挤偏高');
      if (row.liquidity_trap_score >= 0.70) flags.push('深度风险');
    }
    if (!row.screen && !row.is_alpha && row.alt_eligible !== false) {
      flags.push(row.freshness?.using_market_snapshot ? '仅快照' : '收盘数据不足');
    }
    return flags;
  }

  function passesScreen(row, screen) {
    if (screen === 'all') return true;
    if (screen === 'risk') return riskFlags(row).length > 0;
    return Boolean(row.screen?.matches.includes(screen));
  }

  function clearClientFilters() {
    q('altcoin-radar-filter').value = 'all';
    q('rd-search').value = '';
    state.screen = 'all';
    state.evidence = '';
    updateBoard();
  }

  function dailyChange(row) {
    if (row.screen) return row.screen.change_24h;
    if (row.freshness?.market_label === 'stale') return null;
    if (row.freshness?.using_market_snapshot) {
      if ('snapshot_change_24h' in row) return row.snapshot_change_24h;
      return row.metrics?.return_6_bar || null;
    }
    // An open dashboard may still be backed by the pre-screen version of the service.
    return !state.scan?.discovery && row.sparkline?.length >= 7 ? row.metrics?.return_6_bar : null;
  }

  function priorityTier(row) {
    if (row.alt_eligible === false && !row.is_alpha) return 5;
    if (row.screen?.liquid && !riskFlags(row).length) return row.screen.matches.length ? 0 : 1;
    if (row.screen?.matches.length) return 2;
    return row.screen ? 3 : 4;
  }

  function applyClientFilters(rows) {
    const { filter, sortBy } = readControls();
    const search = q('rd-search').value.trim().toUpperCase();
    const metric = row => ({
      volume: row.screen?.volume_ratio, relative: row.screen?.relative, daily: dailyChange(row),
      turnover: row.screen?.turnover, alert: row.alert_score,
    }[sortBy] ?? -Infinity);
    return rows.filter(row => {
      if (filter === 'entered' || filter === 'exited') {
        const changes = row.screen?.[filter] || [];
        if (SETUPS.includes(state.screen) ? !changes.includes(state.screen) : !changes.length) return false;
      }
      if (!(filter === 'exited' && SETUPS.includes(state.screen)) && !passesScreen(row, state.screen)) return false;
      if (search && ![row.symbol, row.symbol.replace('/', ''), row.sector, row.alpha_context?.display_symbol]
        .some(value => String(value || '').toUpperCase().includes(search))) return false;
      if (filter === 'anomaly') return String(row.signal_state || '').includes('异动');
      if (filter === 'watchlist') return inFavorites(row);
      if (filter === 'liquid') return row.screen?.liquid;
      if (filter === 'alerted') return row.has_alert_rule;
      if (filter === 'clean') return row.screen?.liquid && !riskFlags(row).length;
      return true;
    }).sort((a, b) => {
      if (sortBy !== 'priority') return metric(b) - metric(a) || 0;
      return priorityTier(a) - priorityTier(b)
        || (b.screen?.entered?.length || 0) - (a.screen?.entered?.length || 0)
        || (b.screen?.matches.length || 0) - (a.screen?.matches.length || 0)
        || (b.screen?.relative ?? -Infinity) - (a.screen?.relative ?? -Infinity) || 0;
    });
  }

  function renderDiscovery(rows) {
    const data = state.scan?.discovery || {};
    const isAlpha = readControls().universeScope === 'alpha';
    const unavailable = isAlpha || !data.closed_at;
    for (const id of ['altcoin-radar-sort', 'altcoin-radar-filter']) {
      const control = q(id);
      for (const opt of control.options) {
        opt.disabled = unavailable && ['relative', 'volume', 'turnover', 'entered', 'exited', 'liquid', 'clean'].includes(opt.value);
      }
    }
    q('rd-strategies').querySelectorAll('button').forEach(btn => {
      const key = btn.dataset.screen;
      btn.setAttribute('aria-pressed', key === state.screen);
      const count = rows.filter(row => passesScreen(row, key)).length;
      btn.querySelector('b').textContent = count;
      btn.title = SETUPS.includes(key)
        ? `${SCREENS[key].rule} 本期共 ${count} 币，新增 ${rows.filter(row => row.screen?.entered?.includes(key)).length}，退出 ${rows.filter(row => row.screen?.exited?.includes(key)).length}。` : '';
      btn.disabled = (isAlpha || !data.closed_at) && SETUPS.includes(key);
      if (btn.disabled) btn.querySelector('b').textContent = '—';
    });
    const breadth = q('rd-breadth');
    if (isAlpha) {
      breadth.textContent = 'Alpha 新币 · 仅比较快照，不参与收盘形态筛选';
    } else if (!data.ready) {
      breadth.textContent = !rows.length ? '等待有效行情' : data.closed_at
        ? '暂无连续 26 根已收盘 K 线的候选'
        : '当前服务尚未载入收盘筛选模块，暂列原始行情（可能含未收盘数据）';
    } else {
      const share = data.liquid ? 100 * data.advancing / data.liquid : 0;
      breadth.innerHTML = `<span>收盘完整 <b>${data.ready}</b></span><span>成交达标 <b>${data.liquid}</b></span>`
        + (data.liquid ? `<span>24h 上涨 <b>${data.advancing} / ${data.liquid}</b></span><i style="--share:${share}%"></i>` : '')
        + `<span>涨幅中位 ${changeCell(data.median_24h)}</span>`;
    }
    const outdated = Date.now() - Date.parse(data.closed_at) >= 4 * 3600000;
    q('rd-as-of').textContent = data.ready && !isAlpha
      ? `${outdated ? '上期 · ' : ''}收盘 ${fmtDateTime(data.closed_at)}` : '';
    q('rd-as-of').dataset.tone = outdated ? 'warn' : '';
    const screen = SCREENS[state.screen];
    const stats = data.history?.[state.screen];
    let method = screen.rule || (state.screen === 'risk'
      ? '列出成交偏薄、价差、拥挤、安全事件及行情缺口。风险项可与形态重叠。'
      : '形态筛选要求近 20 根平均成交额 ≥ 100 万 USDT。同币可符合多种形态。');
    if (stats?.count) method += ` 近 30 天 · ${stats.count} 例，次日超额中位 ${signed(stats.median_excess, ' 个百分点')}`;
    q('rd-method').textContent = isAlpha ? '按 24h 涨幅排序可比较短期强弱，另需核对链上流动性与持有人。' : method;
    q('rd-history').innerHTML = SETUPS.map(key => {
      const record = data.history?.[key];
      const result = record?.count
        ? `有效 ${record.count} / ${record.hits} 次 · 24h 中位 ${changeCell(record.median_return)} · 超额 ${changeCell(record.median_excess, ' 点')} · 跑赢 ${toPercent(record.beat_rate, 1)}`
        : '暂无可比样本';
      return `<article><b>${SCREENS[key].title}</b><span>${SCREENS[key].rule}</span><span>${result}</span></article>`;
    }).join('') + '<p>三种形态均要求连续 26 根收盘数据、近 20 根均成交额（收盘价 × 成交量）至少 100 万 USDT。MA20 为 20 根收盘均价。至少 5 个达标币才计算相对强势。</p>';
  }

  function dedupeRowsBySymbol(rows) {
    const out = [];
    const seen = new Set();
    (Array.isArray(rows) ? rows : []).forEach((rawRow) => {
      const row = rawRow && typeof rawRow === 'object' ? { ...rawRow } : {};
      const symbol = normalizeSymbols([row.symbol])[0] || '';
      if (!symbol || seen.has(symbol)) return;
      seen.add(symbol);
      row.symbol = symbol;
      row.tags = Array.from(new Set(
        (Array.isArray(row.tags) ? row.tags : [])
          .map((tag) => String(tag || '').trim())
          .filter(Boolean)
      ));
      out.push(row);
    });
    return out;
  }

  function hasCoinglassOutage(warnings) {
    return (Array.isArray(warnings) ? warnings : []).some((item) => /CoinGlass market snapshot unavailable/i.test(String(item || '')));
  }

  function renderHealth(scanPayload) {
    const chipsBox = q('altcoin-radar-health-chips');
    const warningBox = q('altcoin-radar-warning-list');

    const meta = scanPayload?.scan_meta || {};
    const cache = meta?.cache || {};
    const summary = scanPayload?.summary || {};
    const warnings = [...new Set([...(scanPayload?.warnings || []), state.universeCatalog?.warning,
      ...(state.universeCatalog?.warnings || [])].filter(Boolean))];
    if (chipsBox) {
      const chips = [];
      const cacheText = cache.refreshing
        ? (cache.stale ? '旧结果回显，后台刷新中' : '缓存回显，后台刷新中')
        : (cache.hit ? `缓存命中 ${toNumber(cache.age_sec, 0).toFixed(0)}s / ${cache.ttl_sec || '--'}s` : '新鲜计算');
      chips.push(['缓存', cacheText, 'neutral']);
      const scanned = toNumber(summary.scanned_count, 0);
      const degraded = toNumber(summary.degraded_count, 0);
      if (scanned) {
        chips.push(['降级行', `${degraded} / ${scanned}`, degraded / scanned > 0.3 ? 'warn' : 'neutral']);
      }
      const fresh = (scanPayload.rows || []).filter(row => row.freshness?.derivatives_label === 'fresh').length;
      chips.push(['衍生品新鲜', `${fresh} / ${scanned}`, hasCoinglassOutage(warnings) || !fresh ? 'warn' : 'neutral']);
      if (meta.generated_at) chips.push(['更新', fmtDateTime(meta.generated_at), 'neutral']);
      chipsBox.innerHTML = chips
        .map(([label, value, tone]) => `<span class="altcoin-radar-health-chip" data-tone="${escapeHtml(tone)}"><em>${escapeHtml(label)}</em>${escapeHtml(value)}</span>`)
        .join('');
    }
    if (warningBox) {
      const lines = warnings.length ? warnings : ['暂无警告'];
      warningBox.innerHTML = lines
        .map((warning) => `<div class="altcoin-radar-warning">${escapeHtml(String(warning || ''))}</div>`)
        .join('');
      q('rd-health-toggle').textContent = warnings.length ? `数据说明 (${warnings.length})` : '数据说明';
    }
  }

  function renderTagRow(tags) {
    const list = Array.from(new Set(
      (Array.isArray(tags) ? tags : [])
        .map((tag) => String(tag || '').trim())
        .filter(Boolean)
    ));
    if (!list.length) {
      return '<span class="altcoin-radar-tag" data-tone="muted">待跟踪</span>';
    }
    return list
      .map((tag) => `<span class="altcoin-radar-tag" data-tone="${escapeHtml(tagTone(tag))}">${escapeHtml(tag)}</span>`)
      .join('');
  }

  function formatDerivativesStatus(detailPayload, selected) {
    const context = detailPayload?.derivatives_context || selected?.derivatives_context || {};
    const label = String(context.freshness_label || selected?.freshness?.derivatives_label || '').trim() || 'missing';
    const parts = [label];
    if (context.available !== false && context.age_sec != null) parts.push(fmtAge(context.age_sec));
    if (context.capture_status) parts.push(String(context.capture_status));
    return parts.join(' · ');
  }

  function displaySymbolLabel(row) {
    const symbol = String(row?.symbol || '').trim();
    const alpha = row?.alpha_context || {};
    const display = String(alpha.display_symbol || '').trim();
    return display && display !== symbol ? `${display} · ${symbol}` : symbol;
  }

  // One-week risk reading: how often coins as volatile as this one touched a level, over
  // the past year. It measures how wild a coin is and says nothing about direction.
  function riskReadingFor(symbol) {
    const meter = state.riskMeter;
    if (!meter?.available) return null;
    const base = String(symbol || '').split('/')[0].trim().toUpperCase();
    const reading = meter.symbols?.[base];
    const level = reading && (meter.calibration || []).find((row) => row.decile === reading.decile);
    if (!level) return null;
    const group = (meter.groups || []).find((item) => item.key === level.group);
    const tone = level.group === 'hottest' ? 'danger' : level.group === 'hot' ? 'control' : 'muted';
    return { ...reading, level, tone, label: group?.label || '--' };
  }

  function wholePercent(rate) {
    // A rounded "0%" would read as "cannot happen"; it only means rare in the past year.
    const value = toNumber(rate, NaN);
    if (!Number.isFinite(value)) return '—';
    return value < 0.005 ? '<1%' : `${Math.round(value * 100)}%`;
  }

  function riskPercentile(reading) {
    return Math.max(1, Math.round(toNumber(reading?.pct, 0) * 100));
  }

  function riskChip(symbol) {
    const reading = riskReadingFor(symbol);
    if (!reading) return '';
    const up = wholePercent(reading.level.up40);
    const down = wholePercent(reading.level.dn30);
    const title = `${reading.label}：14 天波动率约为币池第 ${riskPercentile(reading)} 百分位。过去一年同档币一周内碰到 +40% 的比例 ${up}，碰到 −30% 的比例 ${down}。只表示风险，不判断方向。`;
    if (state.riskMeter.stale) {
      return `<div class="altcoin-radar-risk-line"><span class="altcoin-radar-tag altcoin-radar-risk-chip" data-tone="muted" title="${escapeHtml(title)}（读数过期）">上期 · ${escapeHtml(reading.label)}</span></div>`;
    }
    return `<div class="altcoin-radar-risk-line"><span class="altcoin-radar-tag altcoin-radar-risk-chip" data-tone="${reading.tone}" title="${escapeHtml(title)}">${escapeHtml(reading.label)} ↑${up} ↓${down}</span></div>`;
  }

  function renderRiskLegend() {
    const legend = q('altcoin-radar-risk-legend');
    if (!legend) return;
    const meter = state.riskMeter;
    legend.classList.toggle('is-hidden', !meter?.available);
    if (!meter?.available) return;
    legend.dataset.tone = meter.stale ? 'warn' : 'neutral';
    if (meter.stale) {
      legend.textContent = `一周风险读数已过期（数据截至 ${meter.as_of}），详情保留上期数据供核对。`;
      return;
    }
    legend.textContent = `币名下的 ↑ / ↓：过去一年同档波动的币，一周内碰到 +40% / −30% 的比例。只表示风险，不判断方向。数据截至 ${meter.as_of}${meter.stale ? '（已过期）' : ''}。`;
  }

  function renderRiskPanel(symbol) {
    const body = q('altcoin-radar-risk-body');
    const risk = riskReadingFor(symbol);
    q('rd-risk-label').textContent = risk ? `${risk.label} · 触及 −30% 的比例 ${wholePercent(risk.level.dn30)}${state.riskMeter.stale ? '（过期）' : ''}` : '';
    if (!body) return;
    const meter = state.riskMeter;
    if (!meter?.available) {
      body.textContent = state.riskMeterLoadedAt ? '风险读数暂不可用' : '等待加载...';
      return;
    }
    const reading = riskReadingFor(symbol);
    if (!reading) {
      body.textContent = '这个币没有币安永续日线，无法给出读数。';
      return;
    }
    const { level } = reading;
    const method = meter.method || {};
    const leverageRows = (meter.leverages || [])
      .map((lev) => `<tr><td>${toNumber(lev, 0)}×</td><td>${wholePercent(level.long?.[lev])}</td><td>${wholePercent(level.short?.[lev])}</td></tr>`)
      .join('');
    body.innerHTML = `
      <div class="altcoin-radar-risk-head">
        <span class="altcoin-radar-tag" data-tone="${reading.tone}">${escapeHtml(reading.label)}</span>
        <span>14 天高低价波动率 ${(toNumber(reading.vol14, 0) * 100).toFixed(1)}%，约为币池第 ${riskPercentile(reading)} 百分位${reading.in_universe ? '' : '（不在流动性前 150，按币池尺度估算）'}</span>
      </div>
      <div class="altcoin-radar-score-strip">
        <div class="altcoin-radar-score-pill"><span>一周碰到 +40%</span><strong>${wholePercent(level.up40)}</strong></div>
        <div class="altcoin-radar-score-pill"><span>一周碰到 −30%</span><strong>${wholePercent(level.dn30)}</strong></div>
      </div>
      <table class="altcoin-radar-risk-table">
        <caption>一周内逆向波动达到 1/杠杆 的比例</caption>
        <thead><tr><th>杠杆</th><th>做多</th><th>做空</th></tr></thead>
        <tbody>${leverageRows}</tbody>
      </table>
      <p class="altcoin-radar-risk-note">只表示风险，不判断方向。比例来自同档币 ${escapeHtml(String(method.calibration_from || '--'))} 至 ${escapeHtml(String(method.calibration_to || '--'))} 的表现，数据截至 ${escapeHtml(String(meter.as_of || '--'))}${meter.stale ? '（已过期）' : ''}。杠杆未含维持保证金和资金费，真实爆仓线更近。大跌周所有币一起碰线，单周可能远高于平均；行情变热时最疯一档会偏低几个百分点。</p>
    `;
  }

  async function loadRiskMeter(force = false) {
    const recent = Date.now() - state.riskMeterLoadedAt < RISK_METER_REFRESH_MS;
    if (!force && state.riskMeter?.available && recent) return;
    try {
      // The first build reads every local daily file; the board does not wait for it.
      state.riskMeter = await requireApi()('/altcoin/radar/risk-meter', { timeoutMs: RISK_METER_TIMEOUT_MS });
    } catch (error) {
      state.riskMeter = null;
      console.warn('loadRiskMeter failed', error?.message || error);
    }
    state.riskMeterLoadedAt = Date.now();
    renderRiskLegend();
    if (state.pumpWatchlist) renderPumpWatchlist(state.pumpWatchlist);
    if (state.scan) renderRanking(state.scan.rows || []);
    if (state.selectedSymbol) renderRiskPanel(state.selectedSymbol);
  }

  function evidenceKey(bar) {
    if (SETUPS.includes(state.screen)) return state.screen;
    if (readControls().filter === 'exited' && bar.exited?.length) return bar.exited[0];
    if (bar.entered?.length) return bar.entered[0];
    if (bar.matches.length) return bar.matches[0];
    if (bar.exited?.length) return bar.exited[0];
    if (bar.volume_ratio >= 1.5 || bar.close > bar.prior_high) return 'breakout';
    if (bar.checks.pullback.filter(Boolean).length >= 4) return 'pullback';
    return bar.relative > 0 ? 'strength' : 'breakout';
  }

  function rowStatus(row) {
    const bar = row.screen;
    const flags = riskFlags(row);
    const match = bar?.matches.map(key => (bar.entered?.includes(key) ? '新入' : '') + SCREENS[key].title).join(' · ');
    const exit = bar?.exited?.map(key => '退出' + SCREENS[key].title).join(' · ');
    let label = match;
    if (!label && row.is_alpha) label = 'Alpha 快照';
    if (!label && row.alt_eligible === false) label = '非山寨标的';
    if (!label && flags.length) label = flags.shift();
    if (!label && bar) {
      if (bar.close > bar.prior_high) label = '破高未放量';
      else if (bar.volume_ratio >= 1.5) label = '放量未破高';
      else if (bar.close < bar.ma20) label = '均线下方';
      else if (bar.change_4h < 0) label = '均线上方回落';
      else label = '均线上方';
    }
    const detail = [exit, ...flags].filter(Boolean).join(' · ') || (bar && !match
      ? `较前高 ${signed(bar.close / bar.prior_high - 1)}` : '');
    return `<b class="${match ? 'rd-match' : riskFlags(row).length ? 'rd-caution' : ''}">${escapeHtml(label || '待核对')}</b>
      ${detail ? `<small class="${exit || flags.length ? 'rd-caution' : ''}">${escapeHtml(detail)}</small>` : ''}`;
  }

  function renderRanking(rows) {
    const tbody = q('altcoin-radar-ranking-body');
    const filteredRows = applyClientFilters(dedupeRowsBySymbol(rows));
    state.filteredRows = filteredRows;
    renderDiscovery(rows);
    const exited = readControls().filter === 'exited' && SETUPS.includes(state.screen);
    q('altcoin-radar-table-note').textContent = `${exited ? '退出' : ''}${SCREENS[state.screen].title} · ${filteredRows.length}`;
    if (!filteredRows.length) {
      const message = !rows.length ? '未取得可用行情，请查看数据说明或重新计算。'
        : !exited && SETUPS.includes(state.screen) && !rows.some(row => passesScreen(row, state.screen))
          ? '本期没有满足全部条件的币。可展开复盘查看历史样本。'
          : '没有匹配项，可清除筛选或切换币池。';
      tbody.innerHTML = `<tr><td colspan="6" class="altcoin-radar-empty">${message}
        ${rows.length ? '<button type="button" class="btn btn-sm" data-row-action="clear-filters">清除筛选</button>' : ''}</td></tr>`;
      return;
    }
    tbody.innerHTML = filteredRows.map(row => {
      const symbol = row.symbol;
      const bar = row.screen;
      const name = row.alpha_context?.display_symbol || symbol.split('/')[0];
      const note = [row.is_alpha ? symbol.split('/')[0] : row.sector?.toUpperCase(), row.has_alert_rule ? '已预警' : ''].filter(Boolean);
      const favorite = inFavorites(row) ? '<span class="rd-star" title="已自选">★</span>' : '';
      const ratio = bar ? `${bar.volume_ratio.toFixed(2)}×` : '—';
      const sort = q('altcoin-radar-sort').value;
      const extra = sort === 'alert' ? `异动 ${shortPercent(row.alert_score)}`
        : sort === 'turnover' && bar ? fmtPumpMcap(bar.turnover) : '';
      return `<tr data-symbol="${escapeHtml(symbol)}">
        <td><button class="rd-symbol" data-row-action="inspect" data-symbol="${escapeHtml(symbol)}" title="${escapeHtml(displaySymbolLabel(row))}">${escapeHtml(name)}${favorite}</button>
          ${note.length ? `<small>${escapeHtml(note.join(' · '))}</small>` : ''}${riskChip(symbol)}</td>
        <td>${changeCell(bar?.change_4h ?? (!state.scan.discovery && !row.freshness?.using_market_snapshot && row.sparkline?.length > 1 ? row.metrics?.return_1_bar : null))}</td>
        <td>${changeCell(dailyChange(row))}</td>
        <td>${changeCell(bar?.relative, '')}</td>
        <td>${ratio}${extra ? `<small>${escapeHtml(extra)}</small>` : ''}</td>
        <td>${rowStatus(row)}</td>
      </tr>`;
    }).join('');
    syncSelectedRankingRow();
  }

  function clearInspector(message) {
    state.selectedSymbol = '';
    state.detailSeq += 1;
    state.eventSeq += 1;
    state.detail = null;
    renderInspector({}, message);
    renderWatchlist();
    updateInspectorButtonState(null);
    saveControls();
  }

  function updateBoard() {
    saveControls();
    if (!state.scan) return;
    refreshCurrentScan();
    q('altcoin-radar-ranking-body').closest('.rd-scroll').scrollTop = 0;
    const first = state.filteredRows[0];
    if (!first) return clearInspector('当前筛选没有匹配项。');
    if (!shouldKeepSelectedSymbol(state.filteredRows, state.selectedSymbol)) {
      selectSymbol(first.symbol);
    } else {
      renderEvidence(findRow(state.selectedSymbol));
    }
  }

  function findRow(symbol) {
    const normalized = String(symbol || '').trim().toUpperCase();
    return (Array.isArray(state.scan?.rows) ? state.scan.rows : []).find(
      (row) => String(row?.symbol || '').trim().toUpperCase() === normalized
    ) || null;
  }

  function renderSparkline(values) {
    const host = q('altcoin-radar-sparkline');
    if (!host) return;
    const points = (Array.isArray(values) ? values : [])
      .map((value) => toNumber(value, NaN))
      .filter((value) => Number.isFinite(value));
    if (!points.length) {
      host.textContent = '暂无价格路径';
      return;
    }
    const min = Math.min(...points);
    const max = Math.max(...points);
    const width = 420;
    const height = 82;
    const pad = 5;
    const end = width - pad;
    const floor = height - pad;
    const yFor = value => max === min ? height / 2 : floor - ((value - min) / (max - min)) * (height - 2 * pad);
    const path = points.map((value, index) => {
      const x = pad + (index / Math.max(points.length - 1, 1)) * (width - 2 * pad);
      return `${index ? 'L' : 'M'} ${x.toFixed(2)} ${yFor(value).toFixed(2)}`;
    }).join(' ');
    const lastY = yFor(points.at(-1));
    const lastX = points.length === 1 ? pad : end;
    host.innerHTML = `<svg class="market-spark" viewBox="0 0 ${width} ${height}" width="100%" height="${height}" role="img" aria-label="最近 26 根收盘走势">
      <path d="${path} L ${lastX} ${floor} H ${pad} Z" fill="rgba(var(--accent-rgb),.12)" />
      <path d="${path}" fill="none" stroke="var(--accent)" stroke-width="2" />
      <circle cx="${lastX}" cy="${lastY}" r="3" fill="var(--accent-soft)" />
    </svg>`;
  }

  function renderReasonList(containerId, items, emptyText) {
    const box = q(containerId);
    if (!box) return;
    const list = Array.isArray(items) ? items : [];
    if (!list.length) {
      box.innerHTML = emptyText ? `<div class="altcoin-radar-reason">${escapeHtml(emptyText)}</div>` : '';
      return;
    }
    box.innerHTML = list.map((item) => `<div class="altcoin-radar-reason">${escapeHtml(String(item || ''))}</div>`).join('');
  }

  function renderListItems(containerId, items) {
    const box = q(containerId);
    if (!box) return;
    box.innerHTML = items
      .map(
        ([label, value]) => `<div class="list-item"><span>${escapeHtml(label)}</span><span>${escapeHtml(String(value))}</span></div>`
      )
      .join('');
  }

  function renderTimelineEvents(events) {
    const timelineEl = q('altcoin-radar-event-timeline');
    const badgeEl = q('altcoin-radar-events-badge');
    if (!timelineEl) return;
    const rows = Array.isArray(events) ? events : [];
    if (badgeEl) {
      badgeEl.style.display = rows.length ? 'inline-block' : 'none';
      badgeEl.textContent = rows.length ? String(rows.length) : '';
    }
    if (!rows.length) {
      timelineEl.innerHTML = '<span class="text-muted u-note">暂无近期事件</span>';
      return;
    }
    const eventTypeLabel = (t) => ({
      altcoin_ignition_cross_up: '点火',
      altcoin_rank_jump_top_n: '跃升',
      altcoin_perp_burst: 'Perp 爆发',
      altcoin_crowding_risk_spike: '拥挤',
      altcoin_narrative_heat_spike: '叙事热度',
    }[t] || t);
    const num = (value) => (Number.isFinite(Number(value)) ? Number(value).toFixed(2) : '--');
    timelineEl.innerHTML = rows.map((e) => {
      const ts = e.ts_iso ? new Date(e.ts_iso).toLocaleTimeString('zh-CN', { hour12: false }) : '--';
      const detail = e.ignition_score != null
        ? `点火=${num(e.ignition_score)}`
        : e.rank_jump != null
        ? `跃升 ${e.prev_rank}→${e.current_rank}`
        : e.crowding_late_score != null
        ? `拥挤=${num(e.crowding_late_score)}`
        : e.narrative_heat_score != null
        ? `叙事=${num(e.narrative_heat_score)}`
        : '';
      return `<div class="altcoin-event-row">
        <span class="altcoin-event-time">${escapeHtml(ts)}</span>
        <span class="altcoin-event-type">${escapeHtml(eventTypeLabel(e.event_type))}</span>
        <span class="altcoin-event-detail">${escapeHtml(detail)}</span>
      </div>`;
    }).join('');
  }

  function renderEvidence(row) {
    const bar = row.screen;
    const panel = q('rd-evidence');
    const flags = riskFlags(row);
    const snapshots = row.freshness?.using_market_snapshot;
    const hasDerivatives = row.freshness?.derivatives_label === 'fresh';
    if (!hasDerivatives) flags.push('衍生品缺失或过期，拥挤度未核实');
    q('rd-flags').textContent = flags.join(' · ');
    const fields = bar
      ? [['4h 收盘', priceText(bar.close)], ['20 根均价', priceText(bar.ma20)],
         ['前 20 根高点', priceText(bar.prior_high)], ['均成交额', fmtPumpMcap(bar.turnover)]]
      : [['行情价格', priceText(row.metrics?.last_price)], ['24h 涨跌', signed(dailyChange(row))],
         ['上行分', shortPercent(row.upside_score)], ['异动分', shortPercent(row.alert_score)]];
    q('altcoin-radar-selected-scores').innerHTML = fields.map(([label, value]) =>
      `<div><small>${label}</small><b>${escapeHtml(value)}</b></div>`).join('');
    if (!bar) {
      q('altcoin-radar-sparkline').textContent = '';
      panel.textContent = row.is_alpha ? 'Alpha 快照无法确认收盘形态。请在数据来源中核对链、流动性和持有人。'
        : row.alt_eligible === false ? '标的未通过项目山寨币范围校验，不参与形态和基准计算。'
        : !findRow(row.symbol) ? '该币在当前榜单之外，加入自选后可切换至自选币池扫描。'
        : !state.scan?.discovery ? '当前 Web 服务尚未载入新版收盘筛选。原始评分仅供排序，不能确认形态。'
        : snapshots ? '仅有行情快照，不推算 4h 涨幅、量比或价格路径。等待完整 K 线。'
        : '需连续 26 根已收盘 K 线。请检查数据时间，并在行情补齐后重新计算。';
      return;
    }
    renderSparkline(bar.closes);
    const key = state.evidence || evidenceKey(bar);
    const top = priceText(bar.prior_high);
    const ma = priceText(bar.ma20);
    const vol = bar.volume_ratio.toFixed(2) + '×';
    const tests = {
      breakout: [[`收盘 > ${top}`, priceText(bar.close)], ['量比 ≥ 1.50×', vol]],
      pullback: [[`均线 > 昨日 ${priceText(bar.ma20_prev)}`, ma],
        ['本根收跌', signed(bar.change_4h)], [`最低 ≤ ${priceText(bar.ma20 * 1.01)}`, priceText(bar.low)],
        [`收盘 ≥ ${ma}`, priceText(bar.close)], ['量比 < 1.00×', vol]],
      strength: [['24h 涨幅 > 0', signed(bar.change_24h)],
        ['超额 ≥ 2 个百分点', bar.relative == null ? '达标币不足 5 个' : signed(bar.relative, ' 点')],
        [`收盘 > ${ma}`, priceText(bar.close)]],
    };
    const next = {
      breakout: `下根 4h 收盘再看能否守住前高 ${top}。收回前高下方，突破假设失效。`,
      pullback: `下根 4h 观察能否放量收复本次回落。若收破 MA20（当前 ${ma}），支撑假设失效。`,
      strength: '下根 4h 复核相对表现。超额低于 2 个百分点或收盘不再高于 MA20 时移出强势组。',
    };
    const record = state.scan?.discovery?.history?.[key];
    const history = record?.count
      ? `近 30 天 · ${record.count} 例${record.count < 10 ? '（样本少）' : ''} · 24h 跑赢 ${toPercent(record.beat_rate, 1)} · 超额中位 ${changeCell(record.median_excess, ' 点')}`
      : '近 30 天 · 暂无已到期的可比样本';
    const met = bar.matches.includes(key);
    const status = met ? next[key] : !bar.liquid
      ? '近 20 根均成交额不足 100 万 USDT，三种形态均暂不入选。'
      : '尚未入选。下根 4h 收盘时重新核对未满足项，前高、均线和量比会滚动更新。';
    panel.innerHTML = `<div class="rd-evidence-tabs" role="group" aria-label="核对单币条件">${SETUPS.map(id =>
      `<button data-check="${id}" aria-pressed="${id === key}">${SCREENS[id].title}${bar.matches.includes(id) ? ' ✓' : ''}</button>`
    ).join('')}</div>
      ${tests[key].map(([title, value], i) => {
        const hit = bar.checks[key][i];
        return `<div class="rd-check"><span>${title}</span><b>${value}</b><em class="${hit ? 'rd-up' : ''}">${hit ? '满足' : '未满足'}</em></div>`;
      }).join('')}
      <div class="rd-recent" title="当前币池同形态样本，未计成本。详见顶部规则与复盘。">${history}</div>
      <div class="rd-plan"><b>${met ? (bar.entered?.includes(key) ? '本根新入' : '下次确认') : bar.exited?.includes(key) ? '本根退出' : '继续观察'}</b>${status}</div>`;
  }

  function renderInspector(detailPayload, fallbackError = '') {
    const empty = q('altcoin-radar-inspector-empty');
    const shell = q('altcoin-radar-inspector-shell');
    const selected = findRow(state.selectedSymbol) || detailPayload?.selected_row || resolveSelectedRow(state.selectedSymbol);
    if (!selected) {
      if (empty) empty.textContent = fallbackError || '暂无已选候选';
      if (shell) shell.classList.add('is-hidden');
      return;
    }
    if (empty) empty.textContent = '';
    if (shell) shell.classList.remove('is-hidden');
    q('altcoin-radar-selected-symbol').textContent = displaySymbolLabel(selected) || '--';
    const subtitleEl = q('altcoin-radar-selected-subtitle');
    const origin = !findRow(selected.symbol) ? '榜外观察' : selected.screen
      ? '最近 26 根已收盘 K 线 · USDT' : marketSourceLabel(selected);
    const extra = fallbackError === '__loading__' ? ' · 载入补充数据…'
      : fallbackError ? ' · 补充数据不可用' : '';
    subtitleEl.textContent = origin + extra;
    subtitleEl.title = fallbackError === '__loading__' ? '' : fallbackError;
    q('altcoin-radar-selected-tags').innerHTML = renderTagRow([
      `上行分 ${shortPercent(selected.upside_score)}`, `异动分 ${shortPercent(selected.alert_score)}`,
      ...(selected.tags || []),
    ]);
    renderEvidence(selected);
    renderRiskPanel(selected.symbol);

    const actionPlan = detailPayload?.action_plan || {};
    const actionItems = [];
    if (actionPlan.stance) actionItems.push(`结论：${String(actionPlan.stance)}`);
    if (actionPlan.summary) actionItems.push(String(actionPlan.summary));
    if (Array.isArray(actionPlan.actions)) actionItems.push(...actionPlan.actions.map((item) => String(item || '').trim()).filter(Boolean));
    renderReasonList('altcoin-radar-action-list', actionItems, '当前暂无观察建议。');
    const actionTags = q('altcoin-radar-action-tags');
    if (actionTags) {
      const tone = String(actionPlan.tone || 'muted').trim() || 'muted';
      const tags = [actionPlan.primary_action, actionPlan.secondary_action]
        .map((item) => String(item || '').trim())
        .filter(Boolean);
      actionTags.innerHTML = tags.length
        ? tags.map((item) => `<span class="altcoin-radar-tag" data-tone="${escapeHtml(tone)}">${escapeHtml(item)}</span>`).join('')
        : '';
    }
    const invalidate = Array.isArray(detailPayload?.invalidate_conditions) ? detailPayload.invalidate_conditions : [];
    renderReasonList(
      'altcoin-radar-invalidate-list',
      invalidate.map((item) => `失效：${String(item || '')}`),
      ''
    );

    // Only fields that carry real information: the derivatives/chain percentiles and
    // metric placeholders that used to sit here were constants whenever the
    // CoinGlass snapshot was unavailable, which is nearly always.
    const dataQuality = selected?.data_quality || {};
    const selectedFreshness = selected?.freshness || {};
    const alphaContext = selected?.alpha_context || {};
    renderListItems('altcoin-radar-data-quality', [
      ['行情源', marketSourceLabel(selected)],
      ['行情时间', selectedFreshness.as_of ? fmtDateTime(selectedFreshness.as_of) : '--'],
      ['行情新鲜度', toPercent(dataQuality.market_data_freshness, 0)],
      ['快照新鲜度', toPercent(dataQuality.snapshot_freshness, 0)],
      ['衍生品', formatDerivativesStatus(detailPayload, selected)],
      ...(selected?.is_alpha ? [
        ['Alpha 链', alphaContext.chain_name || '--'],
        ['Alpha 流动性', toNumber(alphaContext.liquidity_usd, NaN) >= 0 ? `$${Math.round(toNumber(alphaContext.liquidity_usd, 0)).toLocaleString('en-US')}` : '--'],
        ['Alpha 持有人', alphaContext.holders != null ? String(alphaContext.holders) : '--'],
      ] : []),
      ['降级原因', Array.isArray(dataQuality.degraded_reason) && dataQuality.degraded_reason.length ? dataQuality.degraded_reason.map(key => QUALITY_LABELS[key] || key).join('、') : '无'],
    ]);

    const shouldBootstrapTimeline = fallbackError !== '__loading__';
    const detailTimeline = Array.isArray(detailPayload?.event_timeline) ? detailPayload.event_timeline : [];
    const recentTimeline = Array.isArray(selected?.recent_events) ? selected.recent_events : [];
    if (detailTimeline.length) {
      cacheTimelineEvents(selected.symbol, detailTimeline);
      renderTimelineEvents(detailTimeline);
    } else {
      const cachedTimeline = getCachedTimelineEvents(selected.symbol);
      renderTimelineEvents(cachedTimeline || recentTimeline);
      if (shouldBootstrapTimeline && selected?.symbol && !cachedTimeline) {
        loadSymbolEvents(String(selected.symbol).trim().toUpperCase());
      }
    }

    renderWatchlist();
    updateInspectorButtonState(selected);
  }

  async function loadSymbolEvents(symbol) {
    const normalized = String(symbol || '').trim().toUpperCase();
    const timelineEl = q('altcoin-radar-event-timeline');
    const badgeEl = q('altcoin-radar-events-badge');
    if (!timelineEl || !normalized) return [];
    const cachedTimeline = getCachedTimelineEvents(normalized);
    if (cachedTimeline) {
      renderTimelineEvents(cachedTimeline);
      return cachedTimeline;
    }
    const requestSeq = ++state.eventSeq;
    timelineEl.innerHTML = '<span class="text-muted u-note">加载中...</span>';
    try {
      const apiFetch = requireApi();
      const resp = await apiFetch(`/altcoin/radar/events?symbol=${encodeURIComponent(normalized)}&limit=10&max_age_sec=3600`, {
        timeoutMs: 8000,
      });
      const events = Array.isArray(resp?.events) ? resp.events : [];
      cacheTimelineEvents(normalized, events);
      if (requestSeq !== state.eventSeq || normalized !== String(state.selectedSymbol || '').trim().toUpperCase()) {
        return events;
      }
      renderTimelineEvents(events);
      return events;
    } catch (_) {
      if (requestSeq === state.eventSeq && normalized === String(state.selectedSymbol || '').trim().toUpperCase()) {
        timelineEl.innerHTML = '<span class="text-muted u-note">事件加载失败</span>';
        if (badgeEl) badgeEl.style.display = 'none';
      }
      return [];
    }
  }

  function currentAlertKind() {
    const select = q('altcoin-radar-alert-kind');
    const value = String(select?.value || '').trim();
    return PRESET_BY_KIND[value] ? value : 'anomaly';
  }

  function updateInspectorButtonState(row) {
    const symbol = String(row?.symbol || state.selectedSymbol || '').trim();
    const disabled = !symbol;
    const normalized = symbol.toUpperCase();
    const activeKinds = alertKindsForRow(row);
    const researchBtn = q('btn-altcoin-radar-open-research');
    if (researchBtn) {
      researchBtn.disabled = disabled;
      if (!disabled) researchBtn.dataset.symbol = symbol;
    }
    const addWatchlistBtn = q('btn-altcoin-radar-watchlist-add');
    const removeWatchlistBtn = q('btn-altcoin-radar-watchlist-remove');
    const inWatchlist = !disabled && (row ? inFavorites(row) : state.watchlist.includes(normalized));
    const canAlert = !disabled && !!findRow(symbol) && row?.alt_eligible !== false;
    q('rd-alert-label').textContent = canAlert
      ? `飞书预警${activeKinds.size ? ' · 已建 ' + activeKinds.size + ' 种' : ''}` : '飞书预警 · 仅限榜内山寨币';
    q('rd-proposal').disabled = disabled || state.researchProposalInFlight.has(normalized);
    q('rd-proposal').textContent = state.researchProposalInFlight.has(normalized) ? '生成中…' : '生成研究提案';
    if (addWatchlistBtn) {
      addWatchlistBtn.hidden = inWatchlist;
      addWatchlistBtn.disabled = disabled || inWatchlist;
      addWatchlistBtn.dataset.symbol = symbol;
    }
    if (removeWatchlistBtn) {
      removeWatchlistBtn.hidden = !inWatchlist;
      removeWatchlistBtn.disabled = disabled || !inWatchlist;
      removeWatchlistBtn.dataset.symbol = symbol;
    }
    const kind = currentAlertKind();
    const label = PRESET_BY_KIND[kind] || '预警';
    const kindSelect = q('altcoin-radar-alert-kind');
    if (kindSelect) kindSelect.disabled = !canAlert;
    const toggleBtn = q('btn-altcoin-radar-alert-toggle');
    if (toggleBtn) {
      toggleBtn.disabled = !canAlert;
      toggleBtn.dataset.kind = kind;
      toggleBtn.dataset.symbol = disabled ? '' : symbol;
      toggleBtn.textContent = activeKinds.has(kind) ? `回收${label}` : `建${label}`;
      toggleBtn.title = activeKinds.has(kind) ? `当前候选已存在${label}` : '';
    }
    const recycleBtn = q('btn-altcoin-radar-alert-recycle');
    if (recycleBtn) {
      recycleBtn.disabled = !canAlert || !activeKinds.size;
      recycleBtn.dataset.symbol = disabled ? '' : symbol;
      recycleBtn.title = activeKinds.size ? `当前候选共 ${activeKinds.size} 条预警，可一键回收` : '当前候选暂无可回收预警';
    }
  }

  function renderScan(scanPayload) {
    const normalizedPayload = scanPayload && typeof scanPayload === 'object'
      ? { ...scanPayload, rows: dedupeRowsBySymbol(scanPayload.rows || []) }
      : null;
    state.scan = normalizedPayload;
    if (normalizedPayload?.rows.length && (!normalizedPayload.discovery?.closed_at || readControls().universeScope === 'alpha')) {
      const { sortBy, filter } = readControls();
      if (['relative', 'volume', 'turnover'].includes(sortBy)) q('altcoin-radar-sort').value = 'priority';
      if (['entered', 'exited', 'liquid', 'clean'].includes(filter)) q('altcoin-radar-filter').value = 'all';
    }
    if ((!normalizedPayload?.discovery?.closed_at || readControls().universeScope === 'alpha')
      && SETUPS.includes(state.screen)) state.screen = 'all';
    renderRanking(normalizedPayload?.rows || []);
    renderHealth(normalizedPayload || {});
  }

  async function selectSymbol(symbol, refresh = false) {
    const normalized = String(symbol || '').trim().toUpperCase();
    if (!normalized) return;
    const changed = normalized !== String(state.selectedSymbol || '').trim().toUpperCase();
    if (changed) state.evidence = '';
    state.selectedSymbol = normalized;
    saveControls({ selectedSymbol: normalized });
    renderWatchlist();
    syncSelectedRankingRow();
    const selectedRow = resolveSelectedRow(normalized);
    const inCurrentScan = Boolean(findRow(normalized));
    const kindSelect = q('altcoin-radar-alert-kind');
    if (changed) {
      q('rd-detail').scrollTop = 0;
      q('rd-detail').querySelectorAll('details[open]').forEach(el => { el.open = false; });
    }
    // Start the alert dropdown on the preset that fits the candidate, but never
    // overwrite a choice the user is in the middle of making for the same symbol.
    if (kindSelect && changed && selectedRow) kindSelect.value = pickDefaultPreset(selectedRow);
    updateInspectorButtonState(selectedRow);
    const seq = ++state.detailSeq;
    // Drop the previous symbol's detail right away: watchlist/alert actions taken
    // while this one is still loading must not re-render the old candidate.
    state.detail = null;
    renderInspector({ selected_row: selectedRow }, '__loading__');
    try {
      const apiFetch = requireApi();
      const detail = await apiFetch(`/altcoin/radar/detail?${buildDetailQuery(normalized, refresh)}`, {
        timeoutMs: inCurrentScan ? 30000 : 12000,
      });
      if (seq !== state.detailSeq) return;
      state.detail = detail;
      renderInspector(detail);
    } catch (error) {
      if (seq !== state.detailSeq) return;
      state.detail = null;
      renderInspector({ selected_row: selectedRow }, error.message || '详情加载失败');
    }
  }

  async function scanRadar(refresh = false, options = {}) {
    const controls = readControls();
    const seq = ++state.scanSeq;
    const previousScan = state.scan;
    clearBackgroundRefreshPoll();
    if (!options.preserveStatus) {
      setStatus(refresh ? '重新计算中，约需 1 分钟…' : '正在加载榜单…', 'warn');
    }
    setScanBusy(true);
    try {
      const apiFetch = requireApi();
      if (controls.universeScope === 'alpha' && !controls.universeSymbols.length) {
        await loadUniverseOptions(true);
        if (seq !== state.scanSeq) return;
        controls.universeSymbols = state.alphaSymbols;
        if (!controls.universeSymbols.length) throw new Error('Alpha 目录不可用，请稍后再试');
      }
      const response = await apiFetch(`/altcoin/radar/scan?${buildScanQuery(controls, refresh)}`, {
        timeoutMs: refresh ? FORCE_SCAN_TIMEOUT_MS : SCAN_TIMEOUT_MS,
      });
      if (seq !== state.scanSeq) return;
      const cache = response?.scan_meta?.cache || {};
      if (cache.served_mode === 'universe_changed_refresh') {
        setStatus('币池已变更，等待新结果…', 'warn');
        scheduleBackgroundRefreshPoll(cache, controls);
        return;
      }
      if (controls.universeScope === 'alpha' && response?.rows?.some(row => !row.is_alpha)) {
        throw new Error('Alpha 数据不可用，已跳过其他币池的回退结果');
      }
      if (controls.universeScope === 'watchlist' && response?.warnings?.some(w => w.includes('Watchlist 候选不可用'))) {
        throw new Error('自选币池没有可用候选');
      }
      state.eventTimelineBySymbol.clear();
      renderScan(response);
      const preferred = shouldKeepSelectedSymbol(state.filteredRows, state.selectedSymbol)
        ? state.selectedSymbol : state.filteredRows[0]?.symbol;
      setStatus(cache.refreshing ? '上次结果 · 后台更新中'
        : cache.hit ? `缓存 · ${fmtAge(cache.age_sec)} 前` : '扫描完成', cache.refreshing ? 'warn' : 'ok');
      scheduleBackgroundRefreshPoll(cache, controls);
      if (preferred) selectSymbol(preferred);
      else clearInspector('当前没有可检视候选');
    } catch (error) {
      if (seq !== state.scanSeq) return;
      setStatus(`刷新失败${previousScan ? '，保留上次结果' : ''} · ${error.message}`, 'danger');
      if (!previousScan) {
        renderRanking([]);
        clearInspector('未取得候选，请重试。');
      }
      throw error;
    } finally {
      if (seq === state.scanSeq) setScanBusy(false);
    }
  }

  async function createPresetAlert(kind, symbol) {
    const selectedSymbol = String(symbol || state.selectedSymbol || '').trim().toUpperCase();
    if (!selectedSymbol) {
      throw new Error('请先选择一个候选币种');
    }
    const preset = PRESET_BY_KIND[kind];
    if (!preset) {
      throw new Error(`未知预警预设: ${kind}`);
    }
    const controls = readControls();
    const apiFetch = requireApi();
    const payload = {
      preset,
      exchange: controls.exchange,
      timeframe: controls.timeframe,
      symbol: selectedSymbol,
      universe_symbols: currentUniverseSymbols(),
      channels: ['feishu'],
      mode: controls.radarMode,
      view: controls.timeframe,
      universe_scope: controls.universeScope,
    };
    const resp = await apiFetch('/altcoin/alerts/preset', {
      method: 'POST',
      timeoutMs: 30000,
      body: JSON.stringify(payload),
    });
    const rule = resp?.rule || {};
    const params = rule?.params && typeof rule.params === 'object' ? rule.params : {};
    upsertAlertRuleForSymbol(selectedSymbol, {
      id: String(rule?.id || '').trim(),
      name: String(rule?.name || '').trim(),
      rule_type: String(rule?.rule_type || '').trim(),
      score_key: String(params?.score_key || '').trim(),
      symbol: String(params?.symbol || selectedSymbol).trim().toUpperCase(),
      preset: String(resp?.rule_meta?.preset || preset).trim(),
      kind: String(resp?.rule_meta?.kind || kind).trim(),
      exchange: String(params?.exchange || controls.exchange).trim().toLowerCase(),
      timeframe: String(params?.timeframe || controls.timeframe).trim().toLowerCase(),
      mode: String(params?.mode || controls.radarMode).trim(),
      view: String(params?.view || controls.timeframe).trim(),
      universe_scope: String(params?.universe_scope || controls.universeScope).trim(),
      config_key: String(params?.config_key || resp?.rule_meta?.config_key || '').trim(),
      threshold: Number(params?.threshold || 0),
      enabled: rule?.enabled !== false,
    });
    rerenderAlertState(selectedSymbol);
    return resp;
  }

  function alertDeleteParams(selectedSymbol, controls, universeSymbols) {
    const params = new URLSearchParams();
    params.set('exchange', controls.exchange);
    params.set('timeframe', controls.timeframe);
    params.set('symbol', selectedSymbol);
    params.set('mode', controls.radarMode);
    params.set('view', controls.timeframe);
    params.set('universe_scope', controls.universeScope);
    if (universeSymbols.length) params.set('symbols', universeSymbols.join(','));
    return params;
  }

  async function recyclePresetAlert(kind, symbol) {
    const selectedSymbol = String(symbol || state.selectedSymbol || '').trim().toUpperCase();
    if (!selectedSymbol) {
      throw new Error('请先选择一个候选币种');
    }
    const preset = PRESET_BY_KIND[kind];
    if (!preset) {
      throw new Error(`未知预警预设: ${kind}`);
    }
    const params = alertDeleteParams(selectedSymbol, readControls(), currentUniverseSymbols());
    params.set('preset', preset);
    const apiFetch = requireApi();
    const resp = await apiFetch(`/altcoin/alerts/preset?${params.toString()}`, {
      method: 'DELETE',
      timeoutMs: 30000,
    });
    removeAlertRulesForSymbol(selectedSymbol, resp?.deleted_rules, kind);
    rerenderAlertState(selectedSymbol);
    return resp;
  }

  async function recycleAllAlerts(symbol) {
    const selectedSymbol = String(symbol || state.selectedSymbol || '').trim().toUpperCase();
    if (!selectedSymbol) {
      throw new Error('请先选择一个候选币种');
    }
    const params = alertDeleteParams(selectedSymbol, readControls(), currentUniverseSymbols());
    const apiFetch = requireApi();
    const resp = await apiFetch(`/altcoin/alerts/preset?${params.toString()}`, {
      method: 'DELETE',
      timeoutMs: 30000,
    });
    removeAlertRulesForSymbol(selectedSymbol, resp?.deleted_rules);
    rerenderAlertState(selectedSymbol);
    return resp;
  }

  async function openResearchWorkbench(symbol) {
    const selectedSymbol = String(symbol || state.selectedSymbol || '').trim().toUpperCase();
    if (!selectedSymbol) {
      throw new Error('请先选择一个候选币种');
    }
    const controls = readControls();
    const universeSymbols = normalizeSymbols([selectedSymbol, ...currentUniverseSymbols()]);
    const bar = findRow(selectedSymbol)?.screen;
    const lens = bar ? state.evidence || evidenceKey(bar) : '';
    const setup = lens ? SCREENS[lens] : null;
    if (typeof activateTab === 'function') {
      activateTab('research');
    }
    if (q('research-exchange')) q('research-exchange').value = controls.exchange;
    if (typeof loadResearchSymbolOptions === 'function') {
      await loadResearchSymbolOptions(controls.exchange, { quiet: true });
    }
    if (q('research-timeframe')) q('research-timeframe').value = controls.timeframe;
    if (q('research-exclude-retired')) q('research-exclude-retired').checked = controls.excludeRetired;
    if (typeof ensureSelectOption === 'function') {
      ensureSelectOption('research-symbol', selectedSymbol);
      universeSymbols.forEach((item) => {
        ensureSelectOption('research-symbol', item);
        ensureSelectOption('research-symbols', item);
      });
    }
    if (typeof setSelectValues === 'function') {
      setSelectValues('research-symbol', [selectedSymbol], selectedSymbol);
      setSelectValues('research-symbols', universeSymbols, selectedSymbol);
    } else {
      const symbolEl = q('research-symbol');
      if (symbolEl) symbolEl.value = selectedSymbol;
    }
    if (typeof renderResearchStatusCards === 'function') {
      renderResearchStatusCards();
    }
    const researchOutput = typeof getResearchOutputEl === 'function' ? getResearchOutputEl() : null;
    if (researchOutput) {
      researchOutput.textContent = [
        `山寨雷达 · ${selectedSymbol} · Binance 4h · ${universeScopeLabel(controls.universeScope)}`,
        ...(setup ? [
          `${setup.title}（${bar.matches.includes(lens) ? '已满足' : '未满足'}） · ${setup.rule}`,
          `收盘 ${priceText(bar.close)} · 量比 ${bar.volume_ratio.toFixed(2)}× · 24h ${signed(bar.change_24h)} · 超额 ${signed(bar.relative, ' 个百分点')}`,
          '复核形态出现后 24h 相对达标币中位数的表现，并检查缺失样本、交易成本和回撤。',
        ] : ['先核对行情覆盖与流动性。']),
      ].join('\n');
    }
  }

  async function openAiResearchProposal(response, symbol) {
    const proposalId = String(response?.proposal_id || response?.proposal?.proposal_id || '').trim();
    if (!proposalId) {
      await openResearchWorkbench(symbol);
      return;
    }
    if (typeof activateTab === 'function') {
      activateTab('ai-research');
    }
    await new Promise((resolve) => setTimeout(resolve, 0));
    if (typeof window !== 'undefined' && typeof window.AI?.refreshWorkbench === 'function') {
      await window.AI.refreshWorkbench(proposalId, '');
      return;
    }
    if (typeof refreshAiResearchModules === 'function') {
      await refreshAiResearchModules();
    }
  }

  function focusWatchlistSymbol(symbol) {
    const normalized = normalizeWatchlistSymbolInput(symbol);
    if (!normalized) {
      return Promise.reject(new Error('请输入币种，例如 ORDI/USDT 或 ORDI'));
    }
    const controls = readControls();
    if (controls.universeScope !== 'watchlist') {
      setStatus(`已聚焦 Watchlist 候选 ${normalized}；当前榜单仍按 ${universeScopeLabel(controls.universeScope)} 扫描。`, 'ok');
    }
    return selectSymbol(normalized);
  }

  function notifySafe(message, isError = false) {
    if (typeof notify === 'function') notify(message, isError);
  }

  function applyWatchlistFlag(symbol, inWatchlist) {
    const apply = (target) => {
      if (!target) return;
      target.in_watchlist = inWatchlist;
      const tags = Array.isArray(target.tags) ? target.tags.filter((tag) => tag !== 'Watchlist') : [];
      if (inWatchlist) tags.push('Watchlist');
      target.tags = tags;
    };
    apply(findRow(symbol));
    if (state.detail?.selected_row && String(state.detail.selected_row.symbol || '').trim().toUpperCase() === symbol) {
      apply(state.detail.selected_row);
    }
    if (state.scan) refreshCurrentScan();
    if (readControls().universeScope === 'watchlist') {
      scheduleScan(false, { notifyMessage: '自选币池刷新失败' });
    }
    if (state.selectedSymbol === symbol) {
      if (readControls().filter === 'watchlist' && !inWatchlist) updateBoard();
      else renderInspector(state.detail || { selected_row: resolveSelectedRow(symbol) });
    }
  }

  function runAlertToggle(kind, symbol) {
    const row = findRow(symbol) || state.detail?.selected_row;
    const label = PRESET_BY_KIND[kind] || '预警';
    const recycling = alertKindsForRow(row).has(kind);
    const task = recycling ? recyclePresetAlert(kind, symbol) : createPresetAlert(kind, symbol);
    return task
      .then((resp) => {
        const message = recycling
          ? `${symbol} 的${label}已回收`
          : resp?.existing
            ? `${symbol} 的${label}已存在，已为你标记到当前候选`
            : `已为 ${symbol} 创建${label}`;
        setStatus(message, 'ok');
        notifySafe(message);
      })
      .catch((error) => {
        notifySafe(`预警操作失败: ${error.message}`, true);
      });
  }

  function handleResearchProposal(btn, symbol) {
    const apiFetch = requireApi();
    const proposalKey = symbol.toUpperCase();
    if (state.researchProposalInFlight.has(proposalKey)) return;
    state.researchProposalInFlight.add(proposalKey);
    btn.disabled = true;
    btn.textContent = '生成中...';
    const params = new URLSearchParams(buildDetailQuery(symbol));
    params.delete('symbol');
    const bar = findRow(symbol)?.screen;
    if (bar) params.set('lens', state.evidence || evidenceKey(bar));
    apiFetch(`/altcoin/radar/${encodeURIComponent(symbol)}/research-proposal?${params.toString()}`, {
      method: 'POST',
      timeoutMs: 60000,
    }).then((resp) => openAiResearchProposal(resp, symbol).catch((error) => {
      console.warn('open AI research proposal failed', error?.message || error);
      notifySafe(`提案已生成，但打开 AI 研究队列失败: ${error?.message || error}`, true);
    }).then(() => resp)).then((resp) => {
      notifySafe(`已为 ${symbol} 生成研究提案 ${resp?.proposal_id || ''}`);
    }).catch((error) => {
      notifySafe(`生成研究提案失败: ${error.message}`, true);
    }).finally(() => {
      state.researchProposalInFlight.delete(proposalKey);
      if (btn.isConnected) {
        btn.disabled = state.researchProposalInFlight.has(state.selectedSymbol);
        btn.textContent = btn.disabled ? '生成中…' : '生成研究提案';
      }
    });
  }

  function bindControls() {
    const refreshBtn = q('btn-altcoin-radar-refresh');
    if (refreshBtn) {
      refreshBtn.onclick = () => {
        saveControls();
        scheduleScan(false, { delayMs: 0, notifyMessage: '山寨雷达刷新失败' });
      };
    }
    const forceBtn = q('btn-altcoin-radar-force-refresh');
    if (forceBtn) {
      forceBtn.onclick = () => {
        saveControls();
        scheduleScan(true, { delayMs: 0, notifyMessage: '山寨雷达强制刷新失败' });
      };
    }
    for (const id of ['rd-watch', 'rd-health-toggle', 'rd-review-toggle']) {
      const btn = q(id);
      btn.onclick = () => {
        const panel = q(btn.getAttribute('aria-controls'));
        panel.hidden = !panel.hidden;
        btn.setAttribute('aria-expanded', String(!panel.hidden));
      };
    }
    q('rd-strategies').onclick = event => {
      const btn = event.target.closest('[data-screen]');
      if (!btn) return;
      state.screen = btn.dataset.screen;
      state.evidence = '';
      updateBoard();
    };
    q('rd-evidence').onclick = event => {
      const key = event.target.closest('[data-check]')?.dataset.check;
      if (!key) return;
      state.evidence = key;
      const row = findRow(state.selectedSymbol);
      if (row) renderEvidence(row);
      q('rd-evidence').querySelector('[aria-pressed="true"]')?.focus({ preventScroll: true });
    };
    q('rd-back').onclick = () => q('altcoin-radar-table-note').scrollIntoView({ block: 'start' });
    const proposal = q('altcoin-radar').querySelector('[data-row-action="research-proposal"]');
    proposal.onclick = () => handleResearchProposal(proposal, state.selectedSymbol);
    q('altcoin-radar-sort').onchange = updateBoard;
    q('altcoin-radar-filter').onchange = () => {
      state.evidence = '';
      updateBoard();
    };
    q('rd-search').oninput = updateBoard;
    q('altcoin-radar-universe-scope').onchange = () => {
      state.scan = null;
      state.filteredRows = [];
      clearClientFilters();
      clearInspector('等待新币池数据…');
      renderUniverseManager();
      renderRanking([]);
      q('altcoin-radar-ranking-body').innerHTML = '<tr><td colspan="6" class="altcoin-radar-empty">正在更新币池…</td></tr>';
      scanRadar(false).catch(error => notifySafe(`币池切换失败: ${error.message}`, true));
    };
    const kindEl = q('altcoin-radar-alert-kind');
    if (kindEl) {
      kindEl.addEventListener('change', () => {
        updateInspectorButtonState(findRow(state.selectedSymbol) || state.detail?.selected_row || null);
      });
    }
    const openResearchBtn = q('btn-altcoin-radar-open-research');
    if (openResearchBtn) {
      openResearchBtn.onclick = () => {
        openResearchWorkbench(openResearchBtn.dataset.symbol || state.selectedSymbol).then(() => {
          notifySafe('已带入研究工坊');
        }).catch((error) => {
          notifySafe(`带入研究工坊失败: ${error.message}`, true);
        });
      };
    }
    const addWatchlistBtn = q('btn-altcoin-radar-watchlist-add');
    if (addWatchlistBtn) {
      addWatchlistBtn.onclick = () => {
        mutateWatchlist('add', addWatchlistBtn.dataset.symbol || state.selectedSymbol)
          .then((symbol) => {
            applyWatchlistFlag(symbol, true);
            notifySafe(`已将 ${symbol} 加入 Watchlist`);
          })
          .catch((error) => {
            notifySafe(`Watchlist 更新失败: ${error.message}`, true);
          });
      };
    }
    const addWatchlistManualBtn = q('btn-altcoin-radar-watchlist-add-manual');
    const watchlistInputEl = q('altcoin-radar-watchlist-input');
    const addWatchlistFromInput = () => {
      const rawValue = watchlistInputEl?.value.trim() || '';
      if (!rawValue) {
        watchlistInputEl?.focus();
        return;
      }
      mutateWatchlist('add', rawValue)
        .then((symbol) => {
          if (watchlistInputEl) watchlistInputEl.value = '';
          return focusWatchlistSymbol(symbol);
        })
        .then(() => {
          notifySafe('已手动加入 Watchlist');
        })
        .catch((error) => {
          notifySafe(`Watchlist 更新失败: ${error.message}`, true);
        });
    };
    if (addWatchlistManualBtn) {
      addWatchlistManualBtn.onclick = addWatchlistFromInput;
    }
    if (watchlistInputEl) {
      watchlistInputEl.addEventListener('keydown', (event) => {
        if (event.key !== 'Enter') return;
        event.preventDefault();
        addWatchlistFromInput();
      });
    }
    const removeWatchlistBtn = q('btn-altcoin-radar-watchlist-remove');
    if (removeWatchlistBtn) {
      removeWatchlistBtn.onclick = () => {
        mutateWatchlist('remove', removeWatchlistBtn.dataset.symbol || state.selectedSymbol)
          .then((symbol) => {
            applyWatchlistFlag(symbol, false);
            notifySafe(`已将 ${symbol} 移出 Watchlist`);
          })
          .catch((error) => {
            notifySafe(`Watchlist 更新失败: ${error.message}`, true);
          });
      };
    }
    const toggleAlertBtn = q('btn-altcoin-radar-alert-toggle');
    if (toggleAlertBtn) {
      toggleAlertBtn.onclick = () => {
        const symbol = toggleAlertBtn.dataset.symbol || state.selectedSymbol;
        if (!symbol) return;
        runAlertToggle(currentAlertKind(), symbol);
      };
    }
    const recycleAlertBtn = q('btn-altcoin-radar-alert-recycle');
    if (recycleAlertBtn) {
      recycleAlertBtn.onclick = () => {
        const symbol = recycleAlertBtn.dataset.symbol || state.selectedSymbol;
        recycleAllAlerts(symbol)
          .then((resp) => {
            const message = resp?.deleted_count
              ? `${symbol} 的 ${resp.deleted_count} 条预警已回收`
              : `${symbol} 当前没有可回收预警`;
            setStatus(message, 'ok');
            notifySafe(message);
          })
          .catch((error) => {
            notifySafe(`回收预警失败: ${error.message}`, true);
          });
      };
    }

    const focusDetail = symbol => {
      selectSymbol(symbol);
      if (window.matchMedia('(max-width: 980px)').matches) {
        q('rd-detail').scrollIntoView({ block: 'start' });
      }
    };
    q('altcoin-radar-ranking-body').onclick = event => {
      if (event.target.closest('[data-row-action="clear-filters"]')) return clearClientFilters();
      const row = event.target.closest('tr[data-symbol]');
      if (row) focusDetail(row.dataset.symbol);
    };
    q('pump-watchlist-body').onclick = event => {
      const btn = event.target.closest('[data-weekly]');
      if (!btn) return;
      focusDetail(btn.dataset.weekly);
      q('rd-detail').scrollIntoView({ block: 'start' });
    };

    const watchlistList = q('altcoin-radar-watchlist-list');
    if (watchlistList) {
      watchlistList.addEventListener('click', (event) => {
        const btn = event.target.closest('[data-watchlist-symbol]');
        if (!btn) return;
        const symbol = String(btn.dataset.watchlistSymbol || '').trim();
        if (!symbol) return;
        focusDetail(symbol);
      });
    }
  }

  const PUMP_DRIVER_LABELS = {
    log_mcap: '小市值',
    oi_mcap: 'OI/市值',
    oi_chg_7d: 'OI 7日增',
    oi_chg_30d: 'OI 30日增',
    funding_7d: '费率偏正',
    ret_7d: '7日动量',
    ret_30d: '30日动量',
    dd_from_ath: '近高点',
    vola_30d: '高波动',
    vol_trend: '量能抬升',
    vol_pctile_90d: '量能高分位',
    range_20d: '宽振幅',
    age_days: '上市新',
    pumped_before_120d: '近期惯犯',
    pumped_ever: '历史惯犯',
    log_vol30: '流动性',
  };

  function fmtPumpMcap(value) {
    const numeric = toNumber(value, 0);
    if (numeric <= 0) return '--';
    if (numeric >= 1e9) return `$${(numeric / 1e9).toFixed(2)}B`;
    if (numeric >= 1e6) return `$${(numeric / 1e6).toFixed(2)}M`;
    if (numeric >= 1e3) return `$${(numeric / 1e3).toFixed(1)}K`;
    return `$${numeric.toFixed(2)}`;
  }

  function setPumpWatchlistNote(text, tone = 'neutral') {
    const note = q('pump-watchlist-note');
    if (!note) return;
    note.textContent = text;
    note.dataset.tone = tone;
  }

  function renderPumpWatchlist(payload) {
    const body = q('pump-watchlist-body');
    if (!body) return;
    if (!payload || payload.available === false) {
      const reason = payload && payload.reason === 'not_generated'
        ? '名单尚未生成 — 点右上「重新生成」或运行 scripts/generate_pump_watchlist.py'
        : `名单不可用（${escapeHtml(String((payload && payload.reason) || 'unknown'))}）`;
      body.innerHTML = `<tr><td colspan="9" class="altcoin-radar-empty">${reason}</td></tr>`;
      setPumpWatchlistNote('未生成', 'warn');
      return;
    }
    const data = payload.data || {};
    const rows = Array.isArray(data.top) ? data.top : [];
    if (!rows.length) {
      body.innerHTML = '<tr><td colspan="9" class="altcoin-radar-empty">名单为空</td></tr>';
      setPumpWatchlistNote('名单为空', 'warn');
      return;
    }
    body.innerHTML = rows
      .map((row) => {
        const drivers = (Array.isArray(row.drivers) ? row.drivers : [])
          .map((key) => PUMP_DRIVER_LABELS[key] || key)
          .join(' · ');
        const funding = row.funding_7d;
        const top10 = row.top10_holder_pct;
        const top10Cell = top10 == null
          ? '--'
          : `${toNumber(top10, 0).toFixed(0)}%`;
        return [
          '<tr>',
          `<td>${toNumber(row.rank, 0)}</td>`,
          `<td><button class="rd-symbol" data-weekly="${escapeHtml(normalizeWatchlistSymbolInput(row.base))}">${escapeHtml(row.base)}</button>${row.exchange_notice ? ` <span class="altcoin-radar-tag" style="color:${row.exchange_notice === 'monitoring_tag' ? 'var(--warning)' : 'var(--negative)'};" title="Binance 公告">${row.exchange_notice === 'monitoring_tag' ? '监控标签' : '下架公告'}</span>` : ''}${row.delist_risk_flagged ? ` <span class="altcoin-radar-tag" style="color:var(--warning);" title="下架风险分位 ${(Number(row.delist_risk_percentile) * 100).toFixed(0)}%：成交量低、走弱、深度回撤的币被下架概率约为平均的 5 倍；仅提示，约 9/10 被标记的币 60 天内不会被下架">高下架风险</span>` : ''}${riskChip(row.base)}</td>`,
          `<td>${row.score == null ? '—' : toNumber(row.score).toFixed(3)}</td>`,
          `<td>${escapeHtml(drivers || '--')}</td>`,
          `<td>${fmtPumpMcap(row.mcap_usd)}</td>`,
          `<td>${toPercent(row.oi_mcap, 1)}</td>`,
          `<td>${toPercent(row.ret_30d, 0)}</td>`,
          `<td>${toPercent(funding, 3)}</td>`,
          `<td>${top10Cell}</td>`,
          '</tr>',
        ].join('');
      })
      .join('');
    const generated = data.generated_at ? fmtDateTime(data.generated_at) : '--';
    const excluded = Object.keys(data.excluded_by_exchange_notice || {});
    const noticeText = excluded.length ? ` · 因下架公告剔除：${excluded.map((b) => escapeHtml(b)).join('、')}` : '';
    const ageText = (payload.age_days != null ? `${Number(payload.age_days).toFixed(1)} 天前` : '') + noticeText;
    if (payload.refresh && payload.refresh.running) {
      setPumpWatchlistNote('后台生成中（约 15 分钟）...', 'info');
    } else if (payload.stale) {
      setPumpWatchlistNote(`已过期：${generated}（${ageText}），建议重新生成`, 'warn');
    } else {
      setPumpWatchlistNote(`生成于 ${generated}（${ageText}）`, 'neutral');
    }
  }

  async function loadPumpWatchlist() {
    const apiFetch = requireApi();
    if (!apiFetch) return;
    try {
      const resp = await apiFetch('/altcoin/radar/pump-watchlist', { timeoutMs: 20000 });
      state.pumpWatchlist = resp;
      renderPumpWatchlist(resp);
      if (resp && resp.refresh && resp.refresh.running) {
        schedulePumpWatchlistPoll();
      }
    } catch (error) {
      setPumpWatchlistNote(`加载失败：${error?.message || error}`, 'warn');
    }
  }

  function schedulePumpWatchlistPoll() {
    if (state.pumpWatchlistPollTimer) window.clearTimeout(state.pumpWatchlistPollTimer);
    state.pumpWatchlistPollCount = (state.pumpWatchlistPollCount || 0) + 1;
    if (state.pumpWatchlistPollCount > 25) return;
    state.pumpWatchlistPollTimer = window.setTimeout(() => {
      loadPumpWatchlist().catch(() => {});
    }, 60000);
  }

  async function triggerPumpWatchlistRefresh() {
    const apiFetch = requireApi();
    if (!apiFetch) return;
    const button = q('btn-pump-watchlist-refresh');
    if (button) button.disabled = true;
    try {
      const resp = await apiFetch('/altcoin/radar/pump-watchlist/refresh', {
        method: 'POST',
        timeoutMs: 20000,
      });
      if (resp && resp.success) {
        state.pumpWatchlistPollCount = 0;
        setPumpWatchlistNote('后台生成已启动（约 15 分钟），完成后自动刷新', 'info');
        schedulePumpWatchlistPoll();
      } else {
        setPumpWatchlistNote(resp && resp.reason === 'already_running' ? '已在生成中，请稍候' : '启动失败', 'warn');
        schedulePumpWatchlistPoll();
      }
    } catch (error) {
      setPumpWatchlistNote(`刷新失败：${error?.message || error}`, 'warn');
    } finally {
      if (button) button.disabled = false;
    }
  }

  function bindAltcoinRadarPage() {
    if (state.bound) return;
    state.bound = true;
    applySavedControls();
    bindControls();
    renderUniverseManager();
    updateInspectorButtonState(null);
    const pumpRefreshButton = q('btn-pump-watchlist-refresh');
    if (pumpRefreshButton) {
      pumpRefreshButton.addEventListener('click', () => {
        triggerPumpWatchlistRefresh().catch(() => {});
      });
    }
  }

  async function loadAltcoinRadarTabData(force = false) {
    bindAltcoinRadarPage();
    loadPumpWatchlist().catch(() => {});
    loadRiskMeter(force).catch(() => {});
    const universePromise = loadUniverseOptions(force).catch((error) => {
      console.warn('loadAltcoinRadarTabData universe bootstrap failed', error?.message || error);
    });
    // The scan only needs the research universe. The watchlist endpoint can take
    // several seconds on a cold start, so it fills its panel when it arrives
    // instead of holding the board back.
    loadWatchlist().catch((error) => {
      console.warn('loadAltcoinRadarTabData watchlist bootstrap failed', error?.message || error);
      state.watchlist = normalizeSymbols(state.watchlist || []);
      if (!state.watchlist.length) state.watchlist = DEFAULT_WATCHLIST.slice();
      renderWatchlist();
    });
    await universePromise;
    await scanRadar(force);
  }

  window.bindAltcoinRadarPage = bindAltcoinRadarPage;
  window.__loadAltcoinRadarTabData = loadAltcoinRadarTabData;

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', bindAltcoinRadarPage, { once: true });
  } else {
    bindAltcoinRadarPage();
  }
})();
