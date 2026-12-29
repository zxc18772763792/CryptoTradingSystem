(function () {
  'use strict';

  const DIAGNOSTICS_REFRESH_MS = 60000;
  const DIAGNOSTICS_MIN_GAP_MS = 30000;

  let diagnosticsTimer = null;
  let diagnosticsScheduleTimer = null;
  let diagnosticsRefreshInFlight = null;
  let diagnosticsLastRefreshAt = 0;
  let diagnosticsLastKey = '';
  let initialized = false;

  function aiRoot() {
    return window.AI || {};
  }

  function esc(value) {
    if (typeof aiRoot().util?.esc === 'function') return aiRoot().util.esc(value);
    return String(value ?? '').replace(/[&<>"']/g, (match) => (
      { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[match]
    ));
  }

  function fmtTs(value) {
    if (typeof aiRoot().util?.fmtTs === 'function') return aiRoot().util.fmtTs(value);
    return String(value || '--');
  }

  function notify(message, isError = false) {
    if (typeof aiRoot().util?.notify === 'function') {
      aiRoot().util.notify(message, isError);
      return;
    }
    if (isError) console.error(message);
    else console.log(message);
  }

  async function api(path, options = {}) {
    if (typeof window.api === 'function') return window.api(path, options);

    const { timeoutMs = 15000, ...rest } = options || {};
    const controller = new AbortController();
    const timer = window.setTimeout(() => controller.abort(), Math.max(1000, Number(timeoutMs || 15000)));
    try {
      const response = await fetch(`/api${path}`, {
        ...rest,
        signal: controller.signal,
        headers: {
          'Content-Type': 'application/json',
          ...(rest.headers || {}),
        },
      });
      const payload = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(payload.detail || payload.error || `Request failed (${response.status})`);
      return payload;
    } catch (err) {
      if (err?.name === 'AbortError') throw new Error(`Request timed out (${timeoutMs}ms): ${path}`);
      throw err;
    } finally {
      window.clearTimeout(timer);
    }
  }

  function aiApi(path, options = {}) {
    return api(`/ai${path}`, options);
  }

  function rootApi(path, options = {}) {
    return api(path, options);
  }

  function isDiagnosticsVisible() {
    const tab = document.getElementById('ai-research');
    return !!(tab?.classList.contains('active') && document.getElementById('ai-proposal-archive')?.open
      && document.getElementById('ai-data-drawer')?.open);
  }

  function canRunAiPolling() {
    if (typeof window === 'undefined' || typeof window.__ctsSharedPolling?.canRun !== 'function') return true;
    return window.__ctsSharedPolling.canRun('ai');
  }

  function currentExchange() {
    return String(
      document.getElementById('run-exchange')?.value
      || document.getElementById('research-exchange')?.value
      || document.getElementById('data-exchange')?.value
      || 'binance'
    ).trim() || 'binance';
  }

  function currentSymbol() {
    const planner = String(document.getElementById('ai-planner-symbols')?.value || '').trim();
    const primary = planner.split(',').map((item) => item.trim()).filter(Boolean)[0];
    const fallback = String(
      document.getElementById('research-symbol')?.value
      || document.getElementById('data-symbol')?.value
      || 'BTC/USDT'
    ).trim();
    return primary || fallback || 'BTC/USDT';
  }

  function symbolToNewsKey(symbol) {
    const raw = String(symbol || '').trim().toUpperCase();
    const main = raw.split(':')[0];
    if (main.includes('/')) return main.split('/')[0];
    return main.replace(/(USDT|USDC|FDUSD|BUSD|USD)$/i, '') || main;
  }

  function seedDiagnosticsPlaceholder() {
    const summaryEl = document.getElementById('ai-data-readiness-summary');
    const detailsEl = document.getElementById('ai-data-readiness-details');
    if (!summaryEl || !detailsEl) return;
    if (!String(summaryEl.textContent || '').trim()) {
      summaryEl.textContent = '首屏暂不抢重接口，可稍后自动补齐或手动刷新。';
    }
    if (!String(detailsEl.textContent || '').trim()) {
      detailsEl.innerHTML = '<div style="padding:8px;background:var(--card-bg);border-radius:6px;">研究工作台会先显示提案、候选和运行信号，再补新闻/宏观诊断，避免首屏长时间空白。</div>';
    }
  }

  function renderDiagnostics(summaryEl, detailsEl, payload) {
    const health = payload.health || {};
    const summary = payload.summary || {};
    const pullStatus = payload.pullStatus || {};
    const workerStatus = payload.workerStatus || {};
    const funding = payload.funding || {};
    const microData = payload.microData || {};
    const communityData = payload.communityData || {};
    const premiumData = payload.premiumData || {};
    const summaryScope = String(payload.summaryScope || '--');
    const issues = Array.isArray(payload.issues) ? payload.issues : [];

    const rawCount = Number(summary.raw_count || 0);
    const feedCount = Number(summary.feed_count || 0);
    const newsEvents = Number(summary.events_count || 0);
    const sourceStates = Array.isArray(health.source_states) && health.source_states.length
      ? health.source_states
      : (Array.isArray(workerStatus.source_states) ? workerStatus.source_states : []);
    const enabledSources = Object.entries(health.sources || {}).filter(([, enabled]) => !!enabled).length;
    const llmQueue = health.llm_queue || workerStatus.llm_queue || pullStatus.llm_queue || {};
    const pendingNewsTasks = Number(llmQueue.pending_total || 0);

    const fundingRows = Number(funding.rows || 0);
    const fundingRate = metric(microData?.funding_rate?.funding_rate, 6);
    const basisPct = metric(microData?.spot_futures_basis?.basis_pct, 3, '%');
    const fundingPath = String(funding.cache_path || '--');
    const coverage = funding.coverage || {};

    const whaleCount = Number(communityData?.whale_transfers?.count || 0);
    const announcementCount = Array.isArray(communityData?.announcements) ? communityData.announcements.length : 0;
    const spreadBps = metric(microData?.orderbook?.spread_bps, 2, ' bps');

    const premiumRows = Object.entries(premiumData?.sources || {}).map(([name, source]) => ({
      name,
      hasCached: !!source?.has_cached_data,
      configured: !!source?.key_configured,
    }));
    const premiumCachedCount = premiumRows.filter((row) => row.hasCached).length;
    const premiumConfiguredCount = premiumRows.filter((row) => row.configured).length;
    const premiumActiveNames = premiumRows.filter((row) => row.hasCached).map((row) => row.name);

    const lastPull = workerStatus.last_pull || pullStatus.latest_result || {};
    const lastLlm = workerStatus.last_llm_batch || {};

    summaryEl.textContent = `${payload.exchange} · ${payload.symbol} · ${issues.length
      ? `待处理：${issues.join(' / ')}`
      : '新闻、宏观和微观数据已就绪'}`;

    detailsEl.innerHTML = `
      <div style="padding:8px;background:var(--card-bg);border-radius:6px;">
        <div style="color:var(--accent-soft);font-weight:700;margin-bottom:4px;">新闻诊断</div>
        <div>范围 ${esc(summaryScope)} / 结构化事件 ${newsEvents} / 原始新闻 ${rawCount} / Feed ${feedCount}</div>
        <div>启用源 ${enabledSources} / 源状态 ${sourceStates.length} / LLM 队列 ${pendingNewsTasks}</div>
        <div>最近拉取 ${esc(lastPull?.timestamp ? fmtTs(lastPull.timestamp) : '--')} / 最近 LLM ${esc(lastLlm?.timestamp ? fmtTs(lastLlm.timestamp) : '--')}</div>
      </div>
      <div style="padding:8px;background:var(--card-bg);border-radius:6px;">
        <div style="color:var(--accent-soft);font-weight:700;margin-bottom:4px;">宏观 / 资金费率</div>
        <div>缓存行数 ${fundingRows} / Funding ${fundingRate} / Basis ${basisPct}</div>
        <div>覆盖区间 ${esc(coverage?.start || '--')} ~ ${esc(coverage?.end || '--')}</div>
        <div style="margin-top:4px;color:var(--text-faint);">Funding 缓存路径: ${esc(fundingPath)}</div>
      </div>
      <div style="padding:8px;background:var(--card-bg);border-radius:6px;">
        <div style="color:var(--accent-soft);font-weight:700;margin-bottom:4px;">社区 / 巨鲸 / 公告</div>
        <div>巨鲸 ${whaleCount} / 公告 ${announcementCount} / 微观点差 ${spreadBps}</div>
      </div>
      <div style="padding:8px;background:var(--card-bg);border-radius:6px;">
        <div style="color:var(--accent-soft);font-weight:700;margin-bottom:4px;">高级数据源</div>
        ${payload.premiumStatus ? `<div>${esc(payload.premiumStatus)}</div>` : `
        <div>缓存 ${premiumCachedCount}/${premiumRows.length} / Key 已配置 ${premiumConfiguredCount}</div>
        <div>${premiumActiveNames.length ? `活跃源 ${esc(premiumActiveNames.join(' / '))}` : '暂无活跃缓存源（可选）'}</div>`}
      </div>
      <div style="padding:8px;background:var(--card-bg);border-radius:6px;">
        <div style="color:var(--accent-soft);font-weight:700;margin-bottom:4px;">存储说明</div>
        <div style="margin-top:3px;color:var(--text-sub);">新闻库: ./data/crypto_trading.db</div>
        <div style="margin-top:3px;color:var(--text-sub);">Funding 缓存: ${esc(fundingPath)}</div>
        <div style="margin-top:3px;color:var(--text-sub);">高级源缓存: ./data/premium/*</div>
        <div style="margin-top:3px;color:var(--text-sub);">当前币种新闻过少时会自动回退到全市场摘要，避免诊断全 0。</div>
      </div>
    `;
  }

  function metric(value, precision, suffix = '') {
    return value != null && value !== '' && Number.isFinite(Number(value))
      ? `${Number(value).toFixed(precision)}${suffix}` : '--';
  }

  async function readNewsSummary(newsSymbol) {
    const symbolSummary = await rootApi(`/news/summary?symbol=${encodeURIComponent(newsSymbol)}&hours=24`, {
      timeoutMs: 12000,
    }).catch(() => null);
    if (['events_count', 'feed_count', 'raw_count'].some(key => Number(symbolSummary?.[key]) > 0)) {
      return { summary: symbolSummary, scope: `币种 ${newsSymbol}` };
    }
    return {
      summary: await rootApi('/news/summary?hours=24', { timeoutMs: 12000 }),
      scope: '全市场',
    };
  }

  async function refreshDiagnostics(options = {}) {
    const summaryEl = document.getElementById('ai-data-readiness-summary');
    const detailsEl = document.getElementById('ai-data-readiness-details');
    if (!summaryEl || !detailsEl) return null;

    const { force = false, reason = 'manual' } = options || {};
    const exchange = currentExchange();
    const symbol = currentSymbol();
    const key = `${exchange}:${symbol}`;
    const stillCurrent = () => exchange === currentExchange() && symbol === currentSymbol();
    if (diagnosticsRefreshInFlight?.key === key) return diagnosticsRefreshInFlight.task;
    if (!force && key === diagnosticsLastKey && (Date.now() - diagnosticsLastRefreshAt) < DIAGNOSTICS_MIN_GAP_MS) {
      return null;
    }

    const task = (async () => {
      const newsSymbol = symbolToNewsKey(symbol);
      summaryEl.textContent = `正在检查 ${exchange} · ${symbol} 的数据…`;
      if (key !== diagnosticsLastKey) {
        diagnosticsLastKey = '';
        detailsEl.textContent = '';
      }

      try {
        let premiumResult;
        const premiumRead = aiApi('/premium-data/status', { timeoutMs: 20000 })
          .then(value => { premiumResult = { value }; }, () => { premiumResult = { failed: true }; });
        const [
          newsHealthRes,
          newsSummaryRes,
          newsPullRes,
          newsWorkerRes,
          fundingDiagRes,
          microRes,
          communityRes,
        ] = await Promise.allSettled([
          rootApi('/news/health', { timeoutMs: 12000 }),
          readNewsSummary(newsSymbol),
          rootApi('/news/pull_status', { timeoutMs: 12000 }),
          rootApi('/news/worker_status', { timeoutMs: 12000 }),
          aiApi(`/diagnostics/funding-cache?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&days=60`, { timeoutMs: 12000 }),
          rootApi(`/trading/analytics/microstructure?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}&depth_limit=20`, { timeoutMs: 12000 }),
          rootApi(`/trading/analytics/community/overview?exchange=${encodeURIComponent(exchange)}&symbol=${encodeURIComponent(symbol)}`, { timeoutMs: 12000 }),
        ]);
        if (!stillCurrent() || diagnosticsRefreshInFlight?.task !== task) return null;

        const health = newsHealthRes.status === 'fulfilled' ? (newsHealthRes.value || {}) : {};
        const pullStatus = newsPullRes.status === 'fulfilled' ? (newsPullRes.value || {}) : {};
        const workerStatus = newsWorkerRes.status === 'fulfilled' ? (newsWorkerRes.value || {}) : {};
        const funding = fundingDiagRes.status === 'fulfilled' ? (fundingDiagRes.value?.funding || {}) : {};
        const microData = microRes.status === 'fulfilled' ? (microRes.value || {}) : {};
        const communityData = communityRes.status === 'fulfilled' ? (communityRes.value || {}) : {};

        const { summary = {}, scope: summaryScope = '不可用' } = newsSummaryRes.value || {};

        const llmQueue = health?.llm_queue || workerStatus?.llm_queue || pullStatus?.llm_queue || {};
        const pendingNewsTasks = Number(llmQueue?.pending_total || 0);
        const fundingRows = Number(funding?.rows || 0);
        const whaleCount = Number(communityData?.whale_transfers?.count || 0);
        const announcementCount = Array.isArray(communityData?.announcements) ? communityData.announcements.length : 0;

        const issues = [];
        const reads = [
          [newsHealthRes, '新闻健康'], [newsSummaryRes, '新闻摘要'], [newsPullRes, '新闻拉取状态'],
          [newsWorkerRes, '新闻处理状态'], [fundingDiagRes, '资金费率缓存'], [microRes, '微观数据'],
          [communityRes, '社区数据'],
        ];
        for (const [result, label] of reads) {
          if (result.status === 'rejected') issues.push(`${label}读取失败`);
        }
        if (newsSummaryRes.status === 'fulfilled' && !['events_count', 'raw_count', 'feed_count'].some(name => Number(summary?.[name]) > 0)) issues.push('新闻摘要为空');
        if (pendingNewsTasks > 0 && !Number(health?.sync_pull_llm)) issues.push(`LLM 队列积压 ${pendingNewsTasks} 条`);
        if (fundingDiagRes.status === 'fulfilled' && !fundingRows) issues.push('资金费率缓存为空');
        else if (funding.health === 'stale') issues.push(`资金费率缓存过期，最新数据 ${fmtTs(funding.coverage?.end)}`);
        else if (funding.ready === false) issues.push('资金费率缓存状态待核实');
        if (microRes.status === 'fulfilled' && metric(microData?.funding_rate?.funding_rate, 6) === '--') issues.push('实时 funding 不可用');
        if (communityRes.status === 'fulfilled' && !whaleCount && !announcementCount) issues.push('社区/巨鲸数据为空');
        const payload = {
          exchange,
          symbol,
          summaryScope,
          summary,
          health,
          pullStatus,
          workerStatus,
          funding,
          microData,
          communityData,
          issues,
        };

        diagnosticsLastKey = key;
        diagnosticsLastRefreshAt = Date.now();
        if (!premiumResult) {
          renderDiagnostics(summaryEl, detailsEl, { ...payload, premiumStatus: '高级数据源状态读取中…' });
          await premiumRead;
        }
        if (!stillCurrent() || diagnosticsRefreshInFlight?.task !== task) return null;
        const premiumData = premiumResult?.value;
        let premiumStatus = '';
        if (premiumResult?.failed || premiumData?.cache_status === 'fallback') {
          premiumStatus = premiumResult?.failed ? '高级数据源读取失败' : '高级数据源暂不可用，后台仍在汇总';
          issues.push(premiumStatus);
        } else {
          const sources = Object.values(premiumData?.sources || {});
          if (sources.some(source => source?.key_configured) && !sources.some(source => source?.has_cached_data)) {
            issues.push('高级数据源已配置，但暂无缓存');
          }
        }
        renderDiagnostics(summaryEl, detailsEl, { ...payload, premiumData, premiumStatus });

        if (typeof aiRoot().emitState === 'function') {
          aiRoot().emitState('diagnostics-refresh', { exchange, symbol, reason });
        }

        return {
          exchange,
          symbol,
          issues,
          summary_scope: summaryScope,
        };
      } catch (err) {
        if (!stillCurrent() || diagnosticsRefreshInFlight?.task !== task) return null;
        summaryEl.textContent = `数据诊断加载失败: ${String(err?.message || err)}`;
        detailsEl.innerHTML = '<div style="padding:8px;background:var(--card-bg);border-radius:6px;">请稍后重试，或点击“刷新诊断”。</div>';
        throw err;
      }
    })();

    diagnosticsRefreshInFlight = { key, task };
    try {
      return await task;
    } finally {
      if (diagnosticsRefreshInFlight?.task === task) diagnosticsRefreshInFlight = null;
    }
  }

  async function pullNews() {
    const result = await rootApi('/news/pull_now?background=true', {
      method: 'POST',
      body: JSON.stringify({
        since_minutes: 720,
        max_records: 120,
        query: symbolToNewsKey(currentSymbol()),
      }),
      timeoutMs: 12000,
    });
    if (Number(result?.queued_count || result?.job?.result?.queued_count || 0) > 0) {
      rootApi('/news/worker/run_once?llm_limit=12&background=true', {
        method: 'POST',
        timeoutMs: 8000,
      }).catch(() => ({}));
    }
    notify(result?.queued ? '新闻拉取任务已提交' : '新闻拉取完成');
    await refreshDiagnostics({ force: true, reason: 'post-news-pull' }).catch(() => {});
    return result;
  }

  async function warmFunding() {
    const exchange = currentExchange();
    const symbol = currentSymbol();
    const [fundingResult, macroResult] = await Promise.allSettled([
      aiApi('/diagnostics/funding-cache/warm', {
        method: 'POST',
        body: JSON.stringify({ exchange, symbol, days: 90, source: 'auto' }),
        timeoutMs: 30000,
      }),
      aiApi('/diagnostics/macro-cache/warm', {
        method: 'POST',
        timeoutMs: 45000,
      }),
    ]);
    if (fundingResult.status !== 'fulfilled' && macroResult.status !== 'fulfilled') {
      const errors = [fundingResult, macroResult]
        .filter((item) => item.status === 'rejected')
        .map((item) => String(item.reason?.message || item.reason || '').trim())
        .filter(Boolean);
      throw new Error(errors.join(' / ') || 'research cache warm failed');
    }

    const parts = [];
    const partialErrors = [];
    const fundingPayload = fundingResult.status === 'fulfilled' ? (fundingResult.value || {}) : null;
    const macroPayload = macroResult.status === 'fulfilled' ? (macroResult.value || {}) : null;

    if (fundingPayload) {
      const funding = fundingPayload.funding || {};
      if (funding.ready === true) {
        parts.push(`资金费率 ${Number(funding.rows || 0)} 条，最新 ${fmtTs(funding.coverage?.end)}`);
      } else {
        partialErrors.push(Number(funding.rows || 0) > 0
          ? `资金费率仍未就绪，最新数据 ${fmtTs(funding.coverage?.end)}，请检查上游历史数据更新`
          : '资金费率缓存仍为空，请检查上游数据源');
      }
    } else {
      partialErrors.push(String(fundingResult.reason?.message || fundingResult.reason || 'funding warm failed'));
    }

    if (macroPayload) {
      const activeSeriesCount = Number(macroPayload?.macro?.active_series_count || 0);
      parts.push(activeSeriesCount > 0 ? `Macro ${activeSeriesCount} 项` : 'Macro');
    } else {
      partialErrors.push(String(macroResult.reason?.message || macroResult.reason || 'macro warm failed'));
    }

    const suffix = partialErrors.length ? `；未恢复: ${partialErrors.join(' / ')}` : '';
    const prefix = partialErrors.length ? '研究缓存预热未完全恢复:' : '研究缓存已预热:';
    notify(`${prefix} ${parts.join(' + ')}${suffix}`, partialErrors.length > 0);
    await refreshDiagnostics({ force: true, reason: 'post-research-warm' }).catch(() => {});
    return {
      warmed: partialErrors.length === 0,
      funding: fundingPayload?.funding || null,
      macro: macroPayload?.macro || null,
      partial_errors: partialErrors,
    };
  }

  function stopDiagnosticsPolling() {
    if (diagnosticsTimer) clearInterval(diagnosticsTimer);
    if (diagnosticsScheduleTimer) clearTimeout(diagnosticsScheduleTimer);
    diagnosticsTimer = null;
    diagnosticsScheduleTimer = null;
  }

  function scheduleDiagnosticsRefresh(delayMs = 0, options = {}) {
    if (document.hidden || !isDiagnosticsVisible() || !canRunAiPolling()) return;
    if (diagnosticsScheduleTimer) clearTimeout(diagnosticsScheduleTimer);
    diagnosticsScheduleTimer = window.setTimeout(() => {
      diagnosticsScheduleTimer = null;
      if (document.hidden || !isDiagnosticsVisible() || !canRunAiPolling()) return;
      refreshDiagnostics({
        force: !!options.force,
        reason: String(options.reason || 'scheduled'),
      }).catch((err) => notify(`数据诊断刷新失败: ${err.message}`, true));
    }, Math.max(0, Number(delayMs || 0)));
  }

  function syncDiagnosticsPollingState({ immediate = false } = {}) {
    if (document.hidden || !isDiagnosticsVisible() || !canRunAiPolling()) {
      stopDiagnosticsPolling();
      return;
    }

    if (!diagnosticsTimer) {
      diagnosticsTimer = window.setInterval(() => {
        if (document.hidden || !isDiagnosticsVisible() || !canRunAiPolling()) {
          stopDiagnosticsPolling();
          return;
        }
        refreshDiagnostics({ reason: 'interval' }).catch(() => {});
      }, DIAGNOSTICS_REFRESH_MS);
    }

    if (immediate) scheduleDiagnosticsRefresh(150, { reason: 'activation' });
  }

  function init() {
    if (!document.getElementById('ai-data-readiness-panel') || initialized) return;
    initialized = true;
    seedDiagnosticsPlaceholder();

    const modules = aiRoot().modules || {};
    modules.diagnostics = {
      refresh: (options = {}) => refreshDiagnostics({ force: true, ...(options || {}) }),
      pullNews: () => pullNews(),
      warmFunding: () => warmFunding(),
    };
    aiRoot().modules = modules;

    ['ai-planner-symbols', 'run-exchange', 'research-exchange', 'research-symbol'].forEach((id) => {
      document.getElementById(id)?.addEventListener('change', () => {
        scheduleDiagnosticsRefresh(200, { reason: 'inputs-changed' });
      });
    });

    document.querySelector('.tab-btn[data-tab="ai-research"]')?.addEventListener('click', () => {
      window.setTimeout(() => {
        canRunAiPolling();
        syncDiagnosticsPollingState({ immediate: true });
      }, 120);
    });

    document.addEventListener('click', (event) => {
      if (!(event.target instanceof Element) || !event.target.closest('.tab-btn')) return;
      window.setTimeout(() => syncDiagnosticsPollingState(), 0);
    });

    document.addEventListener('visibilitychange', () => syncDiagnosticsPollingState({
      immediate: !document.hidden && isDiagnosticsVisible() && canRunAiPolling(),
    }));

    document.getElementById('ai-proposal-archive')?.addEventListener('toggle', (event) => {
      syncDiagnosticsPollingState({ immediate: !!event.target.open });
    });
    document.getElementById('ai-data-drawer')?.addEventListener('toggle', (event) => {
      syncDiagnosticsPollingState({ immediate: !!event.target.open });
    });

    window.addEventListener('hashchange', () => {
      window.setTimeout(() => syncDiagnosticsPollingState({
        immediate: !document.hidden && isDiagnosticsVisible() && canRunAiPolling(),
      }), 0);
    });

    syncDiagnosticsPollingState({ immediate: isDiagnosticsVisible() && canRunAiPolling() });
  }

  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
  else init();
})();
