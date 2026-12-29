/* Research filters operate on the full scan. Selecting a row never registers a strategy. */
window.ArbitrageResearch = (() => {
  'use strict';
  const byId = id => document.getElementById(id);
  const pageSize = 8;
  const storageKey = 'arbitrage.pairs.v1';
  const state = {
    result: null, preset: 'all', sort: 'score', descending: true, page: 0,
    selection: '', message: '', loading: false, saved: new Set(), request: 0,
  };
  const number = (value, digits = 2) => Number.isFinite(value) ? value.toFixed(digits) : '—';
  const signed = z => (z > 0 ? '+' : '') + number(z);
  const displayZ = row => !row.entry_ready && row.current_abs_z < 2 && row.current_abs_z >= 1.995
    ? (row.current_z_score > 0 ? '+' : '') + number(row.current_z_score, 4) : signed(row.current_z_score);
  const base = name => String(name || '').split('/')[0];
  const rowKey = row => [state.result.exchange, row.primary_symbol, row.pair_symbol].join('|');
  const weakLeg = row => row.hedge_ratio > 0 && row.current_abs_z > 0.6
    ? base(row.current_z_score < 0 ? row.primary_symbol : row.pair_symbol) : '';
  function returning(row) {
    const z = row.z_history?.slice(-4) || [];
    return z.length === 4 && z.every(n => Number.isFinite(n) && n * row.current_z_score > 0)
      && Math.max(...z.slice(0, 3).map(Math.abs)) >= 2
      && row.current_abs_z > 0.6 && Math.abs(z[2]) > Math.abs(z[3]);
  }
  const presets = [
    {key: 'all', title: '全部配对', hint: '按综合评分找联动', path: 'M3 7h18M3 12h13M3 17h8', match: () => true},
    {key: 'extreme', title: '极端偏离', hint: '|Z| ≥ 2，寻找相对弱币', path: 'M3 18l6-6 4 3 8-11m-6 0h6v6', match: row => row.entry_ready},
    {key: 'turn', title: '开始收敛', hint: '近 3 根触线，最新偏离缩小', path: 'M3 4l6 6h6l6-6M3 20l6-6h6l6 6', match: returning},
    {key: 'repeat', title: '反复回归', hint: '至少 5 次样本，回归 ≥ 60%', path: 'M4 10a8 8 0 0 1 14-3l2 3m0-6v6h-6M20 14a8 8 0 0 1-14 3l-2-3m0 6v-6h6',
      match: row => row.recovery?.trials >= 5 && row.recovery.recovered / row.recovery.trials >= 0.6},
  ];
  function matches(row, preset) {
    return preset.key === 'all' || (!row.stale && row.hedge_ratio > 0 && preset.match(row));
  }
  function sortValue(row) {
    if (state.sort === 'recovery') return row.recovery?.trials ? row.recovery.recovered / row.recovery.trials : null;
    return row[state.sort];
  }
  function market(row, symbol) {
    const snapshot = state.result.market?.[symbol];
    return snapshot?.timestamp === row.latest_timestamp ? snapshot : null;
  }
  function marketHtml(row, symbol) {
    const snapshot = market(row, symbol);
    const amount = snapshot?.turnover_usdt;
    const turnover = amount == null ? '—' : amount >= 1e8 ? number(amount / 1e8) + ' 亿 U'
      : amount >= 1e4 ? number(amount / 1e4, 1) + ' 万 U' : number(amount, 0) + ' U';
    const pct = snapshot?.change_pct;
    return `<div><b>${esc(base(symbol))}</b><span class="${pct > 0 ? 'positive' : pct < 0 ? 'negative' : ''}">${pct == null ? '—' : signed(pct) + '%'}</span><span>${turnover}</span></div>`;
  }
  function visibleRows(rows) {
    const query = byId('arb-search').value.trim().toUpperCase().replace(/\/?USDT$/, '');
    const preset = presets.find(p => p.key === state.preset);
    const floor = Number(byId('arb-volume').value);
    const selected = rows.filter(row => matches(row, preset)
      && (!floor || [row.primary_symbol, row.pair_symbol].every(s => market(row, s)?.turnover_usdt >= floor))
      && (!byId('arb-saved').checked || state.saved.has(rowKey(row)))
      && (!query || [row.primary_symbol, row.pair_symbol].some(s => base(s).includes(query))));
    selected.sort((a, b) => {
      if (!!a.stale !== !!b.stale) return a.stale ? 1 : -1;
      const x = sortValue(a), y = sortValue(b);
      if (x == null || y == null) return Number(x == null) - Number(y == null);
      return (state.descending ? y - x : x - y) || b.score - a.score;
    });
    if (!byId('arb-unique').checked) return selected;
    const seen = new Set();
    return selected.filter(row => {
      const coin = weakLeg(row);
      if (!coin || seen.has(coin)) return false;
      seen.add(coin);
      return true;
    });
  }

  function chart(row, mini = false) {
    const z = (row.z_history || []).slice(mini ? -32 : -96);
    if (z.length < 2) return '<small>暂无偏离序列</small>';
    const width = mini ? 78 : 366, height = mini ? 26 : 148;
    const bound = Math.max(2.6, ...z.filter(Number.isFinite).map(Math.abs)) + 0.15;
    const x = i => (2 + (width - 6) * i / (z.length - 1)).toFixed(1);
    const y = n => (height * (1 - n / bound) / 2).toFixed(1);
    const path = z.map((n, i) => Number.isFinite(n)
      ? (Number.isFinite(z[i - 1]) ? 'L' : 'M') + x(i) + ' ' + y(n) : '').join('');
    const guides = mini ? '' : [2, 0, -2].map(n =>
      `<path class="arb-guide" d="M0 ${y(n)}H${width}"/><text x="${width + 6}" y="${+y(n) + 4}">${n === 2 ? '+2' : n}</text>`).join('');
    return `<svg viewBox="0 0 ${width + (mini ? 0 : 30)} ${height}" class="${mini ? 'arb-mini' : 'arb-plot'}" role="img" aria-label="最近 ${z.length} 根偏离，最新 Z ${displayZ(row)}">
      ${mini ? '' : `<rect x="0" y="${y(0.6)}" width="${width}" height="${y(-0.6)-y(0.6)}" fill="currentColor" opacity=".09"/>`}
      ${guides}<path d="${path}" stroke="currentColor" fill="none" stroke-linejoin="round" stroke-width="${mini ? 1.45 : 2}"/>
      <circle cx="${x(z.length-1)}" cy="${y(row.current_z_score)}" r="${mini ? 2 : 3.5}" fill="currentColor"/>
    </svg>`;
  }
  function recovery(row) {
    const r = row.recovery;
    return r?.trials ? r.recovered + ' / ' + r.trials : '—';
  }
  function star(row) {
    const saved = state.saved.has(rowKey(row));
    return `<button class="arb-star" data-save="${row.index}" aria-label="收藏 ${esc(base(row.primary_symbol))} / ${esc(base(row.pair_symbol))}" aria-pressed="${saved}">${saved ? '★' : '☆'}</button>`;
  }
  function rowHtml(row) {
    const weak = weakLeg(row);
    const note = row.stale ? '数据过期' : row.hedge_ratio < 0 ? '同向敞口' : weak ? weak + ' 偏弱' : '平衡区';
    return `<tr data-row="${row.index}" class="${rowKey(row) === state.selection ? 'is-picked' : ''}">
      <td>${star(row)}</td>
      <td><button class="arb-name" data-select="${row.index}">${esc(base(row.primary_symbol))}<span> / </span>${esc(base(row.pair_symbol))}</button>
        <small>${esc(note)}</small></td>
      <td><strong class="${row.entry_ready && !row.stale ? 'arb-hit' : ''}">${displayZ(row)}</strong></td>
      <td class="arb-spark">${chart(row, true)}</td>
      <td>${number(row.return_corr)}</td>
      <td>${recovery(row)}</td>
      <td>${Number.isFinite(row.half_life_bars) ? number(row.half_life_bars, 1) + ' 根' : '—'}</td>
      <td><b>${number(row.score, 1)}</b></td>
    </tr>`;
  }
  function detailHtml(row) {
    const a = base(row.primary_symbol), b = base(row.pair_symbol);
    const weak = weakLeg(row);
    const result = state.result;
    const r = row.recovery;
    const status = result.legacy ? '待验证' : row.stale ? '数据过期' : row.hedge_ratio < 0 ? '同向敞口' : returning(row) ? '开始收敛'
      : row.entry_ready ? '已触线' : weak ? '等待触线' : '平衡区';
    const idea = result.legacy ? '旧版扫描无法核对数据时间。请先验证这组配对，查看两币的共同样本和重新估算的价差。'
      : row.stale ? '先更新两币的共同 K 线，当前仅供历史复盘。'
      : row.hedge_ratio < 0 ? '对冲系数为负，两腿同向。不能按一多一空解释。'
      : !weak ? '价差接近均值。等偏离扩大后再观察两币相对强弱。'
      : `${weak} 在价差模型中偏弱。回归假设为多 ${weak}、空 ${weak === a ? b : a}。`
        + (returning(row) ? '留意是否继续收敛至 |Z| ≤ 0.6。' : row.entry_ready ? '观察偏离是否缩小，继续扩大时警惕关系失效。' : '等待 |Z| 达到 2 再复核。');
    const caution = result.legacy ? '旧版排名可能包含未收盘的 K 线' : !r?.trials ? '没有可完整评估的触线事件' : r.trials < 5 ? '历史触线不足 5 次，样本较少'
      : r.recovered * 2 < r.trials ? '历史触线中，过半未在 24 根内回归'
      : !row.half_life_bars ? '无法估算回归半衰期' : '回归只统计价差变化，尚未扣费';
    return `<button class="arb-link arb-back">↑ 返回候选</button>
      <div class="arb-line arb-bar"><h3>${esc(a)} <span>/</span> ${esc(b)}</h3>${star(row)}</div>
      <div class="arb-line arb-caption"><span>${esc(result.exchange)} · 现货 · ${esc(result.timeframe)}</span><span>共同 K 线 ${esc(formatArbitrageTimestamp(row.latest_timestamp))}</span></div>
      <div class="arb-line arb-signal"><strong>Z ${displayZ(row)}</strong><span class="arbitrage-chip" data-tone="${row.stale || row.hedge_ratio < 0 ? 'warn' : 'info'}">${status}</span></div>
      ${result.legacy ? '' : chart(row)}
      ${result.legacy ? '' : `<div class="arb-line arb-caption"><span>近 ${row.z_history?.length || 0} 根 · 窗口 ${row.signal_window_bars} 根</span><span>色带为平衡区 ±0.6</span></div>`}
      <p class="arb-idea">${esc(idea)}</p>
      <div class="arb-market" ${result.legacy ? 'hidden' : ''}>
        <div><small>币种</small><small>24h 涨跌</small><small>24h 估算成交额</small></div>
        ${marketHtml(row, row.primary_symbol)}${marketHtml(row, row.pair_symbol)}
      </div>
      <dl>
        <div class="arb-outcome"><dt>24 根内回归</dt><dd>${r?.trials ? recovery(row) + ' 次' : '—'}</dd></div>
        <div class="arb-outcome"><dt>回归耗时中位数</dt><dd>${r?.median_bars == null ? '—' : number(r.median_bars, 1) + ' 根'}</dd></div>
        <div><dt>对冲系数 β</dt><dd>${number(row.hedge_ratio, 4)}</dd></div>
        <div><dt>共同样本</dt><dd>${row.overlap_bars} / ${row.lookback_period} 根</dd></div>
        ${result.legacy ? `<div><dt>价格相关</dt><dd>${number(row.level_corr)}</dd></div>
          <div><dt>Z 窗口</dt><dd>${row.signal_window_bars} 根</dd></div>` : ''}
        <div class="arb-compact"><dt>半衰期</dt><dd>${row.half_life_bars == null ? '—' : number(row.half_life_bars, 1) + ' 根'}</dd></div>
        <div class="arb-compact"><dt>综合评分</dt><dd>${number(row.score, 1)}</dd></div>
      </dl>
      <small class="${!r || r.trials < 5 || r.recovered * 2 < r.trials ? 'arb-hit' : ''}">${caution}。需另核实做空条件、手续费和滑点。</small>
      <button class="btn btn-primary" data-verify="${row.index}">验证这组配对 ↓</button>`;
  }
  function render() {
    const {result, loading} = state;
    const rows = result?.pairs || [];
    const legacy = !!result?.legacy;
    byId('arbitrage').classList.toggle('arb-old-scan', legacy);
    byId('arb-legacy').hidden = !legacy;
    byId('arb-volume').disabled = legacy;
    if (legacy) {
      byId('arb-volume').value = '0';
      if (['repeat', 'turn'].includes(state.preset)) state.preset = 'all';
      if (state.sort === 'recovery') state.sort = 'score';
    }
    byId('arb-mobile-sort').value = state.sort;
    const filtered = visibleRows(rows);
    const pages = Math.ceil(filtered.length / pageSize);
    state.page = Math.max(0, Math.min(state.page, pages - 1));
    const slice = filtered.slice(state.page * pageSize, (state.page + 1) * pageSize);
    const selected = slice.find(r => rowKey(r) === state.selection) || slice[0];
    if (selected) state.selection = rowKey(selected);
    byId('arb-presets').innerHTML = presets.map(p =>
      `<button data-preset="${p.key}" ${legacy && ['repeat', 'turn'].includes(p.key) ? 'disabled' : ''} aria-pressed="${state.preset === p.key}">
        <svg aria-hidden="true" viewBox="0 0 24 24"><path d="${p.path}"/></svg>
        <span>${p.title}</span><b>${result && (!legacy || !['turn', 'repeat'].includes(p.key)) ? rows.filter(row => matches(row, p)).length : '—'}</b>
        <small>${p.hint}</small></button>`).join('');
    byId('arbitrage-pair-scan-summary').textContent = result
      ? `本地现货 · ${result.loaded_symbol_count}/${result.candidate_symbol_count} 币 · ${result.lookback_period} 根 · ${formatArbitrageTimestamp(result.generated_at)} 扫描` : state.message;
    byId('arb-coverage').textContent = result
      ? [`${legacy ? '指定币池' : '已加载'} ${(result.loaded_symbols || []).map(base).join('、') || '0 个币'}。`,
          result.missing_symbols?.length ? '缺失或不足 ' + result.missing_symbols.map(base).join('、') + '。' : '',
          ...(result.warnings || [])].join(' ') : '';
    const button = byId('btn-arbitrage-scan-pairs');
    button.disabled = loading;
    button.textContent = loading ? '扫描中…' : result ? '重新扫描' : '扫描配对';
    byId('arb-count').textContent = result ? filtered.length + ' 组' : '';
    byId('arb-page').textContent = (pages ? state.page + 1 : 0) + ' / ' + pages;
    byId('arb-next').disabled = state.page + 1 >= pages;
    byId('arb-prev').disabled = state.page <= 0;
    document.querySelectorAll('#arbitrage [data-sort]').forEach(btn => {
      btn.parentElement.setAttribute('aria-sort', state.sort !== btn.dataset.sort ? 'none' : state.descending ? 'descending' : 'ascending');
    });
    const empty = state.message || (!rows.length ? (result?.warnings || []).join(' ') || '未找到相关配对，请调整币池或周期。'
      : byId('arb-saved').checked ? '当前结果没有匹配的收藏。点击星标可在本机收藏配对。' : '没有符合这些条件的配对，请清除筛选或切换研究思路。');
    byId('arbitrage-pair-ranking-body').innerHTML = slice.length ? slice.map(rowHtml).join('')
      : `<tr><td colspan="8" class="arbitrage-pair-empty">${esc(empty)}</td></tr>`;
    byId('arb-detail').innerHTML = selected ? detailHtml(selected)
      : `<h3>配对分析</h3><p class="arb-blank">${loading ? '正在计算价差和历史回归次数…' : '选中候选后查看相对强弱和回归轨迹。'}</p>`;
  }

  function query() {
    const scope = byId('arb-scope').value;
    const params = new URLSearchParams({scope, exchange: byId('arb-market').value, timeframe: byId('arb-interval').value, limit: 780});
    if (scope === 'custom') {
      const names = byId('arb-custom').value.toUpperCase().split(/[\s,，、;；]+/).filter(Boolean);
      const symbols = Array.from(new Set(names.map(s => s.replace(/[/_-]?USDT$/, '') + '/USDT')));
      if (symbols.length < 2 || symbols.length > 40 || !symbols.every(s => /^[\p{L}\d]+\/USDT$/u.test(s))) {
        throw new Error('请填写 2 至 40 个不同的币种，仅支持 USDT 计价。');
      }
      params.set('symbols', symbols.join(','));
    }
    return params;
  }
  function invalidate(message) {
    state.request++;
    state.result = null;
    state.message = message;
    state.loading = false;
    state.page = 0;
    render();
  }
  // A long-running dashboard can serve a new template before the Python process
  // reloads. Never show its unscoped major-coin ranking under the altcoin label.
  async function legacyScan(params, fetchRows, request) {
    const scope = params.get('scope');
    const exchange = params.get('exchange');
    const universe = scope === 'custom' ? params.get('symbols').split(',')
      : (await api('/data/research/symbols?' + new URLSearchParams({exchange, include_major: scope === 'mixed'}))).symbols || [];
    if (request !== state.request) return;
    if (scope === 'custom' && universe.length > 24) throw new Error('当前服务尚未重启，自选币池暂时最多 24 币。');
    const pool = universe.filter(s => s.endsWith('/USDT')).slice(0, 24);
    if (pool.length < 2) throw new Error('可用币种不足，请换一个币池。');
    params.set('symbols', pool.join(','));
    params.set('limit', 20);
    const result = await fetchRows(params);
    if (result.scope) return request === state.request ? fetchRows(query()) : null;
    const pairs = result.pairs.filter(r => pool.includes(r.primary_symbol) && pool.includes(r.pair_symbol));
    return {...result, scope, legacy: true, pairs, loaded_symbols: pool};
  }
  async function scan(fetchRows) {
    invalidate('正在读取本地 K 线…');
    const request = state.request;
    try {
      const params = query();
      state.loading = true;
      render();
      let result = state.legacy
        ? await legacyScan(params, fetchRows, request)
        : await fetchRows(params);
      if (request !== state.request) return;
      if (result && !result.scope && Array.isArray(result.pairs)) result = await legacyScan(params, fetchRows, request);
      if (request !== state.request) return;
      if (result?.scope !== params.get('scope') || !Array.isArray(result.pairs)) {
        throw new Error('服务端尚未返回对应币池，请检查 Web 服务版本。');
      }
      state.legacy = !!result.legacy;
      state.result = {...result, pairs: result.pairs.map((row, index) => ({...row, index}))};
      state.message = '';
      return result;
    } catch (error) {
      if (request === state.request) state.message = '扫描失败 · ' + error.message;
    } finally {
      if (request === state.request) {
        state.loading = false;
        render();
      }
    }
  }
  function bind(scanPairs, applyPair) {
    try { state.saved = new Set(JSON.parse(localStorage.getItem(storageKey) || '[]')); } catch {}
    const resetPage = () => { state.page = 0; render(); };
    for (const id of ['arb-market', 'arb-interval', 'arb-scope']) {
      byId(id).onchange = () => {
        const custom = byId('arb-scope').value === 'custom';
        byId('arb-custom-box').hidden = !custom;
        if (custom && !byId('arb-custom').value.trim()) {
          invalidate('输入币种后点击扫描配对');
          byId('arb-custom').focus();
        } else scanPairs();
      };
    }
    byId('arb-custom').oninput = () => invalidate('自选币池已变化，回车重新扫描');
    byId('arb-custom').onkeydown = e => { if (e.key === 'Enter' && !e.isComposing) scanPairs(); };
    byId('btn-arbitrage-scan-pairs').onclick = scanPairs;
    byId('arb-search').oninput = resetPage;
    byId('arb-mobile-sort').onchange = event => {
      state.sort = event.target.value;
      state.descending = state.sort !== 'half_life_bars';
      resetPage();
    };
    byId('arb-volume').onchange = byId('arb-unique').onchange = byId('arb-saved').onchange = resetPage;
    byId('arb-reset').onclick = () => {
      byId('arb-search').value = '';
      byId('arb-volume').value = '0';
      byId('arb-saved').checked = byId('arb-unique').checked = false;
      Object.assign(state, {sort: 'score', descending: true, preset: 'all'});
      resetPage();
    };
    byId('arb-prev').onclick = () => { state.page--; render(); };
    byId('arb-next').onclick = () => { state.page++; render(); };
    byId('arbitrage').addEventListener('click', e => {
      const btn = e.target.closest('button');
      const {preset, sort, save, verify} = btn?.dataset || {};
      const index = e.target.closest('[data-row]')?.dataset.row;
      if (preset) {
        state.preset = preset;
        resetPage();
        byId('arb-presets').querySelector('[aria-pressed="true"]').focus({preventScroll: true});
      } else if (sort) {
        state.descending = state.sort === sort ? !state.descending : sort !== 'half_life_bars';
        state.sort = sort;
        resetPage();
      } else if (save != null) {
        const key = rowKey(state.result.pairs[save]);
        if (state.saved.has(key)) state.saved.delete(key); else state.saved.add(key);
        try { localStorage.setItem(storageKey, JSON.stringify([...state.saved])); }
        catch { notify('浏览器无法保存收藏，仅本次有效', true); }
        render();
      } else if (verify != null) {
        applyPair(Number(verify)).catch(err => notify(err.message, true));
      } else if (index != null) {
        state.selection = rowKey(state.result.pairs[index]);
        render();
        if (matchMedia('(max-width: 1000px)').matches) byId('arb-detail').scrollIntoView({block: 'start'});
        else if (btn) byId('arbitrage-pair-ranking-body').querySelector('.is-picked button.arb-name')?.focus({preventScroll: true});
      } else if (btn?.classList.contains('arb-back')) {
        byId('arb-presets').scrollIntoView({block: 'start'});
      }
    });
    render();
  }
  return {bind, scan, result: () => state.result};
})();
