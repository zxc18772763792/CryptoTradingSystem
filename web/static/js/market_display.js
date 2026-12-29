/* Display-only formatting. Keep API values and Plotly coordinates numeric. */
(function (root) {
  'use strict';
  const fourDigits = new Intl.NumberFormat('en-US', {
    minimumSignificantDigits: 4, maximumSignificantDigits: 4,
  });
  const scientific = new Intl.NumberFormat('en-US', {
    notation: 'scientific', minimumSignificantDigits: 4, maximumSignificantDigits: 4,
  });
  const fullDecimal = new Intl.NumberFormat('en-US', {useGrouping: false, maximumSignificantDigits: 21});
  const subscript = count => String(count).replace(/\d/g, digit => '₀₁₂₃₄₅₆₇₈₉'[digit]);
  function price(value) {
    if (typeof value !== 'number' && (typeof value !== 'string' || !value.trim())) return '—';
    const number = Number(value);
    if (!Number.isFinite(number)) return '—';
    if (number === 0) return '0';
    if (Math.abs(number) >= 1e9) return scientific.format(number).replace('E', 'e');
    // Count zeros after rounding: 0.00099995 carries into 0.001000.
    return fourDigits.format(number).replace(/^(-?0\.)(0{3,})/, (_, prefix, zeros) =>
      `${prefix}0${subscript(zeros.length)}`);
  }
  function priceMarkup(value) {
    const label = price(value);
    if (label === '—' || label === '0') return label;
    const raw = String(value).trim();
    const full = /e-/i.test(raw) ? fullDecimal.format(Number(value)) : raw;
    if (label.replaceAll(',', '') === full || !/^[+\d.eE-]+$/.test(full)) return label;
    return `<span class="market-price" title="原价 ${full}">${label}</span>`;
  }
  // Let Plotly distinguish adjacent ticks at high zoom, keeping hover labels compact.
  function priceAxis(sample) {
    const magnitude = Math.abs(sample);
    // Plotly only accepts numeric format strings on automatic ticks.
    const spec = (magnitude > 0 && magnitude < 1e-3) || magnitude >= 1e9 ? '.3e' : ',.4r';
    const step = magnitude && Number.isFinite(magnitude) ? 10 ** (Math.floor(Math.log10(magnitude)) - 3) : 0;
    return {tickformatstops: [{dtickrange: [step, null], value: spec}], exponentformat: 'none', hoverformat: spec};
  }

  // Plotly needs resolved color values, not CSS variable references.
  let tokens;
  function color(name) {
    tokens ||= getComputedStyle(document.documentElement);
    return tokens.getPropertyValue('--' + name).trim();
  }
  const paletteNames = ['accent', 'positive', 'warning-soft', 'chart-violet', 'negative-soft',
    'chart-aqua', 'chart-olive', 'chart-orchid', 'text-sub', 'btc'];
  const family = '"Segoe UI", "Microsoft YaHei", sans-serif';
  function chartLayout(layout = {}) {
    const ink = color('text-soft');
    const themed = {...layout, paper_bgcolor: 'transparent', plot_bgcolor: 'transparent',
      colorway: layout.colorway || paletteNames.map(color),
      font: {...layout.font, family, color: ink},
      hoverlabel: {...layout.hoverlabel, bgcolor: color('surface-raised'), bordercolor: color('border-strong'),
        font: {...layout.hoverlabel?.font, color: color('text-bright'), family, size: 12}},
      legend: {...layout.legend, bgcolor: 'transparent', font: {color: ink, ...layout.legend?.font}},
    };
    for (const key of Object.keys(layout)) {
      if (!/^[xy]axis\d*$/.test(key)) continue;
      const axis = layout[key];
      themed[key] = {...axis, gridcolor: color('border-subtle'), zerolinecolor: color('border-strong'), linecolor: color('card-border'),
        tickfont: {size: 11, color: color('text-sub'), ...axis.tickfont}};
    }
    return themed;
  }
  function curveLayout(layout, host) {
    const narrow = host?.clientWidth > 0 && host.clientWidth < 520;
    const themed = chartLayout({hovermode: 'x unified', ...layout});
    themed.xaxis = {nticks: narrow ? 3 : 6, tickangle: 0, automargin: true, ...themed.xaxis,
      showgrid: false, showspikes: true, spikemode: 'across', spikesnap: 'cursor',
      spikethickness: 1, spikecolor: color('text-faint'), spikedash: 'dot'};
    themed.yaxis = {nticks: 5, automargin: true, ...themed.yaxis, griddash: 'dot'};
    themed.legend = {...themed.legend, font: {size: 11, color: color('text-soft')}, itemsizing: 'constant'};
    return themed;
  }
  function curveFill(ink) {
    return {type: 'vertical', colorscale: [[0, ink + '04'], [1, ink + '40']]};
  }
  // A local baseline keeps the area from pulling a large balance's axis down to zero.
  function curveSeries(traces) {
    const lines = traces.map((trace, i) => {
      const ink = trace.line?.color || color(paletteNames[i % paletteNames.length]);
      const few = trace.y.length <= 12;
      return {...trace, mode: few ? 'lines+markers' : 'lines',
        line: {...trace.line, color: ink, width: Math.max(trace.line?.width || 0, i ? 1.8 : 2.3)},
        marker: {color: ink, size: 5, line: {color: color('card-bg'), width: 1}}};
    });
    if (lines.length !== 1 || !lines[0].y.length) return lines;
    const line = lines[0], last = line.y.length - 1;
    if (!last) return lines;
    const ink = line.line.color;
    let min = Infinity, max = -Infinity;
    for (const v of line.y) if (Number.isFinite(v)) { min = Math.min(min, v); max = Math.max(max, v); }
    if (!Number.isFinite(min)) return lines;
    const floor = min - Math.max((max - min) * .1, Math.abs(min) * .0001, .000001);
    const helper = {type:'scatter', showlegend:false, hoverinfo:'skip', legendgroup:'equity', xaxis:line.xaxis, yaxis:line.yaxis};
    return [
      {...helper, mode:'lines', x:[line.x[0],line.x[last]], y:[floor,floor], line:{width:0}},
      {...line, legendgroup:'equity', fill:'tonexty', fillgradient:curveFill(ink)},
      {...helper, mode:'markers', x:[line.x[last]], y:[line.y[last]],
        marker:{color:ink,size:8,line:{color:color('card-bg'),width:2}}},
    ];
  }
  root.MarketDisplay = Object.freeze({price, priceMarkup, priceAxis, chartLayout, curveLayout, curveSeries, curveFill, color, get palette() { return paletteNames.map(color); }});
})(globalThis);
