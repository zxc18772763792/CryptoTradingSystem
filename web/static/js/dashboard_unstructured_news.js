(function () {
    const API_BASE = "/api/news";
    const LIST_ID = "dashboard-unstructured-list";
    const COUNT_ID = "dashboard-unstructured-count";
    const REFRESH_BTN_ID = "dashboard-unstructured-refresh";
    const BUCKET_GRAN_ID = "dashboard-news-bucket-granularity";
    const BUCKET_CHART_ID = "dashboard-news-bucket-chart";
    const REFRESH_MS = 60000;
    const SUMMARY_STALE_MS = 2 * 60 * 1000;
    const UI_TIMEZONE = (typeof window !== "undefined" && window.CTS_UI_TIMEZONE) || "Asia/Shanghai";
    let loading = false;
    let latestSummary = null;
    let latestSummaryAt = 0;
    let needsRefresh = false;
    let wsClient = null;
    let wsReconnectTimer = null;

    function esc(value) {
        return String(value ?? "").replace(/[&<>"']/g, (m) => ({
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#39;",
        }[m]));
    }

    function plainText(value) {
        return String(value ?? "")
            .replace(/<\s*br\s*\/?>/gi, " ")
            .replace(/<[^>]+>/g, " ")
            .replace(/\s+/g, " ")
            .trim();
    }

    function parseTs(value) {
        if (!value) return null;
        let text = String(value).trim();
        if (/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?$/.test(text)) text += "Z";
        const d = new Date(text);
        return Number.isFinite(d.getTime()) ? d : null;
    }

    function fmtTs(value) {
        const d = parseTs(value);
        return d ? d.toLocaleString("zh-CN", { hour12: false, timeZone: UI_TIMEZONE }) : "--";
    }

    const plotlyAxisTimeFormatter = new Intl.DateTimeFormat("en-CA", {
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
        hour12: false,
        hourCycle: "h23",
        timeZone: UI_TIMEZONE,
    });

    function plotlyBucketAxisTs(value) {
        const d = parseTs(value);
        if (!d) return String(value ?? "");
        const parts = {};
        plotlyAxisTimeFormatter.formatToParts(d).forEach((part) => {
            if (part.type !== "literal") parts[part.type] = part.value;
        });
        const hour = parts.hour === "24" ? "00" : (parts.hour || "00");
        return `${parts.year || "1970"}-${parts.month || "01"}-${parts.day || "01"} ${hour}:${parts.minute || "00"}:${parts.second || "00"}`;
    }

    function summarySentimentClass(sentiment) {
        if (sentiment === "positive") return "news-sentiment-pos";
        if (sentiment === "negative") return "news-sentiment-neg";
        return "news-sentiment-neu";
    }

    function summarySentimentText(sentiment) {
        if (sentiment === "positive") return "利好";
        if (sentiment === "negative") return "利空";
        return "中性";
    }

    function isDashboardVisible() {
        const host = document.getElementById(LIST_ID);
        if (!host) return false;
        const tab = document.getElementById("dashboard");
        return !!tab && tab.classList.contains("active");
    }

    function canRunDashboardPolling() {
        if (typeof window === "undefined" || typeof window.__ctsSharedPolling?.canRun !== "function") return true;
        return window.__ctsSharedPolling.canRun("dashboard");
    }

    function shouldKeepWsAlive() {
        return !document.hidden && isDashboardVisible() && canRunDashboardPolling();
    }

    function clearReconnectTimer() {
        if (!wsReconnectTimer) return;
        clearTimeout(wsReconnectTimer);
        wsReconnectTimer = null;
    }

    function disconnectWs() {
        clearReconnectTimer();
        if (!wsClient) return;
        try {
            wsClient.onclose = null;
            wsClient.close();
        } catch (_) {}
        wsClient = null;
    }

    async function request(path, options = {}) {
        const controller = new AbortController();
        const timer = setTimeout(() => controller.abort(), Math.max(5000, Number(options.timeoutMs || 15000)));
        const sep = path.includes("?") ? "&" : "?";
        const finalPath = `${path}${sep}_ts=${Date.now()}`;
        try {
            const response = await fetch(`${API_BASE}${finalPath}`, {
                ...options,
                signal: controller.signal,
                cache: "no-store",
                headers: {
                    "Content-Type": "application/json",
                    "Cache-Control": "no-cache",
                    Pragma: "no-cache",
                    ...(options.headers || {}),
                },
            });
            const payload = await response.json().catch(() => ({}));
            if (!response.ok) throw new Error(payload.detail || payload.error || `请求失败(${response.status})`);
            return payload;
        } catch (e) {
            if (e?.name === "AbortError") throw new Error(`请求超时: ${path}`);
            throw e;
        } finally {
            clearTimeout(timer);
        }
    }

    function renderUnstructuredNews(items) {
        const box = document.getElementById(LIST_ID);
        const countEl = document.getElementById(COUNT_ID);
        if (!box) return;
        const unstructured = (items || []).filter((item) => !item.has_event);
        if (countEl) countEl.textContent = `${unstructured.length} 条`;
        if (!unstructured.length) {
            box.innerHTML = '<div class="list-item">暂无此类新闻</div>';
            return;
        }
        box.innerHTML = unstructured.slice(0, 6).map((item) => {
            const title = esc(plainText(item.summary_title || item.title || "（无标题）"));
            const url = String(item.url || "").trim();
            const provider = esc(plainText(item.provider || "-"));
            const tsText = fmtTs(item.published_at);
            const summarySentiment = item.summary_sentiment || "neutral";
            const sentimentCls = summarySentimentClass(summarySentiment);
            const sentimentTxt = summarySentimentText(summarySentiment);
            const titleHtml = url
                ? `<a class="news-title" href="${esc(url)}" target="_blank" rel="noopener noreferrer">${title}</a>`
                : `<span class="news-title">${title}</span>`;

            return `
                <div class="list-item news-row">
                    <div class="news-main">
                        ${titleHtml}
                        <div class="news-meta">
                            <span>${tsText}</span>
                            <span class="news-tag">${provider}</span>
                            <span class="${sentimentCls}">${sentimentTxt}</span>
                        </div>
                    </div>
                </div>
            `;
        }).join("");
    }

    function renderBucketSpark(summary) {
        const el = document.getElementById(BUCKET_CHART_ID);
        if (!el) return;
        const gran = String(document.getElementById(BUCKET_GRAN_ID)?.value || "1h");
        const buckets = summary?.bucket_stats?.[gran] || [];
        if (!buckets.length) {
            el.innerHTML = '<div class="list-item" style="padding:8px;">暂无结构化事件统计</div>';
            return;
        }
        const recent = buckets.slice(-16);
        if (typeof Plotly === "undefined") {
            el.innerHTML = `<div class="list-item" style="padding:8px;">结构化事件活跃度（${gran}）：${recent.map(x => Number(x.count || 0)).join(" / ")}</div>`;
            return;
        }
        const draw = () => {
            if (!el || el.offsetWidth < 30 || el.offsetHeight < 30) {
                setTimeout(() => renderBucketSpark(summary), 180);
                return;
            }
            el.innerHTML = "";
            const x = recent.map((row) => plotlyBucketAxisTs(row.bucket_start));
            const hoverTimes = recent.map((row) => fmtTs(row.bucket_start));
            const total = recent.map((row) => Number(row.count || 0));
            const pos = recent.map((row) => Number(row.positive || 0));
            const neg = recent.map((row) => Number(row.negative || 0));
            try {
                if (typeof Plotly.purge === "function") Plotly.purge(el);
                Plotly.react(
                    el,
                    [
                        { type: "bar", x, customdata: hoverTimes, y: total, name: "总数", marker: { color: "#1f9d63", opacity: 0.35 }, hovertemplate: "%{customdata}<br>总数: %{y}<extra></extra>" },
                        { type: "scatter", mode: "lines+markers", x, customdata: hoverTimes, y: pos, name: "正面", line: { color: "#20bf78", width: 1.6 }, marker: { size: 4 }, hovertemplate: "%{customdata}<br>正面: %{y}<extra></extra>" },
                        { type: "scatter", mode: "lines+markers", x, customdata: hoverTimes, y: neg, name: "负面", line: { color: "#ea5b61", width: 1.6 }, marker: { size: 4 }, hovertemplate: "%{customdata}<br>负面: %{y}<extra></extra>" },
                    ],
                    MarketDisplay.chartLayout({
                        paper_bgcolor: "#111723",
                        plot_bgcolor: "#111723",
                        font: { color: "#d7dde8", size: 10 },
                        margin: { l: 24, r: 12, t: 8, b: 20 },
                        xaxis: { type: "date", showgrid: false, tickformat: "%H:%M", hoverformat: "%Y-%m-%d %H:%M:%S", tickfont: { size: 10 }, automargin: true },
                        yaxis: { showgrid: true, gridcolor: "#283242", rangemode: "tozero", tickfont: { size: 10 }, automargin: true },
                        legend: { orientation: "h", x: 0, y: 1.18, font: { size: 10 } },
                        barmode: "overlay",
                        hovermode: "x unified",
                    }),
                    { responsive: true, displaylogo: false }
                );
                setTimeout(() => { try { Plotly.Plots.resize(el); } catch (_) {} }, 50);
                setTimeout(() => { try { Plotly.Plots.resize(el); } catch (_) {} }, 250);
            } catch (e) {
                el.innerHTML = `<div class="list-item" style="padding:8px;">图表渲染失败: ${esc(e?.message || e)}</div>`;
            }
        };
        requestAnimationFrame(draw);
    }

    async function loadSummary() {
        return request("/summary?hours=24&feed_limit=60", { timeoutMs: 15000 });
    }

    async function loadNews(forceSummary = false) {
        if (document.hidden || !isDashboardVisible()) {
            needsRefresh = true;
            return;
        }
        if (!canRunDashboardPolling()) {
            needsRefresh = true;
            return;
        }
        if (loading) return;
        loading = true;
        needsRefresh = false;
        try {
            let data;
            data = await request("/latest?limit=40&hours=24&summarize=false", { timeoutMs: 15000 });
            let summary = latestSummary;
            if (forceSummary || !latestSummary || (Date.now() - latestSummaryAt) >= SUMMARY_STALE_MS) {
                summary = await loadSummary().catch(() => latestSummary);
                if (summary) {
                    latestSummary = summary;
                    latestSummaryAt = Date.now();
                }
            }
            renderUnstructuredNews(data.items || []);
            renderBucketSpark(summary);
        } catch (err) {
            const box = document.getElementById(LIST_ID);
            if (box) box.innerHTML = `<div class="list-item">加载失败: ${esc(err.message)}</div>`;
        } finally {
            loading = false;
            if (needsRefresh && !document.hidden && isDashboardVisible()) {
                needsRefresh = false;
                setTimeout(() => loadNews(false), 80);
            }
        }
    }

    function bindActions() {
        document.getElementById(REFRESH_BTN_ID)?.addEventListener("click", () => loadNews(true));
        document.getElementById(BUCKET_GRAN_ID)?.addEventListener("change", () => loadNews(true));
        document.querySelectorAll('.tab-btn[data-tab="dashboard"]').forEach((btn) => btn.addEventListener("click", () => {
            setTimeout(() => {
                connectWs();
                if (needsRefresh) loadNews(true);
            }, 120);
        }));
        document.addEventListener("visibilitychange", () => {
            if (document.hidden || !isDashboardVisible()) {
                disconnectWs();
                needsRefresh = true;
                return;
            }
            connectWs();
            if (needsRefresh) loadNews(false);
        });
        window.addEventListener("beforeunload", disconnectWs);
    }

    function connectWs() {
        if (!shouldKeepWsAlive()) {
            disconnectWs();
            needsRefresh = true;
            return;
        }
        if (wsClient && (wsClient.readyState === WebSocket.OPEN || wsClient.readyState === WebSocket.CONNECTING)) return;
        clearReconnectTimer();
        try {
            const proto = location.protocol === "https:" ? "wss" : "ws";
            const ws = new WebSocket(`${proto}://${location.host}/ws`);
            wsClient = ws;
            ws.onmessage = (evt) => {
                try {
                    const msg = JSON.parse(evt.data || "{}");
                    if (msg?.event === "news_update") {
                        if (isDashboardVisible()) loadNews(false);
                        else needsRefresh = true;
                    }
                } catch (_) {}
            };
            ws.onclose = () => {
                if (wsClient === ws) wsClient = null;
                if (!shouldKeepWsAlive()) return;
                clearReconnectTimer();
                wsReconnectTimer = setTimeout(connectWs, 2000);
            };
            ws.onerror = () => {
                try { ws.close(); } catch (_) {}
            };
        } catch (_) {
            clearReconnectTimer();
            wsReconnectTimer = setTimeout(connectWs, 2000);
        }
    }

    async function start() {
        if (!document.getElementById(LIST_ID)) return;
        bindActions();
        connectWs();
        if (isDashboardVisible()) await loadNews(true);
        else needsRefresh = true;
        setInterval(() => {
            if (document.hidden || !isDashboardVisible()) {
                needsRefresh = true;
                disconnectWs();
                return;
            }
            connectWs();
            loadNews(false);
        }, REFRESH_MS);
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", start);
    } else {
        start();
    }
})();
