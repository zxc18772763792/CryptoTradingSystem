"""Static asset version registry for cache-busting."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Final


ASSET_VERSIONS: Final[dict[str, int]] = {
    "vendor/plotly-2.35.2.min.js": 1,
    "css/style.css": 164,
    "css/ai_agent.css": 2,
    "js/market_display.js": 3,
    "js/app.js": 215,
    "js/position_funding.js": 2,
    "js/strategy_realtime.js": 1,
    "js/position_marks.js": 1,
    "js/arbitrage.js": 1,
    "css/arbitrage.css": 1,
    "js/dashboard_alpha.js": 1,
    "js/research_trackers.js": 43,
    "js/research_desk.js": 7,
    "js/telegram_sentiment_v2.js": 1,
    "js/ui_presentation.js": 9,
    "js/altcoin_radar.js": 36,
    "css/altcoin_radar.css": 1,
    "css/research_workbench.css": 1,
    "js/research_workbench.js": 13,
    "js/ai_research.js": 91,
    "js/ai_research_diagnostics.js": 10,
    "js/ai_research_runtime.js": 10,
    "js/ai_research_agent.js": 25,
    "js/news_tab_runtime.js": 22,
    "js/dashboard_unstructured_news.js": 19,
}


def static_asset_url(asset_path: str) -> str:
    normalized = str(asset_path or "").strip().lstrip("/")
    if not normalized:
        raise ValueError("asset_path must not be empty")
    base_url = f"/static/{normalized}"
    version = ASSET_VERSIONS.get(normalized)
    if version is None:
        return base_url
    return f"{base_url}?v={version}"


_INDEX_TEMPLATE = Path(__file__).resolve().parent / "templates" / "index.html"


def ui_build() -> str:
    """Token of what an open dashboard runs: the asset versions plus the page template's save time. An open page
    keeps running the scripts it loaded, so it compares this with the token it was served and offers a reload."""
    try:
        mtime = _INDEX_TEMPLATE.stat().st_mtime_ns
    except OSError:
        mtime = 0
    raw = json.dumps(sorted(ASSET_VERSIONS.items())) + f"|{mtime}"
    return hashlib.sha256(raw.encode()).hexdigest()[:12]
