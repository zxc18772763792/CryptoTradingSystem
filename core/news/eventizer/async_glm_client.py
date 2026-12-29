"""Async news LLM client for event extraction and summarization.

Legacy module/class names are preserved for import compatibility after
removing the deprecated GLM news path.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple

import aiohttp
from loguru import logger

from config.settings import settings
from core.news.eventizer.rate_limiter import rate_limiter
from core.news.eventizer.rules import SymbolMapper, extract_events_rules
from core.news.storage.models import EVENT_TYPES, EventSchema
from core.utils.openai_responses import (
    anthropic_messages_endpoint,
    build_anthropic_messages_payload,
    build_openai_headers,
    build_target_headers,
    build_chat_completions_payload,
    build_responses_payload,
    chat_completions_endpoint,
    clear_openai_target_chat_preference,
    coerce_responses_to_chat_completions,
    extract_response_text,
    openai_endpoint_targets,
    prioritize_openai_targets,
    read_aiohttp_responses_json,
    remember_openai_target_chat_preference,
    remember_openai_target_failure,
    remember_openai_target_success,
    responses_endpoint,
    responses_api_unavailable,
    should_failover_openai_status,
    should_prefer_openai_target_chat_completions,
    target_transport,
)

DEFAULT_OPENAI_BASE_URL = "https://kuaipao.ai"
DEFAULT_OPENAI_MODEL = "deepseek-v4-flash"
_OPENAI_FAILOVER_SCOPE = "news"
_LEGACY_PROVIDER_ALIASES = {"glm", "glm5", "zhipu"}
_LEGACY_BASE_URL_HINTS = ("bigmodel.cn", "zhipu")
_LOCAL_GEMMA_MODEL_HINTS = ("gemma4-local", "local-gemma")
_LOCAL_GEMMA_BASE_HINTS = ("192.168.", "localhost", "127.0.0.1", "host.docker.internal")
_RUNTIME_SETTING_NAMES = (
    "NEWS_LLM_API_KEY",
    "NEWS_LLM_BASE_URL",
    "NEWS_LLM_MODEL",
    "NEWS_LLM_BACKUP_API_KEY",
    "NEWS_LLM_BACKUP_BASE_URL",
    "NEWS_LLM_BACKUP_MODEL",
    "NEWS_LLM_PROVIDER",
    "NEWS_LLM_FORCE_CHAT_COMPLETIONS",
    "OPENAI_API_KEY",
    "OPENAI_BACKUP_API_KEY",
    "OPENAI_BASE_URL",
    "OPENAI_BACKUP_BASE_URL",
    "OPENAI_MODEL",
    "OPENAI_BACKUP_MODEL",
)
_INITIAL_RUNTIME_SETTINGS = {
    name: str(getattr(settings, name, "") or "").strip()
    for name in _RUNTIME_SETTING_NAMES
}

_POS_SENTIMENT_HINTS = {
    "approved", "approval", "approve", "etf inflow", "net inflow", "listing", "listed", "partnership",
    "launch", "bullish", "surge", "rally", "soar", "soars", "jump", "jumps", "upgrade", "integration", "adoption", "buyback",
    "获批", "批准", "通过", "上架", "上线", "利好", "大涨", "拉升", "增持", "流入", "合作", "升级", "采用",
}

_NEG_SENTIMENT_HINTS = {
    "hack", "hacked", "exploit", "drained", "stolen", "outage", "suspend withdrawals", "withdrawals suspended",
    "lawsuit", "sues", "crackdown", "ban", "delist", "delisting", "liquidation", "liquidations", "bearish", "sell-off", "dump",
    "crash", "crashes", "plunge", "plunges", "slump", "slumps", "drop", "drops", "falls",
    "黑客", "被盗", "攻击", "漏洞", "宕机", "暂停提现", "暂停交易", "诉讼", "起诉", "打击", "封禁", "下架", "爆仓", "清算", "利空", "暴跌",
}

_WEAK_EVENT_ID_RE = re.compile(
    r"^(?:(?:n|event|evt|item|row|news)[-_]?)?\d+(?:[-_][a-z0-9]{1,16}){0,2}$",
    re.IGNORECASE,
)


def _first_non_empty(*values: Any) -> str:
    for value in values:
        text = str(value or "").strip()
        if text:
            return text
    return ""


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name) or default)
    except Exception:
        return int(default)


def _is_local_gemma_target(base_url: Any, model: Any = "") -> bool:
    text = f"{base_url or ''} {model or ''}".strip().lower()
    return any(hint in text for hint in (*_LOCAL_GEMMA_MODEL_HINTS, *_LOCAL_GEMMA_BASE_HINTS))


def _local_gemma_timeout(total: Any, connect: Any = None) -> aiohttp.ClientTimeout:
    default_total = max(30, _env_int("NEWS_LLM_LOCAL_TARGET_TIMEOUT_SEC", 120))
    default_connect = max(3, _env_int("NEWS_LLM_LOCAL_CONNECT_TIMEOUT_SEC", 10))
    try:
        total_sec = int(total or default_total)
    except Exception:
        total_sec = default_total
    try:
        connect_sec = int(connect or default_connect)
    except Exception:
        connect_sec = default_connect
    return aiohttp.ClientTimeout(
        total=max(total_sec, default_total),
        connect=max(connect_sec, default_connect),
    )


def _merge_csv_values(*values: Any, preserve_duplicates: bool = False) -> str:
    merged: List[str] = []
    seen: set[str] = set()
    for value in values:
        normalized = _normalize_openai_base_urls(value)
        for item in normalized.split(","):
            part = str(item or "").strip().rstrip("/")
            if not part:
                continue
            if not preserve_duplicates:
                if part in seen:
                    continue
                seen.add(part)
            merged.append(part)
    return ",".join(merged)


def _normalize_openai_base_urls(value: Any) -> str:
    if isinstance(value, (list, tuple, set)):
        parts = [_normalize_openai_base_urls(item) for item in value]
        return ",".join([part for part in parts if part])

    text = str(value or "").strip()
    if not text:
        return ""

    cleaned: List[str] = []
    for raw_part in text.split(","):
        part = str(raw_part or "").strip().rstrip("/")
        if not part:
            continue
        lowered = part.lower()
        if any(hint in lowered for hint in _LEGACY_BASE_URL_HINTS):
            continue
        cleaned.append(part)
    return ",".join(cleaned)


def _normalize_openai_model(value: Any) -> str:
    text = str(value or "").strip()
    if not text:
        return DEFAULT_OPENAI_MODEL
    if text.lower().startswith("glm"):
        return DEFAULT_OPENAI_MODEL
    return text


def _runtime_setting(name: str) -> str:
    current = str(getattr(settings, name, "") or "").strip()
    if current != _INITIAL_RUNTIME_SETTINGS.get(name, ""):
        return current
    return str(os.getenv(name) or current or "").strip()


def _truthy_text(value: Any, *, default: bool = False) -> bool:
    text = str(value if value is not None else "").strip().lower()
    if not text:
        return bool(default)
    return text in {"1", "true", "yes", "on", "y"}


def _aiohttp_trust_env() -> bool:
    return _truthy_text(os.getenv("NEWS_LLM_AIOHTTP_TRUST_ENV"), default=True)


def _news_llm_override_enabled() -> bool:
    return bool(
        _runtime_setting("NEWS_LLM_API_KEY")
        or _runtime_setting("NEWS_LLM_BASE_URL")
        or _runtime_setting("NEWS_LLM_MODEL")
        or _runtime_setting("NEWS_LLM_BACKUP_API_KEY")
        or _runtime_setting("NEWS_LLM_BACKUP_BASE_URL")
        or _runtime_setting("NEWS_LLM_BACKUP_MODEL")
    )


def _news_llm_configured(cfg: Dict[str, Any]) -> bool:
    llm_cfg = cfg.get("llm") or {}
    model = str(llm_cfg.get("model") or "").strip().lower()
    return bool(
        _news_llm_override_enabled()
        or _normalize_openai_base_urls(llm_cfg.get("base_url"))
        or (model and not model.startswith("glm"))
    )


def _news_llm_api_key() -> str:
    return _runtime_setting("NEWS_LLM_API_KEY")


def _news_llm_base_url() -> str:
    return _runtime_setting("NEWS_LLM_BASE_URL")


def _news_llm_model() -> str:
    return _runtime_setting("NEWS_LLM_MODEL")


def _news_llm_backup_api_key() -> str:
    return _runtime_setting("NEWS_LLM_BACKUP_API_KEY")


def _news_llm_backup_base_url() -> str:
    return _runtime_setting("NEWS_LLM_BACKUP_BASE_URL")


def _news_llm_backup_model() -> str:
    return _runtime_setting("NEWS_LLM_BACKUP_MODEL")


def _force_chat_completions(cfg: Dict[str, Any]) -> bool:
    llm_cfg = cfg.get("llm") or {}
    raw = _first_non_empty(
        _runtime_setting("NEWS_LLM_FORCE_CHAT_COMPLETIONS"),
        llm_cfg.get("force_chat_completions"),
    )
    return _truthy_text(raw, default=False)


def _openai_primary_api_key() -> str:
    return _runtime_setting("OPENAI_API_KEY")


def _openai_backup_api_key() -> str:
    return _runtime_setting("OPENAI_BACKUP_API_KEY")


def _openai_api_key() -> str:
    primary = _openai_primary_api_key()
    if primary:
        return primary
    return _openai_backup_api_key()


def _llm_provider(cfg: Dict[str, Any]) -> str:
    llm_cfg = cfg.get("llm") or {}
    raw = str(_runtime_setting("NEWS_LLM_PROVIDER") or llm_cfg.get("provider") or "").strip().lower()
    if raw in {"openai", "codex", "responses"} or raw in _LEGACY_PROVIDER_ALIASES:
        return "openai"
    return "openai"


def _openai_endpoint_targets(cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    llm_cfg = cfg.get("llm") or {}
    news_llm_configured = _news_llm_configured(cfg)
    return openai_endpoint_targets(
        primary_base_url=(
            _normalize_openai_base_urls(
                _first_non_empty(_news_llm_base_url(), llm_cfg.get("base_url"))
                if news_llm_configured
                else _first_non_empty(
                    _runtime_setting("OPENAI_BASE_URL"),
                    llm_cfg.get("base_url"),
                )
            )
            or DEFAULT_OPENAI_BASE_URL
        ),
        backup_base_urls=(
            _merge_csv_values(
                _news_llm_backup_base_url(),
                llm_cfg.get("backup_base_url"),
                preserve_duplicates=True,
            )
            if news_llm_configured
            else _merge_csv_values(
                _runtime_setting("OPENAI_BACKUP_BASE_URL"),
                llm_cfg.get("backup_base_url"),
            )
        ),
        primary_api_key=_first_non_empty(_news_llm_api_key(), _openai_primary_api_key()),
        backup_api_key=_news_llm_backup_api_key() if news_llm_configured else _openai_backup_api_key(),
        primary_model=_openai_model(cfg),
        backup_model=(
            _first_non_empty(_news_llm_backup_model(), llm_cfg.get("backup_model"))
            if news_llm_configured
            else str(
                _first_non_empty(
                    _runtime_setting("OPENAI_BACKUP_MODEL"),
                    llm_cfg.get("backup_model"),
                )
                or ""
            ).strip()
        ),
    )


def _openai_base_url(cfg: Dict[str, Any]) -> str:
    targets = _openai_endpoint_targets(cfg)
    for target in targets:
        base_url = str(target.get("base_url") or "").rstrip("/")
        if base_url:
            return base_url
    return DEFAULT_OPENAI_BASE_URL.rstrip("/")


def _openai_model(cfg: Dict[str, Any]) -> str:
    llm_cfg = cfg.get("llm") or {}
    if _news_llm_configured(cfg):
        return _normalize_openai_model(
            _first_non_empty(
                _news_llm_model(),
                llm_cfg.get("model"),
                DEFAULT_OPENAI_MODEL,
            )
        )
    return _normalize_openai_model(
        _first_non_empty(
            _runtime_setting("OPENAI_MODEL"),
            llm_cfg.get("model"),
        )
    )


def _llm_api_key(cfg: Dict[str, Any]) -> str:
    return _first_non_empty(_news_llm_api_key(), _openai_api_key())


def _llm_base_url(cfg: Dict[str, Any]) -> str:
    return _openai_base_url(cfg)


def _llm_model(cfg: Dict[str, Any]) -> str:
    return _openai_model(cfg)


def _llm_summary_source(cfg: Dict[str, Any]) -> str:
    if _force_chat_completions(cfg):
        return "openai_chat_completions"
    return "openai_responses"


def _summary_source_label(base_url: Any, model: Any) -> str:
    text = f"{base_url or ''} {model or ''}".strip().lower()
    base_text = str(base_url or "").strip().lower()
    if "nvidia" in text or "integrate.api.nvidia" in text or "nim" in text:
        return "nim_summary"
    if "qwen" in text:
        return "qwen_summary"
    if "deepseek" in text or "kuaipao.ai" in base_text or re.search(r"(?:^|[-_:./])ds(?:$|[-_:./])", text):
        return "ds_summary"
    if "gemma4-local" in text or "local-gemma" in text or "192.168." in text or "localhost" in text or "127.0.0.1" in text:
        return "gm_summary"
    return ""


def _summary_source_with_model(source: str, response: Any, target: Optional[Dict[str, Any]] = None) -> str:
    model = str((response or {}).get("model") if isinstance(response, dict) else "").strip().lower()
    target = target or {}
    target_model = str(target.get("model") or "").strip().lower()
    target_base_url = str(target.get("base_url") or "").strip().lower()
    label = _summary_source_label(target_base_url, model or target_model)
    if not model or model in {"none", "null", "unknown"}:
        if target_model and target_model not in {"none", "null", "unknown"}:
            model = target_model
        else:
            return label or source
    safe_model = re.sub(r"[^a-z0-9._-]+", "-", model).strip("-")
    if label:
        return f"{label}:{safe_model}" if safe_model else label
    return f"{source}:{safe_model}" if safe_model else source


def _summarize_item_cap(llm_cfg: Dict[str, Any], total_titles: int) -> int:
    raw_limit = llm_cfg.get("summarize_max_llm_items")
    if raw_limit is None:
        raw_limit = llm_cfg.get("summarize_max_glm_items")
    max_llm_items = int(raw_limit or max(12, total_titles))
    return max(0, min(120, max_llm_items))


def _thinking_cfg(cfg: Dict[str, Any]) -> Dict[str, Any]:
    llm_cfg = cfg.get("llm") or {}
    raw = llm_cfg.get("thinking")
    if isinstance(raw, dict) and raw.get("type") in {"enabled", "disabled"}:
        return {"type": str(raw.get("type"))}
    disable = llm_cfg.get("disable_thinking")
    if disable is None:
        disable = True
    return {"type": "disabled" if bool(disable) else "enabled"}


_JSON_SENTINEL = object()


def _safe_json_loads(text: str) -> Any:
    """Parse JSON, returning _JSON_SENTINEL on failure instead of raising.

    Despite the name, the previous implementation directly re-raised
    JSONDecodeError. Callers caught it broadly with `except Exception`,
    but the misleading contract hid degradation paths.
    """
    try:
        return json.loads(text)
    except (json.JSONDecodeError, TypeError, ValueError):
        return _JSON_SENTINEL


def _extract_json_block(text: str) -> Any:
    raw = (text or "").strip()
    if not raw:
        raise ValueError("empty LLM response")

    if raw.startswith("```"):
        raw = re.sub(r"^```(?:json)?", "", raw, flags=re.IGNORECASE).strip()
        raw = re.sub(r"```$", "", raw).strip()

    parsed = _safe_json_loads(raw)
    if parsed is not _JSON_SENTINEL:
        return parsed

    candidates: List[str] = []
    left_bracket = raw.find("[")
    right_bracket = raw.rfind("]")
    if left_bracket >= 0 and right_bracket > left_bracket:
        candidates.append(raw[left_bracket : right_bracket + 1])

    left_brace = raw.find("{")
    right_brace = raw.rfind("}")
    if left_brace >= 0 and right_brace > left_brace:
        candidates.append(raw[left_brace : right_brace + 1])

    for candidate in candidates:
        parsed = _safe_json_loads(candidate)
        if parsed is not _JSON_SENTINEL:
            return parsed

    raise ValueError("cannot parse JSON from LLM response")


def _normalize_llm_content(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        chunks: List[str] = []
        for item in content:
            if isinstance(item, dict):
                if "text" in item:
                    chunks.append(str(item["text"]))
                elif "content" in item:
                    chunks.append(str(item["content"]))
            else:
                chunks.append(str(item))
        return "\n".join(chunks)
    return str(content)


def _heuristic_sentiment_from_title(title: str) -> str:
    text = str(title or "").strip().lower()
    if not text:
        return "neutral"
    pos_score = 0
    neg_score = 0
    for kw in _POS_SENTIMENT_HINTS:
        if kw in text:
            pos_score += 2 if len(kw) >= 6 else 1
    for kw in _NEG_SENTIMENT_HINTS:
        if kw in text:
            neg_score += 2 if len(kw) >= 6 else 1
    if "etf" in text and any(x in text for x in ("approved", "approval", "inflow")):
        pos_score += 2
    if ("fed" in text or "美联储" in text) and any(x in text for x in ("rate hike", "hawkish", "higher for longer", "加息", "鹰派")):
        neg_score += 2
    if ("fed" in text or "美联储" in text) and any(x in text for x in ("rate cut", "dovish", "降息", "鸽派")):
        pos_score += 2
    if pos_score == 0 and neg_score == 0:
        return "neutral"
    if pos_score > neg_score:
        return "positive"
    if neg_score > pos_score:
        return "negative"
    return "neutral"


def _fallback_cn_summary_text(title: str, max_length: int) -> str:
    text = str(title or "").strip()
    if not text:
        return ""
    repl = {
        "bitcoin": "比特币",
        "ethereum": "以太坊",
        "solana": "索拉纳",
        "binance": "币安",
        "okx": "OKX",
        "gate": "Gate",
        "etf": "ETF",
        "sec": "美国证监会",
        "fed": "美联储",
        "regulation": "监管",
        "regulatory": "监管",
        "hack": "被黑",
        "exploit": "漏洞攻击",
        "listing": "上架",
        "delist": "下架",
        "liquidation": "清算",
        "inflow": "资金流入",
        "outflow": "资金流出",
        "whale": "巨鲸",
        "surge": "大涨",
        "rally": "上涨",
        "drop": "下跌",
        "falls": "下跌",
        "rise": "上涨",
        "macro": "宏观",
        "market": "市场",
        "crypto": "加密",
    }
    out = text
    for k, v in repl.items():
        out = re.sub(rf"(?i)\b{re.escape(k)}\b", v, out)
    if out == text:
        out = f"快讯：{text}"
    if len(out) > max_length + 10:
        out = out[: max_length + 10]
    return out


def _summarize_fallback(title: str, max_length: int) -> Dict[str, Any]:
    text = _fallback_cn_summary_text(title, max_length)
    if not text:
        return {"summary": "", "sentiment": "neutral", "source": "fallback_rule"}
    return {
        "summary": text,
        "sentiment": _heuristic_sentiment_from_title(title),
        "source": "fallback_rule",
    }


class AsyncGLMClient:
    """Async news LLM client with timeout, rate limiting, and relay failover."""

    def __init__(self, cfg: Optional[Dict[str, Any]] = None):
        """Initialize the async news LLM client.

        Args:
            cfg: Configuration dictionary. If None, uses environment defaults.
        """
        self._cfg = cfg or {}
        self._provider = _llm_provider(self._cfg)
        self._endpoint_targets: List[Dict[str, Any]] = _openai_endpoint_targets(self._cfg)
        self._api_key = _llm_api_key(self._cfg)
        self._base_url = _llm_base_url(self._cfg)
        self._model = _llm_model(self._cfg)
        self._summary_source = _llm_summary_source(self._cfg)

        llm_cfg = self._cfg.get("llm") or {}
        self._timeout = aiohttp.ClientTimeout(
            total=int(llm_cfg.get("timeout_sec") or 45),
            connect=int(llm_cfg.get("connect_timeout_sec") or 10),
        )
        self._summarize_timeout = aiohttp.ClientTimeout(
            total=int(llm_cfg.get("summarize_timeout_sec") or 12),
            connect=int(llm_cfg.get("connect_timeout_sec") or 10),
        )

        # Statistics for monitoring
        self._requests_total = 0
        self._requests_success = 0
        self._requests_failed = 0
        self._requests_rate_limited = 0

    def _get_headers(self) -> Dict[str, str]:
        """Get request headers for the OpenAI-compatible relay."""
        return build_openai_headers(self._api_key)

    def _available_endpoint_targets(self) -> List[Dict[str, Any]]:
        candidates = self._endpoint_targets
        return [
            dict(target)
            for target in candidates
            if str(target.get("base_url") or "").strip() and str(target.get("api_key") or "").strip()
        ]

    async def _request(
        self,
        method: str,
        endpoint: str,
        payload: Dict[str, Any],
        timeout: Optional[aiohttp.ClientTimeout] = None,
        chat_fallback_payload: Optional[Dict[str, Any]] = None,
    ) -> Tuple[Dict[str, Any], str]:
        """Make an async HTTP request to the news LLM relay with rate limiting.

        Args:
            method: HTTP method (GET, POST)
            endpoint: API endpoint path
            payload: Request payload
            timeout: Request timeout override

        Returns:
            Tuple of (response_data, error_type)
            error_type: "none", "rate_limit", "timeout", "other"

        Raises:
            RuntimeError: If the OpenAI-compatible API key is missing
        """
        configured_targets = self._available_endpoint_targets()
        targets = prioritize_openai_targets(
            configured_targets,
            scope=_OPENAI_FAILOVER_SCOPE,
        )
        if not targets:
            raise RuntimeError("OPENAI_API_KEY is missing")

        self._requests_total += 1
        timeout = timeout or self._timeout

        # Wait for rate limiter. A timeout means the provider budget is already
        # saturated, so do not send a request that will amplify 429/backoff.
        if not await rate_limiter.wait_for_token(timeout=30.0):
            raise RuntimeError("rate_limit_timeout")

        async with aiohttp.ClientSession(timeout=timeout, trust_env=_aiohttp_trust_env()) as session:
            total_targets = len(targets)
            last_error_type = "other"
            for idx, target in enumerate(targets):
                base_url = str(target.get("base_url") or "").rstrip("/")
                api_key = str(target.get("api_key") or "").strip()
                target_model = str(target.get("model") or "").strip()
                transport = target_transport(target)
                headers = build_target_headers({**dict(target), "api_key": api_key})
                target_timeout = timeout
                if _is_local_gemma_target(base_url, target_model):
                    target_timeout = _local_gemma_timeout(
                        getattr(timeout, "total", None),
                        getattr(timeout, "connect", None),
                    )
                request_payload = dict(payload)
                if target_model:
                    request_payload["model"] = target_model
                request_chat_payload = None
                if chat_fallback_payload is not None:
                    request_chat_payload = dict(chat_fallback_payload)
                    if target_model:
                        request_chat_payload["model"] = target_model
                try:
                    if transport == "anthropic":
                        if not request_chat_payload or not isinstance(request_chat_payload.get("messages"), list):
                            raise RuntimeError("news llm anthropic backup requires chat_fallback_payload messages")
                        request_anthropic_payload = build_anthropic_messages_payload(
                            model=target_model or str(request_chat_payload.get("model") or ""),
                            messages=request_chat_payload.get("messages") or [],
                            max_tokens=int(request_chat_payload.get("max_tokens") or 0) or None,
                            temperature=request_chat_payload.get("temperature"),
                        )
                        async with session.request(
                            method=method,
                            url=anthropic_messages_endpoint(base_url),
                            headers=headers,
                            json=request_anthropic_payload,
                            timeout=target_timeout,
                        ) as response:
                            if response.status == 429:
                                self._requests_rate_limited += 1
                                retry_after = None
                                retry_after_header = response.headers.get("Retry-After")
                                if retry_after_header:
                                    try:
                                        retry_after = int(retry_after_header)
                                    except ValueError:
                                        pass
                                error_text = await response.text()
                                logger.warning(f"news llm anthropic-style backup rate limited (429): {error_text[:200]}")
                                last_error_type = "rate_limit"
                                remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                if idx + 1 < total_targets:
                                    logger.warning(
                                        "async_glm_client news anthropic-style backup rate limited; "
                                        f"trying backup {idx + 2}/{total_targets}"
                                    )
                                    continue
                                rate_limiter.on_rate_limit(retry_after=retry_after)
                                return {}, "rate_limit"

                            if response.status >= 400:
                                error_text = await response.text()
                                self._requests_failed += 1
                                logger.warning(
                                    f"news llm anthropic-style backup HTTP {response.status}: {error_text[:300]}"
                                )
                                last_error_type = "timeout" if response.status in (408, 504) else "other"
                                if should_failover_openai_status(response.status):
                                    remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                if idx + 1 < total_targets and should_failover_openai_status(response.status):
                                    logger.warning(
                                        f"async_glm_client news anthropic-style backup HTTP {response.status}; "
                                        f"trying backup {idx + 2}/{total_targets}"
                                    )
                                    continue
                                return {}, last_error_type

                            data = await read_aiohttp_responses_json(response)
                            if not extract_response_text(data):
                                self._requests_failed += 1
                                last_error_type = "other"
                                remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                if idx + 1 < total_targets:
                                    logger.warning(
                                        "async_glm_client anthropic-style backup returned empty content; "
                                        f"trying backup {idx + 2}/{total_targets}"
                                    )
                                    continue
                                return {}, "other"
                        self._requests_success += 1
                        remember_openai_target_success(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                        rate_limiter.reset_backoff()
                        data["_cts_openai_target"] = {
                            "base_url": base_url,
                            "model": str(target.get("model") or "").strip(),
                            "index": target.get("index"),
                        }
                        return data, "none"

                    if request_chat_payload and (
                        _force_chat_completions(self._cfg)
                        or should_prefer_openai_target_chat_completions(
                            configured_targets,
                            base_url,
                            scope=_OPENAI_FAILOVER_SCOPE,
                        )
                    ):
                        chat_url = chat_completions_endpoint(base_url)
                        async with session.request(
                            method=method,
                            url=chat_url,
                            headers=headers,
                            json=request_chat_payload,
                            timeout=target_timeout,
                        ) as chat_response:
                            if chat_response.status == 429:
                                self._requests_rate_limited += 1
                                retry_after = None
                                retry_after_header = chat_response.headers.get("Retry-After")
                                if retry_after_header:
                                    try:
                                        retry_after = int(retry_after_header)
                                    except ValueError:
                                        pass
                                chat_error_text = await chat_response.text()
                                logger.warning(f"news llm chat/completions rate limited (429): {chat_error_text[:200]}")
                                last_error_type = "rate_limit"
                                remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                if idx + 1 < total_targets:
                                    logger.warning(
                                        "async_glm_client chat-preferred relay rate limited; "
                                        f"trying backup {idx + 2}/{total_targets}"
                                    )
                                    continue
                                rate_limiter.on_rate_limit(retry_after=retry_after)
                                return {}, "rate_limit"

                            if chat_response.status >= 400:
                                self._requests_failed += 1
                                chat_error_text = await chat_response.text()
                                logger.warning(
                                    f"news llm chat/completions HTTP {chat_response.status}: {chat_error_text[:300]}"
                                )
                                last_error_type = "timeout" if chat_response.status in (408, 504) else "other"
                                if should_failover_openai_status(chat_response.status):
                                    remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                if idx + 1 < total_targets and should_failover_openai_status(chat_response.status):
                                    logger.warning(
                                        "async_glm_client chat-preferred relay HTTP "
                                        f"{chat_response.status}; trying backup {idx + 2}/{total_targets}"
                                    )
                                    continue
                                return {}, last_error_type

                            data = await read_aiohttp_responses_json(chat_response)
                            if not extract_response_text(data):
                                self._requests_failed += 1
                                last_error_type = "other"
                                remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                if idx + 1 < total_targets:
                                    logger.warning(
                                        "async_glm_client chat-preferred relay returned empty content; "
                                        f"trying backup {idx + 2}/{total_targets}"
                                    )
                                    continue
                                return {}, "other"
                        self._requests_success += 1
                        remember_openai_target_chat_preference(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                        remember_openai_target_success(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                        rate_limiter.reset_backoff()
                        data["_cts_openai_target"] = {
                            "base_url": base_url,
                            "model": str(target.get("model") or "").strip(),
                            "index": target.get("index"),
                        }
                        return data, "none"

                    used_chat_fallback = False
                    async with session.request(
                        method=method,
                        url=responses_endpoint(base_url),
                        headers=headers,
                        json=request_payload,
                        timeout=target_timeout,
                    ) as response:
                        if response.status == 429:
                            self._requests_rate_limited += 1

                            retry_after = None
                            retry_after_header = response.headers.get("Retry-After")
                            if retry_after_header:
                                try:
                                    retry_after = int(retry_after_header)
                                except ValueError:
                                    pass

                            error_text = await response.text()
                            logger.warning(f"news llm rate limited (429): {error_text[:200]}")
                            last_error_type = "rate_limit"
                            remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                            if idx + 1 < total_targets:
                                logger.warning(
                                    f"async_glm_client news relay rate limited; trying backup {idx + 2}/{total_targets}"
                                )
                                continue
                            rate_limiter.on_rate_limit(retry_after=retry_after)
                            return {}, "rate_limit"

                        if response.status >= 400:
                            error_text = await response.text()
                            if request_chat_payload and responses_api_unavailable(response.status, error_text):
                                remember_openai_target_chat_preference(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                chat_url = chat_completions_endpoint(base_url)
                                logger.warning(
                                    "async_glm_client news relay does not support Responses API; "
                                    "retrying via chat/completions"
                                )
                                async with session.request(
                                    method=method,
                                    url=chat_url,
                                    headers=headers,
                                    json=request_chat_payload,
                                    timeout=target_timeout,
                                ) as chat_response:
                                    if chat_response.status == 429:
                                        self._requests_rate_limited += 1
                                        retry_after = None
                                        retry_after_header = chat_response.headers.get("Retry-After")
                                        if retry_after_header:
                                            try:
                                                retry_after = int(retry_after_header)
                                            except ValueError:
                                                pass
                                        chat_error_text = await chat_response.text()
                                        logger.warning(f"news llm chat/completions rate limited (429): {chat_error_text[:200]}")
                                        last_error_type = "rate_limit"
                                        remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                        if idx + 1 < total_targets:
                                            logger.warning(
                                                "async_glm_client news chat/completions rate limited; "
                                                f"trying backup {idx + 2}/{total_targets}"
                                            )
                                            continue
                                        rate_limiter.on_rate_limit(retry_after=retry_after)
                                        return {}, "rate_limit"

                                    if chat_response.status >= 400:
                                        self._requests_failed += 1
                                        chat_error_text = await chat_response.text()
                                        logger.warning(
                                            f"news llm chat/completions HTTP {chat_response.status}: {chat_error_text[:300]}"
                                        )
                                        last_error_type = "timeout" if chat_response.status in (408, 504) else "other"
                                        if should_failover_openai_status(chat_response.status):
                                            remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                        if idx + 1 < total_targets and should_failover_openai_status(chat_response.status):
                                            logger.warning(
                                                "async_glm_client news chat/completions HTTP "
                                                f"{chat_response.status}; trying backup {idx + 2}/{total_targets}"
                                            )
                                            continue
                                        return {}, last_error_type

                                    data = await read_aiohttp_responses_json(chat_response)
                                self._requests_success += 1
                                remember_openai_target_chat_preference(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                remember_openai_target_success(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                rate_limiter.reset_backoff()
                                data["_cts_openai_target"] = {
                                    "base_url": base_url,
                                    "model": str(target.get("model") or "").strip(),
                                    "index": target.get("index"),
                                }
                                return data, "none"

                            self._requests_failed += 1
                            logger.warning(f"news llm HTTP {response.status}: {error_text[:300]}")
                            last_error_type = "timeout" if response.status in (408, 504) else "other"
                            if should_failover_openai_status(response.status):
                                remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                            if idx + 1 < total_targets and should_failover_openai_status(response.status):
                                logger.warning(
                                    f"async_glm_client news relay HTTP {response.status}; "
                                    f"trying backup {idx + 2}/{total_targets}"
                                )
                                continue
                            return {}, last_error_type

                        data = await read_aiohttp_responses_json(response)
                        if request_chat_payload and not extract_response_text(data):
                            used_chat_fallback = True
                            chat_url = chat_completions_endpoint(base_url)
                            logger.warning(
                                "async_glm_client responses relay returned empty content; "
                                "retrying via chat/completions"
                            )
                            async with session.request(
                                method=method,
                                url=chat_url,
                                headers=headers,
                                json=request_chat_payload,
                                timeout=target_timeout,
                            ) as chat_response:
                                if chat_response.status == 429:
                                    self._requests_rate_limited += 1
                                    retry_after = None
                                    retry_after_header = chat_response.headers.get("Retry-After")
                                    if retry_after_header:
                                        try:
                                            retry_after = int(retry_after_header)
                                        except ValueError:
                                            pass
                                    chat_error_text = await chat_response.text()
                                    logger.warning(
                                        f"news llm chat/completions rate limited (429): {chat_error_text[:200]}"
                                    )
                                    last_error_type = "rate_limit"
                                    remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                    if idx + 1 < total_targets:
                                        logger.warning(
                                            "async_glm_client empty responses body then chat/completions rate limited; "
                                            f"trying backup {idx + 2}/{total_targets}"
                                        )
                                        continue
                                    rate_limiter.on_rate_limit(retry_after=retry_after)
                                    return {}, "rate_limit"

                                if chat_response.status >= 400:
                                    self._requests_failed += 1
                                    chat_error_text = await chat_response.text()
                                    logger.warning(
                                        f"news llm chat/completions HTTP {chat_response.status}: {chat_error_text[:300]}"
                                    )
                                    last_error_type = "timeout" if chat_response.status in (408, 504) else "other"
                                    if should_failover_openai_status(chat_response.status):
                                        remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                    if idx + 1 < total_targets and should_failover_openai_status(chat_response.status):
                                        logger.warning(
                                            "async_glm_client empty responses body then chat/completions HTTP "
                                            f"{chat_response.status}; trying backup {idx + 2}/{total_targets}"
                                        )
                                        continue
                                    return {}, last_error_type

                                data = await read_aiohttp_responses_json(chat_response)
                                if not extract_response_text(data):
                                    self._requests_failed += 1
                                    last_error_type = "other"
                                    remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                                    if idx + 1 < total_targets:
                                        logger.warning(
                                            "async_glm_client chat/completions also returned empty content; "
                                            f"trying backup {idx + 2}/{total_targets}"
                                        )
                                        continue
                                    return {}, "other"
                        if used_chat_fallback:
                            remember_openai_target_chat_preference(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                        else:
                            clear_openai_target_chat_preference(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                        self._requests_success += 1
                        remember_openai_target_success(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                        rate_limiter.reset_backoff()
                        data["_cts_openai_target"] = {
                            "base_url": base_url,
                            "model": str(target.get("model") or "").strip(),
                            "index": target.get("index"),
                        }
                        return data, "none"
                except asyncio.TimeoutError:
                    self._requests_failed += 1
                    logger.warning("news llm request timed out")
                    last_error_type = "timeout"
                    remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                    if idx + 1 < total_targets:
                        logger.warning(
                            f"async_glm_client news relay timeout; trying backup {idx + 2}/{total_targets}"
                        )
                        continue
                    return {}, "timeout"
                except aiohttp.ClientError as exc:
                    self._requests_failed += 1
                    logger.warning(f"news llm transport error: {exc!r}")
                    last_error_type = "other"
                    remember_openai_target_failure(configured_targets, base_url, scope=_OPENAI_FAILOVER_SCOPE)
                    if idx + 1 < total_targets:
                        logger.warning(
                            f"async_glm_client news relay transport failure; "
                            f"trying backup {idx + 2}/{total_targets}: {exc!r}"
                        )
                        continue
                    return {}, "other"
            return {}, last_error_type

    async def chat_completions(
        self,
        messages: List[Dict[str, str]],
        temperature: Optional[float] = None,
        top_p: float = 0.1,
        max_tokens: Optional[int] = None,
        timeout: Optional[int] = None,
    ) -> Tuple[Dict[str, Any], str]:
        """Call the OpenAI-compatible chat API asynchronously with rate limiting.

        Args:
            messages: List of message dicts with 'role' and 'content'
            temperature: Optional sampling temperature
            top_p: Nucleus sampling threshold
            max_tokens: Maximum tokens in response
            timeout: Request timeout in seconds (overrides default)

        Returns:
            Tuple of (response_data, error_type)
            error_type: "none", "rate_limit", "timeout", "other"

        Raises:
            RuntimeError: If API key is missing
        """
        payload = build_responses_payload(
            model=self._model,
            messages=messages,
            max_output_tokens=max_tokens,
            temperature=temperature,
            stream=False,
        )
        chat_payload = build_chat_completions_payload(
            model=self._model,
            messages=messages,
            max_tokens=max_tokens,
            temperature=temperature,
            response_format={"type": "json_object"},
            stream=False,
        )
        request_timeout = self._timeout if timeout is None else aiohttp.ClientTimeout(total=timeout)
        response, error_type = await self._request(
            "POST",
            responses_endpoint(self._base_url),
            payload,
            timeout=request_timeout,
            chat_fallback_payload=chat_payload,
        )
        if error_type != "none" or not isinstance(response, dict):
            return response, error_type
        target_meta = response.get("_cts_openai_target")
        coerced = coerce_responses_to_chat_completions(response)
        if target_meta and isinstance(coerced, dict):
            coerced["_cts_openai_target"] = target_meta
        return coerced, error_type

    async def chat_completions_stream(
        self,
        messages: List[Dict[str, str]],
        temperature: Optional[float] = None,
        top_p: float = 0.1,
        max_tokens: Optional[int] = None,
        timeout: Optional[int] = None,
    ) -> AsyncIterator[Dict[str, Any]]:
        """Call the news LLM with a streaming-like interface.

        Args:
            messages: List of message dicts with 'role' and 'content'
            temperature: Optional sampling temperature
            top_p: Nucleus sampling threshold
            max_tokens: Maximum tokens in response
            timeout: Request timeout in seconds (overrides default)

        Yields:
            Streaming response chunks from the API

        Raises:
            RuntimeError: If API call fails or times out
        """
        if not self._api_key:
            raise RuntimeError("OPENAI_API_KEY is missing")

        response, error_type = await self.chat_completions(
            messages,
            temperature=temperature,
            top_p=top_p,
            max_tokens=max_tokens,
            timeout=timeout,
        )
        if error_type != "none":
            raise RuntimeError(f"OpenAI-compatible request failed: {error_type}")
        text = extract_response_text(response)
        if not text:
            raise RuntimeError("OpenAI-compatible response missing content")
        yield {"choices": [{"delta": {"content": text}, "finish_reason": "stop"}]}

    def _build_prompt(
        self,
        batch: List[Dict[str, Any]],
        allowed_symbols: List[str],
        feedback: str = "",
    ) -> tuple[str, str]:
        """Build system and user prompts for event extraction.

        Args:
            batch: List of news items
            allowed_symbols: List of allowed trading symbols
            feedback: Feedback message for retry attempts

        Returns:
            Tuple of (system_prompt, user_prompt_json)
        """
        schema_hint = {
            "event_id": "string",
            "ts": "ISO8601",
            "symbol": "one of allowed symbols",
            "event_type": sorted(EVENT_TYPES),
            "sentiment": [-1, 0, 1],
            "impact_score": "float in [0,1]",
            "half_life_min": "int in [30,1440]",
            "evidence": {"title": "string", "url": "string", "source": "string", "matched_reason": "string"},
        }

        compact_news = []
        for idx, item in enumerate(batch, start=1):
            compact_news.append(
                {
                    "id": f"n{idx}",
                    "title": str(item.get("title") or "")[:300],
                    "content": str(item.get("content") or item.get("summary") or "")[:800],
                    "url": str(item.get("url") or ""),
                    "source": str(item.get("source") or "gdelt"),
                    "published_at": str(item.get("published_at") or item.get("published") or item.get("seendate") or ""),
                }
            )

        system_prompt = (
            "You are an event extractor for crypto market news. "
            "Return ONLY strict JSON. Never return explanations, markdown, or trading instructions."
        )

        user_prompt = {
            "task": "Extract market-moving events from the given news and return a JSON array only.",
            "strict_requirements": [
                "Output MUST be a JSON array.",
                "Each object MUST follow schema exactly.",
                "Do not include any keys outside schema.",
                "If no valid event, return [].",
            ],
            "schema": schema_hint,
            "allowed_symbols": allowed_symbols[:120],
            "news": compact_news,
        }

        if feedback:
            user_prompt["fix_feedback"] = feedback

        return system_prompt, json.dumps(user_prompt, ensure_ascii=False)

    def _hash_event_fallback(self, item: Dict[str, Any]) -> str:
        """Generate a fallback event ID hash."""
        evidence = item.get("evidence") if isinstance(item.get("evidence"), dict) else {}
        seed = (
            f"{item.get('symbol')}|{item.get('event_type')}|{item.get('ts')}|"
            f"{evidence.get('url', '')}|{evidence.get('title', '')}"
        )
        return hashlib.sha1(seed.encode("utf-8")).hexdigest()[:24]

    @staticmethod
    def _event_id_needs_fallback(value: Any) -> bool:
        text = str(value or "").strip()
        if not text:
            return True
        lowered = text.lower()
        if len(text) < 10:
            return True
        if _WEAK_EVENT_ID_RE.fullmatch(lowered):
            return True
        return False

    def _validate_events(self, payload: Any, mapper: SymbolMapper) -> List[Dict[str, Any]]:
        """Validate and normalize events from LLM response.

        Args:
            payload: Parsed JSON response from LLM
            mapper: Symbol mapper instance

        Returns:
            List of validated event dictionaries
        """
        if isinstance(payload, dict):
            if isinstance(payload.get("events"), list):
                payload = payload["events"]
            else:
                raise ValueError("LLM output must be a JSON array or {events:[...]}")

        if not isinstance(payload, list):
            raise ValueError("LLM output is not a JSON array")

        out: List[Dict[str, Any]] = []
        seen: set[str] = set()

        for raw in payload:
            if not isinstance(raw, dict):
                raise ValueError("array elements must be objects")

            item = dict(raw)
            symbol = mapper.normalize_symbol(item.get("symbol")) or str(item.get("symbol") or "").upper()
            if not symbol:
                raise ValueError(f"invalid symbol: {item.get('symbol')!r}")
            item["symbol"] = symbol

            event_type = str(item.get("event_type") or "other").strip().lower()
            item["event_type"] = event_type
            if event_type not in EVENT_TYPES:
                raise ValueError(f"invalid event_type: {event_type}")

            if self._event_id_needs_fallback(item.get("event_id")):
                item["event_id"] = self._hash_event_fallback(item)

            evidence = item.get("evidence")
            if not isinstance(evidence, dict):
                raise ValueError("evidence must be an object")
            item["evidence"] = {
                "title": str(evidence.get("title") or ""),
                "url": str(evidence.get("url") or ""),
                "source": str(evidence.get("source") or ""),
                "matched_reason": str(evidence.get("matched_reason") or "llm_event"),
            }

            validated = EventSchema.model_validate(item).model_dump(mode="json")
            validated["model_source"] = "llm"

            event_id = validated["event_id"]
            if event_id in seen:
                continue
            seen.add(event_id)
            out.append(validated)

        return out

    async def _call_extract_once(
        self,
        batch: List[Dict[str, Any]],
        mapper: SymbolMapper,
        feedback: str = "",
    ) -> Tuple[List[Dict[str, Any]], str]:
        """Make a single async call for event extraction.

        Args:
            batch: Batch of news items to extract events from
            mapper: Symbol mapper instance
            feedback: Feedback message for retry attempts

        Returns:
            Tuple of (events, error_type)
            error_type: "none", "rate_limit", "timeout", "other"
        """
        allowed_symbols = sorted(
            {mapper.normalize_symbol(k) for k in (self._cfg.get("symbols") or {}).keys()} - {""}
        )
        if not allowed_symbols:
            allowed_symbols = ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "DOGEUSDT"]

        system_prompt, user_prompt = self._build_prompt(batch, allowed_symbols, feedback)

        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ]

        response, error_type = await self.chat_completions(messages, top_p=0.1)

        if error_type != "none" or not isinstance(response, dict):
            return [], error_type

        choices = response.get("choices") if isinstance(response, dict) else None
        if not choices:
            return [], "other"

        message = choices[0].get("message") or {}
        content = _normalize_llm_content(message.get("content"))

        try:
            parsed = _extract_json_block(content)
            return self._validate_events(parsed, mapper), "none"
        except Exception:
            return [], "other"

    async def extract_events(
        self,
        news_batch: List[Dict[str, Any]],
        cfg: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List[Dict[str, Any]], bool, str]:
        """Extract events from a batch of news items asynchronously.

        Args:
            news_batch: List of news items with title, content, url, etc.
            cfg: Configuration dictionary (overrides instance config)

        Returns:
            Tuple of (events, llm_used, error_type)
            llm_used: Whether LLM was successfully used
            error_type: "none", "rate_limit", "timeout", "other"
        """
        if not news_batch:
            return [], False, "none"

        effective_cfg = cfg or self._cfg
        mapper = effective_cfg.get("_symbol_mapper") or SymbolMapper({"symbols": effective_cfg.get("symbols") or {}})

        llm_cfg = effective_cfg.get("llm") or {}
        batch_size = int(llm_cfg.get("batch_size") or 8)
        batch_size = max(1, min(20, batch_size))

        all_events: List[Dict[str, Any]] = []
        llm_used = False

        if not self._api_key:
            fallback_events = extract_events_rules(news_batch, effective_cfg)
            logger.warning("OPENAI_API_KEY is missing; fallback to rules")
            return fallback_events, False, "missing_key"

        async def _process_batch(batch: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], str]:
            """Process a single batch and return (events, error_type)."""
            try:
                events, error_type = await self._call_extract_once(batch, mapper, feedback="")
                if error_type == "none":
                    # LLM success (including empty events) should be authoritative.
                    # Rules are only used when LLM failed.
                    return list(events), "none"
                elif error_type in ("rate_limit", "timeout"):
                    # Transient error, return empty to trigger backoff
                    return [], error_type
                else:
                    # Other error, fallback to rules
                    return extract_events_rules(batch, effective_cfg), "other"
            except Exception as first_exc:
                try:
                    feedback = f"Validation or parsing error: {first_exc}"
                    events, error_type = await self._call_extract_once(batch, mapper, feedback=feedback)
                    if error_type == "none":
                        return list(events), "none"
                    return extract_events_rules(batch, effective_cfg), "other"
                except Exception as second_exc:
                    logger.warning(f"LLM extract failed after retry: {second_exc!r}")
                    return extract_events_rules(batch, effective_cfg), "other"

        last_error_type = "none"
        for i in range(0, len(news_batch), batch_size):
            batch = news_batch[i : i + batch_size]
            batch_events, error_type = await _process_batch(batch)
            all_events.extend(batch_events)
            if error_type == "rate_limit" or (error_type != "none" and last_error_type == "none"):
                last_error_type = error_type
            if error_type == "none":
                llm_used = True

        deduped: List[Dict[str, Any]] = []
        seen: set[str] = set()
        seen_semantic: set[str] = set()

        for event in all_events:
            event_id = str(event.get("event_id") or "")
            evidence = event.get("evidence") if isinstance(event.get("evidence"), dict) else {}
            title = str(evidence.get("title") or "").strip().lower()
            title = re.sub(r"\s+", " ", title)
            url = str(evidence.get("url") or "").strip().lower()
            anchor = title or url or "no_anchor"
            ts = str(event.get("ts") or "")
            bucket = ts[:19]  # second-level precision to avoid same-minute dedup
            seed = (
                f"{str(event.get('symbol') or '').upper()}|"
                f"{str(event.get('event_type') or '').lower()}|"
                f"{int(event.get('sentiment') or 0)}|"
                f"{bucket}|{anchor}"
            )
            semantic_key = hashlib.sha1(seed.encode("utf-8")).hexdigest()

            if not event_id or event_id in seen or semantic_key in seen_semantic:
                continue
            seen.add(event_id)
            seen_semantic.add(semantic_key)
            deduped.append(event)

        return deduped, llm_used, last_error_type

    async def extract_events_stream(
        self,
        news_stream: AsyncIterator[Dict[str, Any]],
        batch_size: int = 8,
    ) -> AsyncIterator[Dict[str, Any]]:
        """Extract events from a stream of news items.

        Args:
            news_stream: Async iterator of news items
            batch_size: Number of items to process per batch

        Yields:
            Extracted events one at a time
        """
        batch: List[Dict[str, Any]] = []

        async for item in news_stream:
            batch.append(item)
            if len(batch) >= batch_size:
                events, _, _ = await self.extract_events(batch)
                batch.clear()
                for event in events:
                    yield event

        if batch:
            events, _, _ = await self.extract_events(batch)
            for event in events:
                yield event

    async def _call_summarize_batch(
        self,
        titles: List[str],
        max_length: int = 60,
    ) -> List[Dict[str, Any]]:
        """Call the news LLM relay to summarize a batch of titles.

        Args:
            titles: List of titles to summarize
            max_length: Maximum length of each summary

        Returns:
            List of summary results with 'summary', 'sentiment', 'source' keys
        """
        compact = [{"idx": i, "title": str(t or "")[:300]} for i, t in enumerate(titles)]

        system_prompt = (
            "你是加密新闻标题处理助手。"
            "将每条标题翻译为简洁中文一行，并标注情绪。"
            "只返回严格 JSON。"
        )
        user_prompt = {
            "task": "逐条输出中文一行摘要和情绪",
            "output_schema": {
                "items": [
                    {"idx": 0, "summary": "中文摘要", "sentiment": "positive|negative|neutral"}
                ]
            },
            "max_summary_length": int(max_length),
            "titles": compact,
        }

        system_prompt = (
            "You summarize crypto news headlines."
            " For each title, return one concise Simplified Chinese summary and a sentiment label."
            " Return strict json only."
        )
        user_prompt = {
            "task": "Return one Simplified Chinese headline summary and sentiment for each title in strict json.",
            "output_schema": {
                "items": [
                    {"idx": 0, "summary": "中文摘要", "sentiment": "positive|negative|neutral"}
                ]
            },
            "max_summary_length": int(max_length),
            "titles": compact,
        }

        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": json.dumps(user_prompt, ensure_ascii=False)},
        ]

        try:
            response, error_type = await self.chat_completions(
                messages,
                top_p=0.8,
                timeout=self._summarize_timeout.total,
            )
            if error_type != "none" or not isinstance(response, dict):
                raise RuntimeError(f"summarize batch request failed: {error_type}")

            choices = response.get("choices") if isinstance(response, dict) else None
            if not choices:
                raise ValueError("LLM summarize batch missing choices")
            summary_source = _summary_source_with_model(
                self._summary_source,
                response,
                response.get("_cts_openai_target") if isinstance(response, dict) else None,
            )

            message = choices[0].get("message") or {}
            content = _normalize_llm_content(message.get("content")).strip()

            parsed = _extract_json_block(content)

            if isinstance(parsed, dict) and isinstance(parsed.get("items"), list):
                parsed_items = parsed.get("items")
            elif isinstance(parsed, list):
                parsed_items = parsed
            else:
                raise ValueError("invalid summarize batch output")

            out: List[Dict[str, Any]] = [_summarize_fallback(t, max_length) for t in titles]
            for item in parsed_items:
                if not isinstance(item, dict):
                    continue
                try:
                    idx = int(item.get("idx"))
                except Exception:
                    continue
                if idx < 0 or idx >= len(out):
                    continue
                summary = str(item.get("summary") or "").strip()
                if not summary:
                    continue
                sentiment = str(item.get("sentiment") or "neutral").strip().lower()
                if sentiment not in {"positive", "negative", "neutral"}:
                    sentiment = "neutral"
                if len(summary) > max_length + 10:
                    summary = summary[: max_length + 10]
                out[idx] = {"summary": summary, "sentiment": sentiment, "source": summary_source}
            return out

        except Exception as e:
            logger.warning(f"LLM summarize batch error: {e}")
            return [_summarize_fallback(t, max_length) for t in titles]

    async def summarize_stream(
        self,
        title: str,
        max_length: int = 60,
    ) -> AsyncIterator[Dict[str, str]]:
        """Summarize a single title with streaming response.

        Args:
            title: The title to summarize
            max_length: Maximum length of the summary

        Yields:
            Dict with 'delta' (incremental text), 'done' (bool), 'summary' (if done)

        Example:
            >>> async for chunk in client.summarize_stream(title):
            ...     print(chunk['delta'], end='')
        """
        system_prompt = (
            "你是一个加密货币新闻标题分析助手。"
            "请将新闻标题翻译成中文并精简为一行。"
            "同时判断该新闻对市场的影响：利好(positive)、利空(negative)或中性(neutral)。"
            f"请控制在{max_length}个字符以内。"
        )

        user_prompt = f"请分析这条加密货币新闻标题，翻译成中文并判断利好利空：\n\n{title}"

        messages = [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt},
        ]

        accumulated_content = ""

        try:
            async for chunk in self.chat_completions_stream(
                messages,
                timeout=self._summarize_timeout.total,
            ):
                choices = chunk.get("choices") if isinstance(chunk, dict) else None
                if not choices:
                    continue

                delta = choices[0].get("delta") or {}
                content = delta.get("content", "")

                if content:
                    accumulated_content += content
                    yield {"delta": content, "done": False}

                finish_reason = choices[0].get("finish_reason")
                if finish_reason:
                    yield {
                        "delta": "",
                        "done": True,
                        "summary": accumulated_content.strip()[:max_length + 10],
                    }
                    break

        except Exception as e:
            logger.warning(f"Stream summarize error for '{title[:50]}...': {e}")
            yield {"delta": "", "done": True, "summary": _fallback_cn_summary_text(title, max_length)}

    async def summarize_batch(
        self,
        titles: List[str],
        cfg: Optional[Dict[str, Any]] = None,
        max_length: int = 60,
    ) -> List[Dict[str, Any]]:
        """Summarize a batch of titles asynchronously.

        Args:
            titles: List of titles to summarize
            cfg: Configuration dictionary
            max_length: Maximum length of each summary

        Returns:
            List of dicts with summary and sentiment (same order as input)
        """
        if not titles:
            return []

        effective_cfg = cfg or self._cfg
        llm_cfg = effective_cfg.get("llm") or {}
        batch_size = int(llm_cfg.get("summarize_batch_size") or 20)
        batch_size = max(1, min(40, batch_size))
        max_llm_items = _summarize_item_cap(llm_cfg, len(titles))

        results: List[Optional[Dict[str, Any]]] = [None] * len(titles)
        uncached_idx: List[int] = []

        for idx, title in enumerate(titles):
            cached = self._summary_cache_get(title, max_length)
            if cached:
                results[idx] = cached
            else:
                uncached_idx.append(idx)

        llm_targets = uncached_idx[:max_llm_items]
        fallback_targets = uncached_idx[max_llm_items:]

        for idx in fallback_targets:
            fallback = _summarize_fallback(titles[idx], max_length)
            results[idx] = fallback
            self._summary_cache_set(titles[idx], max_length, fallback)

        for i in range(0, len(llm_targets), batch_size):
            chunk_idx = llm_targets[i : i + batch_size]
            chunk_titles = [titles[idx] for idx in chunk_idx]
            chunk_res = await self._call_summarize_batch(chunk_titles, max_length)
            for idx, res in zip(chunk_idx, chunk_res):
                results[idx] = res
                self._summary_cache_set(titles[idx], max_length, res)

        final: List[Dict[str, Any]] = []
        for idx, item in enumerate(results):
            if item is None:
                item = _summarize_fallback(titles[idx], max_length)
                self._summary_cache_set(titles[idx], max_length, item)
            final.append(item)

        return final

    def _summary_cache_key(self, title: str, max_length: int) -> str:
        """Generate cache key for summary results."""
        seed = f"{str(title or '').strip()}|{int(max_length)}"
        return hashlib.sha1(seed.encode("utf-8")).hexdigest()

    def _summary_cache_get(self, title: str, max_length: int) -> Optional[Dict[str, Any]]:
        """Get cached summary result."""
        return self._summary_cache.get(self._summary_cache_key(title, max_length))

    def _summary_cache_set(self, title: str, max_length: int, result: Dict[str, Any]) -> None:
        """Cache summary result."""
        if len(self._summary_cache) >= self._summary_cache_max:
            try:
                self._summary_cache.pop(next(iter(self._summary_cache)))
            except Exception:
                self._summary_cache.clear()
        self._summary_cache[self._summary_cache_key(title, max_length)] = {
            "summary": str(result.get("summary") or ""),
            "sentiment": str(result.get("sentiment") or "neutral"),
            "source": str(result.get("source") or "unknown"),
        }

    _summary_cache: Dict[str, Dict[str, Any]] = {}
    _summary_cache_max: int = 4000


async def extract_events_async_with_meta(
    news_items: List[Dict[str, Any]],
    cfg: Dict[str, Any],
) -> Tuple[List[Dict[str, Any]], bool, str]:
    """Convenience function to extract events using AsyncGLMClient with metadata.

    Args:
        news_items: List of news items to process
        cfg: Configuration dictionary

    Returns:
        Tuple of (events, llm_used, error_type)
        llm_used: Whether LLM was successfully used
        error_type: "none", "rate_limit", "timeout", "other"
    """
    client = AsyncGLMClient(cfg)
    return await client.extract_events(news_items, cfg)


async def summarize_batch_async(
    titles: List[str],
    cfg: Dict[str, Any],
    max_length: int = 60,
) -> List[Dict[str, Any]]:
    """Convenience function to summarize a batch of titles.

    Args:
        titles: List of titles to summarize
        cfg: Configuration dictionary
        max_length: Maximum length of each summary

    Returns:
        List of summary results
    """
    client = AsyncGLMClient(cfg)
    return await client.summarize_batch(titles, cfg, max_length)


AsyncNewsLLMClient = AsyncGLMClient
