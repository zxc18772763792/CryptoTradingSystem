"""Daily bars for the research universe."""

from __future__ import annotations

import asyncio
import gzip
import json
import math
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from core.research.quant_sources import atomic_bytes

PROJECT_ROOT = Path(__file__).resolve().parents[2]
STORE_DIR = PROJECT_ROOT / "data" / "research" / "coinglass_daily"
STATUS_PATH = STORE_DIR / "_status.json"
SEED_DIR = PROJECT_ROOT / "data" / "research" / "coinglass_positioning" / "raw"
UNIVERSE_PATH = PROJECT_ROOT / "data" / "research" / "universe" / "universe.json"
PERP_SYMBOLS_PATH = PROJECT_ROOT / "data" / "research" / "lsr_positioning" / "perp_symbols.json"
WIDE_UNIVERSE_PATH = PROJECT_ROOT / "data" / "research" / "coinglass_wide" / "universe.json"
WIDE_SEED_DIR = PROJECT_ROOT / "data" / "research" / "coinglass_wide" / "raw"
WIDE_COINS = False
KEEP_DAYS = 60
DAY_MS = 86_400_000
HOUR_MS = 3_600_000
START_AFTER = timedelta(minutes=15)  # after the 00:00 snapshot and the reversal formation
REQUEST_SPACING_SEC = 12.0
TIMEOUT_RETRIES, TIMEOUT_WAIT_SEC = 2, 10.0  # a timed-out request is asked again this many times
MAX_ATTEMPTS = 3  # passes a day: a coin still incomplete (error, or a bar Coinglass had not published yet) is asked again
RETRY_UNTIL = timedelta(hours=10)
RETRY_GAP = timedelta(minutes=20)
EXCHANGES = "Binance,OKX,Bybit"
# The relay indexes these USD flow series by the actual contract base. Its
# Binance catalog identifies 1000XECUSDT as base_asset=1000XEC; asking XEC
# returns an empty history. OI/funding retain their existing XEC coin key.
# Do not generalize this to other 1000x contracts: their provider grouping differs.
FLOW_SYMBOL_ALIASES = {("XEC", "1000XECUSDT"): "1000XEC"}
# dataset -> (path, keyed by base or by Binance pair, fields kept)
DATASETS: Dict[str, Tuple[str, str, Tuple[str, ...]]] = {
    "oi": ("/api/futures/open-interest/aggregated-history", "base", ("close",)),
    "funding": ("/api/futures/funding-rate/oi-weight-history", "base", ("close",)),
    "liquidation": ("/api/futures/liquidation/aggregated-history", "base",
                    ("aggregated_long_liquidation_usd", "aggregated_short_liquidation_usd")),
    "taker": ("/api/futures/aggregated-taker-buy-sell-volume/history", "base",
              ("aggregated_buy_volume_usd", "aggregated_sell_volume_usd")),
    "global_ratio": ("/api/futures/global-long-short-account-ratio/history", "pair",
                     ("global_account_long_percent", "global_account_short_percent", "global_account_long_short_ratio")),
    "top_ratio": ("/api/futures/top-long-short-position-ratio/history", "pair",
                  ("top_position_long_percent", "top_position_short_percent", "top_position_long_short_ratio")),
}
SNAPSHOT_AT_STAMP = {"global_ratio", "top_ratio"}

_task: "Optional[asyncio.Task[Any]]" = None


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def last_closed_day(now: datetime) -> datetime:
    """Day D whose daily bar has closed: yesterday (UTC)."""
    return now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)


def needed_stamp(dataset: str, day: datetime) -> int:
    """The newest stamp a dataset needs for day D: D itself, or D+1 00:00 for a snapshot series."""
    return _ms(day + timedelta(days=1)) if dataset in SNAPSHOT_AT_STAMP else _ms(day)


def universe() -> List[Tuple[str, str]]:
    """(base, Binance perp) of the research universe."""
    bases = json.loads(UNIVERSE_PATH.read_text(encoding="utf-8"))["bases"]
    perps = json.loads(PERP_SYMBOLS_PATH.read_text(encoding="utf-8"))
    return [(b, perps[b]) for b in bases if perps.get(b)]


def held_out() -> List[Tuple[str, str]]:
    """(coin, Binance perp) of the wide study's held-out coins; none when that universe is absent."""
    if not WIDE_UNIVERSE_PATH.exists():
        return []
    return sorted(json.loads(WIDE_UNIVERSE_PATH.read_text(encoding="utf-8"))["held_out"].items())


def wide_universe() -> List[Tuple[str, str]]:
    """The research universe, then the held-out coins: the wide composite's coins."""
    known = universe()
    seen = {perp for _, perp in known}
    return known + [(coin, perp) for coin, perp in held_out() if perp not in seen]


def update_universe() -> List[Tuple[str, str]]:
    """The coins the daily update keeps current, the research universe first."""
    from core.research import coinglass_monthly_universe as monthly
    known = wide_universe() if WIDE_COINS else universe()
    seen = {perp for _, perp in known}
    return known + [(base, perp) for base, perp in monthly.members() if perp not in seen]


def coin_path(perp: str, root: Optional[Path] = None) -> Path:
    return (root or STORE_DIR) / f"{perp}.json"


def load_coin(perp: str, root: Optional[Path] = None) -> Dict[str, Any]:
    path = coin_path(perp, root)
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _write_json(path: Path, value: Dict[str, Any], *, indent: Optional[int] = None) -> None:
    raw = json.dumps(value, ensure_ascii=False, indent=indent).encode("utf-8")
    for attempt in range(6):
        try:
            atomic_bytes(path, raw)
            return
        except PermissionError:
            # Windows can deny replacement while a tracker is reading the old file.
            if attempt == 5:
                raise
            time.sleep(0.02 * 2 ** attempt)


def save_coin(perp: str, coin: Dict[str, Any], root: Optional[Path] = None) -> None:
    _write_json(coin_path(perp, root), coin)


def _keep(rows: List[Dict[str, Any]], fields: Tuple[str, ...]) -> List[Dict[str, Any]]:
    return [{"time": int(r["time"]), **{f: r.get(f) for f in fields}} for r in rows if r.get("time") is not None]


def merge(coin: Dict[str, Any], dataset: str, rows: List[Dict[str, Any]], newest_ms: int) -> None:
    """Add rows by stamp (newer answers win) and keep the last KEEP_DAYS days."""
    by_time = {int(r["time"]): r for r in coin.get(dataset) or []}
    by_time.update({int(r["time"]): r for r in _keep(rows, DATASETS[dataset][2])})
    floor = newest_ms - KEEP_DAYS * DAY_MS
    coin[dataset] = [by_time[t] for t in sorted(by_time) if floor <= t <= newest_ms]


def seed(root: Optional[Path] = None, seed_dir: Optional[Path] = None) -> int:
    """Start each coin from its study's download, once (the held-out coins from the wide study's)."""
    seeded = 0
    sources = [(universe(), seed_dir or SEED_DIR)]
    if WIDE_COINS and seed_dir is None:
        sources.append((held_out(), WIDE_SEED_DIR))
    for coins, directory in sources:
        for base, perp in coins:
            if coin_path(perp, root).exists() or not (directory / f"{perp}.json").exists():
                continue
            raw = json.loads((directory / f"{perp}.json").read_text(encoding="utf-8"))
            coin: Dict[str, Any] = {"base": raw.get("base") or base, "perp": perp}
            for dataset in DATASETS:
                rows = raw.get(dataset) or []
                if rows:
                    merge(coin, dataset, rows, max(int(r["time"]) for r in rows))
            save_coin(perp, coin, root)
            seeded += 1
    return seeded


def missing(coin: Dict[str, Any], dataset: str, day: datetime) -> bool:
    rows = coin.get(dataset) or []
    return not rows or int(rows[-1]["time"]) < needed_stamp(dataset, day)


def valid_history_row(dataset: str, row: Dict[str, Any]) -> bool:
    def number(key):
        try:
            value = float(row[key])
            return value if math.isfinite(value) else None
        except (KeyError, TypeError, ValueError):
            return None
    if dataset in {"oi", "funding"}:
        value = number("close")
        return value is not None and (dataset == "funding" or value > 0)
    if dataset in SNAPSHOT_AT_STAMP:
        prefix = "global_account" if dataset == "global_ratio" else "top_position"
        long, short = number(prefix + "_long_percent"), number(prefix + "_short_percent")
        ratio = number(prefix + "_long_short_ratio")
        return (long is not None and short is not None and long > 0 and short > 0) or (ratio is not None and ratio > 0)
    return all(number(field) is not None and number(field) >= 0 for field in DATASETS[dataset][2])


def history_gaps(coin: Dict[str, Any], dataset: str, day: datetime) -> List[int]:
    """All absent or invalid daily observations in the retained 60-day window.

    Independent of the frozen tracker's latest-day availability predicate.
    A current last timestamp alone does not prove a complete signal history.
    """
    end = needed_stamp(dataset, day)
    valid = {int(r["time"]) for r in coin.get(dataset) or []
             if r.get("time") is not None and valid_history_row(dataset, r)}
    return [t for t in range(end - (KEEP_DAYS - 1) * DAY_MS, end + 1, DAY_MS) if t not in valid]


def seed_history(coin: Dict[str, Any], base: str, perp: str, day: datetime) -> bool:
    """Reuse exact-compatible local study/archive bars before any new request."""
    sources = [SEED_DIR / f"{perp}.json", WIDE_SEED_DIR / f"{perp}.json",
               PROJECT_ROOT / "data/research/coinglass_history/raw" / f"{perp}.json.gz"]
    changed = False
    for path in sources:
        if not path.exists():
            continue
        opener = gzip.open if path.suffix == ".gz" else open
        try:
            with opener(path, "rt", encoding="utf-8") as stream:
                raw = json.load(stream)
        except (OSError, ValueError) as exc:
            logger.warning(f"coinglass daily store: cannot seed {perp} from {path.name}: {type(exc).__name__}")
            continue
        name = raw.get("coin") or raw.get("base")
        if name and name != base:
            continue
        datasets = raw.get("datasets", raw)
        for dataset in DATASETS:
            gaps = set(history_gaps(coin, dataset, day))
            key = "top_position" if dataset == "top_ratio" and "top_position" in datasets else dataset
            rows = [r for r in datasets.get(key, []) if r.get("time") is not None
                    and int(r["time"]) in gaps and valid_history_row(dataset, r)]
            if rows:
                merge(coin, dataset, rows, needed_stamp(dataset, day))
                changed = True
    return changed


def requests_for(coin: Dict[str, Any], base: str, perp: str, dataset: str, day: datetime) -> List[Tuple[str, Dict[str, Any]]]:
    """What to ask for one coin and dataset: closed daily bars after the last stored one, plus
    (snapshot series) the hourly bar stamped D+1 00:00."""
    path, keyed, _ = DATASETS[dataset]
    params: Dict[str, Any] = {"symbol": base} if keyed == "base" else {"symbol": perp, "exchange": "Binance"}
    if dataset in {"liquidation", "taker"}:
        params["exchange_list"] = EXCHANGES
        params["symbol"] = FLOW_SYMBOL_ALIASES.get((base, perp), base)
    rows = coin.get(dataset) or []
    last = int(rows[-1]["time"]) if rows else _ms(day) - (KEEP_DAYS + 1) * DAY_MS  # empty: the whole window
    gaps = history_gaps(coin, dataset, day)
    if gaps:
        last = min(last, gaps[0] - 1)
    out: List[Tuple[str, Dict[str, Any]]] = []
    if last < _ms(day):  # closed daily bars up to D
        out.append((path, {**params, "interval": "1d", "start_time": last + 1, "end_time": _ms(day) + DAY_MS - 1,
                           "limit": KEEP_DAYS + 5}))
    if dataset in SNAPSHOT_AT_STAMP and needed_stamp(dataset, day) in gaps:
        stamp = needed_stamp(dataset, day)
        out.append((path, {**params, "interval": "1h", "start_time": stamp, "end_time": stamp + HOUR_MS - 1, "limit": 2}))
    return out


async def _ask(client, path: str, params: Dict[str, Any], last_call: List[float]) -> Optional[List[Dict[str, Any]]]:
    """One paced request through the shared budget ledger; None when the relay refuses it for good."""
    from core.data.coinglass_client import CoinglassBudgetExceeded, CoinglassError

    slow = 0
    for _ in range(10):
        wait = REQUEST_SPACING_SEC - (time.monotonic() - last_call[0])
        if wait > 0:
            await asyncio.sleep(wait)
        last_call[0] = time.monotonic()
        try:
            resp = await client.request_json(path, params=params)
        except CoinglassBudgetExceeded:
            await asyncio.sleep(15)
            continue
        except CoinglassError as exc:
            if "429" in str(exc):
                await asyncio.sleep(75)
                continue
            raise
        except (asyncio.TimeoutError, OSError) as exc:  # the relay is slow now and then (10/11: ~1 in 6)
            slow += 1
            if slow > TIMEOUT_RETRIES:
                raise
            logger.debug(f"coinglass daily store: {path} {params.get('symbol')} slow ({type(exc).__name__}), asking again")
            await asyncio.sleep(TIMEOUT_WAIT_SEC)
            continue
        payload = resp.get("payload") if isinstance(resp, dict) else None
        if isinstance(payload, dict) and str(payload.get("code")) not in {"0", "None"}:
            logger.debug(f"coinglass daily store: {path} {params.get('symbol')} refused: {payload.get('msg')}")
            return None
        data = payload.get("data") if isinstance(payload, dict) else None
        return [r for r in data if isinstance(r, dict)] if isinstance(data, list) else []
    raise RuntimeError("coinglass budget never freed")


def load_status(path: Optional[Path] = None) -> Dict[str, Any]:
    path = path or STATUS_PATH
    try:
        status = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    if not isinstance(status, dict):
        raise ValueError("invalid CoinGlass progress checkpoint")
    return status


def _load_resume_status(path: Optional[Path] = None) -> Dict[str, Any]:
    try:
        return load_status(path)
    except ValueError:
        # Older versions wrote this progress file in place. Saved bars can
        # still determine which inputs need to be fetched after interruption.
        logger.warning("coinglass daily store: unreadable progress; resuming from saved bars")
        return {}


def read_display_status() -> Optional[Dict[str, Any]]:
    """Progress is optional for the ledger view, including during a concurrent status write."""
    try:
        return load_status()
    except (OSError, ValueError):
        return None


def collection_progress(status: Optional[Dict[str, Any]], now: Optional[datetime] = None) -> Dict[str, Any]:
    now = (now or _now()).astimezone(timezone.utc)
    day = last_closed_day(now)
    context = f"CoinGlass 共享日线 {day:%Y-%m-%d}（UTC）"
    closed_at = day + timedelta(days=1)
    if status is None:
        return {"label": "日线进度暂不可读", "warning": True, "detail": context}
    if status.get("day") != f"{day:%Y-%m-%d}":
        return {"label": "日线待启动", "warning": now >= closed_at + START_AFTER, "detail": context}

    refused = len(status.get("refused") or [])
    errors = status.get("errors") or []
    detail = (f"{context} · 第 {status.get('attempt', 1)} 轮 · 已返回 {status.get('requests', 0)} 次请求"
              f" · 上游拒绝 {refused} 次 · 请求异常 {len(errors)} 次")
    complete, total = status.get("complete_coins"), status.get("universe_coins")
    if complete is not None and total is not None:
        detail += f" · 当日数据齐全 {complete}/{total} 个合约"
    legacy_auth_failure = not status.get("requests") and errors and all("http_401:" in str(err) for err in errors)
    if status.get("auth_retry_at") or legacy_auth_failure:
        return {"label": "日线采集受阻 · CoinGlass 鉴权失败", "warning": True,
                "detail": f"{detail} · 中转站拒绝了配置的 API 密钥"}
    if status.get("completed_at"):
        if total and complete is not None and complete >= total:
            return {"label": "日线已采齐", "warning": False, "detail": detail}
        if status.get("final") or now >= closed_at + RETRY_UNTIL:
            return {"label": "日线采集结束 · 数据未齐", "warning": True, "detail": detail}
        return {"label": "日线待补采", "warning": True, "detail": detail}
    if status.get("final"):
        return {"label": "日线采集结束 · 数据未齐", "warning": True, "detail": detail}
    if _task is None or _task.done():
        return {"label": "日线采集待恢复", "warning": True, "detail": detail}
    return {"label": "日线采集中 · 有失败" if refused or errors else "日线采集中",
            "warning": bool(refused or errors), "detail": detail}


def save_status(status: Dict[str, Any], path: Optional[Path] = None) -> None:
    _write_json(path or STATUS_PATH, status, indent=1)


async def update(day: datetime, *, client=None, root: Optional[Path] = None, status_path: Optional[Path] = None) -> Dict[str, Any]:
    """Bring every coin up to day D. Resumable: each coin is saved as soon as it is done."""
    from core.data.coinglass_client import CoinglassAuthenticationError, CoinglassClient

    # Coin files are read and written once per coin, and each can take seconds on the data drive:
    # that runs in threads so it does not hold the event loop. Only this coroutine touches the data.
    previous = await asyncio.to_thread(_load_resume_status, status_path)
    attempt = 1
    if previous.get("day") == f"{day:%Y-%m-%d}":
        # Reserve the next attempt for a completed pass, including across process restarts.
        completed_pass = bool(previous.get("completed_at")) and not previous.get("auth_retry_at")
        attempt = max(1, int(previous.get("attempt") or 0) + completed_pass)
    status = {"day": f"{day:%Y-%m-%d}", "attempt": attempt, "started_at": _now().isoformat(), "requests": 0,
              "refused": [], "errors": []}
    await asyncio.to_thread(save_status, status, status_path)
    last_call = [0.0]
    # Freeze this pass's work list even if a monthly snapshot arrives mid-pass.
    coins = await asyncio.to_thread(update_universe)
    status["universe_symbols"] = [perp for _, perp in coins]

    async def run(cg) -> Optional[CoinglassAuthenticationError]:
        for base, perp in coins:
            previous_progress = (status["requests"], len(status["errors"]))
            coin = await asyncio.to_thread(load_coin, perp, root) or {"base": base, "perp": perp}
            changed = False
            if any(history_gaps(coin, d, day) for d in DATASETS):
                changed = await asyncio.to_thread(seed_history, coin, base, perp, day)
            for dataset in DATASETS:
                if not history_gaps(coin, dataset, day):
                    continue
                for path, params in requests_for(coin, coin.get("base") or base, perp, dataset, day):
                    try:
                        rows = await _ask(cg, path, params, last_call)
                    except CoinglassAuthenticationError as exc:
                        if changed:
                            await asyncio.to_thread(save_coin, perp, coin, root)
                        status["errors"].append(f"{perp} {dataset}: {exc}")
                        return exc
                    except Exception as exc:  # noqa: BLE001 - one coin never stops the others
                        status["errors"].append(f"{perp} {dataset}: {type(exc).__name__}: {str(exc)[:80]}")
                        continue
                    status["requests"] += 1
                    if rows is None:
                        status["refused"].append(f"{perp} {dataset}")
                        continue
                    merge(coin, dataset, rows, needed_stamp(dataset, day))
                    changed = True
            if changed:
                await asyncio.to_thread(save_coin, perp, coin, root)
            if previous_progress != (status["requests"], len(status["errors"])):
                await asyncio.to_thread(save_status, status, status_path)
        return None

    def coin_counts() -> Tuple[int, int]:
        complete_coins = history_complete = 0
        for _, perp in coins:
            coin = load_coin(perp, root)
            complete_coins += complete(coin, day)
            history_complete += not any(history_gaps(coin, d, day) for d in DATASETS)
        return complete_coins, history_complete

    if client is None:
        async with CoinglassClient() as own:
            auth_failure = await run(own)
    else:
        auth_failure = await run(client)
    if auth_failure is not None:
        status["auth_retry_at"] = auth_failure.retry_at.isoformat()
    status["completed_at"] = _now().isoformat()
    status["complete_coins"], status["history_complete_coins"] = await asyncio.to_thread(coin_counts)
    status["universe_coins"] = len(coins)
    # final: nothing more will be asked today, so the trackers can stop waiting
    status["final"] = (status["complete_coins"] >= status["universe_coins"]
                       or (auth_failure is None and attempt >= MAX_ATTEMPTS)
                       or _now() >= day + timedelta(days=1) + RETRY_UNTIL)
    await asyncio.to_thread(save_status, status, status_path)
    logger.info(f"coinglass daily store: day {status['day']} {status['complete_coins']} coins complete, "
                f"{status['requests']} requests, {len(status['refused'])} refused, {len(status['errors'])} errors")
    return status


def complete(coin: Dict[str, Any], day: datetime) -> bool:
    return bool(coin) and not any(missing(coin, dataset, day) for dataset in DATASETS)


def ensure_current(now: Optional[datetime] = None) -> Dict[str, Any]:
    """Called by the research runner every pass: start today's update in the background if due.
    Returns at once; the update itself paces its requests over a couple of hours."""
    global _task
    now = now or _now()
    day = last_closed_day(now)
    status = _load_resume_status()
    if _task is not None and not _task.done():
        return {"status": "updating", **{k: status.get(k) for k in ("day", "requests", "started_at")}}
    same_day = status.get("day") == f"{day:%Y-%m-%d}"
    if now >= day + timedelta(days=1) + RETRY_UNTIL:
        if not same_day:
            return {"status": "window_closed", "day": f"{day:%Y-%m-%d}"}
        if not status.get("final"):
            status["final"] = True
            save_status(status)
        return {"status": "current", **{k: status.get(k) for k in ("day", "complete_coins", "completed_at")}}
    auth_retry_at = status.get("auth_retry_at") if same_day else None
    if auth_retry_at and now < datetime.fromisoformat(auth_retry_at):
        return {"status": "auth_blocked", "day": status["day"], "retry_at": auth_retry_at}
    if same_day and status.get("completed_at"):
        desired = [perp for _, perp in update_universe()]
        changed = (status["universe_symbols"] != desired if "universe_symbols" in status
                   else status.get("universe_coins", len(desired)) != len(desired))
        if status.get("final") and not changed:
            return {"status": "current", **{k: status.get(k) for k in ("day", "complete_coins", "completed_at")}}
        if not changed and not auth_retry_at and now - datetime.fromisoformat(status["completed_at"]) < RETRY_GAP:
            return {"status": "waiting_retry", **{k: status.get(k) for k in ("day", "complete_coins", "completed_at")}}
    if now - (day + timedelta(days=1)) < START_AFTER:
        return {"status": "waiting", "day": f"{day:%Y-%m-%d}"}
    from core.data.coinglass_client import coinglass_enabled

    if not coinglass_enabled():
        return {"status": "disabled"}
    seeded = seed()
    _task = asyncio.get_running_loop().create_task(update(day))
    _task.add_done_callback(_log_failure)
    return {"status": "started", "day": f"{day:%Y-%m-%d}", "seeded": seeded}


def _log_failure(task: "asyncio.Task[Any]") -> None:
    if not task.cancelled() and task.exception() is not None:
        logger.warning(f"coinglass daily store update failed: {task.exception()}")
