"""Strategy manager: registration, runtime orchestration, and signal dispatch."""
import asyncio
import contextlib
import inspect
import re
import statistics
import time
from dataclasses import dataclass, field
from decimal import Decimal
from datetime import datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple, Type

import httpx
import pandas as pd
from loguru import logger

from core.observability.execution_latency import Span, timed
from config.settings import settings
from core.data.data_storage import data_storage
from core.data.kline_venue import (
    connector_market_type, exchange_market_type, market_data_store, venue_matches_store,
)
from core.exchanges.base_exchange import Kline
from core.exchanges.exchange_manager import exchange_manager
from core.strategies.strategy_base import Signal, SignalType, StrategyBase
from core.utils.shared_ssl import get_shared_ssl_context

_SUB_MINUTE_TIMEFRAMES = {"1s", "5s", "10s", "30s"}
_RESAMPLE_RULES = {
    "1s": "1s",
    "5s": "5s",
    "10s": "10s",
    "30s": "30s",
    "1m": "1min",
    "5m": "5min",
    "15m": "15min",
    "30m": "30min",
    "1h": "1h",
    "4h": "4h",
    "1d": "1d",
    "1w": "1W",
    "1M": "1MS",
}


@dataclass
class StrategyConfig:
    name: str
    strategy_class: Type[StrategyBase]
    params: Dict[str, Any]
    symbols: List[str]
    timeframe: str
    enabled: bool = True
    exchange: str = "gate"
    allocation: float = settings.DEFAULT_STRATEGY_ALLOCATION
    runtime_limit_minutes: Optional[int] = None
    # When True, hitting the runtime_limit extends the deadline by
    # runtime_limit_minutes instead of stopping the strategy and closing
    # positions — useful for evergreen live strategies where the limit is a
    # health check, not a lifecycle gate.
    auto_renew_on_runtime_limit: bool = False
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass
class _FeedLoad:
    task: asyncio.Task
    waiters: int = 0


@dataclass
class StrategyRuntimeStats:
    run_count: int = 0
    signal_count: int = 0
    error_count: int = 0
    last_run_at: Optional[datetime] = None
    last_signal_at: Optional[datetime] = None
    last_error_at: Optional[datetime] = None
    last_error: Optional[str] = None
    avg_cycle_ms: float = 0.0
    total_cycle_ms: float = 0.0


_SIGNAL_CONFLICT_WINDOW_SECONDS = 60
# 12s timeout + 90s backoff produced "signal feels stuck" episodes: when
# exchange traffic spikes for any reason (concurrent REST elsewhere), one slow
# fetch took strategies offline for 90s. Tighten the timeout so we fail-fast,
# and shrink the backoff so we recover within a couple of bars on a 1m feed.
_MARKET_DATA_FETCH_TIMEOUT_SEC = 8.0
_DEFAULT_LIVE_FETCH_BACKOFF_SEC = 30.0
# Canonical fetch size so strategies sharing a feed reuse one cached pull
# instead of each issuing its own get_klines (which overflows the shared ccxt
# rate-limit queue: "throttle queue is over maxCapacity").
_CANONICAL_KLINE_LIMIT = 500
_STRATEGY_CYCLE_TIMEOUT_SEC = 45.0
_SIGNAL_NOTIFY_CALLBACK_TIMEOUT_SEC = 2.0
# Public fallbacks follow the strategy's market type. Perpetual bars stay
# in memory and never enter spot storage.
_BINANCE_PUBLIC_KLINE_URL = "https://fapi.binance.com/fapi/v1/klines"
_BINANCE_PUBLIC_SPOT_KLINE_URL = "https://api.binance.com/api/v3/klines"
_BINANCE_PUBLIC_KLINE_INTERVALS = {
    "1m",
    "3m",
    "5m",
    "15m",
    "30m",
    "1h",
    "2h",
    "4h",
    "6h",
    "8h",
    "12h",
    "1d",
    "3d",
    "1w",
    "1M",
}


class StrategyManager:
    def __init__(self):
        self._strategies: Dict[str, StrategyBase] = {}
        self._configs: Dict[str, StrategyConfig] = {}
        self._signal_callbacks: List[Callable[[Signal], Any]] = []
        self._running: bool = False
        self._strategy_tasks: Dict[str, asyncio.Task] = {}
        self._last_run_at: Dict[str, datetime] = {}
        self._stats: Dict[str, StrategyRuntimeStats] = {}
        self._running_since: Dict[str, datetime] = {}
        self._runtime_deadlines: Dict[str, datetime] = {}
        # (account_id, symbol, exchange) -> most recent Signal, used for
        # per-account conflict detection (preserves strategy isolation while
        # still preventing back-to-back hedges within a shared account).
        self._recent_signal_by_symbol: Dict[Tuple[str, str, str], Signal] = {}
        # Cumulative count of signals suppressed by cross-strategy conflict
        # detection, so the loss can be confirmed without log scraping.
        self._conflict_dropped_count: int = 0
        self._conflict_replaced_count: int = 0
        # (exchange, symbol, timeframe) -> monotonic deadline until which live
        # kline fetch is skipped after a timeout/failure, so a slow endpoint
        # does not block every strategy cycle for the full fetch timeout.
        self._live_fetch_backoff_until: Dict[Tuple[str, str, str], float] = {}
        self._live_fetch_failure_count: Dict[Tuple[str, str, str], int] = {}
        self._live_fetch_timeout_sec: float = max(
            1.0, float(getattr(settings, "LIVE_KLINE_FETCH_TIMEOUT_SEC", _MARKET_DATA_FETCH_TIMEOUT_SEC) or _MARKET_DATA_FETCH_TIMEOUT_SEC)
        )
        self._live_fetch_backoff_sec: float = max(
            5.0,
            float(
                getattr(settings, "LIVE_KLINE_FETCH_BACKOFF_SEC", _DEFAULT_LIVE_FETCH_BACKOFF_SEC)
                or _DEFAULT_LIVE_FETCH_BACKOFF_SEC
            ),
        )
        self._live_fetch_backoff_max_sec: float = max(
            self._live_fetch_backoff_sec,
            float(getattr(settings, "LIVE_KLINE_FETCH_MAX_BACKOFF_SEC", 120.0) or 120.0),
        )
        # Shared market data cache: (exchange, symbol, timeframe, limit) -> (df, timestamp)
        # TTL is dynamic per timeframe to keep sub-minute strategies responsive while
        # still avoiding redundant loads when multiple strategies share the same feed.
        # (exchange, symbol, timeframe) -> (df, monotonic_ts, row_count)
        self._market_data_cache: Dict[Tuple, Tuple[pd.DataFrame, float, int]] = {}
        self._feed_loads: Dict[Tuple, _FeedLoad] = {}
        self._market_data_cache_max_ttl: float = 30.0
        # Strategy runtime should behave like an event-driven backtest: process each
        # completed bar once instead of re-running on the same forming candle.
        self._last_processed_bar_at: Dict[Tuple[str, str, str], pd.Timestamp] = {}
        # Keep the last auto/manual stop close summary so API/script callers can
        # report what happened without re-triggering another close attempt.
        self._last_stop_close_summary: Dict[str, Dict[str, Any]] = {}

    @staticmethod
    def _normalize_runtime_mode(value: Any, default: str = "paper") -> str:
        text = str(value or default).strip().lower()
        return "live" if text == "live" else "paper"

    def _resolve_strategy_runtime_mode(
        self,
        name: str,
        params: Optional[Dict[str, Any]] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> str:
        from core.trading.account_manager import account_manager

        resolved_params = dict(params or {})
        resolved_metadata = dict(metadata or {})
        account_id = str(
            resolved_params.get("account_id")
            or self._default_strategy_account_id(name)
        ).strip()
        # For a REGISTERED instance the live object's runtime_mode is the source
        # of truth and must win over any stored params/metadata copies. The
        # split-brain this guards against actually happened: a crash left
        # cfg.metadata.runtime_mode stale ("paper") while the object/params said
        # "live", and because this resolver was metadata-first while
        # get_strategy_runtime_mode is object-first, starting the strategy
        # silently re-provisioned its LIVE isolated account as paper.
        registered = self._strategies.get(name)
        candidates = [
            getattr(registered, "runtime_mode", None) if registered is not None else None,
            resolved_metadata.get("runtime_mode"),
            resolved_params.get("runtime_mode"),
            resolved_params.get("trading_mode"),
            resolved_params.get("mode"),
        ]
        existing = account_manager.get_account(account_id) if account_id else None
        if existing:
            candidates.append(existing.get("mode"))
        main_account = account_manager.get_account("main") or {}
        candidates.append(main_account.get("mode"))
        candidates.append(getattr(settings, "TRADING_MODE", "paper"))
        for candidate in candidates:
            text = str(candidate or "").strip().lower()
            if text in {"paper", "live"}:
                return text
        return "paper"

    def _ensure_strategy_account(
        self,
        name: str,
        params: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        from core.trading.account_manager import account_manager

        account_id = str(params.get("account_id") or self._default_strategy_account_id(name)).strip()
        if not account_id:
            return
        exchange = str(params.get("exchange") or "binance").strip().lower() or "binance"
        mode = self._resolve_strategy_runtime_mode(name, params=params, metadata=metadata)
        existing = account_manager.get_account(account_id)
        account_metadata = dict((existing or {}).get("metadata") or {})
        account_metadata.update(
            {
                "strategy_name": name,
                "auto_created": True,
                "isolated": account_id != "main",
                "runtime_mode": mode,
            }
        )
        payload = {
            "name": f"策略账户 {name}",
            "exchange": exchange,
            "mode": mode,
            "parent_account_id": "main",
            "enabled": True,
            "metadata": account_metadata,
        }
        try:
            if existing:
                account_manager.update_account(account_id, payload)
            else:
                account_manager.create_account(account_id=account_id, **payload)
        except Exception as e:
            logger.warning(f"Failed to ensure strategy account for {name}: {e}")

    def _sync_strategy_account(
        self,
        name: str,
        params: Dict[str, Any],
        metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        ensure_fn = self._ensure_strategy_account
        try:
            signature = inspect.signature(ensure_fn)
            if "metadata" in signature.parameters:
                ensure_fn(name, params, metadata)
                return
            positional_params = [
                item for item in signature.parameters.values()
                if item.kind in (
                    inspect.Parameter.POSITIONAL_ONLY,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                )
            ]
            if len(positional_params) >= 3:
                ensure_fn(name, params, metadata)
                return
        except Exception:
            pass
        ensure_fn(name, params)
        
    def _mode_counter(self) -> Dict[str, int]:
        return {"paper": 0, "live": 0}

    @staticmethod
    def _count_mode(counter: Dict[str, int], mode: str) -> None:
        normalized = "live" if str(mode or "").strip().lower() == "live" else "paper"
        counter[normalized] = int(counter.get(normalized, 0)) + 1

    def _runtime_mode_for_strategy(self, name: str) -> str:
        return self.get_strategy_runtime_mode(name)

    def _positions_for_strategy(
        self,
        name: str,
        runtime_mode: Optional[str] = None,
    ) -> List[Any]:
        from core.trading.position_manager import position_manager

        normalized_mode = self._normalize_runtime_mode(
            runtime_mode or self.get_strategy_runtime_mode(name)
        )
        get_positions = position_manager.get_positions_by_strategy
        try:
            signature = inspect.signature(get_positions)
            parameters = list(signature.parameters.values())
            if any(p.kind == inspect.Parameter.VAR_KEYWORD for p in parameters):
                return list(get_positions(name, scope=normalized_mode) or [])
            for parameter in parameters:
                if parameter.name != "scope":
                    continue
                if parameter.kind == inspect.Parameter.POSITIONAL_ONLY:
                    return list(get_positions(name, normalized_mode) or [])
                return list(get_positions(name, scope=normalized_mode) or [])
            positional_params = [
                item for item in parameters
                if item.kind in (
                    inspect.Parameter.POSITIONAL_ONLY,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                )
            ]
            if len(positional_params) >= 2:
                return list(get_positions(name, normalized_mode) or [])
            return list(get_positions(name) or [])
        except (TypeError, ValueError):
            try:
                return list(get_positions(name, scope=normalized_mode) or [])
            except TypeError:
                return list(get_positions(name) or [])

    @staticmethod
    def _position_side_text(position: Any) -> str:
        side = getattr(position, "side", None)
        return str(getattr(side, "value", side) or "").strip().lower()

    async def _collect_exit_signals(
        self,
        strategy_name: str,
        strategy: StrategyBase,
        data: Any,
    ) -> List[Signal]:
        """Run strategy-specific exits against positions in this strategy's runtime scope."""
        signals: List[Signal] = []
        try:
            runtime_mode = self.get_strategy_runtime_mode(strategy_name)
            data_symbol = ""
            if hasattr(data, "columns") and "symbol" in data.columns and len(data["symbol"]) > 0:
                data_symbol = self._canonical_symbol(data["symbol"].iloc[-1])
            for position in self._positions_for_strategy(strategy_name, runtime_mode):
                position_symbol = self._canonical_symbol(getattr(position, "symbol", ""))
                if data_symbol and position_symbol and position_symbol != data_symbol:
                    continue
                with Span("strategy.exit"):
                    exit_signal = strategy.check_exit(data, position)
                if exit_signal:
                    signals.append(exit_signal)
        except Exception as exit_err:
            logger.debug(f"Strategy {strategy_name} check_exit skipped: {exit_err}")
        return signals

    @staticmethod
    def _canonical_symbol(symbol: Any) -> str:
        raw = str(symbol or "").strip().upper()
        if not raw:
            return ""
        if ":" in raw:
            raw = raw.split(":", 1)[0]
        if "_" in raw and "/" not in raw:
            left, right = raw.split("_", 1)
            raw = f"{left}/{right}"
        if raw.endswith("USDT") and "/" not in raw and len(raw) > 4:
            raw = f"{raw[:-4]}/USDT"
        return raw

    def _live_exchange_position_index(
        self,
        seed_rows: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[Tuple[str, str, str], Dict[str, float]]:
        from core.trading.position_manager import position_manager

        index: Dict[Tuple[str, str, str], Dict[str, float]] = {}
        for row in seed_rows or []:
            if not isinstance(row, dict):
                continue
            metadata = dict(row.get("metadata") or {})
            source = str(metadata.get("source") or row.get("source") or "").strip().lower()
            if source != "exchange_live":
                continue
            exchange = str(row.get("exchange") or "").strip().lower()
            symbol = self._canonical_symbol(row.get("symbol"))
            side = str(row.get("side") or "").strip().lower()
            if not exchange or not symbol or side not in {"long", "short"}:
                continue
            index[(exchange, symbol, side)] = {
                "current_price": float(row.get("current_price") or 0.0),
                "unrealized_pnl": float(row.get("unrealized_pnl") or 0.0),
                "unrealized_pnl_pct": float(row.get("unrealized_pnl_pct") or 0.0),
            }
        for position in position_manager.get_all_positions(scope="live"):
            metadata = dict(getattr(position, "metadata", {}) or {})
            if str(metadata.get("source") or "").strip().lower() != "exchange_live":
                continue
            exchange = str(getattr(position, "exchange", "") or "").strip().lower()
            symbol = self._canonical_symbol(getattr(position, "symbol", ""))
            side = self._position_side_text(position)
            if not exchange or not symbol or side not in {"long", "short"}:
                continue
            index[(exchange, symbol, side)] = {
                "current_price": float(getattr(position, "current_price", 0.0) or 0.0),
                "unrealized_pnl": float(getattr(position, "unrealized_pnl", 0.0) or 0.0),
                "unrealized_pnl_pct": float(getattr(position, "unrealized_pnl_pct", 0.0) or 0.0),
            }
        return index

    def _refresh_strategy_positions_from_exchange_cache(
        self,
        positions: List[Any],
        exchange_index: Optional[Dict[Tuple[str, str, str], Dict[str, float]]] = None,
    ) -> List[Any]:
        if not positions:
            return []
        index = exchange_index if exchange_index is not None else self._live_exchange_position_index()
        if not index:
            return list(positions)
        refreshed: List[Any] = []
        for position in positions:
            exchange = str(getattr(position, "exchange", "") or "").strip().lower()
            symbol = self._canonical_symbol(getattr(position, "symbol", ""))
            side = self._position_side_text(position)
            live_row = index.get((exchange, symbol, side))
            if live_row and float(live_row.get("current_price") or 0.0) > 0:
                try:
                    position.update_price(float(live_row["current_price"]))
                except Exception:
                    pass
                if abs(float(live_row.get("unrealized_pnl") or 0.0)) > 1e-12:
                    try:
                        position.unrealized_pnl = float(live_row["unrealized_pnl"])
                        position.unrealized_pnl_pct = float(live_row.get("unrealized_pnl_pct") or 0.0)
                    except Exception:
                        pass
            refreshed.append(position)
        return refreshed

    def _timeframe_to_seconds(self, timeframe: str) -> int:
        if not timeframe:
            return 60
        try:
            unit = timeframe[-1]
            value = int(timeframe[:-1])
            if unit == "s":
                return max(5, value)
            if unit == "m":
                return max(5, value * 60)
            if unit == "h":
                return max(5, value * 3600)
            if unit == "d":
                return max(5, value * 86400)
            if unit == "w":
                return max(5, value * 7 * 86400)
            if unit == "M":
                return max(5, value * 30 * 86400)
            return 60
        except Exception:
            return 60

    def _bar_timeframe_to_seconds(self, timeframe: str) -> int:
        if not timeframe:
            return 60
        try:
            unit = timeframe[-1]
            value = max(1, int(timeframe[:-1]))
            if unit == "s":
                return value
            if unit == "m":
                return value * 60
            if unit == "h":
                return value * 3600
            if unit == "d":
                return value * 86400
            if unit == "w":
                return value * 7 * 86400
            if unit == "M":
                return value * 30 * 86400
            return 60
        except Exception:
            return 60

    def _market_data_cache_ttl_for_timeframe(self, timeframe: str) -> float:
        tf_seconds = max(1, int(self._bar_timeframe_to_seconds(timeframe)))
        # Use at most one-sixth of the bar size, capped at 30s and floored at 1s.
        return float(max(1.0, min(self._market_data_cache_max_ttl, tf_seconds / 6.0)))

    def _record_live_fetch_failure(self, key: Tuple[str, str, str]) -> Tuple[float, int]:
        failures = int(self._live_fetch_failure_count.get(key, 0) or 0) + 1
        self._live_fetch_failure_count[key] = failures
        exponent = min(failures - 1, 4)
        backoff_sec = min(
            self._live_fetch_backoff_max_sec,
            self._live_fetch_backoff_sec * (2**exponent),
        )
        self._live_fetch_backoff_until[key] = time.monotonic() + backoff_sec
        return backoff_sec, failures

    @staticmethod
    def _naive_timestamp(value: Any) -> pd.Timestamp:
        ts = pd.Timestamp(value)
        if ts.tzinfo is not None:
            ts = ts.tz_localize(None)
        return ts

    def _drop_incomplete_last_bar(
        self,
        df: pd.DataFrame,
        timeframe: str,
        *,
        now: Optional[datetime] = None,
    ) -> pd.DataFrame:
        if df is None or df.empty:
            return pd.DataFrame() if df is None else df

        out = df.copy()
        out.index = pd.to_datetime(out.index, utc=True).tz_localize(None)
        out = out[~out.index.duplicated(keep="last")].sort_index()
        if out.empty:
            return out

        tf_seconds = max(1, int(self._bar_timeframe_to_seconds(timeframe)))
        anchor = self._naive_timestamp(now or datetime.now(timezone.utc))
        last_ts = self._naive_timestamp(out.index[-1])
        bar_close_at = last_ts + pd.Timedelta(seconds=tf_seconds)
        if anchor < bar_close_at:
            return out.iloc[:-1].copy()
        return out

    def _bar_state_key(self, strategy_name: str, symbol: str, timeframe: str) -> Tuple[str, str, str]:
        return (
            str(strategy_name or "").strip(),
            str(symbol or "").strip().upper(),
            str(timeframe or "").strip(),
        )

    def _has_new_completed_bar(
        self,
        strategy_name: str,
        symbol: str,
        timeframe: str,
        bar_timestamp: Any,
    ) -> bool:
        key = self._bar_state_key(strategy_name, symbol, timeframe)
        current = self._naive_timestamp(bar_timestamp)
        previous = self._last_processed_bar_at.get(key)
        if previous is None:
            return True
        return bool(current > self._naive_timestamp(previous))

    def _mark_bar_processed(
        self,
        strategy_name: str,
        symbol: str,
        timeframe: str,
        bar_timestamp: Any,
    ) -> None:
        key = self._bar_state_key(strategy_name, symbol, timeframe)
        self._last_processed_bar_at[key] = self._naive_timestamp(bar_timestamp)

    def _clear_bar_runtime_state(self, strategy_name: str) -> None:
        prefix = str(strategy_name or "").strip()
        stale_keys = [key for key in self._last_processed_bar_at.keys() if key[0] == prefix]
        for key in stale_keys:
            self._last_processed_bar_at.pop(key, None)

    async def _load_market_data(
        self,
        exchange: str,
        symbol: str,
        timeframe: str,
        limit: int = 300,
    ) -> pd.DataFrame:
        # Cache key intentionally excludes ``limit``: strategies on the same
        # feed request different limits (min_length varies), so keying on limit
        # fragments the cache and forces a separate network pull per strategy.
        connector = exchange_manager.get_exchange(exchange)
        market_type = exchange_market_type(exchange, connector)
        local_exchange = market_data_store(exchange, market_type)
        cache_key = (local_exchange, symbol, timeframe)
        fetch_limit = max(int(limit), _CANONICAL_KLINE_LIMIT)
        now = time.monotonic()
        cached = self._market_data_cache.get(cache_key)
        cache_ttl = self._market_data_cache_ttl_for_timeframe(timeframe)
        if cached is not None:
            df_cached, ts, cached_rows = cached
            if now - ts < cache_ttl and cached_rows >= int(limit):
                return df_cached.tail(int(limit)).copy()

        # Concurrent strategies often miss the same cache at a bar boundary. Only
        # share a canonical fetch, never a mutable strategy frame or a different venue.
        key = (asyncio.get_running_loop(), exchange, market_type, id(connector), cache_key, fetch_limit)
        load = self._feed_loads.get(key)
        if load is None or load.task.done():
            load = _FeedLoad(asyncio.create_task(self._fetch_market_frame(
                exchange, connector, market_type, local_exchange, symbol, timeframe, fetch_limit,
            )))
            self._feed_loads[key] = load
        load.waiters += 1
        try:
            frame = await asyncio.shield(load.task)
            return frame.tail(int(limit)).copy()
        finally:
            load.waiters -= 1
            if not load.waiters:
                if self._feed_loads.get(key) is load:
                    del self._feed_loads[key]
                if not load.task.done():
                    load.task.cancel()
                elif not load.task.cancelled():
                    # The last waiter may have been cancelled just as the read failed.
                    load.task.exception()

    async def _fetch_market_frame(
        self, exchange: str, connector: Any, market_type: str, local_exchange: str,
        symbol: str, timeframe: str, fetch_limit: int,
    ) -> pd.DataFrame:
        cache_key = (local_exchange, symbol, timeframe)
        now = time.monotonic()
        local_df = await data_storage.load_klines_from_parquet(
            exchange=local_exchange,
            symbol=symbol,
            timeframe=timeframe,
        )

        df = local_df.copy() if not local_df.empty else pd.DataFrame()

        # Always try pulling latest bars so live strategy sees recent market —
        # unless this feed is in failure backoff, in which case skip the live
        # fetch and serve local/cache data immediately instead of blocking the
        # whole strategy cycle for the full fetch timeout.
        backoff_key = (local_exchange, str(symbol), str(timeframe))
        backoff_until = self._live_fetch_backoff_until.get(backoff_key)
        in_backoff = backoff_until is not None and now < backoff_until
        if connector and not in_backoff:
            try:
                live_df = await asyncio.wait_for(
                    self._load_live_market_data(
                        connector=connector,
                        symbol=symbol,
                        timeframe=timeframe,
                        limit=fetch_limit,
                    ),
                    timeout=self._live_fetch_timeout_sec,
                )
                if not live_df.empty:
                    await self._persist_new_market_data(
                        exchange=exchange,
                        symbol=symbol,
                        timeframe=timeframe,
                        live_df=live_df,
                        existing_df=df,
                        market_type=connector_market_type(connector),
                    )
                    if df.empty:
                        df = live_df
                    else:
                        df = pd.concat([df, live_df])
                        df = df[~df.index.duplicated(keep="last")].sort_index()
                # Healthy fetch clears any prior backoff for this feed.
                self._live_fetch_backoff_until.pop(backoff_key, None)
                self._live_fetch_failure_count.pop(backoff_key, None)
            except asyncio.TimeoutError:
                backoff_sec, failures = self._record_live_fetch_failure(backoff_key)
                logger.warning(
                    f"Live kline fetch timed out after {self._live_fetch_timeout_sec:.0f}s "
                    f"for {exchange} {symbol} {timeframe}; backing off "
                    f"{backoff_sec:.0f}s after {failures} consecutive failure(s), "
                    "using local/cache data"
                )
                fallback_df = await self._load_binance_public_market_data(
                    exchange=exchange,
                    symbol=symbol,
                    timeframe=timeframe,
                    limit=fetch_limit,
                    market_type=market_type,
                )
                if not fallback_df.empty:
                    await self._persist_new_market_data(
                        exchange=exchange,
                        symbol=symbol,
                        timeframe=timeframe,
                        live_df=fallback_df,
                        existing_df=df,
                        market_type=market_type,
                    )
                    df = fallback_df if df.empty else pd.concat([df, fallback_df])
                    df = df[~df.index.duplicated(keep="last")].sort_index()
            except Exception as e:
                backoff_sec, failures = self._record_live_fetch_failure(backoff_key)
                logger.debug(
                    f"Failed to fetch live klines for {exchange} {symbol} {timeframe}: {e}; "
                    f"backing off {backoff_sec:.0f}s after {failures} consecutive failure(s)"
                )
                fallback_df = await self._load_binance_public_market_data(
                    exchange=exchange,
                    symbol=symbol,
                    timeframe=timeframe,
                    limit=fetch_limit,
                    market_type=market_type,
                )
                if not fallback_df.empty:
                    await self._persist_new_market_data(
                        exchange=exchange,
                        symbol=symbol,
                        timeframe=timeframe,
                        live_df=fallback_df,
                        existing_df=df,
                        market_type=market_type,
                    )
                    df = fallback_df if df.empty else pd.concat([df, fallback_df])
                    df = df[~df.index.duplicated(keep="last")].sort_index()

        if df.empty:
            for fallback in ["gate", "binance"]:
                if fallback == exchange:
                    continue
                df = await data_storage.load_klines_from_parquet(
                    exchange=market_data_store(fallback, market_type),
                    symbol=symbol,
                    timeframe=timeframe,
                )
                if not df.empty:
                    break

        if df.empty:
            return pd.DataFrame()

        df = self._drop_incomplete_last_bar(df, timeframe)
        if df.empty:
            return pd.DataFrame()

        # The caller slices the shared canonical frame to its own lookback.
        result = df.tail(fetch_limit).copy()
        result["symbol"] = symbol
        now = time.monotonic()
        self._market_data_cache[cache_key] = (result, now, len(result))
        # Evict stale entries on every put (TTL = 2× max_ttl).
        cutoff = now - self._market_data_cache_max_ttl * 2
        stale = [k for k, (_, t, _rows) in self._market_data_cache.items() if t < cutoff]
        for k in stale:
            del self._market_data_cache[k]
        # Hard size cap with LRU-by-timestamp eviction to bound memory growth.
        max_entries = 100
        if len(self._market_data_cache) > max_entries:
            sorted_by_age = sorted(
                self._market_data_cache.items(), key=lambda kv: kv[1][1]
            )
            for k, _ in sorted_by_age[: len(self._market_data_cache) - max_entries]:
                del self._market_data_cache[k]
        return result

    @staticmethod
    def _df_from_klines(klines: List[Any]) -> pd.DataFrame:
        if not klines:
            return pd.DataFrame()
        frame = pd.DataFrame(
            [
                {
                    "timestamp": k.timestamp,
                    "open": k.open,
                    "high": k.high,
                    "low": k.low,
                    "close": k.close,
                    "volume": k.volume,
                }
                for k in klines
            ]
        )
        if frame.empty:
            return pd.DataFrame()
        # Connectors emit tz-aware UTC Kline timestamps; coerce to tz-naive UTC
        # so live bars concatenate cleanly with UTC-naive parquet bars.
        frame["timestamp"] = pd.to_datetime(
            frame["timestamp"], utc=True
        ).dt.tz_localize(None)
        return frame.set_index("timestamp").sort_index()

    @staticmethod
    def _timestamp_to_utc_datetime(value: Any) -> datetime:
        ts = pd.Timestamp(value)
        if ts.tzinfo is None:
            return ts.to_pydatetime().replace(tzinfo=timezone.utc)
        return ts.tz_convert("UTC").to_pydatetime()

    async def _persist_new_market_data(
        self,
        *,
        exchange: str,
        symbol: str,
        timeframe: str,
        live_df: pd.DataFrame,
        existing_df: pd.DataFrame,
        market_type: str,
    ) -> None:
        if live_df.empty:
            return
        # Strategies may run on perp bars, but the local store under `exchange`
        # is spot: persisting them there pollutes every later reader.
        if not venue_matches_store(exchange, market_type):
            return
        new_df = live_df.copy()
        if not existing_df.empty:
            try:
                latest_existing = pd.to_datetime(existing_df.index).max()
                new_df = new_df[pd.to_datetime(new_df.index) > latest_existing]
            except Exception:
                pass
        if new_df.empty:
            return
        klines: List[Kline] = []
        for ts, row in new_df.sort_index().iterrows():
            try:
                klines.append(
                    Kline(
                        symbol=symbol,
                        timeframe=timeframe,
                        timestamp=self._timestamp_to_utc_datetime(ts),
                        open=float(row["open"]),
                        high=float(row["high"]),
                        low=float(row["low"]),
                        close=float(row["close"]),
                        volume=float(row["volume"]),
                        exchange=exchange,
                    )
                )
            except Exception:
                continue
        if not klines:
            return
        try:
            await data_storage.save_klines_to_parquet(
                klines,
                exchange=exchange,
                symbol=symbol,
                timeframe=timeframe,
            )
        except Exception as exc:
            logger.debug(
                f"Failed to persist live klines for {exchange} {symbol} {timeframe}: {exc}"
            )

    async def _load_binance_public_market_data(
        self,
        *,
        exchange: str,
        symbol: str,
        timeframe: str,
        limit: int,
        market_type: Optional[str] = None,
    ) -> pd.DataFrame:
        if str(exchange or "").strip().lower() != "binance":
            return pd.DataFrame()
        tf = str(timeframe or "").strip()
        if tf not in _BINANCE_PUBLIC_KLINE_INTERVALS:
            return pd.DataFrame()
        clean_symbol = str(symbol or "").split(":", 1)[0].replace("/", "").upper()
        if not clean_symbol:
            return pd.DataFrame()
        req_limit = max(10, min(int(limit or _CANONICAL_KLINE_LIMIT), 1000))
        timeout_sec = max(4.0, min(12.0, float(self._live_fetch_timeout_sec or 8.0)))
        if market_type is None:
            market_type = exchange_market_type(exchange, exchange_manager.get_exchange(exchange))
        store = market_data_store(exchange, market_type)
        url = _BINANCE_PUBLIC_SPOT_KLINE_URL if store == "binance" else _BINANCE_PUBLIC_KLINE_URL
        try:
            async with httpx.AsyncClient(
                timeout=timeout_sec,
                verify=get_shared_ssl_context(),
            ) as client:
                response = await client.get(
                    url,
                    params={"symbol": clean_symbol, "interval": tf, "limit": req_limit},
                )
                response.raise_for_status()
                payload = response.json()
        except Exception as exc:
            logger.debug(
                f"Binance public kline fallback failed for {symbol} {timeframe}: {exc}"
            )
            return pd.DataFrame()

        rows: List[Dict[str, Any]] = []
        for item in payload or []:
            if not isinstance(item, list) or len(item) < 6:
                continue
            try:
                rows.append(
                    {
                        "timestamp": datetime.fromtimestamp(
                            float(item[0]) / 1000.0,
                            tz=timezone.utc,
                        ).replace(tzinfo=None),
                        "open": float(item[1]),
                        "high": float(item[2]),
                        "low": float(item[3]),
                        "close": float(item[4]),
                        "volume": float(item[5]),
                    }
                )
            except Exception:
                continue
        if not rows:
            return pd.DataFrame()
        frame = pd.DataFrame(rows).set_index("timestamp").sort_index()
        return frame.tail(req_limit)

    @staticmethod
    def _trades_to_ohlcv_df(trades: List[Dict[str, Any]], timeframe: str) -> pd.DataFrame:
        if not trades:
            return pd.DataFrame()
        rule = _RESAMPLE_RULES.get(str(timeframe or "").strip())
        if not rule:
            return pd.DataFrame()

        rows: List[Dict[str, float]] = []
        for trade in trades:
            ts = trade.get("timestamp")
            price = trade.get("price")
            amount = trade.get("amount")
            if ts is None or price is None or amount is None:
                continue
            rows.append(
                {
                    # Naive UTC: matches _df_from_klines convention so trades-derived
                    # OHLCV concatenates cleanly with kline-derived OHLCV downstream.
                    "timestamp": datetime.fromtimestamp(float(ts) / 1000.0, tz=timezone.utc).replace(tzinfo=None),
                    "price": float(price),
                    "amount": float(amount),
                }
            )

        if not rows:
            return pd.DataFrame()

        src = pd.DataFrame(rows).set_index("timestamp").sort_index()
        ohlc = src["price"].resample(rule).ohlc()
        volume = src["amount"].resample(rule).sum().rename("volume")
        merged = pd.concat([ohlc, volume], axis=1).dropna()
        merged.columns = ["open", "high", "low", "close", "volume"]
        return merged

    @staticmethod
    def _resample_ohlcv(df: pd.DataFrame, timeframe: str) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame()
        rule = _RESAMPLE_RULES.get(str(timeframe or "").strip())
        if not rule:
            return pd.DataFrame()
        src = df.copy()
        src.index = pd.to_datetime(src.index)
        src = src.sort_index()
        ohlc = src[["open", "high", "low", "close"]].resample(rule).agg(
            {"open": "first", "high": "max", "low": "min", "close": "last"}
        )
        volume = src[["volume"]].resample(rule).sum()
        out = pd.concat([ohlc, volume], axis=1)
        return out.dropna(subset=["open", "high", "low", "close"])

    async def _load_live_market_data(
        self,
        connector: Any,
        symbol: str,
        timeframe: str,
        limit: int,
    ) -> pd.DataFrame:
        tf = str(timeframe or "").strip()
        client = getattr(connector, "_client", None)
        fetch_trades = getattr(client, "fetch_trades", None)
        supported_raw = getattr(client, "timeframes", None)

        supports_tf: Optional[bool] = None
        if isinstance(supported_raw, dict) and supported_raw:
            supports_tf = tf in supported_raw
        elif isinstance(supported_raw, (list, tuple, set)) and supported_raw:
            supports_tf = tf in set(supported_raw)

        # Fast path: direct exchange OHLCV only when timeframe is supported or unknown.
        if supports_tf is not False:
            try:
                live_klines = await connector.get_klines(symbol, timeframe, limit=limit)
                return self._df_from_klines(live_klines).tail(limit)
            except Exception as live_error:
                if supports_tf:
                    raise live_error

        # Fallback for unsupported sub-minute intervals (e.g. Binance 10s/30s).
        if tf in _SUB_MINUTE_TIMEFRAMES and callable(fetch_trades):
            trade_limit = max(1000, min(8000, int(limit) * 30))
            trades = await fetch_trades(symbol, limit=trade_limit)
            agg = self._trades_to_ohlcv_df(trades or [], tf)
            if not agg.empty:
                return agg.tail(limit)

        # Fallback for weekly/monthly from daily.
        if tf in {"1w", "1M"}:
            day_klines = await connector.get_klines(symbol, "1d", limit=max(limit * 7, 180))
            day_df = self._df_from_klines(day_klines)
            if not day_df.empty:
                agg = self._resample_ohlcv(day_df, tf)
                if not agg.empty:
                    return agg.tail(limit)

        return pd.DataFrame()

    def _stats_for(self, name: str) -> StrategyRuntimeStats:
        if name not in self._stats:
            self._stats[name] = StrategyRuntimeStats()
        return self._stats[name]

    @staticmethod
    def _split_symbol(symbol: str) -> tuple[str, str]:
        raw = str(symbol or "").strip().upper()
        if "/" in raw:
            base, quote = raw.split("/", 1)
            return base, quote
        if raw.endswith("USDT") and len(raw) > 4:
            return raw[:-4], "USDT"
        return (raw or "BTC"), "USDT"

    @staticmethod
    def _sanitize_account_id(raw: str) -> str:
        text = str(raw or "").strip().lower()
        if not text:
            return "main"
        text = re.sub(r"[^a-z0-9_-]+", "_", text)
        text = re.sub(r"_+", "_", text).strip("_")
        if not text:
            return "main"
        if len(text) > 48:
            text = text[:48].rstrip("_")
        return text or "main"

    def _default_strategy_account_id(self, name: str) -> str:
        return self._sanitize_account_id(f"strategy_{name}")

    def _strategy_account_id(self, name: str) -> str:
        cfg = self._configs.get(name)
        if cfg:
            raw = cfg.params.get("account_id")
            if raw:
                return self._sanitize_account_id(str(raw))
        return self._default_strategy_account_id(name)

    def sync_runtime_mode_to_global(self, new_global_mode: str) -> int:
        """Push the global mode into every already-registered strategy that did
        NOT explicitly request its own mode.

        Symptom this fixes: operator switches the system from paper to live via
        /trading/mode/confirm, but signals from existing strategies keep routing
        to the paper queue because each strategy instance's ``_runtime_mode``
        was set at registration time and is never refreshed.

        Returns the number of strategies whose mode was updated.
        """
        target = self._normalize_runtime_mode(new_global_mode)
        updated = 0
        for name, strategy in self._strategies.items():
            cfg = self._configs.get(name)
            params = dict((cfg.params if cfg else {}) or {})
            metadata = dict((cfg.metadata if cfg else {}) or {})
            # If the operator deliberately pinned this strategy to a specific
            # mode (via params or metadata at registration time), respect it.
            pinned_mode = None
            pinned = False
            for source in (params, metadata):
                for key in ("runtime_mode", "trading_mode", "mode"):
                    if key in source and source.get(key) is not None:
                        pinned_mode = source.get(key)
                        pinned = True
                        break
                if pinned:
                    break
            if pinned and self._normalize_runtime_mode(pinned_mode) != target:
                continue
            current_strategy_mode = getattr(strategy, "runtime_mode", None)
            if self._normalize_runtime_mode(current_strategy_mode) == target:
                continue
            try:
                strategy._runtime_mode = target  # type: ignore[attr-defined]
                updated += 1
                logger.info(
                    f"strategy_manager: synced {name} runtime_mode -> {target} "
                    f"(was {current_strategy_mode!r}, global mode now {target})"
                )
            except Exception as exc:
                logger.warning(f"strategy_manager: failed to sync {name} to {target}: {exc}")
        if updated:
            logger.info(f"strategy_manager: {updated} strategies synced to global mode {target}")
        return updated

    def get_strategy_runtime_mode(self, name: str) -> str:
        from core.trading.account_manager import account_manager

        strategy = self._strategies.get(name)
        if strategy is not None and hasattr(strategy, "runtime_mode"):
            return self._normalize_runtime_mode(getattr(strategy, "runtime_mode"))

        cfg = self._configs.get(name)
        params = dict((cfg.params if cfg else {}) or {})
        metadata = dict((cfg.metadata if cfg else {}) or {})
        account_id = self._strategy_account_id(name)
        account_mode = account_manager.get_account_mode(account_id, default="")
        if account_mode in {"paper", "live"} and account_id:
            account = account_manager.get_account(account_id) or {}
            if account:
                return account_mode
        return self._resolve_strategy_runtime_mode(name, params=params, metadata=metadata)

    def set_strategy_runtime_mode(self, name: str, mode: str) -> Dict[str, Any]:
        """Atomically switch a registered instance between paper/live.

        The effective mode is derived from FIVE places (live object, params,
        metadata, StrategyConfig, and the isolated account's mode). Flipping
        only one leaves a split-brain instance whose stored field disagrees with
        its order-routing account, so this rewires all of them under the lock.
        Refuses while the strategy is running — the mode is baked into the
        account scope/risk baseline at start, so switching a running instance
        would desync execution mid-flight; stop, switch, then start.
        """
        from core.trading.account_manager import account_manager

        normalized = self._normalize_runtime_mode(mode)
        strategy = self._strategies.get(name)
        config = self._configs.get(name)
        if strategy is None or config is None:
            return {"ok": False, "reason": "not_found"}
        if getattr(strategy, "is_running", False):
            return {"ok": False, "reason": "running", "message": "先停止策略再切换运行模式"}
        previous = self.get_strategy_runtime_mode(name)
        if previous == normalized:
            return {"ok": True, "changed": False, "runtime_mode": normalized}

        # 1) live object
        strategy._runtime_mode = normalized
        # 2/3) live object params + metadata
        for store in (getattr(strategy, "params", None), getattr(strategy, "metadata", None)):
            if isinstance(store, dict):
                store["runtime_mode"] = normalized
                store.pop("trading_mode", None)
                store.pop("mode", None)
        # 4) persisted StrategyConfig params + metadata
        config.params = dict(config.params or {})
        config.params["runtime_mode"] = normalized
        config.params.pop("trading_mode", None)
        config.params.pop("mode", None)
        config.metadata = dict(config.metadata or {})
        config.metadata["runtime_mode"] = normalized
        # 5) isolated account order-routing mode (the execution authority)
        account_id = self._strategy_account_id(name)
        if account_id:
            try:
                account_manager.set_mode(account_id, normalized)
            except Exception as exc:
                logger.warning(f"set_strategy_runtime_mode: account set_mode failed for {name}/{account_id}: {exc}")
        logger.info(f"strategy runtime_mode switched: {name} {previous} -> {normalized}")
        return {"ok": True, "changed": True, "runtime_mode": normalized, "previous": previous, "account_id": account_id}

    @timed("strategy.async")
    async def _run_async_strategy(self, strategy: StrategyBase, symbol: str, config: StrategyConfig) -> List[Signal]:
        async_method = getattr(strategy, "generate_signals_async", None)
        if not callable(async_method):
            return []

        required_count = 1
        try:
            sig = inspect.signature(async_method)
            params = list(sig.parameters.values())
            required = [
                p for p in params
                if p.kind in (
                    inspect.Parameter.POSITIONAL_ONLY,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                )
                and p.default is inspect._empty
            ]
            required_count = len(required)
        except Exception:
            required_count = 1

        if required_count <= 1:
            result = await async_method(symbol)
            return result or []

        base, quote = self._split_symbol(symbol)
        amount = Decimal(str(config.params.get("test_amount", 1.0)))

        if required_count == 2:
            result = await async_method(base, quote)
            return result or []

        result = await async_method(base, quote, amount)
        return result or []

    @staticmethod
    def _is_execution_signal_callback(callback: Callable[[Signal], Any]) -> bool:
        cb_name = str(getattr(callback, "__name__", "") or "")
        cb_self = getattr(callback, "__self__", None)
        return cb_name == "submit_signal" or cb_self.__class__.__name__ == "ExecutionEngine"

    async def _invoke_signal_callback(
        self,
        callback: Callable[[Signal], Any],
        signal: Signal,
        *,
        timeout: Optional[float] = None,
    ) -> bool:
        is_execution_callback = self._is_execution_signal_callback(callback)
        try:
            result = callback(signal)
            if inspect.isawaitable(result):
                if timeout is not None and timeout > 0:
                    await asyncio.wait_for(result, timeout=timeout)
                else:
                    await result
            return is_execution_callback
        except asyncio.TimeoutError:
            callback_name = str(getattr(callback, "__name__", "") or callback.__class__.__name__)
            timeout_text = f"{timeout:.2f}s" if timeout is not None else "unknown timeout"
            logger.warning(
                f"Signal callback timed out after {timeout_text}: "
                f"{callback_name} {signal.strategy_name} {signal.symbol}"
            )
        except Exception as e:
            logger.error(f"Signal callback error: {e}")
        return False

    async def _dispatch_signal_callbacks(self, signal: Signal) -> bool:
        execution_signal_dispatched = False
        execution_callbacks: List[Callable[[Signal], Any]] = []
        notify_callbacks: List[Callable[[Signal], Any]] = []

        for callback in list(self._signal_callbacks):
            if self._is_execution_signal_callback(callback):
                execution_callbacks.append(callback)
            else:
                notify_callbacks.append(callback)

        for callback in execution_callbacks:
            if await self._invoke_signal_callback(callback, signal):
                execution_signal_dispatched = True

        if notify_callbacks:
            results = await asyncio.gather(
                *(
                    self._invoke_signal_callback(
                        callback,
                        signal,
                        timeout=_SIGNAL_NOTIFY_CALLBACK_TIMEOUT_SEC,
                    )
                    for callback in notify_callbacks
                )
            )
            execution_signal_dispatched = execution_signal_dispatched or any(results)

        return execution_signal_dispatched

    async def _emit_signals(self, strategy_name: str, signals: List[Signal]) -> None:
        strategy = self._strategies.get(strategy_name)
        if not strategy:
            return

        config = self._configs.get(strategy_name)
        default_exchange = str((config.exchange if config else "binance") or "binance")
        account_id = self._strategy_account_id(strategy_name)
        runtime_mode = self.get_strategy_runtime_mode(strategy_name)
        stats = self._stats_for(strategy_name)
        if signals:
            stats.signal_count += len(signals)
            stats.last_signal_at = datetime.now(timezone.utc)

        for signal in signals:
            meta = dict(signal.metadata or {})
            meta.setdefault("account_id", account_id)
            meta.setdefault("exchange", default_exchange)
            meta.setdefault("source", "strategy")
            meta.setdefault("is_strategy_isolated", True)
            meta.setdefault("runtime_mode", runtime_mode)
            if config:
                meta.setdefault("timeframe", str(config.timeframe or ""))
            signal.metadata = meta

            # HOLD signals carry diagnostic context only (e.g. structural-gate
            # status from LiquidationOICrowdingStrategy / SupplyEventStrategy /
            # OnChainFlowRegimeStrategy). They MUST NOT:
            #   1. Pollute the conflict-detection window — writing HOLD into
            #      ``_recent_signal_by_symbol`` would overwrite a prior BUY/
            #      SELL and let a subsequent opposite entry slip past conflict
            #      detection.
            #   2. Be queued for execution — execution_engine returns None
            #      for HOLD anyway, but the queue worker still pays for circuit
            #      breaker + structural risk gate + position lookup per bar.
            # Keep history + callback dispatch so AI/UI/logging still see them.
            if signal.signal_type == SignalType.HOLD:
                strategy.add_signal_to_history(signal)
                try:
                    await self._dispatch_signal_callbacks(signal)
                except Exception as exc:
                    logger.debug(f"HOLD callback dispatch failed for {strategy_name}: {exc}")
                continue

            # Conflict detection is scoped to the *account* — strategies on
            # isolated accounts (the default) trade independently even on the
            # same symbol; only strategies sharing an account suppress each
            # other to avoid back-to-back hedging orders on one balance.
            conflict_key = (
                str(meta.get("account_id") or account_id or "main").strip(),
                str(signal.symbol or "").strip().upper(),
                str(meta.get("exchange") or default_exchange).strip().lower(),
            )
            self._evict_stale_signal_conflicts(signal.timestamp)
            # Conflict detection: drop weaker conflicting signals within the window
            prior = self._recent_signal_by_symbol.get(conflict_key)
            if prior is not None:
                try:
                    age = (signal.timestamp - prior.timestamp).total_seconds()
                except TypeError:
                    # Mixed naive/aware timestamps are treated as unrelated signals.
                    age = _SIGNAL_CONFLICT_WINDOW_SECONDS + 1
                if 0 <= age <= _SIGNAL_CONFLICT_WINDOW_SECONDS:
                    prior_side = prior.signal_type.value
                    new_side = signal.signal_type.value
                    # Risk-reducing exits (close_long/close_short) must never be
                    # suppressed by conflict detection. Dropping a stop/exit can
                    # strand a losing position. Conflict only applies between
                    # opposite *entry* signals (buy vs sell).
                    exit_sides = {"close_long", "close_short"}
                    if new_side in exit_sides or prior_side in exit_sides:
                        is_conflict = False
                    else:
                        is_conflict = (prior_side == "buy" and new_side == "sell") or (
                            prior_side == "sell" and new_side == "buy"
                        )
                    if is_conflict:
                        if signal.strength <= prior.strength:
                            self._conflict_dropped_count += 1
                            logger.warning(
                                f"Signal conflict for {signal.symbol}: dropping {new_side} "
                                f"(strength={signal.strength:.2f}) vs existing {prior_side} "
                                f"(strength={prior.strength:.2f}) "
                                f"[cumulative dropped={self._conflict_dropped_count}]"
                            )
                            continue
                        else:
                            self._conflict_replaced_count += 1
                            logger.warning(
                                f"Signal conflict for {signal.symbol}: replacing {prior_side} "
                                f"(strength={prior.strength:.2f}) with stronger {new_side} "
                                f"(strength={signal.strength:.2f}) "
                                f"[cumulative replaced={self._conflict_replaced_count}]"
                            )
            self._recent_signal_by_symbol[conflict_key] = signal

            strategy.add_signal_to_history(signal)
            execution_signal_dispatched = await self._dispatch_signal_callbacks(signal)

            if not execution_signal_dispatched:
                try:
                    from core.trading.execution_engine import execution_engine

                    await execution_engine.submit_signal(signal)
                    execution_signal_dispatched = True
                    logger.warning(
                        f"Execution signal callback missing, fallback routed directly: "
                        f"{strategy_name} {signal.signal_type.value} {signal.symbol}"
                    )
                except Exception as e:
                    logger.error(f"Fallback strategy signal dispatch failed: {e}")

    def _evict_stale_signal_conflicts(self, current_timestamp: datetime) -> int:
        """Remove old conflict-window entries so long-running processes do not leak signals."""
        if not self._recent_signal_by_symbol:
            return 0

        max_age_sec = float(_SIGNAL_CONFLICT_WINDOW_SECONDS * 2)

        def _as_aware_utc(value: Any) -> Optional[datetime]:
            if not isinstance(value, datetime):
                return None
            if value.tzinfo is None:
                return value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc)

        current = _as_aware_utc(current_timestamp)
        if current is None:
            return 0

        removed = 0
        for key, prior in list(self._recent_signal_by_symbol.items()):
            prior_ts = _as_aware_utc(getattr(prior, "timestamp", None))
            if prior_ts is None:
                self._recent_signal_by_symbol.pop(key, None)
                removed += 1
                continue
            age = (current - prior_ts).total_seconds()
            if age > max_age_sec:
                self._recent_signal_by_symbol.pop(key, None)
                removed += 1
        return removed

    async def _close_positions_for_strategy_stop(self, name: str, reason: str = "strategy_stopped") -> Dict[str, Any]:
        from core.strategies import Signal, SignalType
        from core.trading.execution_engine import execution_engine
        from core.trading.position_manager import PositionSide

        runtime_mode = self.get_strategy_runtime_mode(name)
        positions = self._positions_for_strategy(name, runtime_mode)
        if not positions:
            return {"requested": 0, "closed": 0, "failed": 0, "results": []}

        closed = 0
        failed = 0
        for pos in positions:
            close_signal = Signal(
                symbol=str(pos.symbol),
                signal_type=(SignalType.CLOSE_LONG if pos.side == PositionSide.LONG else SignalType.CLOSE_SHORT),
                price=float(pos.current_price or pos.entry_price or 0.0),
                timestamp=datetime.now(timezone.utc),
                strategy_name=name,
                strength=1.0,
                quantity=float(pos.quantity or 0.0),
                metadata={
                    "exchange": str(pos.exchange or "binance"),
                    "account_id": str(pos.account_id or "main"),
                    "source": "strategy_stop_close",
                    "close_reason": reason,
                    "runtime_mode": runtime_mode,
                },
            )
            try:
                result = await execution_engine.execute_signal(close_signal)
                if result:
                    closed += 1
                else:
                    failed += 1
            except Exception as exc:
                failed += 1
                logger.error(f"Auto-close on strategy stop failed: strategy={name} symbol={pos.symbol} error={exc}")
        return {"requested": len(positions), "closed": closed, "failed": failed, "results": []}

    def _remember_stop_close_summary(self, name: str, summary: Optional[Dict[str, Any]]) -> Dict[str, Any]:
        payload = dict(summary or {})
        payload.setdefault("requested", 0)
        payload.setdefault("closed", 0)
        payload.setdefault("failed", 0)
        payload.setdefault("results", [])
        self._last_stop_close_summary[name] = payload
        return payload

    def pop_last_stop_close_summary(self, name: str) -> Dict[str, Any]:
        return dict(
            self._last_stop_close_summary.pop(name, None)
            or {"requested": 0, "closed": 0, "failed": 0, "results": []}
        )

    async def _run_strategy_once(self, name: str) -> None:
        strategy = self._strategies.get(name)
        config = self._configs.get(name)
        if not strategy or not config or not strategy.is_running:
            return

        stats = self._stats_for(name)
        cycle_start = datetime.now(timezone.utc)
        stats.run_count += 1
        stats.last_run_at = cycle_start
        self._last_run_at[name] = cycle_start

        symbols = config.symbols or ["BTC/USDT"]
        required = strategy.get_required_data()
        min_length = int(required.get("min_length", 100))
        data_limit = max(120, min_length + 20)
        requires_pair = bool(required.get("requires_pair", False))

        for symbol in symbols:
            try:
                if hasattr(strategy, "generate_signals_async"):
                    exit_signals: List[Signal] = []
                    try:
                        df = await self._load_market_data(
                            exchange=config.exchange,
                            symbol=symbol,
                            timeframe=config.timeframe,
                            limit=data_limit,
                        )
                        if not df.empty:
                            exit_signals = await self._collect_exit_signals(name, strategy, df)
                    except Exception as exit_err:
                        logger.debug(f"Async strategy {name} exit precheck skipped for {symbol}: {exit_err}")
                    signals = await self._run_async_strategy(
                        strategy=strategy,
                        symbol=symbol,
                        config=config,
                    )
                    if exit_signals:
                        signals = exit_signals + list(signals or [])
                    if signals:
                        await self._emit_signals(name, signals)
                    continue

                df = await self._load_market_data(
                    exchange=config.exchange,
                    symbol=symbol,
                    timeframe=config.timeframe,
                    limit=data_limit,
                )
                if df.empty:
                    continue
                latest_bar_at = pd.Timestamp(df.index[-1])
                if not self._has_new_completed_bar(name, symbol, config.timeframe, latest_bar_at):
                    continue

                if requires_pair:
                    pair_symbol = str(config.params.get("pair_symbol", "")).strip().upper()
                    if not pair_symbol:
                        pair_symbol = next(
                            (str(x).upper() for x in symbols if str(x).upper() != str(symbol).upper()),
                            "",
                        )
                    if not pair_symbol:
                        pair_symbol = "ETH/USDT" if str(symbol).upper() == "BTC/USDT" else "BTC/USDT"

                    pair_df = await self._load_market_data(
                        exchange=config.exchange,
                        symbol=pair_symbol,
                        timeframe=config.timeframe,
                        limit=data_limit,
                    )
                    if pair_df.empty:
                        continue

                    sig = inspect.signature(strategy.generate_signals)
                    params = list(sig.parameters.keys())
                    with Span("strategy.pair"):
                        if len(params) >= 2:
                            signals = strategy.generate_signals(df, pair_df)  # type: ignore[arg-type]
                        else:
                            signals = strategy.generate_signals(df)
                    exit_signals = await self._collect_exit_signals(name, strategy, df)
                    if exit_signals:
                        signals = exit_signals + list(signals or [])

                    if signals:
                        await self._emit_signals(name, signals)
                        logger.info(
                            f"Strategy {name} generated {len(signals)} signal(s) for pair "
                            f"{symbol} vs {pair_symbol}"
                        )
                    self._mark_bar_processed(name, symbol, config.timeframe, latest_bar_at)
                    continue

                signals = await self.process_data(name, df)
                self._mark_bar_processed(name, symbol, config.timeframe, latest_bar_at)
                if signals:
                    logger.info(
                        f"Strategy {name} generated {len(signals)} signal(s) for {symbol}"
                    )
            except Exception as e:
                stats.error_count += 1
                stats.last_error_at = datetime.now(timezone.utc)
                stats.last_error = str(e)
                logger.error(f"Strategy {name} run error on {symbol}: {e}")

        cycle_ms = (datetime.now(timezone.utc) - cycle_start).total_seconds() * 1000
        stats.total_cycle_ms += cycle_ms
        stats.avg_cycle_ms = stats.total_cycle_ms / max(1, stats.run_count)

    async def _run_strategy_once_with_timeout(self, name: str) -> None:
        stats = self._stats_for(name)
        try:
            await asyncio.wait_for(
                self._run_strategy_once(name),
                timeout=_STRATEGY_CYCLE_TIMEOUT_SEC,
            )
        except asyncio.TimeoutError:
            stats.error_count += 1
            stats.last_error_at = datetime.now(timezone.utc)
            stats.last_error = (
                f"strategy cycle timeout after {_STRATEGY_CYCLE_TIMEOUT_SEC:.0f}s"
            )
            logger.warning(f"Strategy {name} cycle timed out after {_STRATEGY_CYCLE_TIMEOUT_SEC:.0f}s")

    async def _strategy_runner(self, name: str) -> None:
        while True:
            strategy = self._strategies.get(name)
            config = self._configs.get(name)
            if not strategy or not config or not strategy.is_running:
                break

            deadline = self._runtime_deadlines.get(name)
            if deadline and datetime.now(timezone.utc) >= deadline:
                limit_min = int(config.runtime_limit_minutes or 0)
                if config.auto_renew_on_runtime_limit and limit_min > 0:
                    # Treat the runtime_limit as a heartbeat, not a kill: keep
                    # the strategy and any open positions alive and extend the
                    # deadline. Visible at WARNING level so it shows up in
                    # operator review (the legacy stop path was logged at INFO
                    # and easy to miss).
                    new_deadline = deadline + pd.Timedelta(minutes=limit_min)
                    self._runtime_deadlines[name] = new_deadline
                    logger.warning(
                        f"Strategy {name} hit runtime limit; auto-renewed for "
                        f"{limit_min}min (next deadline {new_deadline.isoformat()})"
                    )
                    await self._run_strategy_once_with_timeout(name)
                    timeframe_seconds = self._timeframe_to_seconds(config.timeframe)
                    interval = max(5, min(max(5, timeframe_seconds // 3), 60))
                    await asyncio.sleep(interval)
                    continue
                logger.warning(
                    f"Strategy {name} reached runtime limit, stopping automatically "
                    f"(set auto_renew_on_runtime_limit=True to keep it running)"
                )
                strategy.stop()
                self._running_since.pop(name, None)
                self._runtime_deadlines.pop(name, None)
                try:
                    close_summary = await self._close_positions_for_strategy_stop(name, reason="runtime_limit_reached")
                    self._remember_stop_close_summary(name, close_summary)
                    logger.info(
                        f"Strategy {name} auto-closed positions on runtime stop: "
                        f"requested={close_summary.get('requested', 0)} "
                        f"closed={close_summary.get('closed', 0)} "
                        f"failed={close_summary.get('failed', 0)}"
                    )
                except Exception as exc:
                    self._remember_stop_close_summary(
                        name,
                        {
                            "requested": 0,
                            "closed": 0,
                            "failed": 0,
                            "results": [],
                            "error": str(exc),
                        },
                    )
                    logger.error(f"Strategy {name} runtime-limit auto-close failed: {exc}")
                break

            await self._run_strategy_once_with_timeout(name)
            timeframe_seconds = self._timeframe_to_seconds(config.timeframe)
            interval = max(5, min(max(5, timeframe_seconds // 3), 60))
            await asyncio.sleep(interval)

    def _start_task_for_strategy(self, name: str) -> None:
        existing = self._strategy_tasks.get(name)
        if existing and not existing.done():
            existing.cancel()
        self._strategy_tasks[name] = asyncio.create_task(
            self._strategy_runner(name),
            name=f"strategy_runner_{name}",
        )

    async def _stop_task_for_strategy(self, name: str) -> None:
        task = self._strategy_tasks.pop(name, None)
        if task and not task.done():
            task.cancel()
            # Wait at most 2 s for the task to honour cancellation.
            # strategy.stop() already sets state=STOPPED, so the runner
            # will exit on its next is_running check even if we don't wait.
            done, _ = await asyncio.wait({task}, timeout=2.0)
            if done:
                # Retrieve the result/exception so Python doesn't warn about it.
                with contextlib.suppress(BaseException):
                    task.result()

    def register_strategy(
        self,
        name: str,
        strategy_class: Type[StrategyBase],
        params: Optional[Dict[str, Any]] = None,
        symbols: Optional[List[str]] = None,
        timeframe: str = "1h",
        allocation: float = settings.DEFAULT_STRATEGY_ALLOCATION,
        runtime_limit_minutes: Optional[int] = None,
        auto_renew_on_runtime_limit: bool = False,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> bool:
        if name in self._strategies:
            logger.warning(f"Strategy {name} already registered")
            return False

        try:
            params = dict(params or {})
            params.setdefault("account_id", self._default_strategy_account_id(name))
            metadata = dict(metadata or {})
            # IMPORTANT: do NOT setdefault `runtime_mode` into ``params``/``metadata``
            # unconditionally. Doing so freezes whatever the global mode was at
            # registration time into the persisted strategy record. When the
            # operator later switches the system to live, those frozen 'paper'
            # values get re-loaded on restart and ``_resolve_signal_trading_mode``
            # treats them as an explicit per-strategy override that wins over
            # the new global mode — so signals keep routing to paper despite
            # the global setting. (Reproduced live 2026-05-25 across 22 saved
            # strategies.) Only persist a mode override if the caller explicitly
            # supplied one.
            user_explicit_mode = (
                (params.get("runtime_mode") or params.get("trading_mode") or params.get("mode"))
                or (metadata.get("runtime_mode") or metadata.get("trading_mode") or metadata.get("mode"))
            )
            runtime_mode = self._resolve_strategy_runtime_mode(
                name,
                params=params,
                metadata=metadata,
            )
            if user_explicit_mode:
                # Caller asked for a specific mode — keep it.
                params.setdefault("runtime_mode", runtime_mode)
                metadata.setdefault("runtime_mode", runtime_mode)
            self._sync_strategy_account(name, params, metadata)
            try:
                strategy = strategy_class(
                    name=name,
                    params=params,
                    runtime_mode=runtime_mode,
                )
            except TypeError as exc:
                if "runtime_mode" not in str(exc):
                    raise
                strategy = strategy_class(name=name, params=params)

            config = StrategyConfig(
                name=name,
                strategy_class=strategy_class,
                params=params,
                symbols=symbols or [],
                timeframe=timeframe,
                exchange=params.get("exchange", "gate"),
                allocation=max(0.0, min(float(allocation), 1.0)),
                runtime_limit_minutes=(
                    max(0, int(runtime_limit_minutes))
                    if runtime_limit_minutes is not None
                    else None
                ),
                auto_renew_on_runtime_limit=bool(auto_renew_on_runtime_limit),
                metadata=metadata,
            )

            self._strategies[name] = strategy
            self._configs[name] = config
            self._stats[name] = StrategyRuntimeStats()
            logger.info(f"Strategy {name} registered")
            return True
        except Exception as e:
            logger.error(f"Failed to register strategy {name}: {e}")
            return False

    def unregister_strategy(self, name: str) -> bool:
        if name not in self._strategies:
            return False

        task = self._strategy_tasks.pop(name, None)
        if task and not task.done():
            task.cancel()

        strategy = self._strategies[name]
        if strategy.is_running:
            strategy.stop()

        del self._strategies[name]
        del self._configs[name]
        self._stats.pop(name, None)
        self._last_run_at.pop(name, None)
        self._running_since.pop(name, None)
        self._runtime_deadlines.pop(name, None)
        self._clear_bar_runtime_state(name)

        logger.info(f"Strategy {name} unregistered")
        return True

    def get_strategy(self, name: str) -> Optional[StrategyBase]:
        return self._strategies.get(name)

    def get_all_strategies_by_mode(self, runtime_mode: Optional[str] = None) -> Dict[str, StrategyBase]:
        if runtime_mode is None:
            return dict(self._strategies)
        target = self._normalize_runtime_mode(runtime_mode)
        return {
            name: strategy
            for name, strategy in self._strategies.items()
            if self.get_strategy_runtime_mode(name) == target
        }

    def get_all_strategies(self, runtime_mode: Optional[str] = None) -> Dict[str, StrategyBase]:
        if runtime_mode is None:
            return self._strategies
        return self.get_all_strategies_by_mode(runtime_mode)

    def get_running_strategies(self, runtime_mode: Optional[str] = None) -> List[StrategyBase]:
        if runtime_mode is None:
            return [s for s in self._strategies.values() if s.is_running]
        target = self._normalize_runtime_mode(runtime_mode)
        return [
            strategy
            for name, strategy in self._strategies.items()
            if strategy.is_running and self.get_strategy_runtime_mode(name) == target
        ]

    async def start_strategy(self, name: str) -> bool:
        strategy = self._strategies.get(name)
        if not strategy:
            logger.error(f"Strategy {name} not found")
            return False

        if strategy.is_running:
            logger.warning(f"Strategy {name} already running")
            return True

        cfg = self._configs.get(name)
        if cfg:
            self._sync_strategy_account(name, cfg.params, cfg.metadata)
        self._clear_bar_runtime_state(name)
        strategy.initialize()
        strategy.start()
        self._running_since[name] = datetime.now(timezone.utc)
        if cfg and cfg.runtime_limit_minutes and int(cfg.runtime_limit_minutes) > 0:
            self._runtime_deadlines[name] = datetime.now(timezone.utc) + pd.Timedelta(minutes=int(cfg.runtime_limit_minutes))
        else:
            self._runtime_deadlines.pop(name, None)
        self._start_task_for_strategy(name)

        logger.info(f"Strategy {name} started")
        return True

    async def stop_strategy(
        self,
        name: str,
        *,
        close_positions: bool = True,
        reason: str = "strategy_stopped",
    ) -> bool:
        strategy = self._strategies.get(name)
        if not strategy:
            return False

        strategy.stop()
        await self._stop_task_for_strategy(name)
        self._running_since.pop(name, None)
        self._runtime_deadlines.pop(name, None)
        self._clear_bar_runtime_state(name)
        if close_positions:
            try:
                close_summary = await self._close_positions_for_strategy_stop(name, reason=reason)
                self._remember_stop_close_summary(name, close_summary)
                logger.info(
                    f"Strategy {name} stop close summary: "
                    f"requested={close_summary.get('requested', 0)} "
                    f"closed={close_summary.get('closed', 0)} "
                    f"failed={close_summary.get('failed', 0)}"
                )
            except Exception as exc:
                self._remember_stop_close_summary(
                    name,
                    {
                        "requested": 0,
                        "closed": 0,
                        "failed": 0,
                        "results": [],
                        "error": str(exc),
                    },
                )
                logger.error(f"Strategy {name} stop auto-close failed: {exc}")
        else:
            self._remember_stop_close_summary(
                name,
                {
                    "requested": 0,
                    "closed": 0,
                    "failed": 0,
                    "results": [],
                    "skipped": True,
                    "reason": reason,
                },
            )
            logger.info(f"Strategy {name} stopped without auto-closing positions: reason={reason}")
        logger.info(f"Strategy {name} stopped")
        return True

    async def pause_strategy(self, name: str) -> bool:
        strategy = self._strategies.get(name)
        if not strategy:
            return False

        strategy.pause()
        await self._stop_task_for_strategy(name)
        self._running_since.pop(name, None)
        self._runtime_deadlines.pop(name, None)
        logger.info(f"Strategy {name} paused")
        return True

    async def resume_strategy(self, name: str) -> bool:
        strategy = self._strategies.get(name)
        if not strategy:
            return False

        strategy.resume()
        self._running_since[name] = datetime.now(timezone.utc)
        cfg = self._configs.get(name)
        if cfg and cfg.runtime_limit_minutes and int(cfg.runtime_limit_minutes) > 0:
            self._runtime_deadlines[name] = datetime.now(timezone.utc) + pd.Timedelta(minutes=int(cfg.runtime_limit_minutes))
        else:
            self._runtime_deadlines.pop(name, None)
        self._start_task_for_strategy(name)
        logger.info(f"Strategy {name} resumed")
        return True

    async def start_all(self) -> None:
        for name in self._strategies:
            await self.start_strategy(name)

    async def stop_all(
        self,
        runtime_mode: Optional[str] = None,
        *,
        close_positions: bool = True,
        reason: str = "strategy_stopped",
    ) -> None:
        names = list(self._strategies.keys())
        if runtime_mode is not None:
            target = self._normalize_runtime_mode(runtime_mode)
            names = [name for name in names if self.get_strategy_runtime_mode(name) == target]
        for name in names:
            await self.stop_strategy(name, close_positions=close_positions, reason=reason)

    def register_signal_callback(self, callback: callable) -> None:
        self._signal_callbacks.append(callback)

    async def process_data(self, strategy_name: str, data: Any) -> List[Signal]:
        strategy = self._strategies.get(strategy_name)
        if not strategy or not strategy.is_running:
            return []

        try:
            signals: List[Signal] = await self._collect_exit_signals(strategy_name, strategy, data)
            with Span("strategy.generate"):
                signals.extend(strategy.generate_signals(data))
            if signals:
                await self._emit_signals(strategy_name, signals)
            return signals
        except Exception as e:
            stats = self._stats_for(strategy_name)
            stats.error_count += 1
            stats.last_error_at = datetime.now(timezone.utc)
            stats.last_error = str(e)
            logger.error(f"Strategy {strategy_name} error: {e}")
            return []

    async def run_strategies_on_data(self, symbol: str, df: Any) -> Dict[str, List[Signal]]:
        results = {}

        for name, strategy in self._strategies.items():
            config = self._configs.get(name)
            if not config:
                continue
            if not strategy.is_running:
                continue
            if symbol not in config.symbols and config.symbols:
                continue

            signals = await self.process_data(name, df)
            if signals:
                results[name] = signals

        return results

    def update_strategy_params(self, name: str, params: Dict[str, Any]) -> bool:
        strategy = self._strategies.get(name)
        if not strategy:
            return False

        for key, value in params.items():
            strategy.set_param(key, value)

        self._configs[name].params.update(params)
        if "exchange" in params:
            self._configs[name].exchange = str(params["exchange"])
        if "allocation" in params:
            self._configs[name].allocation = max(0.0, min(float(params["allocation"]), 1.0))
        if any(key in params for key in {"account_id", "exchange", "runtime_mode", "trading_mode", "mode"}):
            self._sync_strategy_account(name, self._configs[name].params, self._configs[name].metadata)

        logger.info(f"Strategy {name} params updated: {params}")
        return True

    def update_strategy_allocation(self, name: str, allocation: float) -> bool:
        if name not in self._configs:
            return False
        self._configs[name].allocation = max(0.0, min(float(allocation), 1.0))
        return True

    def update_strategy_metadata(
        self,
        name: str,
        metadata: Optional[Dict[str, Any]],
        *,
        replace: bool = False,
    ) -> bool:
        cfg = self._configs.get(name)
        if not cfg:
            return False
        next_metadata = dict(metadata or {})
        if replace:
            cfg.metadata = next_metadata
        else:
            cfg.metadata.update(next_metadata)
        if "runtime_mode" in next_metadata:
            self._sync_strategy_account(name, cfg.params, cfg.metadata)
        return True

    def update_strategy_runtime_config(
        self,
        name: str,
        *,
        timeframe: Optional[str] = None,
        symbols: Optional[List[str]] = None,
        runtime_limit_minutes: Optional[int] = None,
    ) -> bool:
        cfg = self._configs.get(name)
        if not cfg:
            return False
        if timeframe is not None:
            tf = str(timeframe or "").strip()
            if tf not in _RESAMPLE_RULES:
                return False
            cfg.timeframe = tf
        if symbols is not None:
            normalized_symbols = [
                str(symbol).strip()
                for symbol in list(symbols)
                if str(symbol).strip()
            ]
            if not normalized_symbols:
                normalized_symbols = ["BTC/USDT"]
            cfg.symbols = normalized_symbols
        if runtime_limit_minutes is not None:
            val = max(0, int(runtime_limit_minutes))
            cfg.runtime_limit_minutes = val or None
            strategy = self._strategies.get(name)
            if strategy and strategy.is_running and val > 0:
                self._runtime_deadlines[name] = datetime.now(timezone.utc) + pd.Timedelta(minutes=val)
            else:
                self._runtime_deadlines.pop(name, None)
        return True

    def restore_strategy_runtime_anchor(self, name: str, started_at: Optional[datetime]) -> bool:
        """Restore strategy running anchor from persisted state after process restart."""
        strategy = self._strategies.get(name)
        cfg = self._configs.get(name)
        if not strategy or not strategy.is_running or started_at is None:
            return False

        anchor = started_at
        if anchor.tzinfo is None:
            anchor = anchor.replace(tzinfo=timezone.utc)
        now = datetime.now(timezone.utc)
        if anchor > now:
            anchor = now

        self._running_since[name] = anchor
        if cfg and cfg.runtime_limit_minutes and int(cfg.runtime_limit_minutes) > 0:
            self._runtime_deadlines[name] = anchor + pd.Timedelta(minutes=int(cfg.runtime_limit_minutes))
        return True

    def rebalance_allocations(self, allocations: Dict[str, float]) -> Dict[str, float]:
        normalized: Dict[str, float] = {}
        for name, value in allocations.items():
            if name in self._configs:
                normalized[name] = max(0.0, min(float(value), 1.0))

        total = sum(normalized.values())
        if total > 1.0 and total > 0:
            for name in normalized:
                normalized[name] = normalized[name] / total

        for name, value in normalized.items():
            self._configs[name].allocation = value

        return normalized

    def get_strategy_allocation(self, name: Optional[str]) -> float:
        if not name:
            return 1.0
        cfg = self._configs.get(name)
        if not cfg:
            return 1.0
        return float(cfg.allocation)

    @staticmethod
    def _is_scalar_json_value(value: Any) -> bool:
        return value is None or isinstance(value, (bool, int, float, str))

    def _sanitize_param_value(self, value: Any, depth: int = 0) -> Any:
        if depth > 2:
            return "<nested>"
        if self._is_scalar_json_value(value):
            return value
        if isinstance(value, Decimal):
            try:
                return float(value)
            except Exception:
                return str(value)
        if isinstance(value, dict):
            out: Dict[str, Any] = {}
            for i, (k, v) in enumerate(value.items()):
                if i >= 50:
                    out["__truncated__"] = True
                    break
                out[str(k)] = self._sanitize_param_value(v, depth + 1)
            return out
        if isinstance(value, (list, tuple, set)):
            seq = list(value)
            out = [self._sanitize_param_value(v, depth + 1) for v in seq[:50]]
            if len(seq) > 50:
                out.append("<truncated>")
            return out
        # Avoid expensive/verbose stringification of runtime objects (e.g. DataFrame, connector, cache)
        return f"<{type(value).__name__}>"

    def _sanitize_params_for_api(self, params: Dict[str, Any]) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        for key, value in (params or {}).items():
            out[str(key)] = self._sanitize_param_value(value)
        return out

    def _infer_param_schema_from_params(self, params: Dict[str, Any]) -> List[Dict[str, Any]]:
        schema: List[Dict[str, Any]] = []
        for key, value in params.items():
            if isinstance(value, bool):
                schema.append({"name": key, "type": "boolean", "default": value})
            elif isinstance(value, int) and not isinstance(value, bool):
                item: Dict[str, Any] = {
                    "name": key,
                    "type": "integer",
                    "default": value,
                    "min": 1,
                    "max": 5000,
                    "step": 1,
                }
                if "period" in key or "lookback" in key:
                    item["max"] = 1000
                schema.append(item)
            elif isinstance(value, float):
                item = {
                    "name": key,
                    "type": "number",
                    "default": value,
                    "step": 0.0001,
                }
                if "pct" in key or "threshold" in key:
                    item["min"] = 0.0
                    item["max"] = 1.0 if abs(value) <= 1 else max(abs(value) * 3, 10)
                schema.append(item)
            elif isinstance(value, Decimal):
                schema.append({"name": key, "type": "number", "default": float(value), "step": 0.0001})
            elif isinstance(value, (dict, list)):
                schema.append({"name": key, "type": "json", "default": self._sanitize_param_value(value)})
            elif value is None:
                schema.append({"name": key, "type": "string", "default": ""})
            elif isinstance(value, str):
                schema.append({"name": key, "type": "string", "default": value})
            else:
                schema.append(
                    {
                        "name": key,
                        "type": "string",
                        "default": f"<{type(value).__name__}>",
                        "readonly_hint": True,
                    }
                )
        return schema

    def get_strategy_param_schema(self, name: str) -> Optional[Dict[str, Any]]:
        strategy = self._strategies.get(name)
        config = self._configs.get(name)
        if not strategy or not config:
            return None

        base_params = dict(config.params or {})
        return {
            "name": name,
            "strategy_type": config.strategy_class.__name__,
            "params": self._infer_param_schema_from_params(base_params),
            "raw": self._sanitize_params_for_api(base_params),
        }

    def get_strategy_runtime(self, name: str) -> Dict[str, Any]:
        stats = self._stats_for(name)
        strategy = self._strategies.get(name)
        runner = self._strategy_tasks.get(name)
        started_at = self._running_since.get(name)
        cfg = self._configs.get(name)
        deadline = self._runtime_deadlines.get(name)
        is_running = bool(strategy and strategy.is_running)
        uptime_seconds = int((datetime.now(timezone.utc) - started_at).total_seconds()) if (is_running and started_at) else 0
        remaining_seconds = (
            max(0, int((deadline - datetime.now(timezone.utc)).total_seconds()))
            if (deadline and is_running)
            else None
        )
        account_id = self._strategy_account_id(name)
        return {
            "run_count": stats.run_count,
            "signal_count": stats.signal_count,
            "error_count": stats.error_count,
            "last_run_at": stats.last_run_at.isoformat() if stats.last_run_at else None,
            "last_signal_at": stats.last_signal_at.isoformat() if stats.last_signal_at else None,
            "last_error_at": stats.last_error_at.isoformat() if stats.last_error_at else None,
            "last_error": stats.last_error,
            "avg_cycle_ms": round(float(stats.avg_cycle_ms), 3),
            "started_at": started_at.isoformat() if started_at else None,
            "uptime_seconds": max(0, uptime_seconds),
            "runtime_limit_minutes": (int(cfg.runtime_limit_minutes) if (cfg and cfg.runtime_limit_minutes) else None),
            "stop_at": deadline.isoformat() if deadline else None,
            "remaining_seconds": remaining_seconds,
            "account_id": account_id,
            "runtime_mode": self.get_strategy_runtime_mode(name),
            "isolated_account": account_id != "main",
            "runner_task": runner.get_name() if runner else None,
            "runner_alive": bool(runner and not runner.done()),
            "independent_runner": True,
        }

    def get_strategy_info(self, name: str) -> Optional[Dict[str, Any]]:
        strategy = self._strategies.get(name)
        config = self._configs.get(name)

        if not strategy or not config:
            return None

        base_info = dict(strategy.get_info() or {})
        base_info.pop("params", None)
        editable_params = self._sanitize_params_for_api(dict(config.params or {}))
        return {
            **base_info,
            "strategy_type": config.strategy_class.__name__,
            "symbols": config.symbols,
            "timeframe": config.timeframe,
            "exchange": config.exchange,
            "enabled": config.enabled,
            "allocation": config.allocation,
            "params": editable_params,
            "metadata": self._sanitize_params_for_api(dict(config.metadata or {})),
            "account_id": self._strategy_account_id(name),
            "runtime_mode": self.get_strategy_runtime_mode(name),
            "last_run_at": self._last_run_at.get(name).isoformat() if self._last_run_at.get(name) else None,
            "runtime": self.get_strategy_runtime(name),
            "param_schema": self._infer_param_schema_from_params(dict(config.params or {})),
        }

    def list_strategies(self, runtime_mode: Optional[str] = None) -> List[Dict[str, Any]]:
        infos = []
        for name in self._strategies:
            if runtime_mode is not None and self.get_strategy_runtime_mode(name) != self._normalize_runtime_mode(runtime_mode):
                continue
            info = self.get_strategy_info(name)
            if info:
                infos.append(info)
        return infos

    def get_aggregated_signals(self, symbol: str, min_strength: float = 0.5) -> Dict[str, Any]:
        buy_signals = []
        sell_signals = []

        for name, strategy in self._strategies.items():
            if not strategy.is_running:
                continue

            recent_signals = strategy.get_recent_signals(10)
            for signal in recent_signals:
                if signal.symbol != symbol:
                    continue
                if signal.strength < min_strength:
                    continue

                if signal.signal_type.value in ["buy", "close_short"]:
                    buy_signals.append(
                        {
                            "strategy": name,
                            "strength": signal.strength,
                            "price": signal.price,
                            "timestamp": signal.timestamp,
                        }
                    )
                elif signal.signal_type.value in ["sell", "close_long"]:
                    sell_signals.append(
                        {
                            "strategy": name,
                            "strength": signal.strength,
                            "price": signal.price,
                            "timestamp": signal.timestamp,
                        }
                    )

        return {
            "symbol": symbol,
            "buy_count": len(buy_signals),
            "sell_count": len(sell_signals),
            "avg_buy_strength": (
                sum(s["strength"] for s in buy_signals) / len(buy_signals)
                if buy_signals
                else 0
            ),
            "avg_sell_strength": (
                sum(s["strength"] for s in sell_signals) / len(sell_signals)
                if sell_signals
                else 0
            ),
            "buy_signals": buy_signals,
            "sell_signals": sell_signals,
        }

    def get_dashboard_summary(self, signal_limit: int = 20) -> Dict[str, Any]:
        running = []
        recent_signals = []
        runtime: Dict[str, Any] = {}
        stale_running: List[Dict[str, Any]] = []
        state_counter: Dict[str, int] = {
            "running": 0,
            "idle": 0,
            "paused": 0,
            "stopped": 0,
        }
        registered_by_mode = self._mode_counter()
        running_by_mode = self._mode_counter()
        stale_running_by_mode = self._mode_counter()
        now_utc = datetime.now(timezone.utc)

        for name, strategy in self._strategies.items():
            config = self._configs.get(name)
            if not config:
                continue

            runtime_mode = self._runtime_mode_for_strategy(name)
            self._count_mode(registered_by_mode, runtime_mode)
            info = self.get_strategy_info(name)
            if info and strategy.is_running:
                running.append(info)
                self._count_mode(running_by_mode, runtime_mode)
            state_name = str((info or {}).get("state") or strategy.state.value).lower()
            state_counter[state_name] = state_counter.get(state_name, 0) + 1

            run_stats = self.get_strategy_runtime(name)
            runtime[name] = run_stats

            if strategy.is_running:
                expected_cycle = max(10, min(self._timeframe_to_seconds(config.timeframe), 600))
                last_run_raw = run_stats.get("last_run_at")
                lag_seconds = None
                run_count = int(run_stats.get("run_count") or 0)
                # Avoid false positives on fast strategies under shared scheduler load, but do not let
                # one wedged cycle inflate the threshold into hours.
                stale_threshold_seconds = int(max(60.0, float(expected_cycle) * 4.0))
                if last_run_raw:
                    try:
                        lag_seconds = max(0, int((now_utc - datetime.fromisoformat(last_run_raw)).total_seconds()))
                    except Exception:
                        lag_seconds = None
                if run_count < 3:
                    continue
                if lag_seconds is None or lag_seconds > stale_threshold_seconds:
                    stale_running.append(
                        {
                            "strategy": name,
                            "runtime_mode": runtime_mode,
                            "timeframe": config.timeframe,
                            "expected_cycle_seconds": expected_cycle,
                            "stale_threshold_seconds": stale_threshold_seconds,
                            "lag_seconds": lag_seconds,
                            "last_run_at": last_run_raw,
                        }
                    )
                    self._count_mode(stale_running_by_mode, runtime_mode)

            for signal in strategy.get_recent_signals(signal_limit):
                recent_signals.append(
                    {
                        "strategy": name,
                        "symbol": signal.symbol,
                        "signal_type": signal.signal_type.value,
                        "price": signal.price,
                        "strength": signal.strength,
                        "timestamp": signal.timestamp.isoformat(),
                    }
                )

        recent_signals.sort(key=lambda x: x["timestamp"], reverse=True)

        allocations = {
            name: cfg.allocation for name, cfg in self._configs.items()
        }
        strategy_performance = self._build_strategy_performance()

        return {
            "running": running,
            "running_count": len(running),
            "registered_count": len(self._strategies),
            "registered_by_mode": registered_by_mode,
            "running_by_mode": running_by_mode,
            "idle_count": int(state_counter.get("idle", 0)),
            "paused_count": int(state_counter.get("paused", 0)),
            "stopped_count": int(state_counter.get("stopped", 0)),
            "recent_signals": recent_signals[:signal_limit],
            "allocations": allocations,
            "runtime": runtime,
            "strategy_performance": strategy_performance,
            "stale_running": stale_running,
            "stale_running_count": len(stale_running),
            "stale_running_by_mode": stale_running_by_mode,
            "refresh_hint_seconds": 5,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @staticmethod
    def _calc_max_drawdown_ratio(equity_curve: List[float]) -> float:
        if not equity_curve:
            return 0.0
        peak = float(equity_curve[0] or 0.0)
        if peak <= 0:
            return 0.0
        max_dd = 0.0
        for val in equity_curve:
            cur = float(val or 0.0)
            if cur > peak:
                peak = cur
            if peak > 0:
                dd = (peak - cur) / peak
                if dd > max_dd:
                    max_dd = dd
        return max(0.0, min(1.0, float(max_dd)))

    @staticmethod
    def _group_trade_rows(rows: List[Dict[str, Any]]) -> Dict[str, List[Dict[str, Any]]]:
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows or []:
            if not isinstance(row, dict):
                continue
            name = str(row.get("strategy") or "").strip()
            if not name:
                continue
            grouped.setdefault(name, []).append(row)
        for items in grouped.values():
            items.sort(key=lambda r: str(r.get("timestamp") or ""))
        return grouped

    def _load_live_review_trade_groups(self) -> Dict[str, List[Dict[str, Any]]]:
        from core.trading.execution_engine import execution_engine

        try:
            review = execution_engine.get_live_trade_review(limit=2000, hours=24 * 365)
            items = review.get("items") if isinstance(review, dict) else []
            return self._group_trade_rows(list(items or []))
        except Exception as exc:
            logger.debug(f"strategy_manager: live review fallback unavailable: {exc}")
            return {}

    def _build_strategy_performance(self) -> Dict[str, Dict[str, Any]]:
        # Lazy import avoids circular dependency during module initialization.
        from core.risk.risk_manager import risk_manager

        risk_report = risk_manager.get_risk_report()
        current_equity = float(((risk_report.get("equity") or {}).get("current") or 0.0))
        min_notional = max(1.0, float(getattr(settings, "MIN_STRATEGY_ORDER_USD", 100.0) or 100.0))
        now_iso = datetime.now(timezone.utc).isoformat()

        grouped_trades = self._group_trade_rows(risk_manager.get_trade_history(limit=5000))
        live_review_trade_groups: Optional[Dict[str, List[Dict[str, Any]]]] = None

        out: Dict[str, Dict[str, Any]] = {}
        for name, strategy in self._strategies.items():
            cfg = self._configs.get(name)
            if not cfg:
                continue

            trades = list(grouped_trades.get(name, []))
            if not trades:
                if live_review_trade_groups is None:
                    live_review_trade_groups = self._load_live_review_trade_groups()
                trades = list((live_review_trade_groups or {}).get(name, []))
            realized_pnl = 0.0
            ret_samples: List[float] = []
            equity_base = current_equity * float(cfg.allocation or 0.0) if current_equity > 0 else 0.0
            equity_base = max(min_notional, float(equity_base))
            equity_curve = [equity_base]
            mark_equity = equity_base
            last_update = None

            for row in trades:
                pnl = float(row.get("pnl") or 0.0)
                notional = abs(float(row.get("notional") or 0.0))
                realized_pnl += pnl
                mark_equity += pnl
                equity_curve.append(mark_equity)
                if notional > 0:
                    ret_samples.append(pnl / notional)
                ts = str(row.get("timestamp") or "").strip()
                if ts:
                    last_update = ts

            runtime_mode = self._runtime_mode_for_strategy(name)
            local_positions = self._positions_for_strategy(name, runtime_mode)
            if runtime_mode == "live":
                live_exchange_index = self._live_exchange_position_index()
                local_positions = self._refresh_strategy_positions_from_exchange_cache(
                    local_positions,
                    exchange_index=live_exchange_index,
                )
            unrealized_pnl = sum(float(p.unrealized_pnl or 0.0) for p in local_positions)
            total_pnl = float(realized_pnl + unrealized_pnl)
            equity_curve.append(mark_equity + unrealized_pnl)

            return_ratio = (total_pnl / equity_base) if equity_base > 0 else 0.0
            max_dd_ratio = self._calc_max_drawdown_ratio(equity_curve)
            variance = statistics.pvariance(ret_samples) if len(ret_samples) >= 2 else 0.0

            out[name] = {
                "return_ratio": round(return_ratio, 8),
                "return_pct": round(return_ratio * 100.0, 4),
                "max_drawdown_ratio": round(max_dd_ratio, 8),
                "max_drawdown_pct": round(max_dd_ratio * 100.0, 4),
                "variance": round(float(variance), 10),
                "capital_base": round(equity_base, 4),
                "realized_pnl": round(realized_pnl, 4),
                "unrealized_pnl": round(unrealized_pnl, 4),
                "trade_count": len(trades),
                "last_update": last_update or now_iso,
                "running": bool(strategy.is_running),
            }
        return out


strategy_manager = StrategyManager()
