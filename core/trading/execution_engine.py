
"""Trading execution engine."""
from __future__ import annotations

import asyncio
import contextlib
from contextvars import ContextVar
import json
import math
import os
import time
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple

from loguru import logger

from config.settings import settings
from core.ai.live_decision_router import live_decision_router
from core.audit import audit_logger
from core.audit.autonomous_paper import fill_attribution, position_decision_link
from core.exchanges.exchange_manager import exchange_manager
from core.governance.audit import GovernanceAuditEvent, write_audit
from core.governance.decision_engine import decision_engine
from core.marketdata.runtime_price_provider import PriceUnavailableError, get_realtime_price
from core.risk.risk_manager import risk_manager
from core.runtime import runtime_state
from core.strategies import Signal, SignalType
from core.strategies.runtime_policy import parse_timeframe_minutes
from core.strategies.strategy_manager import strategy_manager
from core.trading.account_manager import account_manager
from core.trading.binance_rest import (
    binance_has_credentials,
    binance_market_symbol,
    binance_signed_request,
    fetch_binance_live_wallet_snapshot_fast,
)
from core.trading.order_manager import OrderRequest, OrderSide, OrderType, order_manager
from core.trading.position_manager import PositionSide, position_manager
from core.utils.asset_valuation import STABLE_COINS, build_currency_usd_quotes

_AUTONOMOUS_PROFIT_MANAGEMENT_DEFAULTS = {
    "profit_protect_enabled": True,
    "profit_protect_trigger_pct": 0.0035,
    "profit_protect_lock_pct": 0.0012,
    "partial_take_profit_enabled": True,
    "partial_take_profit_trigger_pct": 0.0060,
    "partial_take_profit_fraction": 0.5,
    "post_partial_trailing_stop_pct": 0.0025,
    "outage_protection_enabled": True,
    "outage_tight_trailing_stop_pct": 0.0015,
}
_DEFAULT_STRATEGY_TIME_STOP_MAX_BARS = 20
# How long a "does the live account include sub-accounts" answer is reused.
_LIVE_SUB_ACCOUNT_CHECK_SEC = 60.0
_PROFIT_MANAGEMENT_STATE_KEYS = (
    "profit_protect_armed",
    "profit_protect_armed_at",
    "partial_take_profit_done",
    "partial_take_profit_done_at",
    "partial_take_profit_order_id",
    "partial_take_profit_price",
    "partial_take_profit_skip_reason",
    "outage_protection_armed",
    "outage_protection_armed_at",
    "outage_protection_last_applied_at",
    "outage_protection_reason",
    "profit_management_last_event",
)
_COINGLASS_TREND_FILTER_STRATEGIES = {
    "MAStrategy",
    "EMAStrategy",
    "MACDStrategy",
    "MACDHistogramStrategy",
    "ADXTrendStrategy",
    "TrendFollowingStrategy",
    "AroonStrategy",
    "MomentumStrategy",
    "ROCStrategy",
    "PriceAccelerationStrategy",
    "DonchianBreakoutStrategy",
    "BollingerSqueezeStrategy",
}
_COINGLASS_REVERSAL_FILTER_STRATEGIES = {
    "RSIStrategy",
    "RSIDivergenceStrategy",
    "StochasticStrategy",
    "BollingerBandsStrategy",
    "WilliamsRStrategy",
    "CCIStrategy",
    "StochRSIStrategy",
    "MeanReversionStrategy",
    "BollingerMeanReversionStrategy",
    "VWAPReversionStrategy",
    "MeanReversionHalfLifeStrategy",
}
_COINGLASS_REVERSAL_LIQUIDATION_COOLDOWN_USD = 25_000_000.0
_UNRESOLVED_LIVE_ORDER_INTENT_STATUSES = {
    "open",
    "partial",
    "unknown",
    "exposure_quarantined",
}


@dataclass(frozen=True)
class ConditionalManualOrder:
    conditional_id: str
    created_at: str
    exchange: str
    symbol: str
    side: str
    order_type: str
    amount: float
    price: Optional[float]
    leverage: float
    stop_loss: Optional[float]
    take_profit: Optional[float]
    trailing_stop_pct: Optional[float]
    trailing_stop_distance: Optional[float]
    trigger_price: float
    account_id: str
    strategy: str = "manual"
    reduce_only: bool = False
    # Bound once when the conditional order is created.  It must never follow
    # later account/global mode changes: a paper intent must not become live.
    trading_mode: str = "paper"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "conditional_id": self.conditional_id,
            "created_at": self.created_at,
            "exchange": self.exchange,
            "symbol": self.symbol,
            "side": self.side,
            "order_type": self.order_type,
            "amount": self.amount,
            "price": self.price,
            "leverage": self.leverage,
            "stop_loss": self.stop_loss,
            "take_profit": self.take_profit,
            "trailing_stop_pct": self.trailing_stop_pct,
            "trailing_stop_distance": self.trailing_stop_distance,
            "trigger_price": self.trigger_price,
            "account_id": self.account_id,
            "strategy": self.strategy,
            "reduce_only": self.reduce_only,
            "trading_mode": self.trading_mode,
        }


class ExecutionEngine:
    def __init__(self):
        self._running: bool = False
        self._signal_queue: Optional[asyncio.Queue] = None
        self._signal_queue_loop: Optional[asyncio.AbstractEventLoop] = None
        self._prime_task: Optional[asyncio.Task] = None
        self._queue_task: Optional[asyncio.Task] = None
        self._execution_callbacks: List[Callable[[str, Any], Awaitable[None]]] = []
        self._paper_trading: bool = True
        self._default_paper_trading: bool = True
        self._runtime_mode_context: ContextVar[Optional[str]] = ContextVar(
            f"execution_engine_runtime_mode_{id(self)}",
            default=None,
        )
        self._mode_lock: Optional[asyncio.Lock] = None
        self._mode_lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._mode_lock_owner: Optional[asyncio.Task] = None
        self._mode_lock_depth: int = 0

        self._cached_equity: float = 0.0
        self._equity_updated_at: Optional[datetime] = None
        self._account_equity_cache: Dict[str, float] = {}
        self._account_equity_updated_at: Dict[str, datetime] = {}
        self._equity_cache_seconds = 45
        # (monotonic time, answer) of the last "does the live account include sub-accounts" check
        self._live_sub_account_check: Optional[Tuple[float, bool]] = None
        self._asset_unit_usd_cache: Dict[str, Dict[str, float]] = {}
        self._paper_equity_anchor: float = 0.0
        self._paper_total_fees_usd: float = 0.0
        self._paper_fee_applied_orders: set[str] = set()
        self._paper_fee_ledger: Dict[str, Dict[str, Any]] = {}
        self._paper_fee_ledger_path = Path(settings.CACHE_PATH) / "runtime_state" / "paper_fees.json"
        if self._paper_fee_ledger_path.exists():
            self._paper_fee_ledger = json.loads(self._paper_fee_ledger_path.read_text(encoding="utf-8"))
            self._paper_fee_applied_orders = set(self._paper_fee_ledger)
            self._paper_total_fees_usd = sum(float(row.get("paper_fee_usd") or 0) for row in self._paper_fee_ledger.values())
        self._signal_diagnostics: Dict[str, Any] = {
            "submitted": 0,
            "executed": 0,
            "skipped_zero_qty": 0,
            "risk_rejected": 0,
            "derivatives_filtered": 0,
            "ai_rejected": 0,
            "ai_reduce_only_rejected": 0,
            "ai_review_bypassed": 0,
            "order_failed": 0,
            "order_timeout": 0,
            "exceptions": 0,
            "last_signal": None,
            "last_result": None,
            "last_ai_review_result": None,
            "last_updated_at": None,
        }

        self._conditional_orders: Dict[str, ConditionalManualOrder] = {}
        self._conditional_mode_mismatch_notified: set[str] = set()
        self._conditional_seq = 0
        self._last_bg_check_at: Optional[datetime] = None
        self._bg_check_interval_seconds = 2.0
        self._last_live_reconcile_at: Optional[datetime] = None
        self._live_reconcile_interval_seconds = 12.0
        self._live_reconcile_grace_seconds = 20.0
        self._live_reconcile_absence_counts: Dict[Tuple[str, str, str, str], int] = {}
        self._live_reconcile_absence_threshold = 3
        self._live_reconcile_absence_min_age_seconds = 10.0 * 60.0
        self._real_order_timeout_seconds = 30.0
        # Reduce-only rejection bookkeeping. Binance returns -2022 when there's
        # no exchange position to reduce — usually meaning local state has
        # diverged from the venue. The self-heal path verifies via
        # `_exchange_has_side_position`, but that call ALSO depends on the same
        # exchange that's struggling, so when the venue is slow we can't get a
        # definitive "no position" answer and we'd otherwise retry forever,
        # consuming the worker. After this many consecutive failures for the
        # same (account, exchange, symbol, side), we treat the local position
        # as confirmed-stale and force-close it locally regardless of whether
        # we could verify. Re-tested every restart.
        self._reduce_only_failure_counts: Dict[Tuple[str, str, str, str], int] = {}
        self._reduce_only_force_close_threshold = 3
        self._live_review_root = Path("./data/cache/live_review")
        self._live_trade_journal_path = self._live_review_root / "strategy_trade_journal.jsonl"
        self._live_trade_counts_path = self._live_review_root / "strategy_trade_counts.json"
        self._pending_live_order_intents_path = self._live_review_root / "pending_order_intents.json"
        self._live_strategy_trade_counts: Dict[str, int] = self._load_live_trade_counts()
        self._pending_live_order_intents: Dict[str, Dict[str, Any]] = self._load_pending_live_order_intents()
        try:
            for record in order_manager.unfinished_submissions():
                self._pending_live_order_intents.setdefault(record["intent_id"], record)
        except Exception:
            logger.exception("Cannot read live submission ledger; verify it before resuming execution")
        self._live_review_lock: Optional[asyncio.Lock] = None
        self._live_review_lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._live_fee_backfill_cache: Dict[Tuple[str, str, str, str], Dict[str, Any]] = {}

    def _get_live_review_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._live_review_lock is None or self._live_review_lock_loop is not loop:
            self._live_review_lock = asyncio.Lock()
        self._live_review_lock_loop = loop
        return self._live_review_lock

    def _get_mode_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._mode_lock is None or self._mode_lock_loop is not loop:
            self._mode_lock = asyncio.Lock()
            self._mode_lock_loop = loop
            self._mode_lock_owner = None
            self._mode_lock_depth = 0
        return self._mode_lock

    async def _acquire_mode_lock(self) -> None:
        task = asyncio.current_task()
        if task is not None and self._mode_lock_owner is task:
            self._mode_lock_depth += 1
            return
        lock = self._get_mode_lock()
        await lock.acquire()
        self._mode_lock_owner = task
        self._mode_lock_depth = 1

    def _release_mode_lock(self) -> None:
        task = asyncio.current_task()
        lock = self._mode_lock
        if lock is None or self._mode_lock_owner is not task:
            return
        if self._mode_lock_depth > 1:
            self._mode_lock_depth -= 1
            return
        self._mode_lock_owner = None
        self._mode_lock_depth = 0
        if lock.locked():
            lock.release()

    @staticmethod
    def _resolve_cached_exchange(exchange_name: str, account_id: Optional[str] = None):
        getter = getattr(exchange_manager, "get_exchange")
        try:
            return getter(exchange_name, account_id=account_id)
        except TypeError:
            return getter(exchange_name)

    @staticmethod
    async def _ensure_exchange_connector(exchange_name: str, account_id: Optional[str] = None):
        ensure = getattr(exchange_manager, "ensure_exchange", None)
        if callable(ensure):
            try:
                return await ensure(exchange_name, account_id=account_id)
            except TypeError:
                return await ensure(exchange_name)
        return ExecutionEngine._resolve_cached_exchange(exchange_name, account_id=account_id)

    @staticmethod
    def _equity_cache_key(account_id: Optional[str] = None) -> str:
        text = str(account_id or "").strip()
        return text or "__shared__"

    @staticmethod
    def _should_publish_equity(account_id: Optional[str] = None) -> bool:
        text = str(account_id or "").strip().lower()
        return text in {"", "main"}

    def _get_cached_equity_value(self, account_id: Optional[str] = None) -> float:
        key = self._equity_cache_key(account_id)
        if key == "__shared__":
            return float(self._cached_equity or 0.0)
        return float(self._account_equity_cache.get(key, 0.0) or 0.0)

    def _get_equity_updated_at(self, account_id: Optional[str] = None) -> Optional[datetime]:
        key = self._equity_cache_key(account_id)
        if key == "__shared__":
            return self._equity_updated_at
        return self._account_equity_updated_at.get(key)

    def _set_cached_equity_value(
        self,
        value: float,
        *,
        account_id: Optional[str] = None,
        updated_at: Optional[datetime] = None,
    ) -> float:
        key = self._equity_cache_key(account_id)
        timestamp = updated_at or datetime.now(timezone.utc)
        numeric = float(value or 0.0)
        if key == "__shared__":
            self._cached_equity = numeric
            self._equity_updated_at = timestamp
        else:
            self._account_equity_cache[key] = numeric
            self._account_equity_updated_at[key] = timestamp
        if self._should_publish_equity(account_id):
            if not (self._current_trading_mode() == "live" and self._live_account_spans_sub_accounts()):
                risk_manager.update_equity(numeric)
            runtime_state.update_equity_snapshot(numeric, updated_at=timestamp)
        return numeric

    def _live_account_spans_sub_accounts(self) -> bool:
        """Whether the live risk scope covers more than the account this engine reads.

        Since 2026-11-27 the live mirrors trade on Binance sub-accounts and the balance view feeds the live risk
        scope the whole live account: the main account plus every sub-account that has keys. The engine reads
        only its own account, so its figure is a part of that total and must not replace it. Right after a cold
        start in live mode, before the first balance read, it put the main account's dust into the scope.
        The answer is re-read at most once a minute; a failed read counts as "no sub-accounts", as before.
        """
        now = time.monotonic()
        cached = self._live_sub_account_check
        if cached is not None and now - cached[0] < _LIVE_SUB_ACCOUNT_CHECK_SEC:
            return cached[1]
        spans = False
        try:
            from core.live_mirror import accounts as mirror_accounts  # noqa: PLC0415 - optional, heavy

            if os.environ.get(mirror_accounts.DISABLE_ENV) != "1":
                for row in mirror_accounts.accounts():
                    prefix = str(row.get("env") or "").strip()
                    if (
                        prefix
                        and mirror_accounts.env_value(f"{prefix}_API_KEY")
                        and mirror_accounts.env_value(f"{prefix}_API_SECRET")
                    ):
                        spans = True
                        break
        except Exception as exc:  # noqa: BLE001 - keep publishing as before
            logger.debug(f"execution_engine: live sub-account check failed: {exc}")
        self._live_sub_account_check = (now, spans)
        return spans

    @staticmethod
    def _normalize_trading_mode(mode: Any, default: str = "paper") -> str:
        text = str(mode or default).strip().lower()
        return "live" if text == "live" else "paper"

    def _current_trading_mode(self) -> str:
        contextual = self._runtime_mode_context.get()
        if contextual in {"paper", "live"}:
            return str(contextual)
        return "paper" if self._paper_trading else "live"

    def _resolve_account_trading_mode(
        self,
        account_id: Optional[str],
        *,
        metadata: Optional[Dict[str, Any]] = None,
        fallback: Optional[str] = None,
    ) -> str:
        meta = dict(metadata or {})
        explicit = meta.get("trading_mode") or meta.get("runtime_mode") or meta.get("mode")
        if str(explicit or "").strip().lower() in {"paper", "live"}:
            return self._normalize_trading_mode(explicit)
        default_mode = fallback or self.get_trading_mode()
        account = account_manager.get_account(account_id) if account_id else None
        if account:
            return account_manager.get_account_mode(account_id, default=default_mode)
        return self._normalize_trading_mode(default_mode)

    def _resolve_signal_trading_mode(self, signal: Signal) -> str:
        metadata = dict(getattr(signal, "metadata", {}) or {})
        account_id = str(metadata.get("account_id") or "main")
        return self._resolve_account_trading_mode(account_id, metadata=metadata, fallback=self.get_trading_mode())

    def _resolve_position_trading_mode(self, position: Any, *, fallback: Optional[str] = None) -> str:
        metadata = getattr(position, "metadata", None)
        if not isinstance(metadata, dict):
            metadata = None
        return self._resolve_account_trading_mode(
            getattr(position, "account_id", "main"),
            metadata=metadata,
            fallback=fallback or self.get_trading_mode(),
        )

    def _stored_conditional_order_mode(self, conditional: Any) -> str:
        """Return an immutable conditional-order mode with a fail-safe legacy default.

        Conditional orders created before the mode field existed cannot prove
        that they were authorized for live trading.  Treat those in-memory
        objects as paper orders so a process upgrade/account-mode change cannot
        turn an old paper intent into a real order.
        """
        raw_mode = str(getattr(conditional, "trading_mode", "") or "").strip().lower()
        if raw_mode not in {"paper", "live"}:
            return "paper"
        return self._normalize_trading_mode(raw_mode)

    def _conditional_account_mode(self, conditional: Any) -> Optional[str]:
        try:
            return self._resolve_account_trading_mode(
                getattr(conditional, "account_id", "main"),
                fallback=self.get_trading_mode(),
            )
        except Exception as exc:
            logger.warning(
                "Unable to resolve account mode for conditional order; freezing it: "
                f"account_id={getattr(conditional, 'account_id', 'main')} error={exc}"
            )
            return None

    def _activate_runtime_mode(self, mode: str, *, reset_baseline: bool = False) -> None:
        resolved = self._normalize_trading_mode(mode)
        self._paper_trading = resolved == "paper"
        order_manager.set_paper_trading(self._paper_trading)
        set_scope = getattr(position_manager, "set_scope", None)
        if callable(set_scope):
            set_scope(resolved)
        set_account_scope = getattr(risk_manager, "set_account_scope", None)
        if callable(set_account_scope):
            set_account_scope(resolved, reset_baseline=reset_baseline)
        # Push the new global mode into every already-registered strategy
        # whose mode wasn't explicitly pinned. Without this, switching the
        # system from paper→live (or vice versa) updates order/position/risk
        # state but leaves each strategy instance's ``_runtime_mode`` at its
        # registration-time value — and ``_resolve_signal_trading_mode``
        # treats that as a per-strategy override, so signals keep routing to
        # the old mode. Imported locally to avoid a circular import at module load.
        try:
            from core.strategies.strategy_manager import strategy_manager as _strategy_manager  # noqa: PLC0415
            sync = getattr(_strategy_manager, "sync_runtime_mode_to_global", None)
            if callable(sync):
                sync(resolved)
        except Exception as exc:
            logger.warning(
                f"execution_engine: failed to sync strategy modes to {resolved}: {exc}"
            )

    @contextlib.asynccontextmanager
    async def _mode_guard(self, mode: str, *, reset_baseline: bool = False):
        await self._acquire_mode_lock()
        previous_mode = self._current_trading_mode()
        resolved_mode = self._normalize_trading_mode(mode)
        token = self._runtime_mode_context.set(resolved_mode)
        try:
            # Keep the execution mode task-local.  Order routing consumes the
            # explicit mode embedded in each request, so a per-account action
            # must not flip the process-wide engine/order/strategy defaults.
            if resolved_mode != previous_mode:
                set_scope = getattr(position_manager, "set_scope", None)
                if callable(set_scope):
                    set_scope(resolved_mode)
                set_account_scope = getattr(risk_manager, "set_account_scope", None)
                if callable(set_account_scope):
                    set_account_scope(resolved_mode, reset_baseline=reset_baseline)
            yield
        finally:
            try:
                if resolved_mode != previous_mode:
                    set_scope = getattr(position_manager, "set_scope", None)
                    if callable(set_scope):
                        set_scope(previous_mode)
                    set_account_scope = getattr(risk_manager, "set_account_scope", None)
                    if callable(set_account_scope):
                        set_account_scope(previous_mode, reset_baseline=False)
            finally:
                try:
                    self._runtime_mode_context.reset(token)
                finally:
                    self._release_mode_lock()

    @contextlib.asynccontextmanager
    async def mode_access_guard(self):
        await self._acquire_mode_lock()
        try:
            yield
        finally:
            self._release_mode_lock()

    def _load_live_trade_counts(self) -> Dict[str, int]:
        try:
            if not self._live_trade_counts_path.exists():
                return {}
            raw = json.loads(self._live_trade_counts_path.read_text(encoding="utf-8"))
            if not isinstance(raw, dict):
                return {}
            counts: Dict[str, int] = {}
            for key, value in raw.items():
                name = str(key or "").strip()
                if not name:
                    continue
                try:
                    counts[name] = max(0, int(value))
                except Exception:
                    continue
            return counts
        except Exception as exc:
            logger.debug(f"load live trade counts failed: {exc}")
            return {}

    def _persist_live_trade_counts(self) -> None:
        try:
            self._live_review_root.mkdir(parents=True, exist_ok=True)
            tmp = self._live_trade_counts_path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(self._live_strategy_trade_counts, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            tmp.replace(self._live_trade_counts_path)
        except Exception as exc:
            logger.warning(f"persist live trade counts failed: {exc}")

    def _load_pending_live_order_intents(self) -> Dict[str, Dict[str, Any]]:
        try:
            if not self._pending_live_order_intents_path.exists():
                return {}
            raw = json.loads(self._pending_live_order_intents_path.read_text(encoding="utf-8"))
            rows = raw.get("intents") if isinstance(raw, dict) else raw
            if not isinstance(rows, list):
                return {}
            intents: Dict[str, Dict[str, Any]] = {}
            for item in rows:
                if not isinstance(item, dict):
                    continue
                intent_id = str(item.get("intent_id") or "").strip()
                if not intent_id:
                    continue
                payload = dict(item)
                payload["intent_id"] = intent_id
                intents[intent_id] = payload
            return intents
        except Exception as exc:
            logger.warning(f"load pending live order intents failed: {exc}")
            return {}

    def _persist_pending_live_order_intents(self) -> None:
        try:
            self._pending_live_order_intents_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "version": 1,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "intents": [row for row in self._pending_live_order_intents.values()
                            if row.get("status") in _UNRESOLVED_LIVE_ORDER_INTENT_STATUSES] +
                           [row for row in self._pending_live_order_intents.values()
                            if row.get("status") not in _UNRESOLVED_LIVE_ORDER_INTENT_STATUSES][-1000:],
            }
            tmp = self._pending_live_order_intents_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            tmp.replace(self._pending_live_order_intents_path)
        except Exception as exc:
            logger.warning(f"persist pending live order intents failed: {exc}")

    @staticmethod
    def _is_ambiguous_submit_failure(reason: Any) -> bool:
        text = str(reason or "").strip().lower()
        return any(
            token in text
            for token in (
                "timeout",
                "timed out",
                "network",
                "connection",
                "temporarily unavailable",
                "server disconnected",
            )
        )

    def _record_pending_live_order_intent(
        self,
        *,
        request: OrderRequest,
        status: str,
        order: Optional[Any] = None,
        reason: str = "",
    ) -> Dict[str, Any]:
        params = dict(getattr(request, "params", {}) or {})
        client_order_id = str(
            params.get("newClientOrderId")
            or params.get("clientOrderId")
            or params.get("client_order_id")
            or ""
        ).strip()
        order_id = str(getattr(order, "id", "") or "").strip()
        intent_id = client_order_id or order_id or f"intent-{uuid.uuid4().hex}"
        now_iso = datetime.now(timezone.utc).isoformat()
        existing = dict(self._pending_live_order_intents.get(intent_id) or {})
        payload = {
            **existing,
            "intent_id": intent_id,
            "client_order_id": client_order_id or None,
            "order_id": order_id or existing.get("order_id"),
            "account_id": str(getattr(request, "account_id", "main") or "main"),
            "exchange": str(getattr(request, "exchange", "") or "").strip().lower(),
            "symbol": str(getattr(request, "symbol", "") or ""),
            "side": str(getattr(getattr(request, "side", None), "value", getattr(request, "side", "")) or "").lower(),
            "order_type": str(
                getattr(getattr(request, "order_type", None), "value", getattr(request, "order_type", "")) or ""
            ).lower(),
            "requested_amount": float(getattr(request, "amount", 0.0) or 0.0),
            "filled_amount": float(getattr(order, "filled", 0.0) or 0.0),
            "remaining_amount": float(getattr(order, "remaining", 0.0) or 0.0),
            "reduce_only": bool(getattr(request, "reduce_only", False)),
            "strategy": str(getattr(request, "strategy", "") or ""),
            "status": str(status or "unknown").strip().lower(),
            "reason": str(reason or ""),
            "created_at": existing.get("created_at") or now_iso,
            "updated_at": now_iso,
        }
        self._pending_live_order_intents[intent_id] = payload
        self._persist_pending_live_order_intents()
        return dict(payload)

    def _find_unresolved_live_order_intent(
        self,
        *,
        exchange: str,
        symbol: str,
        account_id: str,
    ) -> Optional[Dict[str, Any]]:
        target_exchange = str(exchange or "").strip().lower()
        target_symbol = self._canonical_symbol(symbol)
        target_account = str(account_id or "main")
        for item in self._pending_live_order_intents.values():
            if str(item.get("status") or "").lower() not in _UNRESOLVED_LIVE_ORDER_INTENT_STATUSES:
                continue
            if str(item.get("account_id") or "main") != target_account:
                continue
            if str(item.get("exchange") or "").strip().lower() != target_exchange:
                continue
            if self._canonical_symbol(str(item.get("symbol") or "")) != target_symbol:
                continue
            return dict(item)
        return None

    def list_pending_live_order_intents(self, *, unresolved_only: bool = False) -> List[Dict[str, Any]]:
        rows = [dict(item) for item in self._pending_live_order_intents.values()]
        if unresolved_only:
            rows = [
                item
                for item in rows
                if str(item.get("status") or "").lower() in _UNRESOLVED_LIVE_ORDER_INTENT_STATUSES
            ]
        return sorted(rows, key=lambda item: str(item.get("created_at") or ""))

    def resolve_pending_live_order_intent(self, intent_id: str, *, resolution: str) -> bool:
        key = str(intent_id or "").strip()
        item = self._pending_live_order_intents.get(key)
        if not item:
            return False
        resolved = str(resolution or "").strip().lower()
        if resolved not in {"canceled", "rejected", "filled_accounted", "exchange_flat_confirmed"}:
            return False
        if item.get("client_order_id"):
            order_manager._submission_guard(str(item["client_order_id"]), confirmed=True)
        item["status"] = "resolved"
        item["resolution"] = resolved
        item["resolved_at"] = datetime.now(timezone.utc).isoformat()
        item["updated_at"] = item["resolved_at"]
        self._persist_pending_live_order_intents()
        return True

    @staticmethod
    def _signal_to_dict_safe(signal: Signal) -> Dict[str, Any]:
        try:
            payload = signal.to_dict()
            if isinstance(payload, dict):
                return payload
        except Exception:
            pass
        return {
            "symbol": str(getattr(signal, "symbol", "") or ""),
            "signal_type": str(getattr(getattr(signal, "signal_type", None), "value", "") or ""),
            "price": float(getattr(signal, "price", 0.0) or 0.0),
            "timestamp": (
                getattr(signal, "timestamp", None).isoformat()
                if getattr(signal, "timestamp", None) is not None
                else datetime.now(timezone.utc).isoformat()
            ),
            "strategy_name": str(getattr(signal, "strategy_name", "") or ""),
            "strength": float(getattr(signal, "strength", 0.0) or 0.0),
            "quantity": getattr(signal, "quantity", None),
            "stop_loss": getattr(signal, "stop_loss", None),
            "take_profit": getattr(signal, "take_profit", None),
            "metadata": dict(getattr(signal, "metadata", {}) or {}),
        }

    async def _evaluate_coinglass_strategy_filter(
        self,
        *,
        signal: Signal,
        side: OrderSide,
    ) -> Dict[str, Any]:
        result: Dict[str, Any] = {
            "enabled": False,
            "available": False,
            "applied": False,
            "action": "allow",
            "reason": "coinglass_strategy_filter_disabled",
        }
        if self._current_trading_mode() == "live":
            result["reason"] = "live_mode_not_filtered"
            return result
        if not bool(getattr(settings, "COINGLASS_ENABLED", False) and getattr(settings, "COINGLASS_INCLUDE_STRATEGIES", False)):
            return result

        result["enabled"] = True
        strategy_name = str(getattr(signal, "strategy_name", "") or "").strip()
        if strategy_name not in _COINGLASS_TREND_FILTER_STRATEGIES and strategy_name not in _COINGLASS_REVERSAL_FILTER_STRATEGIES:
            result["reason"] = "strategy_not_in_coinglass_scope"
            return result

        try:
            from core.data.coinglass_feature_builder import (  # noqa: PLC0415
                build_coinglass_runtime_context,
                load_latest_derivatives_snapshot,
            )
        except Exception as exc:
            result["reason"] = f"coinglass_import_failed:{exc}"
            return result

        try:
            snapshot = await load_latest_derivatives_snapshot(signal.symbol)
        except Exception as exc:
            result["reason"] = f"coinglass_snapshot_error:{exc}"
            return result
        if not isinstance(snapshot, dict) or not snapshot:
            result["reason"] = "coinglass_snapshot_unavailable"
            return result

        crowding_score = self._safe_float(snapshot.get("crowding_score"), 0.0)
        squeeze_score = self._safe_float(snapshot.get("squeeze_score"), 0.0)
        distribution_score = self._safe_float(snapshot.get("distribution_score"), 0.0)
        funding_rate = self._safe_float(snapshot.get("funding_rate"), 0.0)
        liquidation_long_usd = self._safe_float(snapshot.get("liquidation_long_usd"), 0.0)
        liquidation_short_usd = self._safe_float(snapshot.get("liquidation_short_usd"), 0.0)
        taker_buy_sell_imbalance = self._safe_float(snapshot.get("taker_buy_sell_imbalance"), 0.0)
        basis_pct = self._safe_float(snapshot.get("basis_pct"), 0.0)
        context = build_coinglass_runtime_context(snapshot)
        crowding_warning = bool(context.get("crowding_warning"))
        history_ready = bool(context.get("history_ready"))
        crowded_long = bool(context.get("crowded_long"))
        crowded_short = bool(context.get("crowded_short"))
        squeeze_building = bool(context.get("squeeze_building"))
        flush_risk = bool(context.get("flush_risk"))
        basis_dislocation = bool(context.get("basis_dislocation"))
        flow_divergence = bool(context.get("flow_divergence"))
        order_flow_confirmed = bool(context.get("order_flow_confirmed"))
        funding_zscore = self._safe_float(context.get("funding_zscore"), 0.0)
        liquidation_burst_score = self._safe_float(context.get("liquidation_burst_score"), 0.0)
        long_short_ratio_change_24h = self._safe_float(context.get("long_short_ratio_change_24h"), 0.0)

        result.update(
            {
                "available": True,
                "strategy_category": (
                    "trend"
                    if strategy_name in _COINGLASS_TREND_FILTER_STRATEGIES
                    else "reversal"
                ),
                "snapshot": {
                    "crowding_score": crowding_score,
                    "squeeze_score": squeeze_score,
                    "distribution_score": distribution_score,
                    "funding_rate": funding_rate,
                    "liquidation_long_usd": liquidation_long_usd,
                    "liquidation_short_usd": liquidation_short_usd,
                    "liquidation_burst_score": liquidation_burst_score,
                    "long_short_ratio_change_24h": long_short_ratio_change_24h,
                    "funding_zscore": funding_zscore,
                    "taker_buy_sell_imbalance": taker_buy_sell_imbalance,
                    "basis_pct": basis_pct,
                    "history_ready": history_ready,
                    "timestamp": snapshot.get("timestamp"),
                },
                "context": context,
            }
        )

        if strategy_name in _COINGLASS_TREND_FILTER_STRATEGIES:
            if side == OrderSide.BUY:
                long_flags = []
                if crowded_long:
                    long_flags.append("crowded_long")
                if flush_risk:
                    long_flags.append("flush_risk")
                if basis_dislocation:
                    long_flags.append("basis_dislocation")
                if flow_divergence and taker_buy_sell_imbalance <= 0:
                    long_flags.append("flow_divergence")
                if history_ready and long_short_ratio_change_24h >= 0.08:
                    long_flags.append("ratio_extension")
                if liquidation_burst_score >= 0.60 and liquidation_long_usd >= liquidation_short_usd:
                    long_flags.append("liquidation_burst")
                if crowding_score >= 0.72 and (crowding_warning or funding_rate > 0 or distribution_score >= 0.62):
                    long_flags.append("crowding_score")
                if long_flags:
                    result.update(
                        {
                            "applied": True,
                            "action": "block",
                            "reason": "coinglass_crowding_filter_long",
                            "trigger_flags": long_flags,
                        }
                    )
                    return result
            elif side == OrderSide.SELL:
                short_flags = []
                if crowded_short:
                    short_flags.append("crowded_short")
                if squeeze_building:
                    short_flags.append("squeeze_building")
                if order_flow_confirmed and taker_buy_sell_imbalance > 0:
                    short_flags.append("order_flow_confirmed")
                if history_ready and long_short_ratio_change_24h <= -0.08:
                    short_flags.append("ratio_extension")
                if liquidation_burst_score >= 0.60 and liquidation_short_usd >= liquidation_long_usd:
                    short_flags.append("liquidation_burst")
                if squeeze_score >= 0.68:
                    short_flags.append("squeeze_score")
                if short_flags:
                    result.update(
                        {
                            "applied": True,
                            "action": "block",
                            "reason": "coinglass_crowding_filter_short",
                            "trigger_flags": short_flags,
                        }
                    )
                    return result
            result["reason"] = "trend_filter_clear"
            return result

        largest_liquidation = max(liquidation_long_usd, liquidation_short_usd)
        reversal_flags = []
        if basis_dislocation and abs(funding_zscore) >= 1.5:
            reversal_flags.append("basis_dislocation")
        if flow_divergence and not order_flow_confirmed:
            reversal_flags.append("flow_divergence")
        if liquidation_burst_score >= 0.68:
            reversal_flags.append("liquidation_burst")
        if squeeze_score >= 0.68:
            reversal_flags.append("squeeze_score")
        if largest_liquidation >= _COINGLASS_REVERSAL_LIQUIDATION_COOLDOWN_USD:
            reversal_flags.append("liquidation_cooldown")
        if side == OrderSide.BUY:
            if flush_risk:
                reversal_flags.append("flush_risk")
            if liquidation_long_usd >= _COINGLASS_REVERSAL_LIQUIDATION_COOLDOWN_USD:
                reversal_flags.append("long_liquidation")
            if history_ready and long_short_ratio_change_24h <= -0.08:
                reversal_flags.append("ratio_flush")
            if taker_buy_sell_imbalance < -0.08 and not order_flow_confirmed:
                reversal_flags.append("sell_pressure")
        elif side == OrderSide.SELL:
            if squeeze_building:
                reversal_flags.append("squeeze_building")
            if crowded_short:
                reversal_flags.append("crowded_short")
            if order_flow_confirmed:
                reversal_flags.append("order_flow_confirmed")
            if liquidation_short_usd >= _COINGLASS_REVERSAL_LIQUIDATION_COOLDOWN_USD:
                reversal_flags.append("short_liquidation")
            if history_ready and long_short_ratio_change_24h >= 0.08:
                reversal_flags.append("ratio_squeeze")
            if taker_buy_sell_imbalance > 0.08:
                reversal_flags.append("buy_pressure")
        if reversal_flags:
            result.update(
                {
                    "applied": True,
                    "action": "block",
                    "reason": "coinglass_liquidation_squeeze_cooldown",
                    "largest_liquidation_usd": largest_liquidation,
                    "trigger_flags": reversal_flags,
                }
            )
            return result

        result["reason"] = "reversal_cooldown_clear"
        return result

    async def _record_live_strategy_trade(
        self,
        *,
        signal: Signal,
        exchange: str,
        account_id: str,
        side: str,
        quantity: float,
        fill_price: float,
        order_id: Optional[str],
        order_status: Optional[str],
        pnl: float,
        fee_usd: float,
        slippage_cost_usd: float,
        action: str,
        gross_pnl_usd: Optional[float] = None,
        net_pnl_usd: Optional[float] = None,
        cost_details: Optional[Dict[str, Any]] = None,
        close_reason: Optional[str] = None,
    ) -> None:
        if self._current_trading_mode() == "paper":
            return

        strategy = str(getattr(signal, "strategy_name", "") or "").strip() or "unknown"
        symbol = str(getattr(signal, "symbol", "") or "").strip()
        ts = datetime.now(timezone.utc)
        signal_payload = self._signal_to_dict_safe(signal)
        signal_type = str(signal_payload.get("signal_type") or side or "").strip().lower()
        signal_metadata = dict(getattr(signal, "metadata", {}) or {})
        resolved_close_reason = str(close_reason or signal_metadata.get("close_reason") or "").strip()
        resolved_fee_usd = self._safe_nonnegative_float(fee_usd, 0.0)
        resolved_slippage_cost_usd = self._safe_nonnegative_float(slippage_cost_usd, 0.0)
        resolved_gross_pnl_usd = self._safe_float(
            gross_pnl_usd,
            self._safe_float(pnl, 0.0) + resolved_fee_usd,
        )
        resolved_net_pnl_usd = self._safe_float(
            net_pnl_usd,
            self._safe_float(pnl, 0.0),
        )
        resolved_cost_usd = resolved_fee_usd + resolved_slippage_cost_usd
        resolved_cost_details = dict(cost_details or {})

        entry: Dict[str, Any]
        async with self._get_live_review_lock():
            strategy_count = int(self._live_strategy_trade_counts.get(strategy, 0)) + 1
            self._live_strategy_trade_counts[strategy] = strategy_count
            self._persist_live_trade_counts()
            self._live_review_root.mkdir(parents=True, exist_ok=True)
            entry = {
                "timestamp": ts.isoformat(),
                "mode": "live",
                "action": str(action or "trade"),
                "strategy": strategy,
                "strategy_trade_count": strategy_count,
                "exchange": str(exchange or "").strip().lower(),
                "account_id": str(account_id or "main"),
                "symbol": symbol,
                "side": str(side or "").lower(),
                "signal_type": signal_type,
                "quantity": float(quantity or 0.0),
                "fill_price": float(fill_price or 0.0),
                "notional": float(quantity or 0.0) * float(fill_price or 0.0),
                "order_id": str(order_id or ""),
                "order_status": str(order_status or ""),
                "pnl": float(resolved_net_pnl_usd),
                "gross_pnl_usd": float(resolved_gross_pnl_usd),
                "fee_usd": float(resolved_fee_usd),
                "slippage_cost_usd": float(resolved_slippage_cost_usd),
                "cost_usd": float(resolved_cost_usd),
                "signal": signal_payload,
            }
            if resolved_close_reason:
                entry["close_reason"] = resolved_close_reason
            for key in (
                "fee_source",
                "fee_asset",
                "slippage_source",
                "slippage_bps",
                "slippage_reference_price",
                "exchange_trade_count",
                "exchange_trade_qty",
                "exchange_trade_cost",
                "close_order_mode",
                "limit_first_order_id",
                "fallback_from_order_id",
            ):
                value = resolved_cost_details.get(key)
                if value not in (None, ""):
                    entry[key] = value
            if net_pnl_usd is not None:
                entry["net_pnl_usd"] = float(resolved_net_pnl_usd)
            with self._live_trade_journal_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")

        try:
            await audit_logger.log(
                module="trading.live_review",
                action="strategy_trade",
                status="success",
                message=f"{strategy} {symbol} {signal_type}",
                details=entry,
            )
        except Exception as exc:
            logger.debug(f"record live strategy audit skipped: {exc}")

    def get_live_trade_review(
        self,
        *,
        limit: int = 200,
        strategy: Optional[str] = None,
        hours: int = 24 * 7,
        by_position: bool = False,
    ) -> Dict[str, Any]:
        size = max(1, min(int(limit or 200), 2000))
        lookback_hours = max(1, min(int(hours or 24 * 7), 24 * 365))
        strategy_filter = str(strategy or "").strip()
        cutoff = datetime.now(timezone.utc).timestamp() - lookback_hours * 3600

        items: List[Dict[str, Any]] = []
        journal: List[Dict[str, Any]] = []
        if self._live_trade_journal_path.exists():
            try:
                with self._live_trade_journal_path.open("r", encoding="utf-8") as fh:
                    for line in fh:
                        text = str(line or "").strip()
                        if not text:
                            continue
                        try:
                            row = json.loads(text)
                        except Exception:
                            continue
                        if not isinstance(row, dict):
                            continue
                        row = self._with_live_trade_review_cost_defaults(row)
                        if strategy_filter and str(row.get("strategy") or "") != strategy_filter:
                            continue
                        ts_raw = str(row.get("timestamp") or "")
                        try:
                            ts = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                            if ts.tzinfo is None:
                                ts = ts.replace(tzinfo=timezone.utc)
                            if by_position:
                                journal.append(row)
                                continue
                            if ts.timestamp() < cutoff:
                                continue
                        except Exception:
                            continue
                        items.append(row)
            except Exception as exc:
                logger.debug(f"read live trade review failed: {exc}")
        if by_position:
            from core.trading.trade_review_positions import position_summary, replay

            active = (pos.to_dict() for pos in position_manager.get_all_positions(scope="live"))
            positions = replay(journal, cutoff=cutoff, active_positions=active)
            return {"mode": "live", "hours": lookback_hours,
                    "position_summary": position_summary(positions), "positions": positions[:size]}

        items = items[-size:]

        strategy_counts = dict(self._live_strategy_trade_counts or {})
        if strategy_filter:
            strategy_counts = {strategy_filter: int(strategy_counts.get(strategy_filter, 0))}

        summary = self._build_live_trade_review_summary(items)
        return {
            "mode": "live",
            "hours": lookback_hours,
            "limit": size,
            "strategy": strategy_filter or None,
            "count": len(items),
            "strategy_trade_counts": strategy_counts,
            "summary": summary,
            "items": items,
        }

    def set_paper_trading(self, enabled: bool, *, sync_runtime_state: bool = True) -> None:
        self._default_paper_trading = bool(enabled)
        mode = "paper" if self._default_paper_trading else "live"
        self._activate_runtime_mode(mode, reset_baseline=True)
        if sync_runtime_state:
            runtime_state.initialize_mode(mode, reason="execution_engine.set_paper_trading")
        if self._default_paper_trading and self._paper_equity_anchor < 100:
            # A marked equity snapshot already includes PnL; it is not principal.
            self._paper_equity_anchor = float(settings.PAPER_INITIAL_EQUITY)
        logger.info(f"Execution engine default trading mode: {mode}")

    def get_trading_mode(self) -> str:
        return "paper" if self._default_paper_trading else "live"

    def is_paper_mode(self) -> bool:
        return self._default_paper_trading

    def register_callback(self, callback: Callable[[str, Any], Awaitable[None]]) -> None:
        self._execution_callbacks.append(callback)

    async def _notify_callbacks(self, event: str, data: Any) -> None:
        for callback in self._execution_callbacks:
            try:
                await callback(event, data)
            except Exception as e:
                logger.error(f"Execution callback error: {e}")

    def _ensure_signal_queue(self) -> asyncio.Queue:
        loop = asyncio.get_running_loop()
        if self._signal_queue is not None and self._signal_queue_loop is loop:
            return self._signal_queue

        dropped = 0
        if self._signal_queue is not None:
            try:
                dropped = int(self._signal_queue.qsize())
            except (RuntimeError, AttributeError) as exc:
                logger.warning(f"signal_queue.qsize() failed during loop rebind: {exc}")
        if dropped > 0:
            logger.warning(
                "Execution signal queue rebound to current event loop; "
                f"dropped {dropped} pending signal(s)"
            )

        # Bounded so a signal storm (many strategies x symbols) cannot grow the
        # queue without bound or force the single worker to act on arbitrarily
        # stale signals. Overflow drops the oldest pending signal (see submit_signal).
        self._signal_queue = asyncio.Queue(maxsize=2000)
        self._signal_queue_loop = loop
        return self._signal_queue

    async def submit_signal(self, signal: Signal) -> bool:
        self._signal_diagnostics["submitted"] = int(self._signal_diagnostics.get("submitted", 0)) + 1
        self._signal_diagnostics["last_signal"] = {
            "strategy": signal.strategy_name,
            "symbol": signal.symbol,
            "signal_type": signal.signal_type.value,
            "price": float(signal.price or 0.0),
            "strength": float(signal.strength or 0.0),
            "timestamp": signal.timestamp.isoformat() if signal.timestamp else datetime.now(timezone.utc).isoformat(),
        }
        self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()

        # HOLD signals are informational only (structural strategies emit them
        # per bar to expose gate context). execute_signal returns None for HOLD
        # anyway, but routing HOLDs through the queue wakes the worker and
        # pays for circuit breaker + structural risk gate + position lookup
        # on every bar. Drop them at the door and report success so callers
        # (strategy_manager fallback path, test harnesses) don't treat the
        # no-op as a failure.
        if signal.signal_type == SignalType.HOLD:
            self._signal_diagnostics["hold_skipped"] = int(
                self._signal_diagnostics.get("hold_skipped", 0)
            ) + 1
            logger.debug(
                f"HOLD signal accepted but not queued: "
                f"{signal.strategy_name} {signal.symbol}"
            )
            return True

        if self._running:
            await self._ensure_queue_worker()
        queue = self._ensure_signal_queue()
        if self._queue_task and not self._queue_task.done():
            try:
                queue.put_nowait(signal)
            except asyncio.QueueFull:
                # Drop the oldest pending signal rather than block signal
                # generation or grow without bound. Prefer the freshest signal.
                with contextlib.suppress(asyncio.QueueEmpty):
                    queue.get_nowait()
                self._signal_diagnostics["dropped_overflow"] = int(
                    self._signal_diagnostics.get("dropped_overflow", 0)
                ) + 1
                with contextlib.suppress(asyncio.QueueFull):
                    queue.put_nowait(signal)
                logger.warning(
                    f"Signal queue full (maxsize={queue.maxsize}); dropped oldest "
                    f"to enqueue {signal.signal_type.value} {signal.symbol}"
                )
            logger.debug(
                f"Signal queued: {signal.signal_type.value} {signal.symbol} "
                f"(queue_size={queue.qsize()})"
            )
            return True

        logger.warning(
            f"Signal queue worker unavailable, execute inline: "
            f"{signal.signal_type.value} {signal.symbol}"
        )
        result = await self.execute_signal(signal)
        return bool(result)

    async def _ensure_queue_worker(self) -> None:
        if not self._running:
            return
        self._ensure_signal_queue()  # ensure the queue exists; return value unused
        if self._queue_task and not self._queue_task.done():
            task_loop = getattr(self._queue_task, "_loop", None)
            if task_loop is self._signal_queue_loop:
                return
            with contextlib.suppress(asyncio.CancelledError):
                self._queue_task.cancel()
            self._queue_task = None
            logger.warning("Execution signal queue worker rebound to current event loop")
        self._queue_task = asyncio.create_task(
            self._process_signal_queue(),
            name="execution_signal_queue",
        )
        logger.warning("Execution signal queue worker started/restarted")

    def is_queue_worker_alive(self) -> bool:
        return bool(self._queue_task and not self._queue_task.done())

    async def _estimate_asset_usd(self, connector: Any, currency: str, total: float) -> float:
        if total <= 0:
            return 0.0
        if currency in STABLE_COINS:
            return float(total)
        try:
            quotes = await build_currency_usd_quotes(
                connector=connector,
                currencies=[currency],
                timeout_sec=1.6,
            )
            return float(total) * float(quotes.get(str(currency or "").upper(), 0.0) or 0.0)
        except Exception:
            return 0.0

    async def _refresh_equity(self, account_id: Optional[str] = None) -> float:
        total_usd = 0.0
        has_unpriced_assets = False
        failed_exchange_names: List[str] = []
        cached_eq = self._get_cached_equity_value(account_id)
        report_eq = 0.0
        if self._should_publish_equity(account_id):
            report_eq = float((risk_manager.get_risk_report().get("equity") or {}).get("current") or 0.0)

        scoped_connectors: List[Tuple[str, Any]] = []
        if account_id:
            exchange_name = account_manager.resolve_exchange(account_id, "binance")
            connector = await self._ensure_exchange_connector(exchange_name, account_id=account_id)
            if connector is not None:
                scoped_connectors.append((exchange_name, connector))
        else:
            for exchange_name in exchange_manager.get_connected_exchanges():
                connector = self._resolve_cached_exchange(exchange_name)
                if connector is not None:
                    scoped_connectors.append((exchange_name, connector))

        for exchange_name, connector in scoped_connectors:
            if not connector:
                continue
            try:
                if self._current_trading_mode() == "live" and str(exchange_name).lower() == "binance":
                    try:
                        snap = await asyncio.wait_for(
                            fetch_binance_live_wallet_snapshot_fast(account_id=account_id),
                            timeout=8.5,
                        )
                        snap_total = float((snap or {}).get("total_usd") or 0.0)
                        if snap_total > 0:
                            total_usd += snap_total
                            continue
                    except Exception as e:
                        logger.debug(f"Fast Binance equity snapshot unavailable in execution engine: {e}")

                balances = await connector.get_balance()
                unit_cache = self._asset_unit_usd_cache.setdefault(exchange_name, {})

                currencies = []
                for b in balances:
                    ccy = str(b.currency or "").upper()
                    total = float(b.total or 0.0)
                    if total <= 0 or ccy in STABLE_COINS:
                        continue
                    currencies.append(ccy)

                live_quotes = await build_currency_usd_quotes(
                    connector=connector,
                    currencies=currencies,
                    timeout_sec=1.6,
                    max_parallel=2,
                )
                for ccy, unit in live_quotes.items():
                    if unit and float(unit) > 0:
                        unit_cache[ccy] = float(unit)

                unpriced_assets = 0
                for b in balances:
                    ccy = str(b.currency or "").upper()
                    total = float(b.total or 0.0)
                    if total <= 0:
                        continue
                    unit_usd = 1.0 if ccy in STABLE_COINS else float(live_quotes.get(ccy, 0.0) or 0.0)
                    if unit_usd <= 0 and ccy not in STABLE_COINS:
                        unit_usd = float(unit_cache.get(ccy, 0.0) or 0.0)
                    if unit_usd <= 0:
                        unpriced_assets += 1
                        continue
                    total_usd += float(total) * float(unit_usd)

                if unpriced_assets > 0:
                    logger.debug(f"Equity valuation fallback on {exchange_name}: unpriced_assets={unpriced_assets}")
                    has_unpriced_assets = True
            except Exception as e:
                failed_exchange_names.append(str(exchange_name or "").lower())
                logger.debug(f"Failed to estimate equity on {exchange_name}: {e}")

        if total_usd > 0:
            candidate = float(total_usd)
            live_min_credible_equity = max(
                10.0,
                float(getattr(settings, "MIN_STRATEGY_ORDER_USD", 100.0) or 100.0),
            )
            if (
                self._current_trading_mode() == "live"
                and account_id is None
                and failed_exchange_names
                and len(scoped_connectors) > 1
                and candidate < live_min_credible_equity
            ):
                logger.warning(
                    "Skip incomplete low live equity snapshot in execution engine: "
                    f"candidate={candidate:.4f}, failed_exchanges={sorted(set(failed_exchange_names))}, "
                    f"cached={cached_eq:.4f}, report_eq={report_eq:.4f}"
                )
                return self._get_cached_equity_value(account_id)
            if (
                self._current_trading_mode() == "live"
                and report_eq > 100
                and candidate < report_eq * 0.35
            ):
                logger.warning(
                    f"Skip suspicious low live equity snapshot in execution engine: "
                    f"candidate={candidate:.4f}, report_eq={report_eq:.4f}"
                )
                candidate = float(report_eq)
            if (
                has_unpriced_assets
                and cached_eq > 0
                and candidate < cached_eq * 0.6
            ):
                logger.warning(
                    f"Skip abnormal equity drop in execution engine: "
                    f"cached={cached_eq:.4f}, new={candidate:.4f}"
                )
                candidate = float(cached_eq)
            # Avoid overwriting a stable cached value with transient tiny estimates.
            if self._current_trading_mode() == "paper" and candidate < 100 and cached_eq >= 100:
                candidate = float(cached_eq)
            self._set_cached_equity_value(candidate, account_id=account_id)

        return self._get_cached_equity_value(account_id)

    async def _get_account_equity(
        self,
        force: bool = False,
        *,
        account_id: Optional[str] = None,
    ) -> float:
        publish_equity = self._should_publish_equity(account_id)
        report_eq = (
            float((risk_manager.get_risk_report().get("equity") or {}).get("current") or 0.0)
            if publish_equity
            else 0.0
        )
        if self._current_trading_mode() == "paper":
            return await self.get_account_equity_snapshot(force=force)

        now = datetime.now(timezone.utc)
        cached_eq = self._get_cached_equity_value(account_id)
        updated_at = self._get_equity_updated_at(account_id)
        if not force:
            if publish_equity and report_eq > 100:
                if report_eq > cached_eq:
                    self._set_cached_equity_value(report_eq, account_id=account_id, updated_at=now)
                return float(report_eq)
            if (
                cached_eq > 100
                and updated_at
                and (now - updated_at).total_seconds() < max(30, int(self._equity_cache_seconds))
            ):
                return float(cached_eq)

        if (
            not force
            and updated_at
            and (now - updated_at).total_seconds() < self._equity_cache_seconds
        ):
            eq = cached_eq
        else:
            eq = await self._refresh_equity(account_id=account_id)

        if eq <= 0:
            if report_eq > 0:
                eq = report_eq
            elif cached_eq > 0:
                eq = cached_eq
        elif publish_equity and self._current_trading_mode() == "live" and report_eq > 100 and eq < report_eq * 0.35:
            eq = report_eq

        if self._current_trading_mode() == "paper" and eq < 100:
            eq = max(eq, float(getattr(settings, "PAPER_INITIAL_EQUITY", 10000.0) or 10000.0))

        return float(eq)

    async def get_account_equity_snapshot(self, force: bool = False) -> float:
        """Public equity snapshot for dashboard/risk alignment."""
        if self._current_trading_mode() == "live":
            return await self._get_account_equity(force=force)

        if self._paper_equity_anchor < 100:
            self._paper_equity_anchor = float(settings.PAPER_INITIAL_EQUITY)

        realized = float(position_manager.get_total_realized_pnl() or 0.0)
        unrealized = float(position_manager.get_total_pnl() or 0.0)
        raw_mark_equity = float(
            self._paper_equity_anchor + realized + unrealized - float(self._paper_total_fees_usd or 0.0)
        )
        if raw_mark_equity <= 0:
            logger.warning(
                "Paper equity dropped below zero; clamp to floor for risk visibility. "
                f"anchor={self._paper_equity_anchor:.4f}, realized={realized:.4f}, "
                f"unrealized={unrealized:.4f}, fees={float(self._paper_total_fees_usd or 0.0):.4f}"
            )
            mark_equity = max(1.0, float(self._paper_equity_anchor) * 0.001)
        else:
            mark_equity = raw_mark_equity

        self._cached_equity = float(mark_equity)
        self._equity_updated_at = datetime.now(timezone.utc)
        risk_manager.update_equity(self._cached_equity)
        runtime_state.update_equity_snapshot(self._cached_equity, updated_at=self._equity_updated_at)
        return float(self._cached_equity)

    async def _resolve_price(
        self,
        exchange: str,
        symbol: str,
        preferred_price: Optional[float] = None,
        *,
        account_id: Optional[str] = None,
    ) -> float:
        fail_closed = bool(
            self._current_trading_mode() == "live"
            and str(getattr(settings, "MARKET_WS_MODE", "off") or "off").strip().lower() == "strategy_primary"
            and bool(getattr(settings, "MARKET_WS_FAIL_CLOSED_FOR_LIVE", True))
        )
        if preferred_price and preferred_price > 0 and not fail_closed:
            return float(preferred_price)
        connector = self._resolve_cached_exchange(exchange, account_id=account_id)
        if not connector and not fail_closed:
            return 0.0
        try:
            result = await get_realtime_price(
                exchange,
                symbol,
                connector=connector,
                max_age_sec=float(getattr(settings, "MARKET_WS_SYMBOL_MAX_AGE_SEC", 10.0) or 10.0),
                allow_rest_fallback=True,
                fail_closed=fail_closed,
            )
            return float(result.price or 0.0) if result.ok else 0.0
        except PriceUnavailableError:
            if fail_closed:
                raise
            return 0.0
        except Exception:
            return 0.0

    async def _resolve_order_context(
        self,
        exchange: str,
        symbol: str,
        quantity: float,
        preferred_price: Optional[float],
    ) -> Tuple[float, float]:
        price = await self._resolve_price(exchange, symbol, preferred_price)
        order_value = float(quantity or 0.0) * float(price or 0.0)
        return float(price or 0.0), float(order_value or 0.0)

    @staticmethod
    def _safe_nonnegative_float(value: Any, default: float = 0.0) -> float:
        try:
            out = float(value)
            if out < 0:
                return 0.0
            return out
        except Exception:
            return float(default)

    @staticmethod
    def _order_status_value(order_status: Any) -> str:
        return str(getattr(order_status, "value", order_status) or "").strip().lower()

    @classmethod
    def _resolved_order_fill_qty(cls, order: Any, requested_qty: Any) -> float:
        filled = cls._safe_nonnegative_float(getattr(order, "filled", 0.0), 0.0)
        if filled > 0:
            return filled
        if cls._order_status_value(getattr(order, "status", "")) == "closed":
            amount = cls._safe_nonnegative_float(getattr(order, "amount", 0.0), 0.0)
            if amount > 0:
                return amount
            return cls._safe_nonnegative_float(requested_qty, 0.0)
        return 0.0

    @staticmethod
    def _safe_float(value: Any, default: float = 0.0) -> float:
        try:
            out = float(value)
        except Exception:
            return float(default)
        if not math.isfinite(out):
            return float(default)
        return out

    @staticmethod
    def _safe_ratio(value: Any, default: float = 0.0) -> float:
        try:
            out = float(value)
        except Exception:
            return float(default)
        if not math.isfinite(out):
            return float(default)
        return max(0.0, min(out, 1.0))

    @classmethod
    def _live_trade_row_net_pnl_usd(cls, row: Dict[str, Any]) -> float:
        if row.get("net_pnl_usd") is not None:
            return cls._safe_float(row.get("net_pnl_usd"), 0.0)
        recorded = cls._safe_float(row.get("pnl"), 0.0)
        slippage_cost_usd = cls._safe_nonnegative_float(row.get("slippage_cost_usd"), 0.0)
        return recorded - slippage_cost_usd

    @classmethod
    def _live_trade_row_gross_pnl_usd(cls, row: Dict[str, Any]) -> float:
        if row.get("gross_pnl_usd") is not None:
            return cls._safe_float(row.get("gross_pnl_usd"), 0.0)
        if row.get("net_pnl_usd") is not None:
            return (
                cls._safe_float(row.get("net_pnl_usd"), 0.0)
                + cls._safe_nonnegative_float(row.get("fee_usd"), 0.0)
                + cls._safe_nonnegative_float(row.get("slippage_cost_usd"), 0.0)
            )
        return cls._safe_float(row.get("pnl"), 0.0) + cls._safe_nonnegative_float(row.get("fee_usd"), 0.0)

    @classmethod
    def _live_trade_row_position_side(cls, row: Dict[str, Any]) -> str:
        action = str(row.get("action") or "").strip().lower()
        side = str(row.get("side") or "").strip().lower()
        if action == "close":
            return "long" if side in {"sell", "short"} else "short"
        return "long" if side in {"buy", "long"} else "short"

    @classmethod
    def _live_default_fee_rate(cls) -> float:
        return min(
            1.0,
            cls._safe_nonnegative_float(
                getattr(settings, "LIVE_FEE_RATE", 0.0004),
                0.0004,
            ),
        )

    @classmethod
    def _live_default_slippage_bps(cls) -> float:
        return min(
            10000.0,
            cls._safe_nonnegative_float(
                getattr(settings, "LIVE_SLIPPAGE_BPS", getattr(settings, "PAPER_SLIPPAGE_BPS", 0.0)),
                0.0,
            ),
        )

    @classmethod
    def _estimate_live_default_costs(
        cls,
        *,
        fill_price: Any = None,
        quantity: Any = None,
        notional: Any = None,
    ) -> Dict[str, float]:
        notional_usd = cls._safe_nonnegative_float(notional, 0.0)
        if notional_usd <= 0:
            notional_usd = (
                cls._safe_nonnegative_float(fill_price, 0.0)
                * cls._safe_nonnegative_float(quantity, 0.0)
            )
        fee_rate = cls._live_default_fee_rate()
        slippage_bps = cls._live_default_slippage_bps()
        return {
            "notional": float(notional_usd),
            "fee_rate": float(fee_rate),
            "slippage_bps": float(slippage_bps),
            "fee_usd": float(notional_usd * fee_rate) if notional_usd > 0 and fee_rate > 0 else 0.0,
            "slippage_cost_usd": (
                float(notional_usd * (slippage_bps / 10000.0))
                if notional_usd > 0 and slippage_bps > 0
                else 0.0
            ),
        }

    @classmethod
    def _with_live_trade_review_cost_defaults(cls, row: Dict[str, Any]) -> Dict[str, Any]:
        if str(row.get("mode") or "live").strip().lower() not in {"", "live"}:
            return row

        fee_usd = cls._safe_nonnegative_float(row.get("fee_usd"), 0.0)
        slippage_cost_usd = cls._safe_nonnegative_float(row.get("slippage_cost_usd"), 0.0)
        defaults = cls._estimate_live_default_costs(
            fill_price=row.get("fill_price"),
            quantity=row.get("quantity"),
            notional=row.get("notional"),
        )
        added_default = False
        hydrated = dict(row)

        if fee_usd <= 0 and defaults["fee_usd"] > 0:
            fee_usd = defaults["fee_usd"]
            hydrated["fee_usd"] = float(fee_usd)
            if not str(hydrated.get("fee_source") or "").strip():
                hydrated["fee_source"] = "live_default_fee_rate"
            added_default = True

        if slippage_cost_usd <= 0 and defaults["slippage_cost_usd"] > 0:
            slippage_cost_usd = defaults["slippage_cost_usd"]
            hydrated["slippage_cost_usd"] = float(slippage_cost_usd)
            if not str(hydrated.get("slippage_source") or "").strip():
                hydrated["slippage_source"] = "live_default_slippage_bps"
            hydrated["slippage_bps"] = float(
                cls._safe_nonnegative_float(hydrated.get("slippage_bps"), 0.0)
                or defaults["slippage_bps"]
            )
            if cls._safe_nonnegative_float(hydrated.get("slippage_reference_price"), 0.0) <= 0:
                hydrated["slippage_reference_price"] = cls._safe_nonnegative_float(row.get("fill_price"), 0.0)
            added_default = True

        hydrated["cost_usd"] = float(fee_usd + slippage_cost_usd)
        if added_default:
            old_fee = cls._safe_nonnegative_float(row.get("fee_usd"), 0.0)
            old_slippage = cls._safe_nonnegative_float(row.get("slippage_cost_usd"), 0.0)
            if row.get("gross_pnl_usd") is not None:
                gross_pnl_usd = cls._safe_float(row.get("gross_pnl_usd"), 0.0)
            elif row.get("net_pnl_usd") is not None:
                gross_pnl_usd = cls._safe_float(row.get("net_pnl_usd"), 0.0) + old_fee + old_slippage
            else:
                gross_pnl_usd = cls._safe_float(row.get("pnl"), 0.0) + old_fee + old_slippage
            net_pnl_usd = gross_pnl_usd - fee_usd - slippage_cost_usd
            hydrated["gross_pnl_usd"] = float(gross_pnl_usd)
            hydrated["net_pnl_usd"] = float(net_pnl_usd)
            hydrated["pnl"] = float(net_pnl_usd)
            hydrated["cost_estimated"] = True
        return hydrated

    @classmethod
    def _build_live_trade_review_summary(cls, items: List[Dict[str, Any]]) -> Dict[str, Any]:
        summary: Dict[str, Any] = {
            "trade_count": len(items),
            "entry_count": 0,
            "close_count": 0,
            "winning_close_count": 0,
            "losing_close_count": 0,
            "gross_pnl_usd": 0.0,
            "fee_usd": 0.0,
            "slippage_cost_usd": 0.0,
            "cost_usd": 0.0,
            "net_pnl_usd": 0.0,
            "win_rate": None,
            "profit_factor": None,
            "avg_holding_minutes": None,
            "latest_trade_at": None,
            "dominant_symbol": None,
        }
        if not items:
            return summary

        symbol_counter: Counter[str] = Counter()
        holding_minutes: List[float] = []
        open_stacks: Dict[Tuple[str, str], List[datetime]] = {}
        positive_close_pnl = 0.0
        negative_close_pnl = 0.0

        for row in items:
            symbol = str(row.get("symbol") or "").strip()
            action = str(row.get("action") or "").strip().lower()
            symbol_counter[symbol] += 1
            summary["latest_trade_at"] = row.get("timestamp") or summary["latest_trade_at"]

            fee_usd = cls._safe_nonnegative_float(row.get("fee_usd"), 0.0)
            slippage_cost_usd = cls._safe_nonnegative_float(row.get("slippage_cost_usd"), 0.0)
            gross_pnl_usd = cls._live_trade_row_gross_pnl_usd(row)
            net_pnl_usd = cls._live_trade_row_net_pnl_usd(row)
            summary["gross_pnl_usd"] += gross_pnl_usd
            summary["fee_usd"] += fee_usd
            summary["slippage_cost_usd"] += slippage_cost_usd
            summary["cost_usd"] += fee_usd + slippage_cost_usd
            summary["net_pnl_usd"] += net_pnl_usd

            position_side = cls._live_trade_row_position_side(row)
            stack_key = (str(symbol or "").strip().upper().replace("-", "/"), position_side)
            trade_dt: Optional[datetime] = None
            ts_raw = str(row.get("timestamp") or "").strip()
            if ts_raw:
                with contextlib.suppress(ValueError):
                    trade_dt = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                    if trade_dt.tzinfo is None:
                        trade_dt = trade_dt.replace(tzinfo=timezone.utc)

            if action == "close":
                summary["close_count"] += 1
                if net_pnl_usd > 0:
                    summary["winning_close_count"] += 1
                    positive_close_pnl += net_pnl_usd
                elif net_pnl_usd < 0:
                    summary["losing_close_count"] += 1
                    negative_close_pnl += abs(net_pnl_usd)
                stack = open_stacks.get(stack_key) or []
                if stack and trade_dt is not None:
                    opened_at = stack.pop()
                    holding_minutes.append(max(0.0, (trade_dt - opened_at).total_seconds()) / 60.0)
            else:
                summary["entry_count"] += 1
                if trade_dt is not None:
                    open_stacks.setdefault(stack_key, []).append(trade_dt)

        if summary["close_count"] > 0:
            summary["win_rate"] = round(
                float(summary["winning_close_count"]) / float(summary["close_count"]),
                6,
            )
        if positive_close_pnl > 0 and negative_close_pnl > 0:
            summary["profit_factor"] = round(positive_close_pnl / negative_close_pnl, 6)
        elif positive_close_pnl > 0 and negative_close_pnl <= 0:
            summary["profit_factor"] = None
        if holding_minutes:
            summary["avg_holding_minutes"] = round(sum(holding_minutes) / len(holding_minutes), 4)
        if symbol_counter:
            summary["dominant_symbol"] = symbol_counter.most_common(1)[0][0]

        for key in ("gross_pnl_usd", "fee_usd", "slippage_cost_usd", "cost_usd", "net_pnl_usd"):
            summary[key] = round(float(summary[key]), 4)
        return summary

    def get_strategy_position_cap_notional(
        self,
        *,
        account_equity: Optional[float],
        strategy_allocation: float,
    ) -> float:
        equity = self._safe_nonnegative_float(account_equity, 0.0)
        if equity <= 0:
            return 0.0
        single_cap = equity * float(risk_manager.max_position_size or 0.1)
        alloc_ratio = self._safe_ratio(strategy_allocation, 0.0)
        alloc_cap = equity * alloc_ratio if alloc_ratio > 0 else single_cap
        return max(0.0, min(single_cap, alloc_cap if alloc_ratio > 0 else single_cap))

    def _resolve_position_notional(self, position: Optional[Any], *, fallback_price: Optional[float] = None) -> float:
        if position is None:
            return 0.0
        value = self._safe_nonnegative_float(getattr(position, "value", 0.0), 0.0)
        if value > 0:
            return value
        qty = self._safe_nonnegative_float(getattr(position, "quantity", 0.0), 0.0)
        if qty <= 0:
            return 0.0
        for raw_price in (
            getattr(position, "current_price", 0.0),
            getattr(position, "entry_price", 0.0),
            fallback_price,
        ):
            price = self._safe_nonnegative_float(raw_price, 0.0)
            if price > 0:
                return qty * price
        return 0.0

    def _pair_group_exposure(
        self,
        *,
        strategy_name: Optional[str],
        pair_group_id: str,
        symbol: str,
        fallback_price: Optional[float] = None,
    ) -> Tuple[float, float]:
        if not strategy_name or not pair_group_id:
            return 0.0, 0.0
        target_symbol = str(symbol or "").strip().upper()
        group_exposure = 0.0
        leg_exposure = 0.0
        for position in position_manager.get_positions_by_strategy(strategy_name):
            metadata = dict(getattr(position, "metadata", {}) or {})
            if str(metadata.get("pair_group_id") or "").strip() != pair_group_id:
                continue
            notional = self._resolve_position_notional(position, fallback_price=fallback_price)
            if notional <= 0:
                continue
            group_exposure += notional
            if str(getattr(position, "symbol", "") or "").strip().upper() == target_symbol:
                leg_exposure += notional
        return float(group_exposure), float(leg_exposure)

    @staticmethod
    def _safe_positive_float(value: Any, default: Optional[float] = None) -> Optional[float]:
        try:
            out = float(value)
            if out <= 0:
                return default
            return out
        except Exception:
            return default

    @staticmethod
    def _safe_protective_pct(value: Any) -> Optional[float]:
        try:
            out = float(value)
            if 0 < out < 1:
                return out
            return None
        except Exception:
            return None

    @staticmethod
    def _normalize_exit_template_name(value: Any) -> Optional[str]:
        raw = str(value or "").strip()
        if not raw or raw.lower() == "original":
            return None
        return raw

    @staticmethod
    def _kline_numeric_field(item: Any, field_name: str) -> Optional[float]:
        if isinstance(item, dict):
            value = item.get(field_name)
        else:
            value = getattr(item, field_name, None)
        try:
            out = float(value)
        except Exception:
            return None
        if not math.isfinite(out) or out <= 0:
            return None
        return out

    @classmethod
    def _estimate_atr_pct_from_klines(
        cls,
        klines: Optional[List[Any]],
        *,
        reference_price: Optional[float],
        period: int = 14,
    ) -> Optional[float]:
        items = list(klines or [])
        if not items:
            return None

        true_ranges: List[float] = []
        prev_close: Optional[float] = None
        last_close: Optional[float] = None
        for item in items:
            high = cls._kline_numeric_field(item, "high")
            low = cls._kline_numeric_field(item, "low")
            close = cls._kline_numeric_field(item, "close")
            if high is None or low is None or close is None:
                continue
            intrabar_range = max(0.0, float(high) - float(low))
            if prev_close is None:
                tr = intrabar_range
            else:
                tr = max(
                    intrabar_range,
                    abs(float(high) - float(prev_close)),
                    abs(float(low) - float(prev_close)),
                )
            true_ranges.append(float(tr))
            prev_close = float(close)
            last_close = float(close)

        if not true_ranges:
            return None

        atr_window = true_ranges[-max(1, int(period or 14)) :]
        atr_value = sum(float(v) for v in atr_window) / float(len(atr_window))
        price = cls._safe_positive_float(reference_price, last_close)
        if price is None or price <= 0:
            return None
        atr_pct = atr_value / float(price)
        return atr_pct if 0 < atr_pct < 1 else None

    async def _estimate_exit_template_atr_pct(
        self,
        *,
        exchange: str,
        symbol: str,
        timeframe: str,
        reference_price: Optional[float],
        period: int = 14,
    ) -> Optional[float]:
        connector = exchange_manager.get_exchange(exchange)
        if connector is None:
            return None
        try:
            klines = await connector.get_klines(
                symbol,
                timeframe,
                limit=max(30, int(period or 14) * 3),
            )
        except Exception as exc:
            logger.debug(
                "Exit template ATR estimate failed: "
                f"exchange={exchange} symbol={symbol} timeframe={timeframe} error={exc}"
            )
            return None
        return self._estimate_atr_pct_from_klines(
            list(klines or []),
            reference_price=reference_price,
            period=period,
        )

    async def _apply_exit_template_runtime_overrides(
        self,
        *,
        signal: Signal,
        trade_policy: Dict[str, Any],
        exchange: str,
        entry_price: float,
    ) -> None:
        template_name = self._normalize_exit_template_name(trade_policy.get("exit_template"))
        config = dict(trade_policy.get("exit_template_config") or {})
        if not template_name or not config:
            return

        metadata = dict(signal.metadata or {})
        timeframe = str(metadata.get("timeframe") or trade_policy.get("timeframe") or "1h").strip() or "1h"
        atr_pct = self._safe_positive_float(metadata.get("atr_pct"))
        if atr_pct is not None and atr_pct >= 1:
            atr_pct = atr_pct / 100.0
        if atr_pct is not None and atr_pct <= 0:
            atr_pct = None

        uses_atr = (
            str(config.get("initial_stop_mode") or "none").lower() == "atr"
            or str(config.get("trailing_mode") or "none").lower() == "atr"
        )
        if atr_pct is None and uses_atr:
            atr_pct = await self._estimate_exit_template_atr_pct(
                exchange=exchange,
                symbol=str(signal.symbol or ""),
                timeframe=timeframe,
                reference_price=entry_price,
                period=max(1, int(config.get("atr_period") or 14)),
            )

        stop_pct_candidates: List[float] = []
        fixed_stop_loss_pct = self._safe_protective_pct(config.get("fixed_stop_loss_pct"))
        fixed_take_profit_pct = self._safe_protective_pct(config.get("fixed_take_profit_pct"))
        if fixed_stop_loss_pct is not None:
            stop_pct_candidates.append(float(fixed_stop_loss_pct))
        if (
            str(config.get("initial_stop_mode") or "none").lower() == "atr"
            and atr_pct is not None
            and float(config.get("initial_stop_atr_mult") or 0.0) > 0
        ):
            stop_pct_candidates.append(float(config.get("initial_stop_atr_mult") or 0.0) * float(atr_pct))

        effective_stop_pct = None
        if stop_pct_candidates:
            effective_stop_pct = min(float(v) for v in stop_pct_candidates if float(v) > 0)

        trailing_stop_pct = None
        if (
            str(config.get("trailing_mode") or "none").lower() == "atr"
            and atr_pct is not None
            and float(config.get("trailing_atr_mult") or 0.0) > 0
        ):
            trailing_stop_pct = float(config.get("trailing_atr_mult") or 0.0) * float(atr_pct)

        if effective_stop_pct is not None and metadata.get("stop_loss_pct") is None:
            metadata["stop_loss_pct"] = float(effective_stop_pct)
        if fixed_take_profit_pct is not None and metadata.get("take_profit_pct") is None:
            metadata["take_profit_pct"] = float(fixed_take_profit_pct)
        if trailing_stop_pct is not None and metadata.get("trailing_stop_pct") is None:
            metadata["trailing_stop_pct"] = float(trailing_stop_pct)
            metadata.pop("trailing_stop_distance", None)

        risk_pct = self._safe_protective_pct(effective_stop_pct)
        if bool(config.get("breakeven_enabled")) and risk_pct is not None:
            trigger_pct = max(0.0001, float(config.get("breakeven_trigger_r") or 1.0) * float(risk_pct))
            metadata["profit_protect_enabled"] = True
            metadata["profit_protect_trigger_pct"] = float(trigger_pct)
            metadata["profit_protect_lock_pct"] = 0.001

        if bool(config.get("partial_take_profit_enabled")) and risk_pct is not None:
            trigger_pct = max(0.0001, float(config.get("partial_take_profit_r") or 1.5) * float(risk_pct))
            partial_fraction = min(0.95, max(0.05, float(config.get("partial_take_profit_ratio") or 0.5)))
            metadata["partial_take_profit_enabled"] = True
            metadata["partial_take_profit_trigger_pct"] = float(trigger_pct)
            metadata["partial_take_profit_fraction"] = float(partial_fraction)
            if trailing_stop_pct is not None:
                metadata["post_partial_trailing_stop_pct"] = float(trailing_stop_pct)
                metadata["post_partial_trailing_activation_pct"] = max(
                    0.0001,
                    float(config.get("trailing_activation_r") or 2.0) * float(risk_pct),
                )
            metadata["preserve_take_profit_after_partial"] = bool(fixed_take_profit_pct is not None)

        if bool(config.get("time_stop_enabled")):
            max_bars = max(1, int(config.get("max_bars_in_trade") or 1))
            timeframe_minutes = max(1, int(parse_timeframe_minutes(timeframe)))
            time_stop_minutes = max(1, max_bars * timeframe_minutes)
            metadata["time_stop_enabled"] = True
            metadata["max_bars_in_trade"] = int(max_bars)
            metadata["time_stop_timeframe"] = timeframe
            metadata["time_stop_minutes"] = int(time_stop_minutes)
            metadata["time_stop_deadline_at"] = (
                datetime.now(timezone.utc) + timedelta(minutes=time_stop_minutes)
            ).isoformat()

        metadata["exit_template"] = str(trade_policy.get("exit_template") or template_name)
        metadata["runtime_exit_template_managed"] = True
        metadata["outage_protection_enabled"] = False
        if atr_pct is not None:
            metadata["atr_pct"] = float(atr_pct)
            metadata["profit_management_atr_pct"] = float(atr_pct)
        signal.metadata = metadata

    @staticmethod
    def _as_utc_datetime(value: Any) -> Optional[datetime]:
        if value is None:
            return None
        if isinstance(value, datetime):
            dt = value
        else:
            text = str(value or "").strip()
            if not text:
                return None
            try:
                dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except Exception:
                return None
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)

    def _is_position_time_stop_due(self, position: Any) -> bool:
        metadata = dict(getattr(position, "metadata", {}) or {})
        if not bool(metadata.get("time_stop_enabled")):
            return False

        now_utc = datetime.now(timezone.utc)
        deadline = self._as_utc_datetime(metadata.get("time_stop_deadline_at"))
        if deadline is not None:
            return now_utc >= deadline

        hold_minutes = self._safe_nonnegative_float(metadata.get("time_stop_minutes"), 0.0)
        if hold_minutes <= 0:
            max_bars = max(1, int(metadata.get("max_bars_in_trade") or 1))
            timeframe = str(metadata.get("time_stop_timeframe") or metadata.get("timeframe") or "1h").strip() or "1h"
            hold_minutes = float(max(1, max_bars * int(parse_timeframe_minutes(timeframe))))
        opened_at = self._as_utc_datetime(getattr(position, "opened_at", None))
        if opened_at is None or hold_minutes <= 0:
            return False
        return now_utc >= opened_at + timedelta(minutes=hold_minutes)

    @staticmethod
    def _merge_position_metadata(
        current: Optional[Dict[str, Any]],
        updates: Optional[Dict[str, Any]],
        *,
        source: Optional[str] = None,
        reduce_only: Optional[bool] = None,
        reset_profit_management_state: bool = False,
    ) -> Dict[str, Any]:
        merged: Dict[str, Any] = {}
        if isinstance(current, dict):
            merged.update(current)
        if reset_profit_management_state:
            for key in _PROFIT_MANAGEMENT_STATE_KEYS:
                merged.pop(key, None)
        if isinstance(updates, dict):
            merged.update(dict(updates))
        if source is not None:
            merged["source"] = source
        if reduce_only is not None:
            merged["reduce_only"] = bool(reduce_only)
        return merged

    @staticmethod
    def _position_belongs_to_strategy(position: Any, strategy_name: Optional[str]) -> bool:
        target_strategy = str(strategy_name or "").strip()
        if not target_strategy:
            return True
        if position is None:
            return False

        position_strategy = str(getattr(position, "strategy", "") or "").strip()
        if position_strategy == target_strategy:
            return True

        metadata = getattr(position, "metadata", None)
        if isinstance(metadata, dict):
            for key in ("strategy_name", "registered_strategy_name"):
                if str(metadata.get(key) or "").strip() == target_strategy:
                    return True
        return False

    @staticmethod
    def _requires_strategy_position_isolation(signal: Signal) -> bool:
        metadata = dict(getattr(signal, "metadata", {}) or {})
        if bool(metadata.get("strategy_position_isolation")):
            return True
        source = str(metadata.get("source") or "").strip().lower()
        return source == "ai_autonomous_agent"

    @staticmethod
    def _strategy_lookup_value(strategy_name: Optional[str]) -> str:
        return str(strategy_name or "").strip()

    def _resolve_local_position(
        self,
        *,
        exchange: str,
        symbol: str,
        account_id: str,
        strategy_name: Optional[str] = None,
        require_strategy_match: bool = False,
    ) -> Optional[Any]:
        lookup_strategy = self._strategy_lookup_value(strategy_name) if require_strategy_match else None
        return position_manager.get_position(
            exchange,
            symbol,
            account_id=account_id,
            strategy=lookup_strategy,
        )

    def _get_foreign_local_position(
        self,
        *,
        exchange: str,
        symbol: str,
        account_id: str,
        strategy_name: Optional[str],
    ) -> Optional[Any]:
        position = position_manager.get_position(exchange, symbol, account_id=account_id)
        if position is None:
            return None
        if self._position_belongs_to_strategy(position, strategy_name):
            return None
        return position

    def _record_strategy_isolation_block(
        self,
        *,
        signal: Signal,
        exchange: str,
        account_id: str,
        foreign_position: Optional[Any],
    ) -> None:
        foreign_strategy = str(getattr(foreign_position, "strategy", "") or "").strip()
        foreign_side = str(getattr(getattr(foreign_position, "side", None), "value", "") or "").strip().lower()
        self._signal_diagnostics["last_result"] = {
            "status": "strategy_position_isolation_blocked",
            "strategy": signal.strategy_name,
            "symbol": signal.symbol,
            "exchange": exchange,
            "account_id": account_id,
            "reason": "foreign_strategy_position_present",
            "foreign_strategy": foreign_strategy,
            "foreign_side": foreign_side,
        }
        self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
        logger.warning(
            "Strategy position isolation blocked signal execution: "
            f"strategy={signal.strategy_name} symbol={signal.symbol} exchange={exchange} "
            f"account_id={account_id} foreign_strategy={foreign_strategy or 'unknown'} "
            f"foreign_side={foreign_side or 'unknown'}"
        )

    def _effective_profit_management_metadata(self, position: Any) -> Dict[str, Any]:
        metadata = dict(getattr(position, "metadata", {}) or {})
        source = str(metadata.get("source") or "").strip().lower()
        strategy = str(getattr(position, "strategy", "") or "").strip().lower()
        is_autonomous_position = bool(
            metadata.get("agent_provider")
            or metadata.get("agent_model")
            or source == "ai_autonomous_agent"
            or strategy == "ai_autonomousagent"
        )
        is_strategy_position = bool(
            is_autonomous_position
            or source == "strategy"
            or metadata.get("runtime_exit_template_managed")
            or metadata.get("is_strategy_isolated")
            or (strategy and strategy not in {"manual", "risk"})
        )
        if not is_strategy_position:
            return metadata
        changed = False
        if metadata.get("tier2_managed") is None:
            metadata["tier2_managed"] = True
            changed = True

        atr_pct = self._safe_protective_pct(metadata.get("profit_management_atr_pct"))
        if atr_pct is not None:
            atr_defaults = {
                "profit_protect_enabled": True,
                "profit_protect_trigger_pct": max(0.0001, float(atr_pct)),
                "profit_protect_lock_pct": 0.001,
                "partial_take_profit_enabled": True,
                "partial_take_profit_trigger_pct": max(0.0001, float(atr_pct) * 1.5),
                "partial_take_profit_fraction": 0.5,
                "post_partial_trailing_stop_pct": max(0.0001, float(atr_pct) * 1.2),
                "post_partial_trailing_activation_pct": max(0.0001, float(atr_pct) * 2.0),
            }
            for key, value in atr_defaults.items():
                if metadata.get(key) is None:
                    metadata[key] = value
                    changed = True

        for key, value in _AUTONOMOUS_PROFIT_MANAGEMENT_DEFAULTS.items():
            if metadata.get(key) is None:
                metadata[key] = value
                changed = True

        if metadata.get("time_stop_enabled") is None:
            timeframe = str(metadata.get("timeframe") or metadata.get("time_stop_timeframe") or "1h").strip() or "1h"
            max_bars = max(1, int(metadata.get("max_bars_in_trade") or _DEFAULT_STRATEGY_TIME_STOP_MAX_BARS))
            time_stop_minutes = max(1, max_bars * int(parse_timeframe_minutes(timeframe)))
            metadata["time_stop_enabled"] = True
            metadata["max_bars_in_trade"] = int(max_bars)
            metadata["time_stop_timeframe"] = timeframe
            metadata["time_stop_minutes"] = int(time_stop_minutes)
            changed = True
        if bool(metadata.get("time_stop_enabled")) and not metadata.get("time_stop_deadline_at"):
            hold_minutes = self._safe_nonnegative_float(metadata.get("time_stop_minutes"), 0.0)
            if hold_minutes <= 0:
                timeframe = str(metadata.get("time_stop_timeframe") or metadata.get("timeframe") or "1h").strip() or "1h"
                max_bars = max(1, int(metadata.get("max_bars_in_trade") or _DEFAULT_STRATEGY_TIME_STOP_MAX_BARS))
                hold_minutes = float(max(1, max_bars * int(parse_timeframe_minutes(timeframe))))
                metadata["time_stop_minutes"] = int(hold_minutes)
            metadata["time_stop_deadline_at"] = (datetime.now(timezone.utc) + timedelta(minutes=hold_minutes)).isoformat()
            changed = True

        if changed:
            position.metadata = metadata
        return metadata

    @staticmethod
    def _position_profit_pct(position: Any) -> float:
        try:
            return float(getattr(position, "unrealized_pnl_pct", 0.0) or 0.0)
        except Exception:
            return 0.0

    @staticmethod
    def _is_more_protective_stop(
        side: Any,
        candidate_stop: Optional[float],
        current_stop: Optional[float],
    ) -> bool:
        if candidate_stop is None or float(candidate_stop) <= 0:
            return False
        if current_stop is None or float(current_stop) <= 0:
            return True
        if side == PositionSide.SHORT:
            return float(candidate_stop) < float(current_stop) - 1e-12
        return float(candidate_stop) > float(current_stop) + 1e-12

    @staticmethod
    def _is_tighter_trailing_pct(
        candidate_pct: Optional[float],
        current_pct: Optional[float],
    ) -> bool:
        if candidate_pct is None or float(candidate_pct) <= 0:
            return False
        if current_pct is None or float(current_pct) <= 0:
            return True
        return float(candidate_pct) < float(current_pct) - 1e-12

    def _entry_lock_stop_price(self, position: Any, lock_pct: Any) -> Optional[float]:
        pct = self._safe_protective_pct(lock_pct)
        entry_price = self._safe_positive_float(getattr(position, "entry_price", None))
        if pct is None or entry_price is None:
            return None
        if getattr(position, "side", None) == PositionSide.SHORT:
            return entry_price * (1.0 - pct)
        return entry_price * (1.0 + pct)

    def _apply_position_stop_loss(
        self,
        position: Any,
        *,
        stop_price: Optional[float],
        metadata_flag: Optional[str] = None,
        event: Optional[str] = None,
    ) -> bool:
        if not self._is_more_protective_stop(
            getattr(position, "side", None),
            stop_price,
            getattr(position, "stop_loss", None),
        ):
            return False
        position.stop_loss = float(stop_price)
        metadata = dict(getattr(position, "metadata", {}) or {})
        now_iso = datetime.now(timezone.utc).isoformat()
        if metadata_flag:
            metadata[metadata_flag] = True
            metadata[f"{metadata_flag}_at"] = now_iso
        if event:
            metadata["profit_management_last_event"] = event
        position.metadata = metadata
        return True

    def _apply_position_trailing_pct(
        self,
        position: Any,
        *,
        trailing_pct: Any,
        current_price: Optional[float] = None,
        event: Optional[str] = None,
    ) -> bool:
        pct = self._safe_protective_pct(trailing_pct)
        current_pct = self._safe_protective_pct(getattr(position, "trailing_stop_pct", None))
        if pct is None or not self._is_tighter_trailing_pct(pct, current_pct):
            return False
        position.trailing_stop_pct = float(pct)
        position.trailing_stop_distance = None
        refresh_price = self._safe_positive_float(
            current_price,
            self._safe_positive_float(getattr(position, "current_price", None)),
        )
        if refresh_price is not None:
            position.update_price(refresh_price)
        metadata = dict(getattr(position, "metadata", {}) or {})
        if event:
            metadata["profit_management_last_event"] = event
        position.metadata = metadata
        return True

    def _calculate_partial_take_profit_quantity(
        self,
        position: Any,
        *,
        current_price: float,
        fraction: Any,
    ) -> Tuple[float, str]:
        quantity = self._safe_nonnegative_float(getattr(position, "quantity", 0.0), 0.0)
        price = self._safe_nonnegative_float(current_price, 0.0)
        if quantity <= 0 or price <= 0:
            return 0.0, "invalid_position"
        raw_fraction = self._safe_nonnegative_float(fraction, 0.5)
        partial_fraction = min(0.95, max(0.05, float(raw_fraction or 0.5)))
        close_qty = quantity * partial_fraction
        remaining_qty = max(0.0, quantity - close_qty)
        if close_qty <= 0 or remaining_qty <= 0:
            return 0.0, "invalid_partial_fraction"
        min_notional = max(1.0, float(getattr(settings, "MIN_STRATEGY_ORDER_USD", 100.0) or 100.0))
        close_notional = close_qty * price
        remaining_notional = remaining_qty * price
        if close_notional + 1e-9 < min_notional:
            return 0.0, "partial_notional_below_min"
        if remaining_notional + 1e-9 < min_notional:
            return 0.0, "remaining_notional_below_min"
        return float(close_qty), ""

    async def _execute_position_partial_take_profit(
        self,
        position: Any,
        *,
        current_price: float,
    ) -> Dict[str, Any]:
        metadata = self._effective_profit_management_metadata(position)
        pending_id = metadata.get("partial_take_profit_pending_order_id")
        if pending_id:
            pending = await order_manager.get_order(
                str(pending_id), position.symbol, position.exchange,
                trading_mode=self._current_trading_mode(), account_id=position.account_id,
            )
            if pending is None:
                return {"applied": False, "reason": "pending_order_unknown"}
            status = self._order_status_value(getattr(pending, "status", "open"))
            if status not in {"closed", "canceled", "expired", "rejected"}:
                return {"applied": False, "reason": "pending_fill"}
            filled = float(getattr(pending, "filled", 0.0) or 0.0)
            initial_qty = float(metadata.get("partial_take_profit_pending_position_qty") or 0.0)
            if float(position.quantity or 0.0) > initial_qty - filled + 1e-12:
                return {"applied": False, "reason": "pending_fill_reconciliation"}
            accounted = float(metadata.get("partial_take_profit_pending_accounted_qty") or 0.0)
            metadata["partial_take_profit_confirmed_quantity"] = float(metadata.get("partial_take_profit_confirmed_quantity") or 0.0) + max(0.0, filled - accounted)
            metadata.pop("partial_take_profit_pending_order_id", None)
            position.metadata = metadata
        close_qty, skip_reason = self._calculate_partial_take_profit_quantity(
            position,
            current_price=current_price,
            fraction=metadata.get("partial_take_profit_fraction"),
        )
        target = float(metadata.get("partial_take_profit_target_quantity") or close_qty)
        confirmed = float(metadata.get("partial_take_profit_confirmed_quantity") or 0.0)
        metadata["partial_take_profit_target_quantity"] = target
        close_qty = min(float(position.quantity or 0.0), max(0.0, target - confirmed))
        if target > 0 and confirmed >= target - 1e-12:
            metadata["partial_take_profit_done"] = True
            metadata["partial_take_profit_done_at"] = datetime.now(timezone.utc).isoformat()
            metadata["profit_management_last_event"] = "partial_take_profit"
            position.metadata = metadata
            if not metadata.get("preserve_take_profit_after_partial"):
                position.take_profit = None
            position_manager._persist_scope_state(force=True)
            return {"applied": True, "reason": "confirmed_fill", "position": position}
        if close_qty <= 0:
            metadata["partial_take_profit_skip_reason"] = skip_reason or "partial_unavailable"
            position.metadata = metadata
            return {"applied": False, "reason": metadata["partial_take_profit_skip_reason"]}

        initial_position_qty = float(position.quantity or 0.0)
        position.metadata = metadata
        close_side = "sell" if getattr(position, "side", None) == PositionSide.LONG else "buy"
        result = await self._execute_manual_order_single(
            exchange=str(getattr(position, "exchange", "") or ""),
            symbol=str(getattr(position, "symbol", "") or ""),
            side=close_side,
            order_type="market",
            amount=float(close_qty),
            price=float(current_price),
            leverage=float(getattr(position, "leverage", 1.0) or 1.0),
            stop_loss=None,
            take_profit=None,
            trailing_stop_pct=None,
            trailing_stop_distance=None,
            trigger_price=None,
            order_mode="normal",
            iceberg_parts=1,
            algo_slices=1,
            algo_interval_sec=0,
            account_id=str(getattr(position, "account_id", "main") or "main"),
            reduce_only=True,
            strategy=str(getattr(position, "strategy", "") or "risk"),
            params={
                "close_reason": "partial_take_profit",
                "profit_management": True,
                "trading_mode": self._current_trading_mode(),
            },
        )
        if not result:
            metadata["partial_take_profit_skip_reason"] = "execution_rejected"
            position.metadata = metadata
            return {"applied": False, "reason": "execution_rejected"}

        executed = float(result.get("executed_quantity", result.get("filled", 0.0)) or 0.0)
        metadata["partial_take_profit_confirmed_quantity"] = confirmed + executed
        if executed < close_qty - 1e-12:
            if str(result.get("status") or "open").lower() not in {"closed", "canceled", "expired", "rejected"}:
                metadata["partial_take_profit_pending_order_id"] = str(result.get("order_id") or "")
                metadata["partial_take_profit_pending_position_qty"] = initial_position_qty
                metadata["partial_take_profit_pending_accounted_qty"] = executed
            position.metadata = metadata
            position_manager._persist_scope_state(force=True)
            return {"applied": False, "reason": "pending_fill", "filled": executed}
        position.metadata = metadata

        refreshed = position_manager.get_position(
            str(getattr(position, "exchange", "") or ""),
            str(getattr(position, "symbol", "") or ""),
            account_id=str(getattr(position, "account_id", "main") or "main"),
            strategy=self._strategy_lookup_value(getattr(position, "strategy", None)),
        )
        if refreshed is None:
            return {"applied": False, "reason": "position_closed"}
        refreshed.update_price(float(current_price))
        refreshed_metadata = self._effective_profit_management_metadata(refreshed)
        refreshed_metadata["partial_take_profit_done"] = True
        refreshed_metadata["partial_take_profit_done_at"] = datetime.now(timezone.utc).isoformat()
        refreshed_metadata["partial_take_profit_order_id"] = str(result.get("order_id") or "")
        refreshed_metadata["partial_take_profit_price"] = float(current_price)
        refreshed_metadata.pop("partial_take_profit_skip_reason", None)
        refreshed_metadata["profit_management_last_event"] = "partial_take_profit"
        refreshed.metadata = refreshed_metadata
        if not bool(refreshed_metadata.get("preserve_take_profit_after_partial")):
            refreshed.take_profit = None
        trailing_pct = self._safe_protective_pct(refreshed_metadata.get("post_partial_trailing_stop_pct"))
        trailing_activation_pct = self._safe_protective_pct(
            refreshed_metadata.get("post_partial_trailing_activation_pct")
        )
        if (
            trailing_pct is not None
            and (
                trailing_activation_pct is None
                or self._position_profit_pct(refreshed) >= trailing_activation_pct
            )
        ):
            self._apply_position_trailing_pct(
                refreshed,
                trailing_pct=trailing_pct,
                current_price=current_price,
                event="post_partial_trailing",
            )
        logger.info(
            "Profit management partial take profit executed "
            f"symbol={refreshed.symbol} exchange={refreshed.exchange} "
            f"account_id={refreshed.account_id} qty={close_qty:.8f} price={float(current_price):.8f}"
        )
        await self._notify_callbacks(
            "profit_management_partial_take_profit",
            {
                "symbol": refreshed.symbol,
                "exchange": refreshed.exchange,
                "account_id": refreshed.account_id,
                "price": float(current_price),
                "close_qty": float(close_qty),
                "order_id": result.get("order_id"),
            },
        )
        return {
            "applied": True,
            "order_id": result.get("order_id"),
            "position": refreshed,
        }

    async def _apply_position_profit_management(self, position: Any, current_price: float) -> Any:
        metadata = self._effective_profit_management_metadata(position)
        if not metadata:
            return position

        profit_pct = self._position_profit_pct(position)
        if profit_pct <= 0:
            return position

        partial_trigger_pct = self._safe_protective_pct(metadata.get("partial_take_profit_trigger_pct"))
        if (
            bool(metadata.get("partial_take_profit_enabled"))
            and not bool(metadata.get("partial_take_profit_done"))
            and partial_trigger_pct is not None
            and profit_pct >= partial_trigger_pct
        ):
            partial_result = await self._execute_position_partial_take_profit(
                position,
                current_price=current_price,
            )
            refreshed_position = partial_result.get("position")
            if refreshed_position is not None:
                position = refreshed_position
                metadata = self._effective_profit_management_metadata(position)
                profit_pct = self._position_profit_pct(position)

        profit_trigger_pct = self._safe_protective_pct(metadata.get("profit_protect_trigger_pct"))
        if (
            bool(metadata.get("profit_protect_enabled"))
            and profit_trigger_pct is not None
            and profit_pct >= profit_trigger_pct
        ):
            lock_stop = self._entry_lock_stop_price(position, metadata.get("profit_protect_lock_pct"))
            if self._apply_position_stop_loss(
                position,
                stop_price=lock_stop,
                metadata_flag="profit_protect_armed",
                event="profit_protect",
            ):
                logger.info(
                    "Profit protect armed "
                    f"symbol={position.symbol} exchange={position.exchange} "
                    f"account_id={position.account_id} stop_loss={float(position.stop_loss or 0.0):.8f}"
                )

        if bool(metadata.get("partial_take_profit_done")):
            trailing_pct = self._safe_protective_pct(metadata.get("post_partial_trailing_stop_pct"))
            trailing_activation_pct = self._safe_protective_pct(metadata.get("post_partial_trailing_activation_pct"))
            if (
                (trailing_activation_pct is None or profit_pct >= trailing_activation_pct)
                and self._apply_position_trailing_pct(
                    position,
                    trailing_pct=trailing_pct,
                    current_price=current_price,
                    event="post_partial_trailing",
                )
            ):
                logger.info(
                    "Post-partial trailing armed "
                    f"symbol={position.symbol} exchange={position.exchange} "
                    f"account_id={position.account_id} trailing_stop_pct={float(position.trailing_stop_pct or 0.0):.6f}"
                )

        return position_manager.get_position(
            str(getattr(position, "exchange", "") or ""),
            str(getattr(position, "symbol", "") or ""),
            account_id=str(getattr(position, "account_id", "main") or "main"),
            strategy=self._strategy_lookup_value(getattr(position, "strategy", None)),
        ) or position

    @staticmethod
    def _floor_to_decimals(value: float, decimals: int = 8) -> float:
        if decimals < 0:
            decimals = 0
        factor = 10 ** decimals
        return math.floor(float(value) * factor) / factor

    @staticmethod
    def _ceil_to_decimals(value: float, decimals: int = 8) -> float:
        if decimals < 0:
            decimals = 0
        factor = 10 ** decimals
        return math.ceil(float(value) * factor) / factor

    @staticmethod
    def _policy_bool(value: Any, default: bool) -> bool:
        if value is None:
            return bool(default)
        if isinstance(value, str):
            text = value.strip().lower()
            if text in {"", "0", "false", "no", "off"}:
                return False
            if text in {"1", "true", "yes", "on"}:
                return True
        return bool(value)

    def _close_limit_first_enabled(self, signal_metadata: Dict[str, Any], trade_policy: Dict[str, Any]) -> bool:
        raw = signal_metadata.get("close_limit_first")
        if raw is None:
            raw = trade_policy.get("close_limit_first", True)
        return self._policy_bool(raw, True)

    def _close_limit_wait_seconds(self, signal_metadata: Dict[str, Any], trade_policy: Dict[str, Any]) -> float:
        raw = signal_metadata.get("close_limit_wait_sec")
        if raw is None:
            raw = trade_policy.get("close_limit_wait_sec", 5.0)
        wait_sec = self._safe_nonnegative_float(raw, 5.0)
        return min(10.0, float(wait_sec or 0.0))

    def _close_limit_spread_bps(self, signal_metadata: Dict[str, Any], trade_policy: Dict[str, Any]) -> float:
        raw = signal_metadata.get("close_limit_spread_bps")
        if raw is None:
            raw = trade_policy.get("close_limit_spread_bps", 5.0)
        spread_bps = self._safe_nonnegative_float(raw, 5.0)
        return min(100.0, float(spread_bps or 0.0))

    def _close_limit_price(self, close_side: OrderSide, quote_price: float, spread_bps: float) -> float:
        price = self._safe_nonnegative_float(quote_price, 0.0)
        if price <= 0:
            return 0.0
        offset = float(spread_bps or 0.0) / 10000.0
        if close_side == OrderSide.SELL:
            return price * (1.0 + offset)
        return price * max(0.0, 1.0 - offset)

    def _close_order_has_fill(self, order: Any, requested_qty: float) -> bool:
        if not order:
            return False
        return self._resolved_order_fill_qty(order, requested_qty) > 0

    async def _wait_for_order_fill(
        self,
        order: Any,
        *,
        symbol: str,
        exchange: str,
        requested_qty: float,
        timeout_sec: float,
    ) -> Any:
        observed = order
        if self._close_order_has_fill(observed, requested_qty):
            return observed
        deadline = asyncio.get_running_loop().time() + max(0.0, float(timeout_sec or 0.0))
        while asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(min(0.25, max(0.0, deadline - asyncio.get_running_loop().time())))
            try:
                refreshed = await order_manager.get_order(
                    str(getattr(order, "cache_key", "") or getattr(order, "id", "")),
                    symbol,
                    exchange,
                    trading_mode=self._current_trading_mode(),
                )
            except Exception as refresh_err:
                logger.debug(f"Close limit order refresh failed: {refresh_err}")
                refreshed = None
            if refreshed is not None:
                observed = refreshed
            if self._close_order_has_fill(observed, requested_qty):
                return observed
        return observed

    async def _get_exchange_amount_rules(
        self,
        exchange: str,
        symbol: str,
        *,
        account_id: Optional[str] = None,
    ) -> Tuple[float, int]:
        connector = self._resolve_cached_exchange(exchange, account_id=account_id)
        client = getattr(connector, "_client", None) if connector else None
        min_amount = 0.0
        decimals = 8
        if not client:
            return min_amount, decimals
        try:
            market = client.market(symbol)
        except Exception:
            market = None
        if isinstance(market, dict):
            try:
                min_amount = max(0.0, float((((market.get("limits") or {}).get("amount") or {}).get("min")) or 0.0))
            except Exception:
                min_amount = 0.0
            try:
                precision = (market.get("precision") or {}).get("amount")
                if precision is not None:
                    if isinstance(precision, int):
                        decimals = max(0, int(precision))
                    else:
                        precision_value = float(precision)
                        if precision_value >= 1:
                            decimals = 0
                        elif precision_value > 0:
                            decimals = max(0, int(round(-math.log10(precision_value))))
            except Exception:
                decimals = 8
        return min_amount, decimals

    def _persist_paper_fee_ledger(self) -> None:
        path = self._paper_fee_ledger_path
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f"{path.name}.{uuid.uuid4().hex}.tmp")
        tmp.write_text(json.dumps(self._paper_fee_ledger, ensure_ascii=False), encoding="utf-8")
        tmp.replace(path)

    def _consume_paper_order_cost(self, order_id: Optional[str]) -> Dict[str, float]:
        if self._current_trading_mode() == "live":
            return {"fee_usd": 0.0, "slippage_cost_usd": 0.0}
        oid = str(order_id or "").strip()
        if not oid or oid in self._paper_fee_applied_orders:
            return {"fee_usd": 0.0, "slippage_cost_usd": 0.0}
        meta = order_manager.get_order_metadata(oid)
        fee_usd = self._safe_nonnegative_float(meta.get("paper_fee_usd"), 0.0)
        slippage_cost_usd = self._safe_nonnegative_float(meta.get("paper_slippage_cost_usd"), 0.0)
        self._paper_fee_applied_orders.add(oid)
        # Paper fills already use the adverse, slipped execution price.  Only
        # explicit fees are deducted from account equity here; slippage remains
        # an attribution metric and must not be charged a second time.
        if fee_usd > 0:
            self._paper_total_fees_usd += float(fee_usd)
        self._paper_fee_ledger[oid] = {"strategy": meta.get("strategy"), "paper_fee_usd": float(fee_usd)}
        self._persist_paper_fee_ledger()
        return {
            "fee_usd": float(fee_usd),
            "slippage_cost_usd": float(slippage_cost_usd),
        }

    @staticmethod
    def _split_trade_symbol(symbol: str) -> Tuple[str, str]:
        text = str(symbol or "").strip().upper()
        if ":" in text:
            text = text.split(":", 1)[0]
        if "/" in text:
            left, right = text.split("/", 1)
            return left.strip(), right.strip()
        for quote in ("USDT", "USDC", "BUSD", "USD", "BTC", "ETH", "BNB"):
            if text.endswith(quote) and len(text) > len(quote):
                return text[: -len(quote)], quote
        return text, "USDT"

    @classmethod
    def _order_fee_usd_from_order(cls, order: Any, *, symbol: str, fill_price: float) -> Tuple[float, str]:
        fee = cls._safe_nonnegative_float(getattr(order, "fee", 0.0), 0.0)
        if fee <= 0:
            return 0.0, ""

        fee_currency = str(getattr(order, "fee_currency", "") or "").strip().upper()
        _, quote = cls._split_trade_symbol(symbol)
        if not fee_currency or fee_currency in STABLE_COINS or fee_currency == quote:
            return fee, "order_fee"
        if fee_currency == cls._split_trade_symbol(symbol)[0] and fill_price > 0:
            return fee * fill_price, "order_fee_base_converted"
        return fee, f"order_fee_{fee_currency.lower()}"

    @classmethod
    def _extract_trade_order_id(cls, trade: Any) -> str:
        if not isinstance(trade, dict):
            return ""
        for key in ("order", "orderId", "order_id"):
            raw = trade.get(key)
            if raw not in (None, ""):
                return str(raw)
        info = trade.get("info") if isinstance(trade.get("info"), dict) else {}
        for key in ("orderId", "order_id", "order"):
            raw = info.get(key)
            if raw not in (None, ""):
                return str(raw)
        return ""

    @classmethod
    def _extract_trade_fee(cls, trade: Any) -> Tuple[float, str]:
        if not isinstance(trade, dict):
            return 0.0, ""

        fee_info = trade.get("fee") if isinstance(trade.get("fee"), dict) else {}
        fee_cost = cls._safe_nonnegative_float(fee_info.get("cost"), 0.0)
        fee_currency = str(fee_info.get("currency") or "").strip().upper()
        if fee_cost > 0:
            return fee_cost, fee_currency

        for key in ("commission", "fee", "feeCost", "commissionAmount"):
            fee_cost = cls._safe_nonnegative_float(trade.get(key), 0.0)
            if fee_cost > 0:
                fee_currency = str(
                    trade.get("commissionAsset")
                    or trade.get("feeCurrency")
                    or trade.get("fee_asset")
                    or ""
                ).strip().upper()
                return fee_cost, fee_currency

        info = trade.get("info") if isinstance(trade.get("info"), dict) else {}
        for key in ("commission", "fee", "feeCost", "commissionAmount"):
            fee_cost = cls._safe_nonnegative_float(info.get(key), 0.0)
            if fee_cost > 0:
                fee_currency = str(
                    info.get("commissionAsset")
                    or info.get("feeCurrency")
                    or info.get("fee_asset")
                    or ""
                ).strip().upper()
                return fee_cost, fee_currency
        return 0.0, ""

    async def _fee_amount_to_usd(
        self,
        *,
        fee_amount: float,
        fee_currency: str,
        symbol: str,
        fill_price: float,
        exchange: str,
        account_id: Optional[str],
    ) -> float:
        amount = self._safe_nonnegative_float(fee_amount, 0.0)
        if amount <= 0:
            return 0.0
        currency = str(fee_currency or "").strip().upper()
        base, quote = self._split_trade_symbol(symbol)
        if not currency or currency in STABLE_COINS or currency == quote:
            return amount
        if currency == base and fill_price > 0:
            return amount * float(fill_price)

        connector = self._resolve_cached_exchange(exchange, account_id=account_id)
        converted = await self._estimate_asset_usd(connector, currency, amount)
        return converted if converted > 0 else amount

    async def _fetch_live_order_trade_costs(
        self,
        *,
        exchange: str,
        symbol: str,
        order_id: Optional[str],
        account_id: Optional[str],
        fill_price: float,
    ) -> Dict[str, Any]:
        oid = str(order_id or "").strip()
        if not oid:
            return {"fee_usd": 0.0, "fee_source": ""}

        exchange_name = str(exchange or "").strip().lower()
        cache_key = (exchange_name, str(account_id or "main"), str(symbol or ""), oid)
        cached = self._live_fee_backfill_cache.get(cache_key)
        if cached is not None:
            return dict(cached)

        rows: List[Dict[str, Any]] = []
        if exchange_name == "binance" and binance_has_credentials(account_id):
            market_symbol = binance_market_symbol(symbol)
            if market_symbol:
                try:
                    raw_rows = await binance_signed_request(
                        "GET",
                        "/fapi/v1/userTrades",
                        host="fapi",
                        params={"symbol": market_symbol, "orderId": oid, "limit": 100},
                        timeout_sec=6.0,
                        account_id=account_id,
                    )
                    rows = [row for row in raw_rows or [] if isinstance(row, dict)]
                except Exception as exc:
                    logger.debug(f"Live fee backfill skipped for {symbol} order={oid}: {exc}")

        if not rows:
            connector = self._resolve_cached_exchange(exchange, account_id=account_id)
            getter = getattr(connector, "get_trades", None) if connector else None
            if callable(getter):
                try:
                    raw_rows = await asyncio.wait_for(getter(symbol, limit=100), timeout=6.0)
                    rows = [
                        row
                        for row in raw_rows or []
                        if isinstance(row, dict) and self._extract_trade_order_id(row) == oid
                    ]
                except Exception as exc:
                    logger.debug(f"Live fee connector backfill skipped for {symbol} order={oid}: {exc}")

        fee_usd = 0.0
        filled_qty = 0.0
        cost_usd = 0.0
        fee_assets: set[str] = set()
        for row in rows:
            qty = self._safe_nonnegative_float(
                row.get("qty", row.get("amount", row.get("filled"))),
                0.0,
            )
            price = self._safe_nonnegative_float(row.get("price"), 0.0)
            quote_qty = self._safe_nonnegative_float(
                row.get("quoteQty", row.get("cost", row.get("quoteQuantity"))),
                0.0,
            )
            if qty > 0:
                filled_qty += qty
            if quote_qty > 0:
                cost_usd += quote_qty
            elif qty > 0 and price > 0:
                cost_usd += qty * price

            fee_amount, fee_currency = self._extract_trade_fee(row)
            if fee_amount > 0:
                fee_assets.add(str(fee_currency or "").strip().upper())
                fee_usd += await self._fee_amount_to_usd(
                    fee_amount=fee_amount,
                    fee_currency=fee_currency,
                    symbol=symbol,
                    fill_price=fill_price,
                    exchange=exchange,
                    account_id=account_id,
                )

        result = {
            "fee_usd": float(fee_usd),
            "fee_source": "exchange_trades" if fee_usd > 0 else "",
            "fee_asset": ",".join(sorted(x for x in fee_assets if x)),
            "exchange_trade_count": len(rows),
            "exchange_trade_qty": float(filled_qty),
            "exchange_trade_cost": float(cost_usd),
        }
        self._live_fee_backfill_cache[cache_key] = dict(result)
        if len(self._live_fee_backfill_cache) > 500:
            for old_key in list(self._live_fee_backfill_cache.keys())[:100]:
                self._live_fee_backfill_cache.pop(old_key, None)
        return result

    @classmethod
    def _calculate_slippage_cost(
        cls,
        *,
        fill_price: float,
        reference_price: Optional[float],
        quantity: float,
    ) -> Dict[str, float]:
        fill = cls._safe_nonnegative_float(fill_price, 0.0)
        reference = cls._safe_nonnegative_float(reference_price, 0.0)
        qty = cls._safe_nonnegative_float(quantity, 0.0)
        if fill <= 0 or reference <= 0 or qty <= 0:
            return {"slippage_cost_usd": 0.0, "slippage_bps": 0.0, "slippage_reference_price": reference}
        diff = abs(fill - reference)
        return {
            "slippage_cost_usd": float(diff * qty),
            "slippage_bps": float((diff / reference) * 10000.0),
            "slippage_reference_price": float(reference),
        }

    async def _resolve_execution_costs(
        self,
        *,
        order: Any,
        exchange: str,
        symbol: str,
        account_id: Optional[str],
        fill_price: float,
        quantity: float,
        reference_price: Optional[float],
        paper_cost: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        cost = dict(paper_cost or {})
        fee_usd = self._safe_nonnegative_float(cost.get("fee_usd"), 0.0)
        slippage_cost_usd = self._safe_nonnegative_float(cost.get("slippage_cost_usd"), 0.0)
        fee_source = "paper" if fee_usd > 0 else ""
        slippage_source = "paper" if slippage_cost_usd > 0 else ""

        if self._current_trading_mode() == "paper":
            slippage_bps = self._safe_nonnegative_float(cost.get("slippage_bps"), 0.0)
            return {
                "fee_usd": fee_usd,
                "slippage_cost_usd": slippage_cost_usd,
                "slippage_bps": slippage_bps,
                "slippage_reference_price": self._safe_nonnegative_float(reference_price, 0.0),
                "fee_source": fee_source,
                "slippage_source": slippage_source,
                "cost_usd": fee_usd + slippage_cost_usd,
            }

        if fee_usd <= 0:
            order_fee_amount = self._safe_nonnegative_float(getattr(order, "fee", 0.0), 0.0)
            order_fee_currency = str(getattr(order, "fee_currency", "") or "").strip().upper()
            order_fee_usd = await self._fee_amount_to_usd(
                fee_amount=order_fee_amount,
                fee_currency=order_fee_currency,
                symbol=symbol,
                fill_price=fill_price,
                exchange=exchange,
                account_id=account_id,
            )
            if order_fee_usd > 0:
                fee_usd = order_fee_usd
                fee_source = "order_fee" if not order_fee_currency else f"order_fee_{order_fee_currency.lower()}"

        trade_costs: Dict[str, Any] = {}
        if fee_usd <= 0:
            trade_costs = await self._fetch_live_order_trade_costs(
                exchange=exchange,
                symbol=symbol,
                order_id=getattr(order, "id", None),
                account_id=account_id,
                fill_price=fill_price,
            )
            fee_usd = self._safe_nonnegative_float(trade_costs.get("fee_usd"), 0.0)
            fee_source = str(trade_costs.get("fee_source") or fee_source)

        slip = self._calculate_slippage_cost(
            fill_price=fill_price,
            reference_price=reference_price,
            quantity=quantity,
        )
        if slippage_cost_usd <= 0:
            slippage_cost_usd = self._safe_nonnegative_float(slip.get("slippage_cost_usd"), 0.0)
            if slippage_cost_usd > 0:
                slippage_source = "fill_vs_reference"

        default_costs = self._estimate_live_default_costs(
            fill_price=fill_price,
            quantity=quantity,
        )
        if fee_usd <= 0:
            fee_usd = self._safe_nonnegative_float(default_costs.get("fee_usd"), 0.0)
            if fee_usd > 0:
                fee_source = "live_default_fee_rate"

        slippage_bps = self._safe_nonnegative_float(slip.get("slippage_bps"), 0.0)
        if slippage_cost_usd <= 0:
            slippage_cost_usd = self._safe_nonnegative_float(default_costs.get("slippage_cost_usd"), 0.0)
            if slippage_cost_usd > 0:
                slippage_source = "live_default_slippage_bps"
                slippage_bps = self._safe_nonnegative_float(default_costs.get("slippage_bps"), 0.0)

        return {
            **trade_costs,
            "fee_usd": float(fee_usd),
            "slippage_cost_usd": float(slippage_cost_usd),
            "slippage_bps": float(slippage_bps),
            "slippage_reference_price": float(slip.get("slippage_reference_price") or 0.0),
            "fee_source": fee_source,
            "slippage_source": slippage_source,
            "cost_usd": float(fee_usd + slippage_cost_usd),
        }

    def _build_reject_reason(self) -> str:
        report = risk_manager.get_risk_report()
        halt_reason = str(report.get("halt_reason") or "").strip()
        if halt_reason:
            return halt_reason
        alerts = report.get("alerts") or []
        if alerts:
            last = alerts[-1]
            title = str(last.get("title") or "").strip()
            msg = str(last.get("message") or "").strip()
            if title and msg:
                return f"{title}: {msg}"
            if msg:
                return msg
            if title:
                return title
        return "风控规则拒绝"

    async def _calculate_quantity(
        self,
        signal: Signal,
        exchange: str,
        account_equity: Optional[float],
        strategy_allocation: float,
    ) -> float:
        account_id = str((signal.metadata or {}).get("account_id") or "main")
        price = await self._resolve_price(exchange, signal.symbol, signal.price)
        if price <= 0:
            return 0.0
        configured_min_notional = max(1.0, float(getattr(settings, "MIN_STRATEGY_ORDER_USD", 100.0) or 100.0))
        risk_buffer = 0.998
        equity = float(account_equity or 0.0)
        alloc_ratio = self._safe_ratio(strategy_allocation, 0.0)
        apply_total_exposure_cap = bool((signal.metadata or {}).get("apply_total_exposure_cap"))
        signal_total_exposure_ratio = self._safe_ratio(
            (signal.metadata or {}).get("max_total_exposure_ratio"),
            0.0,
        )
        effective_alloc_ratio = alloc_ratio
        if apply_total_exposure_cap and signal_total_exposure_ratio > 0:
            effective_alloc_ratio = (
                min(alloc_ratio, signal_total_exposure_ratio)
                if alloc_ratio > 0
                else signal_total_exposure_ratio
            )
        position_cap_notional = self.get_strategy_position_cap_notional(
            account_equity=account_equity,
            strategy_allocation=strategy_allocation,
        )
        same_direction_limit_ratio = self._safe_ratio(
            (signal.metadata or {}).get("same_direction_max_exposure_ratio"),
            0.0,
        )
        same_direction_existing_notional = self._safe_nonnegative_float(
            (signal.metadata or {}).get("same_direction_existing_notional"),
            0.0,
        )
        same_direction_limit_notional = 0.0
        same_direction_remaining_cap = 0.0
        if same_direction_limit_ratio > 0 and position_cap_notional > 0:
            same_direction_limit_notional = position_cap_notional * same_direction_limit_ratio
            same_direction_remaining_cap = max(0.0, same_direction_limit_notional - same_direction_existing_notional)

        if equity <= 0 and self._current_trading_mode() == "live":
            return 0.0

        if signal.quantity is not None:
            qty = max(0.0, float(signal.quantity))
            if qty <= 0:
                return 0.0
            # Unless explicitly requested, avoid sending dust-size strategy orders.
            if not bool((signal.metadata or {}).get("respect_quantity", False)):
                qty = max(qty, configured_min_notional / price)
            if same_direction_limit_notional > 0:
                if same_direction_remaining_cap <= 0:
                    return 0.0
                qty = min(qty, same_direction_remaining_cap / price)
            return max(0.0, self._floor_to_decimals(qty, 8))

        if equity <= 0:
            # Conservative fallback for unknown equity in paper mode.
            return max(0.0, round(max(10.0, configured_min_notional) / price, 8))

        strength = float(signal.strength or 1.0)
        strength = max(0.1, min(strength, 1.0))

        single_cap = equity * float(risk_manager.max_position_size or 0.1)
        alloc_cap = equity * effective_alloc_ratio if effective_alloc_ratio > 0 else single_cap
        market_type = str((signal.metadata or {}).get("market_type") or "").strip().lower()
        if not market_type and signal.strategy_name:
            strategy = strategy_manager.get_strategy(signal.strategy_name)
            market_type = str((getattr(strategy, "params", {}) or {}).get("market_type") or "").strip().lower()
        is_binance_futures = str(exchange or "").lower() == "binance" and market_type in {
            "future", "futures", "swap", "contract", "perp", "perpetual"
        }
        exchange_min_notional = 100.0 if is_binance_futures else 10.0

        current_strategy_exposure = 0.0
        if signal.strategy_name:
            current_strategy_exposure = sum(
                float(p.value or 0.0)
                for p in position_manager.get_positions_by_strategy(signal.strategy_name)
            )

        pair_group_id = str((signal.metadata or {}).get("pair_group_id") or "").strip()
        pair_quantity_scale = self._safe_nonnegative_float(
            (signal.metadata or {}).get("pair_quantity_scale"),
            0.0,
        )
        pair_unit_notional = self._safe_nonnegative_float(
            (signal.metadata or {}).get("pair_unit_notional"),
            0.0,
        )
        pair_leg_fraction = self._safe_ratio(
            (signal.metadata or {}).get("pair_leg_notional_fraction"),
            0.0,
        )
        pair_min_leg_fraction = self._safe_ratio(
            (signal.metadata or {}).get("pair_min_leg_notional_fraction"),
            0.0,
        )
        current_pair_group_exposure = 0.0
        current_pair_leg_exposure = 0.0
        if pair_group_id and pair_quantity_scale > 0 and pair_unit_notional > 0 and pair_leg_fraction > 0:
            current_pair_group_exposure, current_pair_leg_exposure = self._pair_group_exposure(
                strategy_name=signal.strategy_name,
                pair_group_id=pair_group_id,
                symbol=signal.symbol,
                fallback_price=price,
            )

        remaining_alloc_cap = max(0.0, alloc_cap - current_strategy_exposure)
        if effective_alloc_ratio > 0 and remaining_alloc_cap <= 0:
            return 0.0
        effective_min_notional = configured_min_notional
        if effective_alloc_ratio > 0:
            effective_min_notional = min(
                configured_min_notional,
                max(exchange_min_notional, remaining_alloc_cap * 0.98),
            )
        else:
            effective_min_notional = min(
                configured_min_notional,
                max(exchange_min_notional, single_cap * 0.98),
            )
        if same_direction_limit_notional > 0:
            if same_direction_remaining_cap <= 0:
                return 0.0
            effective_min_notional = min(
                effective_min_notional,
                max(exchange_min_notional, same_direction_remaining_cap * 0.98),
            )
        effective_min_notional = max(exchange_min_notional, effective_min_notional)
        if effective_alloc_ratio > 0 and remaining_alloc_cap < effective_min_notional:
            logger.debug(
                f"Skip tiny order for {signal.strategy_name or 'unknown'}: "
                f"remaining allocation {remaining_alloc_cap:.4f} < min_notional {effective_min_notional:.4f}"
            )
            return 0.0

        if pair_group_id and pair_quantity_scale > 0 and pair_unit_notional > 0 and pair_leg_fraction > 0:
            group_other_exposure = max(0.0, current_strategy_exposure - current_pair_group_exposure)
            pair_effective_cap = single_cap
            if effective_alloc_ratio > 0:
                pair_effective_cap = min(pair_effective_cap, max(0.0, alloc_cap - group_other_exposure))
            pair_min_fraction = max(1e-6, float(pair_min_leg_fraction or pair_leg_fraction))
            pair_effective_min_notional = max(
                configured_min_notional,
                exchange_min_notional / pair_min_fraction,
            )
            pair_buffered_cap = pair_effective_cap * risk_buffer
            if same_direction_limit_notional > 0:
                pair_buffered_cap = min(pair_buffered_cap, current_pair_leg_exposure + same_direction_remaining_cap)
            if pair_buffered_cap < pair_effective_min_notional:
                logger.info(
                    f"Skip pair leg due to insufficient pair notional cap: strategy={signal.strategy_name} "
                    f"symbol={signal.symbol} pair_group={pair_group_id} cap={pair_buffered_cap:.4f} "
                    f"required={pair_effective_min_notional:.4f}"
                )
                return 0.0

            target_pair_notional = max(pair_effective_min_notional, pair_effective_cap * strength)
            target_pair_notional = min(target_pair_notional, pair_buffered_cap)
            desired_leg_notional = target_pair_notional * pair_leg_fraction
            remaining_leg_notional = max(0.0, desired_leg_notional - current_pair_leg_exposure)
            if remaining_leg_notional <= 0:
                return 0.0

            qty = remaining_leg_notional / price
            min_amount, amount_decimals = await self._get_exchange_amount_rules(
                exchange,
                signal.symbol,
                account_id=account_id,
            )
            if min_amount > 0 and qty < min_amount:
                required_leg_notional = min_amount * price
                required_pair_notional = required_leg_notional / max(pair_leg_fraction, 1e-6)
                if required_pair_notional > pair_effective_cap + max(0.05, pair_effective_cap * 0.01):
                    logger.info(
                        f"Skip pair leg below exchange min amount: strategy={signal.strategy_name} "
                        f"symbol={signal.symbol} qty={qty:.8f} min_amount={min_amount:.8f} "
                        f"pair_cap={pair_effective_cap:.4f}"
                    )
                    return 0.0
                qty = float(min_amount)

            floored_qty = max(0.0, self._floor_to_decimals(qty, amount_decimals))
            if floored_qty <= 0:
                return 0.0

            floored_notional = floored_qty * price
            if floored_notional + 1e-9 < exchange_min_notional:
                required_qty = self._ceil_to_decimals(exchange_min_notional / price, amount_decimals)
                required_leg_notional = required_qty * price
                required_pair_notional = required_leg_notional / max(pair_leg_fraction, 1e-6)
                if required_pair_notional > pair_effective_cap + max(0.05, pair_effective_cap * 0.01):
                    logger.info(
                        f"Skip pair leg after precision floor broke exchange min notional: "
                        f"strategy={signal.strategy_name} symbol={signal.symbol} "
                        f"floored_qty={floored_qty:.8f} required_qty={required_qty:.8f} "
                        f"pair_cap={pair_effective_cap:.4f}"
                    )
                    return 0.0
                floored_qty = required_qty
            return floored_qty

        target_notional = min(single_cap, remaining_alloc_cap if alloc_ratio > 0 else single_cap)
        target_notional *= strength
        target_notional = max(effective_min_notional, target_notional)
        buffered_cap = single_cap * risk_buffer
        if alloc_ratio > 0:
            buffered_cap = min(buffered_cap, remaining_alloc_cap * risk_buffer)
            if buffered_cap < effective_min_notional:
                return 0.0
            target_notional = min(target_notional, buffered_cap)
        else:
            target_notional = min(target_notional, buffered_cap)
        if same_direction_limit_notional > 0:
            buffered_cap = min(buffered_cap, same_direction_remaining_cap * risk_buffer)
            if buffered_cap < effective_min_notional:
                return 0.0
            target_notional = min(target_notional, buffered_cap)
        if target_notional <= 0:
            return 0.0

        qty = target_notional / price
        min_amount, amount_decimals = await self._get_exchange_amount_rules(
            exchange,
            signal.symbol,
            account_id=account_id,
        )
        if min_amount > 0 and qty < min_amount:
            min_amount_notional = min_amount * price
            effective_cap = max(0.0, buffered_cap)
            if alloc_ratio > 0:
                effective_cap = min(effective_cap, max(0.0, remaining_alloc_cap))
            if effective_cap <= 0 or min_amount_notional > (effective_cap + max(0.05, effective_cap * 0.01)):
                logger.info(
                    f"Skip strategy order below exchange min amount: strategy={signal.strategy_name} "
                    f"symbol={signal.symbol} qty={qty:.8f} min_amount={min_amount:.8f} "
                    f"required_notional={min_amount_notional:.4f} cap={effective_cap:.4f}"
                )
                return 0.0
            qty = float(min_amount)

        floored_qty = max(0.0, self._floor_to_decimals(qty, amount_decimals))
        if floored_qty <= 0:
            return 0.0

        floored_notional = floored_qty * price
        if floored_notional + 1e-9 >= effective_min_notional:
            return floored_qty

        required_qty = self._ceil_to_decimals(effective_min_notional / price, amount_decimals)
        if required_qty <= 0:
            return floored_qty

        required_notional = required_qty * price
        effective_cap = max(0.0, buffered_cap)
        if alloc_ratio > 0:
            effective_cap = min(effective_cap, max(0.0, remaining_alloc_cap))

        if required_notional <= effective_cap + max(0.05, effective_cap * 0.01):
            logger.info(
                f"Adjust quantity upward to satisfy min notional: strategy={signal.strategy_name} "
                f"symbol={signal.symbol} qty={floored_qty:.8f}->{required_qty:.8f} "
                f"notional={floored_notional:.4f}->{required_notional:.4f} "
                f"cap={effective_cap:.4f}"
            )
            return required_qty

        logger.info(
            f"Skip strategy order after precision floor broke min notional: strategy={signal.strategy_name} "
            f"symbol={signal.symbol} floored_qty={floored_qty:.8f} "
            f"required_qty={required_qty:.8f} required_notional={required_notional:.4f} "
            f"cap={effective_cap:.4f}"
        )
        return 0.0

    def _resolve_strategy_trade_policy(
        self,
        strategy_name: Optional[str],
        exchange: str,
    ) -> Dict[str, Any]:
        strategy = strategy_manager.get_strategy(strategy_name) if strategy_name else None
        params = dict(getattr(strategy, "params", {}) or {})
        strategy_info = strategy_manager.get_strategy_info(strategy_name) if strategy_name else None
        strategy_type = str(getattr(getattr(strategy, "__class__", None), "__name__", "") or "")
        timeframe = str((strategy_info or {}).get("timeframe") or "").strip() or "1h"

        market_type = str(params.get("market_type") or "").strip().lower()
        if not market_type and strategy_type == "PairsTradingStrategy":
            market_type = "future"
        if not market_type:
            connector = exchange_manager.get_exchange(exchange)
            market_type = str(getattr(getattr(connector, "config", None), "default_type", "") or "").strip().lower()
        if not market_type:
            market_type = "futures" if self._current_trading_mode() == "paper" else "spot"

        is_derivatives = market_type in {"future", "futures", "swap", "contract", "perp", "perpetual"}
        default_allow_short = True if self._current_trading_mode() == "paper" else is_derivatives
        if strategy_type == "PairsTradingStrategy":
            default_allow_short = True

        allow_long = bool(params.get("allow_long", True))
        allow_short = bool(params.get("allow_short", default_allow_short))
        reverse_on_signal = bool(params.get("reverse_on_signal", True))
        allow_pyramiding = bool(params.get("allow_pyramiding", False))
        stop_loss_pct = self._safe_protective_pct(params.get("stop_loss_pct"))
        take_profit_pct = self._safe_protective_pct(params.get("take_profit_pct"))
        raw_exit_template = str(params.get("exit_template") or "").strip()
        exit_template = self._normalize_exit_template_name(raw_exit_template)
        exit_template_config: Dict[str, Any] = {}
        disable_default_protection_injection = False

        if exit_template:
            from core.backtest.exit_engine import resolve_exit_engine_config

            exit_template_config = resolve_exit_engine_config(
                template_name=exit_template,
                fixed_stop_loss_pct=stop_loss_pct,
                fixed_take_profit_pct=take_profit_pct,
            ).to_dict()
            reverse_on_signal = bool(exit_template_config.get("signal_reversal_exit", reverse_on_signal))
            disable_default_protection_injection = True

        return {
            "market_type": market_type,
            "allow_long": allow_long,
            "allow_short": allow_short,
            "reverse_on_signal": reverse_on_signal,
            "allow_pyramiding": allow_pyramiding,
            "stop_loss_pct": stop_loss_pct,
            "take_profit_pct": take_profit_pct,
            "timeframe": timeframe,
            "exit_template": raw_exit_template or None,
            "exit_template_config": exit_template_config,
            "disable_default_protection_injection": disable_default_protection_injection,
        }

    def _normalize_protection_levels(
        self,
        *,
        side: OrderSide,
        entry_price: float,
        stop_loss: Optional[float],
        take_profit: Optional[float],
    ) -> Tuple[Optional[float], Optional[float]]:
        sl = self._safe_positive_float(stop_loss)
        tp = self._safe_positive_float(take_profit)
        px = float(entry_price or 0.0)
        if px <= 0:
            return sl, tp

        eps = max(1e-8, px * 1e-8)
        if side == OrderSide.BUY:
            if sl is not None and sl >= px - eps:
                sl = None
            if tp is not None and tp <= px + eps:
                tp = None
        elif side == OrderSide.SELL:
            if sl is not None and sl <= px + eps:
                sl = None
            if tp is not None and tp >= px - eps:
                tp = None
        return sl, tp

    def _resolve_signal_protection_pcts(
        self,
        *,
        signal: Signal,
        trade_policy: Dict[str, Any],
    ) -> Tuple[Optional[float], Optional[float]]:
        meta = dict(signal.metadata or {})
        signal_sl_pct = self._safe_protective_pct(meta.get("stop_loss_pct"))
        signal_tp_pct = self._safe_protective_pct(meta.get("take_profit_pct"))
        policy_sl_pct = self._safe_protective_pct(trade_policy.get("stop_loss_pct"))
        policy_tp_pct = self._safe_protective_pct(trade_policy.get("take_profit_pct"))
        if bool(trade_policy.get("disable_default_protection_injection")):
            return signal_sl_pct if signal_sl_pct is not None else policy_sl_pct, (
                signal_tp_pct if signal_tp_pct is not None else policy_tp_pct
            )
        default_sl_pct = self._safe_protective_pct(
            getattr(settings, "STRATEGY_DEFAULT_STOP_LOSS_PCT", 0.03)
        )
        default_tp_pct = self._safe_protective_pct(
            getattr(settings, "STRATEGY_DEFAULT_TAKE_PROFIT_PCT", 0.06)
        )

        sl_pct = (
            signal_sl_pct
            if signal_sl_pct is not None
            else (policy_sl_pct if policy_sl_pct is not None else default_sl_pct)
        )
        tp_pct = (
            signal_tp_pct
            if signal_tp_pct is not None
            else (policy_tp_pct if policy_tp_pct is not None else default_tp_pct)
        )
        return sl_pct, tp_pct

    def _ensure_signal_protection_levels(
        self,
        *,
        signal: Signal,
        side: OrderSide,
        entry_price: float,
        trade_policy: Dict[str, Any],
    ) -> Tuple[Optional[float], Optional[float]]:
        stop_loss, take_profit = self._normalize_protection_levels(
            side=side,
            entry_price=float(entry_price or 0.0),
            stop_loss=signal.stop_loss,
            take_profit=signal.take_profit,
        )
        sl_pct, tp_pct = self._resolve_signal_protection_pcts(
            signal=signal,
            trade_policy=trade_policy,
        )

        px = float(entry_price or 0.0)
        auto_stop = False
        auto_take = False
        if px > 0:
            if stop_loss is None and sl_pct is not None:
                stop_loss = px * (1.0 - sl_pct) if side == OrderSide.BUY else px * (1.0 + sl_pct)
                auto_stop = True
            if take_profit is None and tp_pct is not None:
                take_profit = px * (1.0 + tp_pct) if side == OrderSide.BUY else px * (1.0 - tp_pct)
                auto_take = True

            stop_loss, take_profit = self._normalize_protection_levels(
                side=side,
                entry_price=px,
                stop_loss=stop_loss,
                take_profit=take_profit,
            )

        if auto_stop or auto_take:
            logger.warning(
                "Auto-injected protective levels for strategy signal: "
                f"strategy={signal.strategy_name} symbol={signal.symbol} side={side.value} "
                f"entry={px:.8f} stop_loss={stop_loss} take_profit={take_profit}"
            )
        return stop_loss, take_profit

    @staticmethod
    def _canonical_symbol(symbol: str) -> str:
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

    async def _get_exchange_position_snapshot(
        self,
        *,
        exchange: str,
        symbol: str,
        account_id: str,
        preferred_side: Optional[PositionSide] = None,
    ) -> Optional[Any]:
        if self._current_trading_mode() == "paper":
            return None
        connector = await self._ensure_exchange_connector(exchange, account_id=account_id)
        if connector is None:
            return None
        default_type = str(getattr(getattr(connector, "config", None), "default_type", "") or "").strip().lower()
        if default_type not in {"future", "futures", "swap", "contract", "perp", "perpetual"}:
            return None

        target_symbol = self._canonical_symbol(symbol)
        if not target_symbol:
            return None

        try:
            positions = await asyncio.wait_for(connector.get_positions(), timeout=8.0)
        except Exception as e:
            logger.debug(f"Failed to query exchange position snapshot for {exchange} {symbol}: {e}")
            return None

        preferred_match: Optional[Any] = None
        fallback_match: Optional[Any] = None
        preferred_side_text = str(getattr(preferred_side, "value", "") or "").strip().lower()

        for pos in positions or []:
            symbol_raw = str((pos.get("symbol") if isinstance(pos, dict) else getattr(pos, "symbol", "")) or "")
            symbol_key = self._canonical_symbol(symbol_raw)
            if symbol_key != target_symbol:
                continue

            amount = float((pos.get("amount") if isinstance(pos, dict) else getattr(pos, "amount", 0.0)) or 0.0)
            if abs(amount) <= 1e-12:
                amount = float((pos.get("quantity") if isinstance(pos, dict) else getattr(pos, "quantity", 0.0)) or 0.0)
            if abs(amount) <= 1e-12:
                continue

            side_text = str((pos.get("side") if isinstance(pos, dict) else getattr(pos, "side", "")) or "").strip().lower()
            if side_text not in {"long", "short"}:
                side_text = "short" if amount < 0 else "long"
            if side_text not in {"long", "short"}:
                continue

            entry_price = float((pos.get("entry_price") if isinstance(pos, dict) else getattr(pos, "entry_price", 0.0)) or 0.0)
            current_price = float((pos.get("current_price") if isinstance(pos, dict) else getattr(pos, "current_price", 0.0)) or 0.0)
            if current_price <= 0:
                current_price = float((pos.get("markPrice") if isinstance(pos, dict) else getattr(pos, "markPrice", 0.0)) or 0.0)
            if current_price <= 0:
                current_price = entry_price
            quantity = abs(amount)
            leverage = float((pos.get("leverage") if isinstance(pos, dict) else getattr(pos, "leverage", 1.0)) or 1.0)
            unrealized_pnl = float(
                (pos.get("unrealized_pnl") if isinstance(pos, dict) else getattr(pos, "unrealized_pnl", 0.0))
                or (pos.get("unrealizedPnl") if isinstance(pos, dict) else getattr(pos, "unrealizedPnl", 0.0))
                or 0.0
            )

            snapshot = SimpleNamespace(
                symbol=target_symbol,
                exchange=exchange,
                side=PositionSide.LONG if side_text == "long" else PositionSide.SHORT,
                entry_price=entry_price,
                current_price=current_price,
                quantity=quantity,
                value=current_price * quantity,
                unrealized_pnl=unrealized_pnl,
                realized_pnl=0.0,
                leverage=leverage,
                margin=0.0,
                strategy=None,
                account_id="exchange_live",
                stop_loss=None,
                take_profit=None,
                trailing_stop_pct=None,
                trailing_stop_distance=None,
                metadata={"source": "exchange_live", "synced_from_exchange": exchange},
                update_price=lambda price: None,
            )
            if side_text == preferred_side_text:
                preferred_match = snapshot
                break
            if fallback_match is None:
                fallback_match = snapshot

        return preferred_match or fallback_match

    async def _resolve_existing_position(
        self,
        *,
        exchange: str,
        symbol: str,
        account_id: str,
        preferred_side: Optional[PositionSide] = None,
        strategy_name: Optional[str] = None,
        require_local_strategy_match: bool = False,
        allow_exchange_fallback: bool = True,
    ) -> Optional[Any]:
        exact = self._resolve_local_position(
            exchange=exchange,
            symbol=symbol,
            account_id=account_id,
            strategy_name=strategy_name,
            require_strategy_match=require_local_strategy_match,
        )
        if exact is not None:
            return exact
        if require_local_strategy_match or not allow_exchange_fallback:
            return None
        return await self._get_exchange_position_snapshot(
            exchange=exchange,
            symbol=symbol,
            account_id=account_id,
            preferred_side=preferred_side,
        )

    async def _exchange_has_side_position(
        self,
        *,
        exchange: str,
        symbol: str,
        account_id: str,
        side: PositionSide,
        min_qty: float = 1e-12,
    ) -> Tuple[bool, bool]:
        connector = await self._ensure_exchange_connector(exchange, account_id=account_id)
        if connector is None:
            return False, False
        try:
            positions = await asyncio.wait_for(connector.get_positions(), timeout=8.0)
        except Exception as e:
            logger.warning(f"Failed to query exchange positions for reconciliation: {e}")
            return False, False
        target_symbol = self._canonical_symbol(symbol)
        target_side = "long" if side == PositionSide.LONG else "short"
        for pos in positions or []:
            pos_symbol = self._canonical_symbol(
                str((pos.get("symbol") if isinstance(pos, dict) else getattr(pos, "symbol", "")) or "")
            )
            if pos_symbol != target_symbol:
                continue
            pos_side = str((pos.get("side") if isinstance(pos, dict) else getattr(pos, "side", "")) or "").strip().lower()
            pos_qty = abs(float((pos.get("amount") if isinstance(pos, dict) else getattr(pos, "amount", 0.0)) or 0.0))
            if pos_side == target_side and pos_qty > max(1e-12, float(min_qty or 0.0)):
                return True, True
        return False, True

    @staticmethod
    def _is_reduce_only_rejected(error_text: str) -> bool:
        text = str(error_text or "").lower()
        return ("reduceonly order is rejected" in text) or ("\"code\":-2022" in text) or ("code:-2022" in text)

    def _sync_local_position_from_exchange(
        self,
        local_pos: Any,
        snapshot: Dict[str, Any],
    ) -> bool:
        quantity = abs(float(snapshot.get("quantity") or 0.0))
        if quantity <= 1e-12:
            return False

        entry_price = float(snapshot.get("entry_price") or 0.0)
        current_price = float(snapshot.get("current_price") or 0.0)
        if current_price <= 0:
            current_price = entry_price
        if entry_price <= 0:
            entry_price = float(getattr(local_pos, "entry_price", 0.0) or 0.0)
        if current_price <= 0:
            current_price = float(getattr(local_pos, "current_price", 0.0) or entry_price or 0.0)

        old_quantity = float(getattr(local_pos, "quantity", 0.0) or 0.0)
        old_entry = float(getattr(local_pos, "entry_price", 0.0) or 0.0)
        old_current = float(getattr(local_pos, "current_price", 0.0) or 0.0)
        quantity_changed = abs(old_quantity - quantity) > max(1e-12, abs(old_quantity) * 1e-6)
        entry_changed = entry_price > 0 and abs(old_entry - entry_price) > max(1e-9, abs(old_entry) * 1e-6)
        price_changed = current_price > 0 and abs(old_current - current_price) > max(1e-9, abs(old_current) * 1e-6)
        if not (quantity_changed or entry_changed or price_changed):
            return False
        # Only a quantity/entry divergence is a MATERIAL reconcile event — the
        # caller's WARNING ("exchange_position_size_changed") + callback + force
        # persist are meant for that. A moving mark price is normal market
        # drift; it used to count as "changed" too, so every ~12s pass warned
        # and force-wrote scope state to the exFAT volume around the clock.
        # Price-only drift still refreshes the fields below, but persists
        # throttled and reports "no material change".
        material_change = quantity_changed or entry_changed

        leverage = max(1e-9, float(snapshot.get("leverage") or getattr(local_pos, "leverage", 1.0) or 1.0))
        local_pos.quantity = quantity
        local_pos.entry_price = entry_price
        local_pos.current_price = current_price
        local_pos.value = current_price * quantity
        local_pos.leverage = leverage
        local_pos.margin = local_pos.value / leverage
        local_pos.unrealized_pnl = float(snapshot.get("unrealized_pnl") or 0.0)
        if entry_price > 0:
            if getattr(local_pos, "side", None) == PositionSide.SHORT:
                local_pos.unrealized_pnl_pct = (entry_price - current_price) / entry_price
            else:
                local_pos.unrealized_pnl_pct = (current_price - entry_price) / entry_price
        else:
            local_pos.unrealized_pnl_pct = 0.0
        local_pos.updated_at = datetime.now(timezone.utc)
        metadata = dict(getattr(local_pos, "metadata", {}) or {})
        metadata["last_exchange_sync_at"] = local_pos.updated_at.isoformat()
        metadata["last_exchange_sync_source"] = "live_position_reconcile"
        local_pos.metadata = metadata
        position_manager._dirty = True
        position_manager._persist_scope_state(force=material_change)
        return material_change

    @staticmethod
    def _reconciliation_account_id(account_id: str) -> str:
        return account_id if account_manager.requires_live_connector_isolation(account_id) else "main"

    def _has_unallocated_venue_position(self, exchange: str, symbol: str, account_id: str) -> bool:
        owner = self._reconciliation_account_id(account_id)
        return any(
            str(getattr(pos, "exchange", "")).lower() == str(exchange).lower()
            and self._canonical_symbol(pos.symbol) == self._canonical_symbol(symbol)
            and self._reconciliation_account_id(str(getattr(pos, "account_id", "main"))) == owner
            and bool((getattr(pos, "metadata", {}) or {}).get("reconciliation_required"))
            for pos in position_manager.get_all_positions()
        )

    async def _reconcile_local_positions_with_exchange(self) -> None:
        """In live mode, drop stale local positions that no longer exist on exchange."""
        if self._current_trading_mode() == "paper":
            return
        local_positions = list(position_manager.get_all_positions())
        pending_intents = self.list_pending_live_order_intents(unresolved_only=True)
        if not local_positions and not pending_intents:
            return

        now = datetime.now(timezone.utc)
        if (
            self._last_live_reconcile_at
            and (now - self._last_live_reconcile_at).total_seconds() < self._live_reconcile_interval_seconds
        ):
            return
        self._last_live_reconcile_at = now

        now_ts = now.timestamp()
        grouped: Dict[Tuple[str, str], List[Any]] = {}
        active_local_keys: set[Tuple[str, str, str, str]] = set()
        for pos in local_positions:
            exchange_name = str(getattr(pos, "exchange", "") or "").strip().lower()
            if not exchange_name:
                continue
            local_symbol = self._canonical_symbol(str(getattr(pos, "symbol", "") or ""))
            local_side = str(getattr(getattr(pos, "side", None), "value", "") or "").strip().lower()
            account_id = str(getattr(pos, "account_id", "main") or "main")
            if local_symbol and local_side in {"long", "short"}:
                active_local_keys.add((account_id, exchange_name, local_symbol, local_side))
            grouped.setdefault((exchange_name, self._reconciliation_account_id(account_id)), []).append(pos)
        for intent in pending_intents:
            exchange_name = str(intent.get("exchange") or "").strip().lower()
            account_id = str(intent.get("account_id") or "main")
            if exchange_name:
                grouped.setdefault((exchange_name, self._reconciliation_account_id(account_id)), [])

        for (exchange_name, owner_account_id), positions in grouped.items():
            group_pending_intents = [
                item
                for item in pending_intents
                if str(item.get("exchange") or "").strip().lower() == exchange_name
                and self._reconciliation_account_id(str(item.get("account_id") or "main")) == owner_account_id
            ]
            connector = await self._ensure_exchange_connector(exchange_name, account_id=owner_account_id)
            if not connector:
                continue
            default_type = str(getattr(getattr(connector, "config", None), "default_type", "") or "").lower()
            if default_type not in {"future", "swap"}:
                continue

            try:
                exchange_positions = await asyncio.wait_for(connector.get_positions(), timeout=7.5)
            except Exception as e:
                logger.debug(f"Skip local position reconcile for {exchange_name}: {e}")
                continue

            exchange_side_snapshots: Dict[Tuple[str, str], Dict[str, Any]] = {}
            for ex_pos in exchange_positions or []:
                symbol_raw = str((ex_pos.get("symbol") if isinstance(ex_pos, dict) else getattr(ex_pos, "symbol", "")) or "")
                symbol_key = self._canonical_symbol(symbol_raw)
                if not symbol_key:
                    continue
                amount = float((ex_pos.get("amount") if isinstance(ex_pos, dict) else getattr(ex_pos, "amount", 0.0)) or 0.0)
                if abs(amount) <= 1e-12:
                    amount = float((ex_pos.get("quantity") if isinstance(ex_pos, dict) else getattr(ex_pos, "quantity", 0.0)) or 0.0)
                if abs(amount) <= 1e-12:
                    continue
                side = str((ex_pos.get("side") if isinstance(ex_pos, dict) else getattr(ex_pos, "side", "")) or "").strip().lower()
                if not side:
                    side = "short" if amount < 0 else "long"
                if side not in {"long", "short"}:
                    continue
                entry_price = float(
                    (ex_pos.get("entry_price") if isinstance(ex_pos, dict) else getattr(ex_pos, "entry_price", 0.0))
                    or 0.0
                )
                current_price = float(
                    (ex_pos.get("current_price") if isinstance(ex_pos, dict) else getattr(ex_pos, "current_price", 0.0))
                    or 0.0
                )
                if current_price <= 0:
                    current_price = float(
                        (ex_pos.get("markPrice") if isinstance(ex_pos, dict) else getattr(ex_pos, "markPrice", 0.0))
                        or 0.0
                    )
                if current_price <= 0:
                    current_price = entry_price
                unrealized_pnl = float(
                    (
                        ex_pos.get("unrealized_pnl")
                        if isinstance(ex_pos, dict)
                        else getattr(ex_pos, "unrealized_pnl", 0.0)
                    )
                    or (
                        ex_pos.get("unrealizedPnl")
                        if isinstance(ex_pos, dict)
                        else getattr(ex_pos, "unrealizedPnl", 0.0)
                    )
                    or 0.0
                )
                exchange_side_snapshots[(symbol_key, side)] = {
                    "quantity": abs(float(amount)),
                    "entry_price": entry_price,
                    "current_price": current_price,
                    "unrealized_pnl": unrealized_pnl,
                    "leverage": float(
                        (ex_pos.get("leverage") if isinstance(ex_pos, dict) else getattr(ex_pos, "leverage", 1.0))
                        or 1.0
                    ),
                }

            for local_pos in positions:
                metadata = getattr(local_pos, "metadata", {}) or {}
                source = str(metadata.get("source") or "").strip().lower()
                account_id = str(getattr(local_pos, "account_id", "main") or "main")
                local_symbol = self._canonical_symbol(str(getattr(local_pos, "symbol", "") or ""))
                local_side = str(getattr(getattr(local_pos, "side", None), "value", "") or "").strip().lower()
                if not local_symbol or local_side not in {"long", "short"}:
                    continue
                position_key = (account_id, exchange_name, local_symbol, local_side)
                exchange_snapshot = exchange_side_snapshots.get((local_symbol, local_side))
                if exchange_snapshot is not None:
                    self._live_reconcile_absence_counts.pop(position_key, None)
                    siblings = [p for p in positions
                                if self._canonical_symbol(p.symbol) == local_symbol
                                and str(getattr(p.side, "value", "")).lower() == local_side]
                    if len(siblings) > 1:
                        allocated = sum(float(p.quantity or 0.0) for p in siblings)
                        venue_qty = float(exchange_snapshot.get("quantity") or 0.0)
                        metadata = dict(getattr(local_pos, "metadata", {}) or {})
                        if abs(allocated - venue_qty) > max(1e-12, venue_qty * 1e-8):
                            metadata["reconciliation_required"] = {
                                "reason": "shared_venue_allocation_mismatch",
                                "allocated_quantity": allocated, "venue_quantity": venue_qty,
                            }
                            logger.error("Shared venue allocation mismatch; new entries blocked")
                        else:
                            metadata.pop("reconciliation_required", None)
                        local_pos.metadata = metadata
                        local_pos.update_price(float(exchange_snapshot.get("current_price") or local_pos.entry_price))
                        position_manager._persist_scope_state(force=True)
                        continue  # never copy an aggregate balance into individual lots
                    local_pos.metadata = dict(getattr(local_pos, "metadata", {}) or {})
                    local_pos.metadata.pop("reconciliation_required", None)
                    if self._sync_local_position_from_exchange(local_pos, exchange_snapshot):
                        logger.warning(
                            "Synchronized local live position from exchange snapshot: "
                            f"exchange={exchange_name} symbol={getattr(local_pos, 'symbol', local_symbol)} "
                            f"side={local_side} account_id={account_id} quantity={exchange_snapshot.get('quantity')}"
                        )
                        await self._notify_callbacks(
                            "position_reconciled",
                            {
                                "exchange": exchange_name,
                                "symbol": getattr(local_pos, "symbol", local_symbol),
                                "side": local_side,
                                "account_id": account_id,
                                "reason": "exchange_position_size_changed",
                                "quantity": float(exchange_snapshot.get("quantity") or 0.0),
                                "entry_price": float(exchange_snapshot.get("entry_price") or 0.0),
                                "current_price": float(exchange_snapshot.get("current_price") or 0.0),
                            },
                        )
                    continue
                if source == "exchange_live":
                    self._live_reconcile_absence_counts.pop(position_key, None)
                    continue
                age: Optional[float] = None
                local_updated_at = getattr(local_pos, "updated_at", None)
                if isinstance(local_updated_at, datetime):
                    age = max(0.0, now_ts - float(local_updated_at.timestamp()))
                    if age < self._live_reconcile_grace_seconds:
                        self._live_reconcile_absence_counts.pop(position_key, None)
                        continue

                absence_count = int(self._live_reconcile_absence_counts.get(position_key, 0) or 0) + 1
                self._live_reconcile_absence_counts[position_key] = absence_count
                min_age = max(
                    float(self._live_reconcile_grace_seconds),
                    float(self._live_reconcile_absence_min_age_seconds),
                )
                if age is not None and age < min_age:
                    continue
                if absence_count < max(1, int(self._live_reconcile_absence_threshold)):
                    continue

                close_price = float(
                    getattr(local_pos, "current_price", 0.0)
                    or getattr(local_pos, "entry_price", 0.0)
                    or 0.0
                )
                if close_price <= 0:
                    close_price = float(getattr(local_pos, "entry_price", 0.0) or 0.0)

                closed = position_manager.close_position(
                    exchange=exchange_name,
                    symbol=str(getattr(local_pos, "symbol", "") or ""),
                    close_price=close_price,
                    quantity=float(getattr(local_pos, "quantity", 0.0) or 0.0),
                    account_id=str(getattr(local_pos, "account_id", "main") or "main"),
                    strategy=self._strategy_lookup_value(getattr(local_pos, "strategy", None)),
                )
                if not closed:
                    continue
                self._live_reconcile_absence_counts.pop(position_key, None)
                logger.warning(
                    "Reconciled stale local position from exchange snapshot: "
                    f"exchange={exchange_name} symbol={closed.symbol} side={closed.side.value} "
                    f"account_id={closed.account_id} misses={absence_count} age_sec={age if age is not None else 'na'}"
                )
                await self._notify_callbacks(
                    "position_reconciled",
                    {
                        "exchange": exchange_name,
                        "symbol": closed.symbol,
                        "side": closed.side.value,
                        "account_id": closed.account_id,
                        "close_price": close_price,
                        "reason": "exchange_flat_manual_close",
                    },
                )

            intents_changed = False
            for intent in group_pending_intents:
                account_id = str(intent.get("account_id") or "main")
                symbol_key = self._canonical_symbol(str(intent.get("symbol") or ""))
                side = "long" if str(intent.get("side") or "").lower() == "buy" else "short"
                snapshot = exchange_side_snapshots.get((symbol_key, side))
                if snapshot is None:
                    continue
                already_accounted = any(
                    self._canonical_symbol(str(getattr(pos, "symbol", "") or "")) == symbol_key
                    and str(getattr(getattr(pos, "side", None), "value", "") or "").lower() == side
                    for pos in positions
                )
                if already_accounted:
                    continue
                entry_price = float(snapshot.get("entry_price") or snapshot.get("current_price") or 0.0)
                quantity = float(snapshot.get("quantity") or 0.0)
                if not symbol_key or entry_price <= 0 or quantity <= 0:
                    continue
                quarantined = position_manager.open_position(
                    exchange=exchange_name,
                    symbol=str(intent.get("symbol") or symbol_key),
                    side=PositionSide.LONG if side == "long" else PositionSide.SHORT,
                    entry_price=entry_price,
                    quantity=quantity,
                    leverage=float(snapshot.get("leverage") or 1.0),
                    strategy="__exchange_quarantine__",
                    account_id=account_id,
                    metadata={
                        "source": "exchange_live",
                        "quarantined": True,
                        "block_new_entries": True,
                        "pending_order_intent_id": intent.get("intent_id"),
                        "trading_mode": "live",
                    },
                )
                self._sync_local_position_from_exchange(quarantined, snapshot)
                stored_intent = self._pending_live_order_intents.get(str(intent.get("intent_id") or ""))
                if stored_intent is not None:
                    stored_intent["status"] = "exposure_quarantined"
                    stored_intent["quarantined_position_strategy"] = "__exchange_quarantine__"
                    stored_intent["updated_at"] = datetime.now(timezone.utc).isoformat()
                    intents_changed = True
                logger.critical(
                    "Quarantined unmatched exchange exposure discovered from a pending live order intent: "
                    f"intent_id={intent.get('intent_id')} exchange={exchange_name} symbol={symbol_key} "
                    f"side={side} quantity={quantity} account_id={account_id}"
                )
                await self._notify_callbacks(
                    "unmatched_exchange_exposure_quarantined",
                    {
                        "intent_id": intent.get("intent_id"),
                        "exchange": exchange_name,
                        "symbol": symbol_key,
                        "side": side,
                        "quantity": quantity,
                        "account_id": account_id,
                        "status": "exposure_quarantined",
                    },
                )
            if intents_changed:
                self._persist_pending_live_order_intents()

        stale_keys = [
            key
            for key in list(self._live_reconcile_absence_counts.keys())
            if key not in active_local_keys
        ]
        for key in stale_keys:
            self._live_reconcile_absence_counts.pop(key, None)

    async def _evaluate_live_ai_decision(
        self,
        *,
        signal: Signal,
        side: OrderSide,
        exchange: str,
        account_id: str,
        leverage: float,
        account_equity: float,
        order_value: float,
        quote_price: float,
        existing_position: Any,
        trade_policy: Dict[str, Any],
    ) -> Dict[str, Any]:
        position_payload: Dict[str, Any] = {}
        if existing_position is not None:
            try:
                position_payload = {
                    "side": str(getattr(existing_position, "side", None).value),
                    "quantity": float(getattr(existing_position, "quantity", 0.0) or 0.0),
                    "entry_price": float(getattr(existing_position, "entry_price", 0.0) or 0.0),
                    "unrealized_pnl": float(getattr(existing_position, "unrealized_pnl", 0.0) or 0.0),
                }
            except Exception:
                position_payload = {}

        metadata = dict(signal.metadata or {})
        source = str(metadata.get("source") or "").strip().lower()
        if bool(metadata.get("skip_live_decision_review")):
            self._signal_diagnostics["ai_review_bypassed"] = int(
                self._signal_diagnostics.get("ai_review_bypassed", 0)
            ) + 1
            return {
                "enabled": False,
                "applied": False,
                "mode": "bypass",
                "provider": "",
                "model": "",
                "action": "allow",
                "allowed": True,
                "reason": "ai_live_decision_bypassed_by_metadata_flag",
                "bypass_reason": "metadata_skip_live_decision_review",
                "bypass_source": source,
                "confidence": 1.0,
                "latency_ms": 0,
                "research_context": {},
            }
        metadata.update(
            {
                "exchange": exchange,
                "account_id": account_id,
                "stop_loss": signal.stop_loss,
                "take_profit": signal.take_profit,
            }
        )

        return await live_decision_router.evaluate_signal(
            trading_mode=self._current_trading_mode(),
            strategy=str(signal.strategy_name or ""),
            symbol=str(signal.symbol or ""),
            signal_type=str(getattr(signal.signal_type, "value", side.value) or side.value),
            signal_strength=float(signal.strength or 0.0),
            price=float(quote_price or signal.price or 0.0),
            account_equity=float(account_equity or 0.0),
            order_value=float(order_value or 0.0),
            leverage=float(leverage or 1.0),
            timeframe=str(metadata.get("timeframe") or ""),
            existing_position=position_payload,
            trade_policy=dict(trade_policy or {}),
            metadata=metadata,
        )

    @staticmethod
    def _resolve_signal_exchange(signal: Signal, account_id: str) -> str:
        requested_exchange = str((signal.metadata or {}).get("exchange") or "binance").strip().lower() or "binance"
        account = account_manager.get_account(account_id) if account_id else None
        account_metadata = dict((account or {}).get("metadata") or {})
        if account and bool(account_metadata.get("auto_created")) and str(account_metadata.get("strategy_name") or ""):
            return requested_exchange
        return account_manager.resolve_exchange(account_id, requested_exchange)

    async def execute_signal(self, signal: Signal) -> Optional[Dict[str, Any]]:
        mode = self._resolve_signal_trading_mode(signal)
        async with self._mode_guard(mode):
            return await self._execute_signal_in_active_mode(signal)

    async def _execute_signal_in_active_mode(self, signal: Signal) -> Optional[Dict[str, Any]]:
        try:
            # ── Circuit breaker gate (Phase 4.2) ──
            cb_signal_meta = signal.metadata or {}
            is_close_signal = signal.signal_type in (SignalType.CLOSE_LONG, SignalType.CLOSE_SHORT)
            is_reduce_only_meta = bool(cb_signal_meta.get("close_only") or cb_signal_meta.get("reduce_only"))
            cb_eval_failed = False
            try:
                from core.risk.circuit_breaker import circuit_breaker as _cb  # noqa: PLC0415
                cb_decision = _cb.evaluate(
                    strategy_name=signal.strategy_name,
                    is_reduce_only=is_close_signal or is_reduce_only_meta,
                )
            except Exception as exc:
                logger.warning(f"circuit_breaker evaluation failed: {exc}")
                cb_decision = None
                cb_eval_failed = True
            # Fail CLOSED for new entries: if the breaker could not be evaluated
            # (module reload / corrupted state), do NOT silently let a fresh entry
            # through — that would bypass a tripped breaker. Risk-reducing closes /
            # reduce-only orders remain allowed (the breaker exists to stop bleeding,
            # not to lock positions in). evaluate() only reads in-memory state under
            # a lock, so this path triggers solely on genuine errors, not normally.
            allow_on_failure = is_close_signal or is_reduce_only_meta
            cb_blocked_by_decision = cb_decision is not None and not cb_decision.is_allow
            cb_blocked_on_failure = cb_eval_failed and not allow_on_failure
            if cb_blocked_by_decision or cb_blocked_on_failure:
                self._signal_diagnostics["risk_rejected"] = int(
                    self._signal_diagnostics.get("risk_rejected", 0)
                ) + 1
                self._signal_diagnostics["last_result"] = {
                    "status": "circuit_breaker_blocked",
                    "strategy": signal.strategy_name,
                    "symbol": signal.symbol,
                    "scope": cb_decision.scope if cb_decision is not None else "evaluation_error",
                    "reason": (
                        cb_decision.reason if cb_decision is not None
                        else "circuit breaker evaluation failed (fail-closed for new entries)"
                    ),
                    "tripped_at": cb_decision.tripped_at if cb_decision is not None else None,
                    "action": cb_decision.action if cb_decision is not None else "block",
                }
                self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                _cb_scope = cb_decision.scope if cb_decision is not None else "evaluation_error"
                _cb_reason = cb_decision.reason if cb_decision is not None else "evaluation_failed"
                logger.warning(
                    f"Signal blocked by circuit breaker ({_cb_scope}): "
                    f"strategy={signal.strategy_name} symbol={signal.symbol} "
                    f"reason={_cb_reason}"
                )
                return None

            if signal.signal_type == SignalType.CLOSE_LONG:
                return await self._close_position_in_active_mode(signal, PositionSide.LONG)
            if signal.signal_type == SignalType.CLOSE_SHORT:
                return await self._close_position_in_active_mode(signal, PositionSide.SHORT)

            if self._current_trading_mode() == "live":
                owner = str((signal.metadata or {}).get("account_id") or "main")
                venue = self._resolve_signal_exchange(signal, owner)
                if self._has_unallocated_venue_position(venue, signal.symbol, owner):
                    logger.error("Signal blocked pending shared venue position allocation")
                    return None

            try:
                from core.structural.risk_gate import structural_risk_gate  # noqa: PLC0415

                structural_gate = structural_risk_gate.evaluate_signal(signal)
            except Exception as exc:
                logger.debug(f"structural risk gate evaluation failed: {exc}")
                structural_gate = None
            if structural_gate is not None:
                signal.metadata = dict(signal.metadata or {})
                signal.metadata["structural_risk_gate_result"] = structural_gate.to_dict()
                if not structural_gate.allowed:
                    self._signal_diagnostics["risk_rejected"] = int(
                        self._signal_diagnostics.get("risk_rejected", 0)
                    ) + 1
                    self._signal_diagnostics["last_result"] = {
                        "status": "structural_risk_gate_blocked",
                        "strategy": signal.strategy_name,
                        "symbol": signal.symbol,
                        "reason_codes": structural_gate.reason_codes,
                    }
                    self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                    logger.warning(
                        f"Signal blocked by structural risk gate: "
                        f"strategy={signal.strategy_name} symbol={signal.symbol} "
                        f"type={signal.signal_type.value} reasons={structural_gate.reason_codes}"
                    )
                    return None
                if structural_gate.adjusted_strength < float(signal.strength or 0.0):
                    signal.metadata["structural_gate_original_strength"] = float(signal.strength or 0.0)
                    signal.strength = structural_gate.adjusted_strength

            if signal.signal_type == SignalType.BUY:
                side = OrderSide.BUY
                position_side = PositionSide.LONG
            elif signal.signal_type == SignalType.SELL:
                side = OrderSide.SELL
                position_side = PositionSide.SHORT
            else:
                return None

            account_id = str(signal.metadata.get("account_id", "main"))
            exchange = self._resolve_signal_exchange(signal, account_id)
            leverage = float(signal.metadata.get("leverage", 1.0) or 1.0)
            if self._current_trading_mode() == "live" and not is_reduce_only_meta:
                pending_intent = self._find_unresolved_live_order_intent(
                    exchange=exchange,
                    symbol=signal.symbol,
                    account_id=account_id,
                )
                if pending_intent is not None:
                    reason = "unresolved_live_order_intent"
                    self._signal_diagnostics["risk_rejected"] = int(
                        self._signal_diagnostics.get("risk_rejected", 0)
                    ) + 1
                    self._signal_diagnostics["last_result"] = {
                        "status": "pending_live_order_blocked",
                        "strategy": signal.strategy_name,
                        "symbol": signal.symbol,
                        "exchange": exchange,
                        "account_id": account_id,
                        "reason": reason,
                        "intent_id": pending_intent.get("intent_id"),
                        "intent_status": pending_intent.get("status"),
                    }
                    self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                    logger.error(
                        "Blocked live strategy entry while a prior order is unresolved: "
                        f"strategy={signal.strategy_name} symbol={signal.symbol} exchange={exchange} "
                        f"account_id={account_id} intent_id={pending_intent.get('intent_id')} "
                        f"intent_status={pending_intent.get('status')}"
                    )
                    await self._notify_callbacks(
                        "live_order_retry_blocked",
                        dict(self._signal_diagnostics["last_result"]),
                    )
                    return None
            trade_policy = self._resolve_strategy_trade_policy(signal.strategy_name, exchange)
            strategy_lookup = self._strategy_lookup_value(signal.strategy_name)
            require_strategy_isolation = bool(strategy_lookup) or self._requires_strategy_position_isolation(signal)
            existing_position = await self._resolve_existing_position(
                exchange=exchange,
                symbol=signal.symbol,
                account_id=account_id,
                preferred_side=position_side,
                strategy_name=strategy_lookup if require_strategy_isolation else None,
                require_local_strategy_match=require_strategy_isolation,
                allow_exchange_fallback=not require_strategy_isolation,
            )
            if bool((signal.metadata or {}).get("close_only")):
                if not existing_position:
                    return None
                if side == OrderSide.BUY and existing_position.side == PositionSide.SHORT:
                    close_signal = Signal(
                        symbol=signal.symbol,
                        signal_type=SignalType.CLOSE_SHORT,
                        price=signal.price,
                        timestamp=signal.timestamp,
                        strategy_name=signal.strategy_name,
                        strength=signal.strength,
                        stop_loss=signal.stop_loss,
                        take_profit=signal.take_profit,
                        metadata=dict(signal.metadata or {}),
                    )
                    return await self._close_position_in_active_mode(close_signal, PositionSide.SHORT)
                if side == OrderSide.SELL and existing_position.side == PositionSide.LONG:
                    close_signal = Signal(
                        symbol=signal.symbol,
                        signal_type=SignalType.CLOSE_LONG,
                        price=signal.price,
                        timestamp=signal.timestamp,
                        strategy_name=signal.strategy_name,
                        strength=signal.strength,
                        stop_loss=signal.stop_loss,
                        take_profit=signal.take_profit,
                        metadata=dict(signal.metadata or {}),
                    )
                    return await self._close_position_in_active_mode(close_signal, PositionSide.LONG)
                return None
            same_direction = False
            same_direction_source = ""
            same_direction_limit_ratio = 0.0

            if side == OrderSide.BUY and not bool(trade_policy.get("allow_long", True)):
                if existing_position and existing_position.side == PositionSide.SHORT:
                    close_signal = Signal(
                        symbol=signal.symbol,
                        signal_type=SignalType.CLOSE_SHORT,
                        price=signal.price,
                        timestamp=signal.timestamp,
                        strategy_name=signal.strategy_name,
                        strength=signal.strength,
                        quantity=signal.quantity,
                        stop_loss=signal.stop_loss,
                        take_profit=signal.take_profit,
                        metadata=dict(signal.metadata or {}),
                    )
                    return await self._close_position_in_active_mode(close_signal, PositionSide.SHORT)
                return None

            if side == OrderSide.SELL and not bool(trade_policy.get("allow_short", True)):
                if existing_position and existing_position.side == PositionSide.LONG:
                    close_signal = Signal(
                        symbol=signal.symbol,
                        signal_type=SignalType.CLOSE_LONG,
                        price=signal.price,
                        timestamp=signal.timestamp,
                        strategy_name=signal.strategy_name,
                        strength=signal.strength,
                        quantity=signal.quantity,
                        stop_loss=signal.stop_loss,
                        take_profit=signal.take_profit,
                        metadata=dict(signal.metadata or {}),
                    )
                    return await self._close_position_in_active_mode(close_signal, PositionSide.LONG)
                return None

            if existing_position:
                same_direction = (
                    (side == OrderSide.BUY and existing_position.side == PositionSide.LONG)
                    or (side == OrderSide.SELL and existing_position.side == PositionSide.SHORT)
                )
                if same_direction and not bool(trade_policy.get("allow_pyramiding", False)):
                    same_direction_source = str((getattr(existing_position, "metadata", {}) or {}).get("source") or "local")
                    same_direction_limit_ratio = self._safe_ratio(
                        (signal.metadata or {}).get("same_direction_max_exposure_ratio"),
                        0.0,
                    )
                    if same_direction_limit_ratio <= 0:
                        reason = f"same_direction_existing_position_no_pyramiding(source={same_direction_source})"
                        self._signal_diagnostics["last_result"] = {
                            "status": "existing_position_blocked",
                            "strategy": signal.strategy_name,
                            "symbol": signal.symbol,
                            "exchange": exchange,
                            "reason": reason,
                            "position_side": str(getattr(existing_position.side, "value", "") or ""),
                            "position_source": same_direction_source,
                        }
                        self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                        logger.info(
                            f"Skip strategy signal due to existing same-direction position without pyramiding: "
                            f"strategy={signal.strategy_name} symbol={signal.symbol} exchange={exchange} "
                            f"side={side.value} source={same_direction_source}"
                        )
                        return None

            if bool(trade_policy.get("reverse_on_signal", True)) and existing_position:
                need_reverse = (
                    (side == OrderSide.BUY and existing_position.side == PositionSide.SHORT)
                    or (side == OrderSide.SELL and existing_position.side == PositionSide.LONG)
                )
                if need_reverse:
                    close_signal = Signal(
                        symbol=signal.symbol,
                        signal_type=(
                            SignalType.CLOSE_SHORT
                            if side == OrderSide.BUY
                            else SignalType.CLOSE_LONG
                        ),
                        price=signal.price,
                        timestamp=signal.timestamp,
                        strategy_name=signal.strategy_name,
                        strength=signal.strength,
                        quantity=signal.quantity,
                        stop_loss=signal.stop_loss,
                        take_profit=signal.take_profit,
                        metadata=dict(signal.metadata or {}),
                    )
                    await self._close_position_in_active_mode(
                        close_signal,
                        PositionSide.SHORT if side == OrderSide.BUY else PositionSide.LONG,
                    )
                    existing_position = await self._resolve_existing_position(
                        exchange=exchange,
                        symbol=signal.symbol,
                        account_id=account_id,
                        preferred_side=position_side,
                        strategy_name=strategy_lookup if require_strategy_isolation else None,
                        require_local_strategy_match=require_strategy_isolation,
                        allow_exchange_fallback=not require_strategy_isolation,
                    )
                    if existing_position and existing_position.side != position_side:
                        return None

            logger.info(
                f"Executing strategy signal: strategy={signal.strategy_name} "
                f"symbol={signal.symbol} type={signal.signal_type.value}"
            )
            try:
                account_equity = await asyncio.wait_for(
                    self._get_account_equity(account_id=account_id),
                    timeout=12.0,
                )
            except asyncio.TimeoutError:
                report_eq = (
                    float((risk_manager.get_risk_report().get("equity") or {}).get("current") or 0.0)
                    if self._should_publish_equity(account_id)
                    else 0.0
                )
                cached_eq = self._get_cached_equity_value(account_id)
                fallback_eq = max(report_eq, cached_eq)
                if fallback_eq <= 0 and self._current_trading_mode() == "live":
                    self._signal_diagnostics["skipped_live_equity_unavailable"] = int(
                        self._signal_diagnostics.get("skipped_live_equity_unavailable", 0)
                    ) + 1
                    self._signal_diagnostics["last_result"] = {
                        "status": "skipped_live_equity_unavailable",
                        "strategy": signal.strategy_name,
                        "symbol": signal.symbol,
                        "exchange": exchange,
                        "account_id": account_id,
                        "reason": "equity_snapshot_timeout_without_cached_equity",
                    }
                    self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                    logger.warning(
                        "Skip live strategy order because equity snapshot timed out and no cached equity is available: "
                        f"strategy={signal.strategy_name} symbol={signal.symbol} exchange={exchange} account={account_id}"
                    )
                    return None
                account_equity = float(fallback_eq)
                logger.warning(
                    f"Strategy equity snapshot timed out, fallback used: "
                    f"strategy={signal.strategy_name} equity={account_equity:.4f}"
                )
            strategy_allocation = strategy_manager.get_strategy_allocation(signal.strategy_name)
            if same_direction and same_direction_limit_ratio > 0 and existing_position is not None:
                position_cap_notional = self.get_strategy_position_cap_notional(
                    account_equity=account_equity,
                    strategy_allocation=strategy_allocation,
                )
                if position_cap_notional <= 0:
                    reason = "same_direction_exposure_cap_unavailable"
                    self._signal_diagnostics["last_result"] = {
                        "status": "existing_position_blocked",
                        "strategy": signal.strategy_name,
                        "symbol": signal.symbol,
                        "exchange": exchange,
                        "reason": reason,
                        "position_side": str(getattr(existing_position.side, "value", "") or ""),
                        "position_source": same_direction_source or "local",
                    }
                    self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                    logger.info(
                        f"Skip strategy signal because same-direction exposure cap is unavailable: "
                        f"strategy={signal.strategy_name} symbol={signal.symbol} exchange={exchange}"
                    )
                    return None
                existing_notional = self._resolve_position_notional(existing_position, fallback_price=signal.price)
                exposure_limit_notional = position_cap_notional * same_direction_limit_ratio
                if existing_notional + 1e-9 >= exposure_limit_notional:
                    reason = (
                        "same_direction_exposure_limit_reached"
                        f"(current={existing_notional:.4f},limit={exposure_limit_notional:.4f},"
                        f"ratio={same_direction_limit_ratio:.3f},source={same_direction_source or 'local'})"
                    )
                    self._signal_diagnostics["last_result"] = {
                        "status": "existing_position_blocked",
                        "strategy": signal.strategy_name,
                        "symbol": signal.symbol,
                        "exchange": exchange,
                        "reason": reason,
                        "position_side": str(getattr(existing_position.side, "value", "") or ""),
                        "position_source": same_direction_source or "local",
                        "position_notional": float(existing_notional),
                        "exposure_limit_notional": float(exposure_limit_notional),
                        "exposure_limit_ratio": float(same_direction_limit_ratio),
                    }
                    self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                    logger.info(
                        f"Skip strategy signal because same-direction exposure limit is reached: "
                        f"strategy={signal.strategy_name} symbol={signal.symbol} exchange={exchange} "
                        f"current={existing_notional:.4f} limit={exposure_limit_notional:.4f} "
                        f"ratio={same_direction_limit_ratio:.3f}"
                    )
                    return None
                signal.metadata = dict(signal.metadata or {})
                signal.metadata["same_direction_max_exposure_ratio"] = float(same_direction_limit_ratio)
                signal.metadata["same_direction_existing_notional"] = float(existing_notional)
                signal.metadata["same_direction_position_cap_notional"] = float(position_cap_notional)
                signal.metadata["same_direction_limit_notional"] = float(exposure_limit_notional)

            qty = await self._calculate_quantity(
                signal=signal,
                exchange=exchange,
                account_equity=account_equity,
                strategy_allocation=strategy_allocation,
            )
            if qty <= 0:
                self._signal_diagnostics["skipped_zero_qty"] = int(self._signal_diagnostics.get("skipped_zero_qty", 0)) + 1
                self._signal_diagnostics["last_result"] = {
                    "status": "skipped_zero_qty",
                    "strategy": signal.strategy_name,
                    "symbol": signal.symbol,
                    "exchange": exchange,
                    "equity": float(account_equity or 0.0),
                    "allocation": float(strategy_allocation or 0.0),
                }
                self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                logger.info(
                    f"Skip strategy order due to zero quantity: strategy={signal.strategy_name} "
                    f"symbol={signal.symbol} exchange={exchange} equity={account_equity} "
                    f"allocation={strategy_allocation}"
                )
                return None

            quote_price, order_value = await asyncio.wait_for(
                self._resolve_order_context(exchange, signal.symbol, qty, signal.price),
                timeout=8.0,
            )
            level_price = float(quote_price or signal.price or 0.0)
            await self._apply_exit_template_runtime_overrides(
                signal=signal,
                trade_policy=trade_policy,
                exchange=exchange,
                entry_price=level_price,
            )
            resolved_stop_loss, resolved_take_profit = self._ensure_signal_protection_levels(
                signal=signal,
                side=side,
                entry_price=level_price,
                trade_policy=trade_policy,
            )
            signal.stop_loss = resolved_stop_loss
            signal.take_profit = resolved_take_profit

            requested_order_type = str((signal.metadata or {}).get("order_type") or "").strip().lower()
            strategy_order_type = OrderType.MARKET
            if requested_order_type == OrderType.LIMIT.value:
                strategy_order_type = OrderType.LIMIT

            req = OrderRequest(
                symbol=signal.symbol,
                side=side,
                order_type=strategy_order_type,
                amount=qty,
                price=signal.price,
                exchange=exchange,
                strategy=signal.strategy_name,
                account_id=account_id,
                stop_loss=resolved_stop_loss,
                take_profit=resolved_take_profit,
                trailing_stop_pct=(
                    float(signal.metadata.get("trailing_stop_pct"))
                    if signal.metadata.get("trailing_stop_pct") is not None
                    else None
                ),
                trailing_stop_distance=(
                    float(signal.metadata.get("trailing_stop_distance"))
                    if signal.metadata.get("trailing_stop_distance") is not None
                    else None
                ),
                params={
                    "trading_mode": self._current_trading_mode(),
                    "runtime_mode": self._current_trading_mode(),
                    "leverage": leverage,
                    "market_type": str(trade_policy.get("market_type") or ""),
                },
            )
            coinglass_filter = await self._evaluate_coinglass_strategy_filter(signal=signal, side=side)
            req.params["coinglass_strategy_filter"] = dict(coinglass_filter)
            if str(coinglass_filter.get("action") or "").lower() == "block" and bool(coinglass_filter.get("applied")):
                self._signal_diagnostics["derivatives_filtered"] = int(
                    self._signal_diagnostics.get("derivatives_filtered", 0)
                ) + 1
                reason = f"CoinGlass策略过滤: {coinglass_filter.get('reason')}"
                self._signal_diagnostics["last_result"] = {
                    "status": "derivatives_filtered",
                    "strategy": signal.strategy_name,
                    "symbol": signal.symbol,
                    "exchange": exchange,
                    "reason": reason,
                    "coinglass_filter": dict(coinglass_filter),
                }
                self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                rejected = await order_manager.record_rejected_order(
                    request=req,
                    reason=reason,
                    price=quote_price or signal.price,
                )
                await self._notify_callbacks(
                    "derivatives_strategy_rejected",
                    {
                        "type": "strategy_signal",
                        "symbol": signal.symbol,
                        "strategy": signal.strategy_name,
                        "reason": reason,
                        "order_id": rejected.id,
                        "coinglass_filter": dict(coinglass_filter),
                    },
                )
                return None

            # Treat opposite-side action against existing position as close/reduce.
            # This avoids blocking legitimate close actions when max-open-position limit is reached.
            closes_existing = bool(
                existing_position
                and (
                    (side == OrderSide.BUY and existing_position.side == PositionSide.SHORT)
                    or (side == OrderSide.SELL and existing_position.side == PositionSide.LONG)
                )
            )

            ai_decision = await self._evaluate_live_ai_decision(
                signal=signal,
                side=side,
                exchange=exchange,
                account_id=account_id,
                leverage=leverage,
                account_equity=float(account_equity or 0.0),
                order_value=float(order_value or 0.0),
                quote_price=float(quote_price or 0.0),
                existing_position=existing_position,
                trade_policy=trade_policy,
            )
            req.params["ai_live_decision"] = ai_decision
            ai_action = str(ai_decision.get("action") or "").lower()
            ai_applied = bool(ai_decision.get("applied"))
            if ai_action == "block" and ai_applied:
                self._signal_diagnostics["ai_rejected"] = int(self._signal_diagnostics.get("ai_rejected", 0)) + 1
                reason = (
                    f"AI决策拦截({ai_decision.get('provider')}/{ai_decision.get('model')}): "
                    f"{ai_decision.get('reason')}"
                )
                ai_review_result = {
                    "status": "ai_rejected",
                    "strategy": signal.strategy_name,
                    "symbol": signal.symbol,
                    "exchange": exchange,
                    "reason": reason,
                    "ai_decision": ai_decision,
                    "ts": datetime.now(timezone.utc).isoformat(),
                }
                self._signal_diagnostics["last_result"] = dict(ai_review_result)
                self._signal_diagnostics["last_ai_review_result"] = dict(ai_review_result)
                self._signal_diagnostics["last_updated_at"] = str(ai_review_result["ts"])
                rejected = await order_manager.record_rejected_order(
                    request=req,
                    reason=reason,
                    price=quote_price or signal.price,
                )
                await self._notify_callbacks(
                    "ai_decision_rejected",
                    {
                        "type": "strategy_signal",
                        "symbol": signal.symbol,
                        "strategy": signal.strategy_name,
                        "reason": reason,
                        "order_id": rejected.id,
                        "ai_decision": ai_decision,
                    },
                )
                await write_audit(
                    GovernanceAuditEvent(
                        module="trading.execution",
                        action="ai_live_decision_rejected",
                        status="denied",
                        actor="system",
                        role="SYSTEM",
                        input_payload={
                            "symbol": signal.symbol,
                            "strategy": signal.strategy_name,
                            "side": side.value,
                            "order_value": float(order_value or 0.0),
                        },
                        output_payload={"reason": reason, "order_id": rejected.id, "ai_decision": ai_decision},
                    )
                )
                return None
            if ai_action == "reduce_only" and ai_applied:
                req.reduce_only = True
                req.params["ai_reduce_only"] = True
                req.params["ai_reduce_only_reason"] = str(ai_decision.get("reason") or "")
                if not closes_existing or existing_position is None:
                    self._signal_diagnostics["ai_reduce_only_rejected"] = int(
                        self._signal_diagnostics.get("ai_reduce_only_rejected", 0)
                    ) + 1
                    reason = (
                        f"AI仅允许减仓({ai_decision.get('provider')}/{ai_decision.get('model')}): "
                        f"{ai_decision.get('reason')}"
                    )
                    ai_review_result = {
                        "status": "ai_reduce_only_rejected",
                        "strategy": signal.strategy_name,
                        "symbol": signal.symbol,
                        "exchange": exchange,
                        "reason": reason,
                        "ai_decision": ai_decision,
                        "ts": datetime.now(timezone.utc).isoformat(),
                    }
                    self._signal_diagnostics["last_result"] = dict(ai_review_result)
                    self._signal_diagnostics["last_ai_review_result"] = dict(ai_review_result)
                    self._signal_diagnostics["last_updated_at"] = str(ai_review_result["ts"])
                    rejected = await order_manager.record_rejected_order(
                        request=req,
                        reason=reason,
                        price=quote_price or signal.price,
                    )
                    await self._notify_callbacks(
                        "ai_decision_reduce_only_rejected",
                        {
                            "type": "strategy_signal",
                            "symbol": signal.symbol,
                            "strategy": signal.strategy_name,
                            "reason": reason,
                            "order_id": rejected.id,
                            "ai_decision": ai_decision,
                        },
                    )
                    await write_audit(
                        GovernanceAuditEvent(
                            module="trading.execution",
                            action="ai_live_decision_reduce_only_rejected",
                            status="denied",
                            actor="system",
                            role="SYSTEM",
                            input_payload={
                                "symbol": signal.symbol,
                                "strategy": signal.strategy_name,
                                "side": side.value,
                                "order_value": float(order_value or 0.0),
                            },
                            output_payload={"reason": reason, "order_id": rejected.id, "ai_decision": ai_decision},
                        )
                    )
                    return None

                existing_qty = float(getattr(existing_position, "quantity", 0.0) or 0.0)
                if existing_qty <= 0:
                    return None
                if float(req.amount or 0.0) > existing_qty:
                    prev_amount = max(float(req.amount or 0.0), 1e-12)
                    req.amount = existing_qty
                    qty = existing_qty
                    order_value = float(order_value or 0.0) * (existing_qty / prev_amount)
                    self._signal_diagnostics["ai_reduce_only_adjusted"] = int(
                        self._signal_diagnostics.get("ai_reduce_only_adjusted", 0)
                    ) + 1
                    req.params["ai_reduce_only_adjusted_amount"] = existing_qty

            # Exempt only a venue-enforced reduction. Oversized reversals need entry checks.
            if closes_existing:
                closes_existing = 0 < float(req.amount) <= float(existing_position.quantity or 0)
                if closes_existing:
                    req.reduce_only = True

            governance_check = await decision_engine.evaluate_order_intent(
                symbol=signal.symbol,
                side=side.value,
                leverage=leverage,
                order_value=float(order_value or 0.0),
                account_equity=float(account_equity or 0.0),
                signal_ts=signal.timestamp,
                allow_close=closes_existing,
                spread_bps=None,
                timeframe=str(signal.metadata.get("timeframe") or ""),
                source="strategy_signal",
            )
            req.params["trace_id"] = governance_check.trace_id
            req.params["governance_prechecked"] = True
            if not governance_check.allowed:
                self._signal_diagnostics["risk_rejected"] = int(self._signal_diagnostics.get("risk_rejected", 0)) + 1
                reason = f"治理风控拦截: {governance_check.reason}"
                self._signal_diagnostics["last_result"] = {
                    "status": "governance_rejected",
                    "strategy": signal.strategy_name,
                    "symbol": signal.symbol,
                    "exchange": exchange,
                    "reason": reason,
                    "trace_id": governance_check.trace_id,
                }
                self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                rejected = await order_manager.record_rejected_order(
                    request=req,
                    reason=reason,
                    price=quote_price or signal.price,
                )
                await self._notify_callbacks(
                    "governance_rejected",
                    {
                        "type": "strategy_signal",
                        "symbol": signal.symbol,
                        "strategy": signal.strategy_name,
                        "reason": reason,
                        "order_id": rejected.id,
                        "trace_id": governance_check.trace_id,
                    },
                )
                await write_audit(
                    GovernanceAuditEvent(
                        module="trading.execution",
                        action="order_intent_rejected",
                        status="denied",
                        actor="system",
                        role="SYSTEM",
                        trace_id=governance_check.trace_id,
                        input_payload={
                            "symbol": signal.symbol,
                            "strategy": signal.strategy_name,
                            "side": side.value,
                            "order_value": float(order_value or 0.0),
                        },
                        output_payload={"reason": reason, "order_id": rejected.id},
                    )
                )
                return None

            if not risk_manager.pre_trade_check(
                symbol=signal.symbol,
                side=side.value,
                strategy_name=signal.strategy_name,
                account_equity=account_equity,
                order_value=order_value,
                leverage=leverage,
                strategy_allocation=strategy_allocation,
                allow_close=closes_existing,
            ):
                self._signal_diagnostics["risk_rejected"] = int(self._signal_diagnostics.get("risk_rejected", 0)) + 1
                reason = self._build_reject_reason()
                self._signal_diagnostics["last_result"] = {
                    "status": "risk_rejected",
                    "strategy": signal.strategy_name,
                    "symbol": signal.symbol,
                    "exchange": exchange,
                    "reason": reason,
                    "order_value": float(order_value or 0.0),
                }
                self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                rejected = await order_manager.record_rejected_order(
                    request=req,
                    reason=reason,
                    price=quote_price or signal.price,
                )
                await self._notify_callbacks(
                    "risk_rejected",
                    {
                        "type": "strategy_signal",
                        "symbol": signal.symbol,
                        "strategy": signal.strategy_name,
                        "reason": reason,
                        "order_id": rejected.id,
                    },
                )
                return None
            try:
                order = await asyncio.wait_for(order_manager.create_order(req), timeout=float(self._real_order_timeout_seconds))
            except asyncio.TimeoutError:
                fail_reason = "策略下单超时"
                self._signal_diagnostics["order_timeout"] = int(self._signal_diagnostics.get("order_timeout", 0)) + 1
                self._signal_diagnostics["last_result"] = {
                    "status": "order_timeout",
                    "strategy": signal.strategy_name,
                    "symbol": signal.symbol,
                    "exchange": exchange,
                    "account_id": account_id,
                }
                self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                pending_intent: Optional[Dict[str, Any]] = None
                if self._current_trading_mode() == "live":
                    pending_intent = self._record_pending_live_order_intent(
                        request=req,
                        status="unknown",
                        reason=fail_reason,
                    )
                    await self._notify_callbacks("live_order_intent_pending", pending_intent)
                else:
                    await order_manager.record_rejected_order(
                        request=req,
                        reason=fail_reason,
                        price=quote_price or signal.price,
                    )
                logger.error(
                    f"Strategy order timeout: strategy={signal.strategy_name} "
                    f"symbol={signal.symbol} exchange={exchange} account_id={account_id} "
                    f"intent_id={(pending_intent or {}).get('intent_id')} state=unknown"
                )
                return None
            if not order:
                fail_reason = str(order_manager.get_last_error() or "").strip() or "下单执行失败"
                ambiguous_submit = (
                    self._current_trading_mode() == "live"
                    and self._is_ambiguous_submit_failure(fail_reason)
                )
                self._signal_diagnostics["order_failed"] = int(self._signal_diagnostics.get("order_failed", 0)) + 1
                self._signal_diagnostics["last_result"] = {
                    "status": "order_unknown" if ambiguous_submit else "order_failed",
                    "strategy": signal.strategy_name,
                    "symbol": signal.symbol,
                    "exchange": exchange,
                    "account_id": account_id,
                    "reason": fail_reason,
                }
                self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                if ambiguous_submit:
                    pending_intent = self._record_pending_live_order_intent(
                        request=req,
                        status="unknown",
                        reason=fail_reason,
                    )
                    await self._notify_callbacks("live_order_intent_pending", pending_intent)
                else:
                    await order_manager.record_rejected_order(
                        request=req,
                        reason=fail_reason,
                        price=quote_price or signal.price,
                    )
                logger.error(
                    f"Strategy order failed: strategy={signal.strategy_name} "
                    f"symbol={signal.symbol} exchange={exchange} account_id={account_id} "
                    f"reason={fail_reason}"
                )
                return None

            fill_price = float(order.price or signal.price or quote_price or 0.0)
            exec_amount = self._resolved_order_fill_qty(order, qty)
            order_status = str(
                getattr(getattr(order, "status", None), "value", getattr(order, "status", "")) or ""
            ).lower()
            order_remaining = float(getattr(order, "remaining", 0.0) or 0.0)
            if self._current_trading_mode() == "live" and (
                order_status == "open" or order_remaining > 1e-12
            ):
                pending_intent = self._record_pending_live_order_intent(
                    request=req,
                    status="partial" if exec_amount > 0 else "open",
                    order=order,
                    reason="exchange_order_not_terminal",
                )
                await self._notify_callbacks("live_order_intent_pending", pending_intent)
            cost_details = await self._resolve_execution_costs(
                order=order,
                exchange=exchange,
                symbol=signal.symbol,
                account_id=account_id,
                fill_price=fill_price,
                quantity=exec_amount,
                reference_price=quote_price or signal.price,
                paper_cost=self._consume_paper_order_cost(order.id),
            )
            fee_usd = float(cost_details.get("fee_usd", 0.0) or 0.0)
            slippage_cost_usd = float(cost_details.get("slippage_cost_usd", 0.0) or 0.0)
            trade_pnl = 0.0
            current_position = self._resolve_local_position(
                exchange=exchange,
                symbol=signal.symbol,
                account_id=account_id,
                strategy_name=strategy_lookup if require_strategy_isolation else None,
                require_strategy_match=require_strategy_isolation,
            )
            if fill_price > 0:
                fill_stop_loss, fill_take_profit = self._ensure_signal_protection_levels(
                    signal=signal,
                    side=side,
                    entry_price=fill_price,
                    trade_policy=trade_policy,
                )
                req.stop_loss = fill_stop_loss
                req.take_profit = fill_take_profit
                signal.stop_loss = fill_stop_loss
                signal.take_profit = fill_take_profit

            def _merge_protection_settings() -> None:
                if not current_position:
                    return
                if req.stop_loss is not None:
                    current_position.stop_loss = float(req.stop_loss)
                if req.take_profit is not None:
                    current_position.take_profit = float(req.take_profit)
                if req.trailing_stop_pct is not None:
                    pct = max(0.0, float(req.trailing_stop_pct))
                    current_position.trailing_stop_pct = pct if pct > 0 else None
                    if pct > 0:
                        current_position.trailing_stop_distance = None
                elif req.trailing_stop_distance is not None:
                    dist = max(0.0, float(req.trailing_stop_distance))
                    current_position.trailing_stop_distance = dist if dist > 0 else None
                    if dist > 0:
                        current_position.trailing_stop_pct = None
                current_position.metadata = self._merge_position_metadata(
                    getattr(current_position, "metadata", {}) or {},
                    dict(signal.metadata or {}),
                    source="strategy",
                    reduce_only=bool(req.reduce_only),
                    reset_profit_management_state=not bool(req.reduce_only),
                )

            if exec_amount > 0:
                if side == OrderSide.BUY:
                    if current_position and current_position.side == PositionSide.LONG:
                        total_qty = current_position.quantity + exec_amount
                        if total_qty > 0:
                            current_position.entry_price = (
                                (current_position.entry_price * current_position.quantity)
                                + (fill_price * exec_amount)
                            ) / total_qty
                        current_position.quantity = total_qty
                        current_position.margin = (
                            current_position.entry_price * current_position.quantity
                        ) / max(1e-9, float(current_position.leverage or leverage or 1.0))
                        _merge_protection_settings()
                        current_position.update_price(fill_price)
                    elif current_position and current_position.side == PositionSide.SHORT:
                        close_qty = min(exec_amount, float(current_position.quantity or 0.0))
                        prev_realized = float(current_position.realized_pnl or 0.0)
                        closed = position_manager.close_position(
                            exchange=exchange,
                            symbol=signal.symbol,
                            close_price=fill_price,
                            quantity=close_qty,
                            account_id=account_id,
                            strategy=strategy_lookup,
                        )
                        if closed:
                            trade_pnl += float(closed.realized_pnl or 0.0) - prev_realized
                        remaining = max(0.0, exec_amount - close_qty)
                        if remaining > 0 and not req.reduce_only:
                            position_manager.open_position(
                                exchange=exchange,
                                symbol=signal.symbol,
                                side=PositionSide.LONG,
                                entry_price=fill_price,
                                quantity=remaining,
                                leverage=leverage,
                                strategy=signal.strategy_name,
                                account_id=account_id,
                                stop_loss=req.stop_loss,
                                take_profit=req.take_profit,
                                trailing_stop_pct=req.trailing_stop_pct,
                                trailing_stop_distance=req.trailing_stop_distance,
                                metadata=self._merge_position_metadata(
                                    None,
                                    dict(signal.metadata or {}),
                                    source="strategy",
                                    reduce_only=bool(req.reduce_only),
                                    reset_profit_management_state=True,
                                ),
                            )
                    else:
                        position_manager.open_position(
                            exchange=exchange,
                            symbol=signal.symbol,
                            side=position_side,
                            entry_price=fill_price,
                            quantity=exec_amount,
                            leverage=leverage,
                            strategy=signal.strategy_name,
                            account_id=account_id,
                            stop_loss=req.stop_loss,
                            take_profit=req.take_profit,
                            trailing_stop_pct=req.trailing_stop_pct,
                            trailing_stop_distance=req.trailing_stop_distance,
                            metadata=self._merge_position_metadata(
                                None,
                                dict(signal.metadata or {}),
                                source="strategy",
                                reduce_only=bool(req.reduce_only),
                                reset_profit_management_state=True,
                            ),
                        )
                else:
                    if current_position and current_position.side == PositionSide.LONG:
                        close_qty = min(exec_amount, float(current_position.quantity or 0.0))
                        prev_realized = float(current_position.realized_pnl or 0.0)
                        closed = position_manager.close_position(
                            exchange=exchange,
                            symbol=signal.symbol,
                            close_price=fill_price,
                            quantity=close_qty,
                            account_id=account_id,
                            strategy=strategy_lookup,
                        )
                        if closed:
                            trade_pnl += float(closed.realized_pnl or 0.0) - prev_realized
                        remaining = max(0.0, exec_amount - close_qty)
                        if remaining > 0 and not req.reduce_only:
                            position_manager.open_position(
                                exchange=exchange,
                                symbol=signal.symbol,
                                side=PositionSide.SHORT,
                                entry_price=fill_price,
                                quantity=remaining,
                                leverage=leverage,
                                strategy=signal.strategy_name,
                                account_id=account_id,
                                stop_loss=req.stop_loss,
                                take_profit=req.take_profit,
                                trailing_stop_pct=req.trailing_stop_pct,
                                trailing_stop_distance=req.trailing_stop_distance,
                                metadata=self._merge_position_metadata(
                                    None,
                                    dict(signal.metadata or {}),
                                    source="strategy",
                                    reduce_only=bool(req.reduce_only),
                                    reset_profit_management_state=True,
                                ),
                            )
                    elif current_position and current_position.side == PositionSide.SHORT:
                        total_qty = current_position.quantity + exec_amount
                        if total_qty > 0:
                            current_position.entry_price = (
                                (current_position.entry_price * current_position.quantity)
                                + (fill_price * exec_amount)
                            ) / total_qty
                        current_position.quantity = total_qty
                        current_position.margin = (
                            current_position.entry_price * current_position.quantity
                        ) / max(1e-9, float(current_position.leverage or leverage or 1.0))
                        _merge_protection_settings()
                        current_position.update_price(fill_price)
                    else:
                        position_manager.open_position(
                            exchange=exchange,
                            symbol=signal.symbol,
                            side=position_side,
                            entry_price=fill_price,
                            quantity=exec_amount,
                            leverage=leverage,
                            strategy=signal.strategy_name,
                            account_id=account_id,
                            stop_loss=req.stop_loss,
                            take_profit=req.take_profit,
                            trailing_stop_pct=req.trailing_stop_pct,
                            trailing_stop_distance=req.trailing_stop_distance,
                            metadata=self._merge_position_metadata(
                                None,
                                dict(signal.metadata or {}),
                                source="strategy",
                                reduce_only=bool(req.reduce_only),
                                reset_profit_management_state=True,
                            ),
                        )

            gross_trade_pnl = float(trade_pnl or 0.0)
            net_trade_pnl = gross_trade_pnl - fee_usd - slippage_cost_usd
            if exec_amount > 0:
                risk_manager.record_trade(
                    {
                        "symbol": signal.symbol,
                        "exchange": exchange,
                        "strategy": signal.strategy_name,
                        "side": side.value,
                        "signal_type": signal.signal_type.value,
                        "fill_price": float(fill_price or 0.0),
                        "quantity": float(exec_amount or 0.0),
                        "notional": float(exec_amount * fill_price),
                        "pnl": net_trade_pnl,
                        "fee_usd": fee_usd,
                        "slippage_cost_usd": slippage_cost_usd,
                        "cost_usd": float(cost_details.get("cost_usd", fee_usd + slippage_cost_usd) or 0.0),
                        "fee_source": cost_details.get("fee_source"),
                        "slippage_source": cost_details.get("slippage_source"),
                        "slippage_bps": cost_details.get("slippage_bps"),
                        "slippage_reference_price": cost_details.get("slippage_reference_price"),
                        "order_id": order.id,
                        "strength": float(signal.strength or 0.0),
                        "stop_loss": signal.stop_loss,
                        "take_profit": signal.take_profit,
                        "mode": self._resolve_signal_trading_mode(signal),
                        "action": "open_or_add",
                        **fill_attribution(signal.metadata),
                    },
                )
                await self._record_live_strategy_trade(
                    signal=signal,
                    exchange=exchange,
                    account_id=account_id,
                    side=side.value,
                    quantity=exec_amount,
                    fill_price=float(fill_price or 0.0),
                    order_id=order.id,
                    order_status=order.status.value,
                    pnl=float(net_trade_pnl or 0.0),
                    fee_usd=fee_usd,
                    slippage_cost_usd=slippage_cost_usd,
                    gross_pnl_usd=float(gross_trade_pnl or 0.0),
                    net_pnl_usd=float(net_trade_pnl or 0.0),
                    action="open_or_add",
                    cost_details=cost_details,
                )

            result = {
                "signal": signal.to_dict(),
                "order": {
                    "id": order.id,
                    "status": order.status.value,
                    "price": order.price,
                    "amount": order.amount,
                    "filled": order.filled,
                    "fee_usd": fee_usd,
                    "slippage_cost_usd": slippage_cost_usd,
                    "cost_usd": float(cost_details.get("cost_usd", fee_usd + slippage_cost_usd) or 0.0),
                    "fee_source": cost_details.get("fee_source"),
                    "slippage_source": cost_details.get("slippage_source"),
                    "slippage_bps": cost_details.get("slippage_bps"),
                    "slippage_reference_price": cost_details.get("slippage_reference_price"),
                },
                "executed_quantity": float(exec_amount or 0.0),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            execution_event = "order_executed" if exec_amount > 0 else "order_submitted"
            result_status = "executed" if exec_amount > 0 else "submitted"
            if exec_amount > 0:
                self._signal_diagnostics["executed"] = int(self._signal_diagnostics.get("executed", 0)) + 1
            self._signal_diagnostics["last_result"] = {
                "status": result_status,
                "strategy": signal.strategy_name,
                "symbol": signal.symbol,
                "exchange": exchange,
                "order_id": order.id,
                "amount": float(order.amount or 0.0),
                "filled": float(order.filled or 0.0),
                "price": float(order.price or 0.0),
            }
            self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
            await self._notify_callbacks(execution_event, result)
            try:
                await write_audit(
                    GovernanceAuditEvent(
                        module="trading.execution",
                        action=execution_event,
                        status="success",
                        actor="system",
                        role="SYSTEM",
                        trace_id=str(req.params.get("trace_id") or ""),
                        input_payload={
                            "symbol": signal.symbol,
                            "strategy": signal.strategy_name,
                            "side": side.value,
                            "qty": exec_amount,
                            "price": float(fill_price),
                        },
                        output_payload={
                            "order_id": order.id,
                            "status": order.status.value,
                            "filled": float(order.filled or 0.0),
                        },
                        payload_json={
                            "fee_usd": fee_usd,
                            "slippage_cost_usd": slippage_cost_usd,
                            "cost_details": {k: v for k, v in cost_details.items() if v not in (None, "")},
                            "account_id": account_id,
                        },
                    )
                )
            except Exception as audit_err:
                logger.warning(f"Strategy execution audit skipped: {audit_err}")
            return result
        except Exception as e:
            self._signal_diagnostics["exceptions"] = int(self._signal_diagnostics.get("exceptions", 0)) + 1
            self._signal_diagnostics["last_result"] = {
                "status": "exception",
                "strategy": signal.strategy_name,
                "symbol": signal.symbol,
                "reason": str(e),
            }
            self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
            logger.error(f"Failed to execute signal: {e}")
            return None

    async def _close_position(self, signal: Signal, position_side: PositionSide) -> Optional[Dict[str, Any]]:
        mode = self._resolve_signal_trading_mode(signal)
        async with self._mode_guard(mode):
            return await self._close_position_in_active_mode(signal, position_side)

    async def _close_position_in_active_mode(self, signal: Signal, position_side: PositionSide) -> Optional[Dict[str, Any]]:
        account_id = str(signal.metadata.get("account_id", "main"))
        exchange = account_manager.resolve_exchange(account_id, str(signal.metadata.get("exchange", "binance")))
        if self._current_trading_mode() == "live" and any(
            item.get("reduce_only") and item.get("status") in _UNRESOLVED_LIVE_ORDER_INTENT_STATUSES
            and item.get("account_id") == account_id and item.get("exchange") == exchange
            and self._canonical_symbol(item["symbol"]) == self._canonical_symbol(signal.symbol)
            for item in self._pending_live_order_intents.values()
        ):
            logger.error("Prior close still requires reconciliation for {}", signal.symbol)
            return None
        trade_policy = self._resolve_strategy_trade_policy(signal.strategy_name, exchange)
        strategy_lookup = self._strategy_lookup_value(signal.strategy_name)
        require_strategy_isolation = bool(strategy_lookup) or self._requires_strategy_position_isolation(signal)
        position = await self._resolve_existing_position(
            exchange=exchange,
            symbol=signal.symbol,
            account_id=account_id,
            preferred_side=position_side,
            strategy_name=strategy_lookup if require_strategy_isolation else None,
            require_local_strategy_match=require_strategy_isolation,
            allow_exchange_fallback=not require_strategy_isolation,
        )
        if not position or position.side != position_side:
            return None

        close_qty = float(position.quantity or 0.0)
        if close_qty <= 0:
            return None

        close_side = OrderSide.SELL if position_side == PositionSide.LONG else OrderSide.BUY
        signal_metadata = dict(signal.metadata or {})
        close_reason = str(signal_metadata.get("close_reason") or signal.signal_type.value).strip()
        quote_price, order_value = await self._resolve_order_context(
            exchange=exchange,
            symbol=signal.symbol,
            quantity=close_qty,
            preferred_price=signal.price,
        )

        account_equity = await self._get_account_equity(account_id=account_id)
        if not risk_manager.pre_trade_check(
            symbol=signal.symbol,
            side=close_side.value,
            strategy_name=signal.strategy_name,
            account_equity=account_equity,
            order_value=order_value,
            leverage=float(position.leverage or 1.0),
            strategy_allocation=strategy_manager.get_strategy_allocation(signal.strategy_name),
            allow_close=True,
        ):
            reason = self._build_reject_reason()
            request = OrderRequest(
                symbol=signal.symbol,
                side=close_side,
                order_type=OrderType.MARKET,
                amount=close_qty,
                price=quote_price if quote_price > 0 else None,
                exchange=exchange,
                strategy=signal.strategy_name,
                account_id=account_id,
                reduce_only=True,
                params={
                    "trading_mode": self._current_trading_mode(),
                    "runtime_mode": self._current_trading_mode(),
                    "close_reason": close_reason,
                    "leverage": float(position.leverage or 1.0),
                    "market_type": str(trade_policy.get("market_type") or ""),
                },
            )
            await order_manager.record_rejected_order(
                request=request,
                reason=reason or "平仓被风控拒绝",
                price=quote_price if quote_price > 0 else signal.price,
            )
            return None

        close_params = {
            "trading_mode": self._current_trading_mode(),
            "runtime_mode": self._current_trading_mode(),
            "close_reason": close_reason,
            "leverage": float(position.leverage or 1.0),
            "market_type": str(trade_policy.get("market_type") or ""),
        }
        close_request: Optional[OrderRequest] = None
        close_order = None
        limit_first_order = None
        limit_first_attempted = False
        close_order_mode = "market"

        reference_close_price = float(quote_price or signal.price or 0.0)
        if self._close_limit_first_enabled(signal_metadata, trade_policy):
            spread_bps = self._close_limit_spread_bps(signal_metadata, trade_policy)
            limit_price = self._close_limit_price(close_side, reference_close_price, spread_bps)
            if limit_price > 0:
                limit_first_attempted = True
                limit_params = dict(close_params)
                limit_params.update(
                    {
                        "post_only": True,
                        "close_order_mode": "limit_first",
                        "close_limit_fallback": "market",
                        "close_limit_spread_bps": float(spread_bps),
                    }
                )
                close_request = OrderRequest(
                    symbol=signal.symbol,
                    side=close_side,
                    order_type=OrderType.LIMIT,
                    amount=close_qty,
                    price=limit_price,
                    exchange=exchange,
                    strategy=signal.strategy_name,
                    account_id=account_id,
                    reduce_only=True,
                    params=limit_params,
                )
                limit_first_order = await order_manager.create_order(close_request)
                if limit_first_order:
                    wait_sec = self._close_limit_wait_seconds(signal_metadata, trade_policy)
                    if wait_sec > 0 and not self._close_order_has_fill(limit_first_order, close_qty):
                        limit_first_order = await self._wait_for_order_fill(
                            limit_first_order,
                            symbol=signal.symbol,
                            exchange=exchange,
                            requested_qty=close_qty,
                            timeout_sec=wait_sec,
                        )
                    filled_limit_qty = self._resolved_order_fill_qty(limit_first_order, close_qty)
                    initial_status = getattr(limit_first_order, "status", None)
                    terminal = ("closed", "canceled", "expired", "rejected")
                    if (filled_limit_qty + 1e-12 < close_qty
                            and getattr(initial_status, "value", initial_status) not in terminal):
                        key = str(getattr(limit_first_order, "cache_key", "") or limit_first_order.id)
                        # A cancel acknowledgement alone does not include racing fills.
                        await order_manager.cancel_order(key, signal.symbol, exchange)
                        final = await order_manager.get_order(key, signal.symbol, exchange)
                        status = getattr(final, "status", None)
                        if (getattr(status, "value", status) not in terminal
                                or str(getattr(final, "id", "")) != str(limit_first_order.id)
                                or getattr(final, "filled", None) is None):
                            if self._current_trading_mode() == "live":
                                self._record_pending_live_order_intent(request=close_request, status="unknown",
                                                                       order=limit_first_order, reason="cancel_unconfirmed")
                            logger.error("Close limit unresolved for {}, market fallback withheld", signal.symbol)
                            return None
                        final_qty = float(final.filled)
                        if not filled_limit_qty <= final_qty <= close_qty + 1e-12:
                            logger.error("Inconsistent final close fill for {}", signal.symbol)
                            return None
                        limit_first_order, filled_limit_qty = final, final_qty
                    if filled_limit_qty > 0:
                        close_order = limit_first_order
                        if filled_limit_qty + 1e-12 >= close_qty:
                            close_order_mode = "limit_first"
                        else:
                            close_order_mode = "limit_first_partial"
                            remaining_close_qty = max(0.0, close_qty - filled_limit_qty)
                            if remaining_close_qty > 1e-12:
                                fallback_params = dict(close_params)
                                fallback_params["close_order_mode"] = "limit_first_partial_market_fallback"
                                fallback_params["fallback_from_order_id"] = getattr(limit_first_order, "id", None)
                                fallback_order = await order_manager.create_order(
                                    OrderRequest(
                                        symbol=signal.symbol,
                                        side=close_side,
                                        order_type=OrderType.MARKET,
                                        amount=remaining_close_qty,
                                        price=signal.price if float(signal.price or 0.0) > 0 else (quote_price if quote_price > 0 else None),
                                        exchange=exchange,
                                        strategy=signal.strategy_name,
                                        account_id=account_id,
                                        reduce_only=True,
                                        params=fallback_params,
                                    )
                                )
                                if fallback_order is not None:
                                    fallback_qty = self._resolved_order_fill_qty(fallback_order, remaining_close_qty)
                                    if fallback_qty > 0:
                                        limit_price = float(getattr(limit_first_order, "price", 0.0) or quote_price or signal.price or 0.0)
                                        fallback_price = float(getattr(fallback_order, "price", 0.0) or quote_price or signal.price or limit_price)
                                        total_qty = filled_limit_qty + fallback_qty
                                        weighted_price = (
                                            ((limit_price * filled_limit_qty) + (fallback_price * fallback_qty)) / total_qty
                                            if total_qty > 0
                                            else fallback_price
                                        )
                                        close_order = SimpleNamespace(
                                            id=f"{getattr(limit_first_order, 'id', '')}+{getattr(fallback_order, 'id', '')}",
                                            price=weighted_price,
                                            amount=total_qty,
                                            filled=total_qty,
                                            status="closed",
                                            fee=(
                                                self._safe_nonnegative_float(getattr(limit_first_order, "fee", 0.0), 0.0)
                                                + self._safe_nonnegative_float(getattr(fallback_order, "fee", 0.0), 0.0)
                                            ),
                                            fee_currency=str(
                                                getattr(fallback_order, "fee_currency", None)
                                                or getattr(limit_first_order, "fee_currency", "")
                                                or ""
                                            ),
                                        )
                                        close_order_mode = "limit_first_partial_market_fallback"
                    else:
                        close_order_mode = "market_fallback"
                else:
                    failure = str(order_manager.get_last_error() or "")
                    if self._current_trading_mode() == "live" and self._is_ambiguous_submit_failure(failure):
                        self._record_pending_live_order_intent(request=close_request, status="unknown", reason=failure)
                        return None
                    close_order_mode = "market_fallback"

        if close_order is None:
            market_params = dict(close_params)
            market_params["close_order_mode"] = "market_fallback" if limit_first_attempted else "market"
            if limit_first_order is not None:
                market_params["fallback_from_order_id"] = getattr(limit_first_order, "id", None)
            close_order_mode = str(market_params["close_order_mode"])
            close_request = OrderRequest(
                symbol=signal.symbol,
                side=close_side,
                order_type=OrderType.MARKET,
                amount=close_qty,
                price=signal.price if float(signal.price or 0.0) > 0 else (quote_price if quote_price > 0 else None),
                exchange=exchange,
                strategy=signal.strategy_name,
                account_id=account_id,
                reduce_only=True,
                params=market_params,
            )
            close_order = await order_manager.create_order(close_request)
        if not close_order:
            last_error = str(order_manager.get_last_error() or "")
            if self._is_reduce_only_rejected(last_error):
                has_exchange_pos, checked = await self._exchange_has_side_position(
                    exchange=exchange,
                    symbol=signal.symbol,
                    account_id=account_id,
                    side=position_side,
                    min_qty=close_qty * 0.5,
                )
                # Track consecutive failures so we don't get stuck retrying the
                # same close forever when verification itself is degraded.
                fail_key = (
                    str(account_id or "main"),
                    str(exchange or "").lower(),
                    self._canonical_symbol(signal.symbol),
                    position_side.value,
                )
                if checked and has_exchange_pos:
                    # Exchange confirmed a position exists; reset the counter so
                    # transient -2022 (timing race) doesn't accumulate to force-close.
                    self._reduce_only_failure_counts.pop(fail_key, None)
                else:
                    current = int(self._reduce_only_failure_counts.get(fail_key, 0) or 0) + 1
                    self._reduce_only_failure_counts[fail_key] = current
                    if (not checked) and current >= self._reduce_only_force_close_threshold:
                        if self._current_trading_mode() == "live":
                            logger.error(
                                f"reduce-only rejected {current}x in a row and exchange-side verification "
                                f"is unavailable in live mode; keeping local position open for retry. "
                                f"strategy={signal.strategy_name} symbol={signal.symbol} "
                                f"side={position_side.value} account_id={account_id}"
                            )
                        else:
                            # Verification keeps failing AND -2022 keeps coming back.
                            # In paper/simulation this is the stale-local-position pattern.
                            logger.warning(
                                f"reduce-only rejected {current}x in a row but exchange-side verification "
                                f"unavailable; forcing local close of stale position. "
                                f"strategy={signal.strategy_name} symbol={signal.symbol} "
                                f"side={position_side.value} account_id={account_id}"
                            )
                            # Synthesize a `checked=True, has_exchange_pos=False` outcome
                            # so the existing reconcile branch (below) handles cleanup
                            # via position_manager.close_position + audit + callbacks.
                            checked = True
                            has_exchange_pos = False
                if checked and not has_exchange_pos:
                    close_price = float(quote_price or signal.price or position.current_price or position.entry_price or 0.0)
                    if close_price <= 0:
                        close_price = float(position.entry_price or 0.0)
                    closed = position_manager.close_position(
                        exchange=exchange,
                        symbol=signal.symbol,
                        close_price=close_price,
                        quantity=close_qty,
                        account_id=account_id,
                        strategy=strategy_lookup,
                    )
                    if closed:
                        self._reduce_only_failure_counts.pop(fail_key, None)
                        logger.warning(
                            f"Reconciled local-only position after reduce-only rejection: "
                            f"strategy={signal.strategy_name} symbol={signal.symbol} side={position_side.value} "
                            f"account_id={account_id} error={last_error}"
                        )
                        result = {
                            "action": "close_position_reconciled",
                            "symbol": signal.symbol,
                            "side": position_side.value,
                            "close_price": close_price,
                            "quantity": float(close_qty or 0.0),
                            "pnl": float(closed.realized_pnl or 0.0),
                            "fee_usd": 0.0,
                            "slippage_cost_usd": 0.0,
                            "exchange": exchange,
                            "account_id": account_id,
                            "strategy": signal.strategy_name,
                            "signal": signal.to_dict(),
                            "order": None,
                            "reason": "exchange_no_position_reduce_only_rejected",
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                        }
                        self._signal_diagnostics["last_result"] = {
                            "status": "reconciled",
                            "strategy": signal.strategy_name,
                            "symbol": signal.symbol,
                            "exchange": exchange,
                            "reason": "reduce_only_rejected_exchange_flat",
                        }
                        self._signal_diagnostics["last_updated_at"] = datetime.now(timezone.utc).isoformat()
                        await self._notify_callbacks("order_executed", result)
                        return result
            reject_reason = "平仓下单失败"
            if last_error:
                reject_reason = f"{reject_reason}: {last_error}"
            await order_manager.record_rejected_order(
                request=close_request,
                reason=reject_reason,
                price=quote_price if quote_price > 0 else signal.price,
            )
            return None

        close_price = float(close_order.price or signal.price or quote_price or 0.0)
        executed_close_qty = self._resolved_order_fill_qty(close_order, close_qty)
        cost_details = await self._resolve_execution_costs(
            order=close_order,
            exchange=exchange,
            symbol=signal.symbol,
            account_id=account_id,
            fill_price=close_price,
            quantity=executed_close_qty,
            reference_price=quote_price or signal.price,
            paper_cost=self._consume_paper_order_cost(close_order.id),
        )
        cost_details["close_order_mode"] = close_order_mode
        if limit_first_order is not None and limit_first_order is not close_order:
            cost_details["limit_first_order_id"] = getattr(limit_first_order, "id", None)
        fee_usd = float(cost_details.get("fee_usd", 0.0) or 0.0)
        slippage_cost_usd = float(cost_details.get("slippage_cost_usd", 0.0) or 0.0)
        closed = None
        previous_realized = float(getattr(position, "realized_pnl", 0.0) or 0.0)
        gross_close_pnl = 0.0
        if executed_close_qty > 0:
            closed = position_manager.close_position(
                exchange=exchange,
                symbol=signal.symbol,
                close_price=close_price,
                quantity=executed_close_qty,
                account_id=account_id,
                strategy=strategy_lookup,
            )
            if closed:
                gross_close_pnl = float(closed.realized_pnl or 0.0) - previous_realized
            if not closed:
                source = str((getattr(position, "metadata", {}) or {}).get("source") or "").strip().lower()
                if source != "exchange_live":
                    return None
                gross_pnl = 0.0
                entry_price = float(getattr(position, "entry_price", 0.0) or 0.0)
                if entry_price > 0 and executed_close_qty > 0:
                    if position_side == PositionSide.LONG:
                        gross_pnl = (close_price - entry_price) * executed_close_qty
                    else:
                        gross_pnl = (entry_price - close_price) * executed_close_qty
                closed = SimpleNamespace(realized_pnl=gross_pnl)
                gross_close_pnl = gross_pnl

            risk_manager.record_trade(
                {
                    "symbol": signal.symbol,
                    "exchange": exchange,
                    "strategy": signal.strategy_name,
                    "side": signal.signal_type.value,
                    "signal_type": signal.signal_type.value,
                    "fill_price": float(close_price or 0.0),
                    "quantity": float(executed_close_qty or 0.0),
                    "pnl": gross_close_pnl - fee_usd - slippage_cost_usd,
                    "notional": float(close_price * executed_close_qty),
                    "fee_usd": fee_usd,
                    "slippage_cost_usd": slippage_cost_usd,
                    "cost_usd": float(cost_details.get("cost_usd", fee_usd + slippage_cost_usd) or 0.0),
                    "fee_source": cost_details.get("fee_source"),
                    "slippage_source": cost_details.get("slippage_source"),
                    "slippage_bps": cost_details.get("slippage_bps"),
                    "slippage_reference_price": cost_details.get("slippage_reference_price"),
                    "order_id": close_order.id,
                    "strength": float(signal.strength or 0.0),
                    "stop_loss": signal.stop_loss,
                    "take_profit": signal.take_profit,
                    "close_reason": close_reason,
                    "close_order_mode": close_order_mode,
                    "mode": self._resolve_signal_trading_mode(signal),
                    "action": "close",
                    **fill_attribution(signal_metadata),
                    **position_decision_link(position),
                },
            )
        close_pnl = gross_close_pnl - fee_usd - slippage_cost_usd
        if executed_close_qty > 0:
            await self._record_live_strategy_trade(
                signal=signal,
                exchange=exchange,
                account_id=account_id,
                side=close_side.value,
                quantity=float(executed_close_qty or 0.0),
                fill_price=float(close_price or 0.0),
                order_id=close_order.id,
                order_status=self._order_status_value(getattr(close_order, "status", "")),
                pnl=close_pnl,
                fee_usd=fee_usd,
                slippage_cost_usd=slippage_cost_usd,
                gross_pnl_usd=gross_close_pnl,
                net_pnl_usd=close_pnl,
                action="close",
                cost_details=cost_details,
                close_reason=close_reason,
            )

        result = {
            "action": "close_position",
            "symbol": signal.symbol,
            "side": position_side.value,
            "close_reason": close_reason,
            "close_order_mode": close_order_mode,
            "limit_first_order_id": getattr(limit_first_order, "id", None) if limit_first_order is not None else None,
            "close_price": close_price,
            "quantity": float(executed_close_qty or 0.0),
            "pnl": close_pnl,
            "fee_usd": fee_usd,
            "slippage_cost_usd": slippage_cost_usd,
            "exchange": exchange,
            "account_id": account_id,
            "strategy": signal.strategy_name,
            "signal": signal.to_dict(),
            "order": {
                "id": close_order.id,
                "status": self._order_status_value(getattr(close_order, "status", "")),
                "price": close_order.price,
                "amount": close_order.amount,
                "filled": close_order.filled,
                "fee_usd": fee_usd,
                "slippage_cost_usd": slippage_cost_usd,
                "cost_usd": float(cost_details.get("cost_usd", fee_usd + slippage_cost_usd) or 0.0),
                "fee_source": cost_details.get("fee_source"),
                "slippage_source": cost_details.get("slippage_source"),
                "slippage_bps": cost_details.get("slippage_bps"),
                "slippage_reference_price": cost_details.get("slippage_reference_price"),
                "close_order_mode": close_order_mode,
            },
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        if executed_close_qty > 0:
            try:
                await audit_logger.log(
                    module="trading",
                    action="trade_close",
                    status="success",
                    message=f"closed {signal.symbol} {position_side.value}",
                    details={
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "symbol": signal.symbol,
                        "strategy": signal.strategy_name,
                        "exchange": exchange,
                        "side": position_side.value,
                        "pnl": float(result.get("pnl") or 0.0),
                        "fee_usd": float(result.get("fee_usd") or 0.0),
                        "slippage_cost_usd": float(result.get("slippage_cost_usd") or 0.0),
                        "close_price": float(result.get("close_price") or 0.0),
                        "close_reason": close_reason,
                        "close_order_mode": close_order_mode,
                        "quantity": float(executed_close_qty or 0.0),
                        "notional": float(close_price * executed_close_qty),
                        "account_id": account_id,
                    },
                )
            except Exception as audit_err:
                logger.debug(f"trade_close audit log skipped: {audit_err}")
        await self._notify_callbacks("order_executed" if executed_close_qty > 0 else "order_submitted", result)
        return result

    def _new_conditional_id(self) -> str:
        self._conditional_seq += 1
        return f"cond_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S')}_{self._conditional_seq:04d}"
    async def _queue_conditional_order(
        self,
        exchange: str,
        symbol: str,
        side: str,
        order_type: str,
        amount: float,
        price: Optional[float],
        leverage: float,
        stop_loss: Optional[float],
        take_profit: Optional[float],
        trailing_stop_pct: Optional[float],
        trailing_stop_distance: Optional[float],
        trigger_price: float,
        account_id: str,
        strategy: str,
        reduce_only: bool,
        trading_mode: str,
    ) -> Dict[str, Any]:
        cid = self._new_conditional_id()
        bound_mode = self._normalize_trading_mode(trading_mode)
        self._conditional_orders[cid] = ConditionalManualOrder(
            conditional_id=cid,
            created_at=datetime.now(timezone.utc).isoformat(),
            exchange=exchange,
            symbol=symbol,
            side=side,
            order_type=order_type,
            amount=float(amount),
            price=float(price) if price is not None else None,
            leverage=float(leverage),
            stop_loss=float(stop_loss) if stop_loss is not None else None,
            take_profit=float(take_profit) if take_profit is not None else None,
            trailing_stop_pct=float(trailing_stop_pct) if trailing_stop_pct is not None else None,
            trailing_stop_distance=float(trailing_stop_distance) if trailing_stop_distance is not None else None,
            trigger_price=float(trigger_price),
            account_id=account_id,
            strategy=strategy,
            reduce_only=bool(reduce_only),
            trading_mode=bound_mode,
        )
        payload = {
            "conditional_id": cid,
            "status": "queued",
            "exchange": exchange,
            "symbol": symbol,
            "side": side,
            "trigger_price": float(trigger_price),
            "amount": float(amount),
            "account_id": account_id,
            "trading_mode": bound_mode,
        }
        await self._notify_callbacks("conditional_queued", payload)
        return payload

    async def _execute_manual_order_single(
        self,
        exchange: str,
        symbol: str,
        side: str,
        order_type: str,
        amount: float,
        price: Optional[float],
        leverage: float,
        stop_loss: Optional[float],
        take_profit: Optional[float],
        trailing_stop_pct: Optional[float],
        trailing_stop_distance: Optional[float],
        trigger_price: Optional[float],
        order_mode: str,
        iceberg_parts: int,
        algo_slices: int,
        algo_interval_sec: int,
        account_id: str,
        reduce_only: bool,
        strategy: str,
        params: Optional[Dict[str, Any]] = None,
        bound_trading_mode: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        if bound_trading_mode is not None:
            mode = self._normalize_trading_mode(bound_trading_mode)
            account_mode = self._resolve_account_trading_mode(
                account_id,
                metadata=dict(params or {}),
                fallback=self.get_trading_mode(),
            )
            if account_mode != mode:
                logger.error(
                    "Refused conditional order execution after account mode changed: "
                    f"account_id={account_id} stored_mode={mode} current_mode={account_mode}"
                )
                return None
        else:
            mode = self._resolve_account_trading_mode(
                account_id,
                metadata=dict(params or {}),
                fallback=self.get_trading_mode(),
            )
        async with self._mode_guard(mode):
            return await self._execute_manual_order_single_in_active_mode(
                exchange=exchange,
                symbol=symbol,
                side=side,
                order_type=order_type,
                amount=amount,
                price=price,
                leverage=leverage,
                stop_loss=stop_loss,
                take_profit=take_profit,
                trailing_stop_pct=trailing_stop_pct,
                trailing_stop_distance=trailing_stop_distance,
                trigger_price=trigger_price,
                order_mode=order_mode,
                iceberg_parts=iceberg_parts,
                algo_slices=algo_slices,
                algo_interval_sec=algo_interval_sec,
                account_id=account_id,
                reduce_only=reduce_only,
                strategy=strategy,
                params=params,
            )

    async def _execute_manual_order_single_in_active_mode(
        self,
        exchange: str,
        symbol: str,
        side: str,
        order_type: str,
        amount: float,
        price: Optional[float],
        leverage: float,
        stop_loss: Optional[float],
        take_profit: Optional[float],
        trailing_stop_pct: Optional[float],
        trailing_stop_distance: Optional[float],
        trigger_price: Optional[float],
        order_mode: str,
        iceberg_parts: int,
        algo_slices: int,
        algo_interval_sec: int,
        account_id: str,
        reduce_only: bool,
        strategy: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        side_lower = str(side).lower()
        is_sell = side_lower == "sell"
        raw_amount = float(amount or 0.0)
        if raw_amount <= 0:
            return None
        request_params = dict(params or {})
        active_mode = self._current_trading_mode()
        close_reason = str(request_params.get("close_reason") or "").strip()

        if not account_manager.is_enabled(account_id):
            return None

        strategy_lookup = self._strategy_lookup_value(strategy)
        existing_position = position_manager.get_position(
            exchange,
            symbol,
            account_id=account_id,
            strategy=strategy_lookup,
        )
        closes_existing = bool(
            (is_sell and existing_position and existing_position.side == PositionSide.LONG)
            or ((not is_sell) and existing_position and existing_position.side == PositionSide.SHORT)
        )

        risk_close_only = closes_existing and (
            reduce_only or raw_amount <= float(existing_position.quantity or 0.0)
        )
        if risk_close_only:
            reduce_only = True  # venue-enforced close: cannot race into a reverse entry
        if active_mode == "live" and not risk_close_only and self._has_unallocated_venue_position(exchange, symbol, account_id):
            return None

        if active_mode == "live" and not risk_close_only:
            pending_intent = self._find_unresolved_live_order_intent(
                exchange=exchange,
                symbol=symbol,
                account_id=account_id,
            )
            if pending_intent is not None:
                logger.error(
                    "Blocked live manual entry while a prior order is unresolved: "
                    f"symbol={symbol} exchange={exchange} account_id={account_id} "
                    f"intent_id={pending_intent.get('intent_id')} "
                    f"intent_status={pending_intent.get('status')}"
                )
                await self._notify_callbacks(
                    "live_order_retry_blocked",
                    {
                        "type": "manual_order",
                        "symbol": symbol,
                        "exchange": exchange,
                        "account_id": account_id,
                        "reason": "unresolved_live_order_intent",
                        "intent_id": pending_intent.get("intent_id"),
                        "intent_status": pending_intent.get("status"),
                    },
                )
                return None

        if reduce_only and not closes_existing:
            return None

        requested_amount = raw_amount
        if reduce_only and existing_position and closes_existing:
            requested_amount = min(requested_amount, float(existing_position.quantity or 0.0))
            if requested_amount <= 0:
                return None

        quote_price, order_value = await self._resolve_order_context(exchange, symbol, requested_amount, price)
        account_equity = await self._get_account_equity(account_id=account_id)
        governance_check = await decision_engine.evaluate_order_intent(
            symbol=symbol,
            side=side_lower,
            leverage=float(leverage or 1.0),
            order_value=float(order_value or 0.0),
            account_equity=float(account_equity or 0.0),
            signal_ts=datetime.now(timezone.utc),
            allow_close=risk_close_only,
            spread_bps=None,
            timeframe=None,
            source="manual_order",
        )
        if not governance_check.allowed:
            return None

        if not risk_manager.pre_trade_check(
            symbol=symbol,
            side=side_lower,
            strategy_name=strategy,
            account_equity=account_equity,
            order_value=order_value,
            leverage=leverage,
            strategy_allocation=1.0,
            allow_close=risk_close_only,
        ):
            return None

        request_side = OrderSide.BUY if side_lower == "buy" else OrderSide.SELL
        level_price = float(quote_price or price or 0.0)
        if level_price > 0 and not reduce_only:
            stop_loss, take_profit = self._normalize_protection_levels(
                side=request_side,
                entry_price=level_price,
                stop_loss=stop_loss,
                take_profit=take_profit,
            )

        request = OrderRequest(
            symbol=symbol,
            side=request_side,
            order_type=OrderType.MARKET if str(order_type).lower() == "market" else OrderType.LIMIT,
            amount=requested_amount,
            price=price,
            exchange=exchange,
            strategy=strategy,
            account_id=account_id,
            stop_loss=stop_loss,
            take_profit=take_profit,
            trailing_stop_pct=trailing_stop_pct,
            trailing_stop_distance=trailing_stop_distance,
            trigger_price=trigger_price,
            order_mode=str(order_mode or "normal").lower(),
            iceberg_parts=max(1, int(iceberg_parts or 1)),
            algo_slices=max(1, int(algo_slices or 1)),
            algo_interval_sec=max(0, int(algo_interval_sec or 0)),
            reduce_only=reduce_only,
            params=dict(
                request_params,
                trading_mode=active_mode,
                runtime_mode=active_mode,
                leverage=float(leverage),
                trace_id=governance_check.trace_id,
                governance_prechecked=True,
            ),
        )
        order = await order_manager.create_order(request)
        if not order:
            fail_reason = str(order_manager.get_last_error() or "").strip()
            if active_mode == "live" and self._is_ambiguous_submit_failure(fail_reason):
                pending_intent = self._record_pending_live_order_intent(
                    request=request,
                    status="unknown",
                    reason=fail_reason,
                )
                await self._notify_callbacks("live_order_intent_pending", pending_intent)
            return None

        fill_price = float(order.price or price or quote_price or 0.0)
        exec_amount = self._resolved_order_fill_qty(order, requested_amount)
        order_status = str(
            getattr(getattr(order, "status", None), "value", getattr(order, "status", "")) or ""
        ).lower()
        order_remaining = float(getattr(order, "remaining", 0.0) or 0.0)
        if active_mode == "live" and (order_status == "open" or order_remaining > 1e-12):
            pending_intent = self._record_pending_live_order_intent(
                request=request,
                status="partial" if exec_amount > 0 else "open",
                order=order,
                reason="exchange_order_not_terminal",
            )
            await self._notify_callbacks("live_order_intent_pending", pending_intent)
        cost_details = await self._resolve_execution_costs(
            order=order,
            exchange=exchange,
            symbol=symbol,
            account_id=account_id,
            fill_price=fill_price,
            quantity=exec_amount,
            reference_price=quote_price or price,
            paper_cost=self._consume_paper_order_cost(order.id),
        )
        fee_usd = float(cost_details.get("fee_usd", 0.0) or 0.0)
        slippage_cost_usd = float(cost_details.get("slippage_cost_usd", 0.0) or 0.0)
        trade_pnl = 0.0
        if fill_price > 0 and not reduce_only:
            stop_loss, take_profit = self._normalize_protection_levels(
                side=request_side,
                entry_price=fill_price,
                stop_loss=stop_loss,
                take_profit=take_profit,
            )

        def _merge_protection_settings() -> None:
            if not existing_position:
                return
            if stop_loss is not None:
                existing_position.stop_loss = float(stop_loss)
            if take_profit is not None:
                existing_position.take_profit = float(take_profit)
            if trailing_stop_pct is not None:
                pct = max(0.0, float(trailing_stop_pct))
                existing_position.trailing_stop_pct = pct if pct > 0 else None
                if pct > 0:
                    existing_position.trailing_stop_distance = None
            elif trailing_stop_distance is not None:
                dist = max(0.0, float(trailing_stop_distance))
                existing_position.trailing_stop_distance = dist if dist > 0 else None
                if dist > 0:
                    existing_position.trailing_stop_pct = None
            existing_position.metadata = self._merge_position_metadata(
                getattr(existing_position, "metadata", {}) or {},
                None,
                source="manual",
                reduce_only=reduce_only,
                reset_profit_management_state=not bool(reduce_only),
            )

        if exec_amount > 0:
            if side_lower == "buy":
                if existing_position and existing_position.side == PositionSide.LONG:
                    total_qty = existing_position.quantity + exec_amount
                    if total_qty > 0:
                        existing_position.entry_price = (
                            (existing_position.entry_price * existing_position.quantity)
                            + (fill_price * exec_amount)
                        ) / total_qty
                    existing_position.quantity = total_qty
                    existing_position.margin = (
                        existing_position.entry_price * existing_position.quantity
                    ) / max(1e-9, float(existing_position.leverage or leverage or 1.0))
                    _merge_protection_settings()
                    existing_position.update_price(fill_price)
                elif existing_position and existing_position.side == PositionSide.SHORT:
                    close_qty = min(exec_amount, float(existing_position.quantity or 0.0))
                    prev_realized = float(existing_position.realized_pnl or 0.0)
                    closed = position_manager.close_position(
                        exchange=exchange,
                        symbol=symbol,
                        close_price=fill_price,
                        quantity=close_qty,
                        account_id=account_id,
                        strategy=strategy_lookup,
                    )
                    if closed:
                        trade_pnl += float(closed.realized_pnl or 0.0) - prev_realized
                    remaining = max(0.0, exec_amount - close_qty)
                    if remaining > 0 and not reduce_only:
                        position_manager.open_position(
                            exchange=exchange,
                            symbol=symbol,
                            side=PositionSide.LONG,
                            entry_price=fill_price,
                            quantity=remaining,
                            leverage=leverage,
                            strategy=strategy,
                            account_id=account_id,
                            stop_loss=stop_loss,
                            take_profit=take_profit,
                            trailing_stop_pct=trailing_stop_pct,
                            trailing_stop_distance=trailing_stop_distance,
                            metadata=self._merge_position_metadata(
                                None,
                                None,
                                source="manual",
                                reduce_only=reduce_only,
                                reset_profit_management_state=True,
                            ),
                        )
                else:
                    position_manager.open_position(
                        exchange=exchange,
                        symbol=symbol,
                        side=PositionSide.LONG,
                        entry_price=fill_price,
                        quantity=exec_amount,
                        leverage=leverage,
                        strategy=strategy,
                        account_id=account_id,
                        stop_loss=stop_loss,
                        take_profit=take_profit,
                        trailing_stop_pct=trailing_stop_pct,
                        trailing_stop_distance=trailing_stop_distance,
                        metadata=self._merge_position_metadata(
                            None,
                            None,
                            source="manual",
                            reduce_only=reduce_only,
                            reset_profit_management_state=True,
                        ),
                    )
            else:
                if existing_position and existing_position.side == PositionSide.LONG:
                    close_qty = min(exec_amount, float(existing_position.quantity or 0.0))
                    prev_realized = float(existing_position.realized_pnl or 0.0)
                    closed = position_manager.close_position(
                        exchange=exchange,
                        symbol=symbol,
                        close_price=fill_price,
                        quantity=close_qty,
                        account_id=account_id,
                        strategy=strategy_lookup,
                    )
                    if closed:
                        trade_pnl += float(closed.realized_pnl or 0.0) - prev_realized
                    remaining = max(0.0, exec_amount - close_qty)
                    if remaining > 0 and not reduce_only:
                        position_manager.open_position(
                            exchange=exchange,
                            symbol=symbol,
                            side=PositionSide.SHORT,
                            entry_price=fill_price,
                            quantity=remaining,
                            leverage=leverage,
                            strategy=strategy,
                            account_id=account_id,
                            stop_loss=stop_loss,
                            take_profit=take_profit,
                            trailing_stop_pct=trailing_stop_pct,
                            trailing_stop_distance=trailing_stop_distance,
                            metadata=self._merge_position_metadata(
                                None,
                                None,
                                source="manual",
                                reduce_only=reduce_only,
                                reset_profit_management_state=True,
                            ),
                        )
                elif existing_position and existing_position.side == PositionSide.SHORT:
                    total_qty = existing_position.quantity + exec_amount
                    if total_qty > 0:
                        existing_position.entry_price = (
                            (existing_position.entry_price * existing_position.quantity)
                            + (fill_price * exec_amount)
                        ) / total_qty
                    existing_position.quantity = total_qty
                    existing_position.margin = (
                        existing_position.entry_price * existing_position.quantity
                    ) / max(1e-9, float(existing_position.leverage or leverage or 1.0))
                    _merge_protection_settings()
                    existing_position.update_price(fill_price)
                else:
                    position_manager.open_position(
                        exchange=exchange,
                        symbol=symbol,
                        side=PositionSide.SHORT,
                        entry_price=fill_price,
                        quantity=exec_amount,
                        leverage=leverage,
                        strategy=strategy,
                        account_id=account_id,
                        stop_loss=stop_loss,
                        take_profit=take_profit,
                        trailing_stop_pct=trailing_stop_pct,
                        trailing_stop_distance=trailing_stop_distance,
                        metadata=self._merge_position_metadata(
                            None,
                            None,
                            source="manual",
                            reduce_only=reduce_only,
                            reset_profit_management_state=True,
                        ),
                    )

        gross_trade_pnl = float(trade_pnl or 0.0)
        net_trade_pnl = gross_trade_pnl - fee_usd - slippage_cost_usd
        if exec_amount > 0:
            trade_record = {
                "symbol": symbol,
                "exchange": exchange,
                "strategy": strategy,
                "side": side_lower,
                "signal_type": side_lower,
                "fill_price": float(fill_price or 0.0),
                "quantity": float(exec_amount or 0.0),
                "notional": float(exec_amount * fill_price),
                "pnl": net_trade_pnl,
                "fee_usd": fee_usd,
                "slippage_cost_usd": slippage_cost_usd,
                "cost_usd": float(cost_details.get("cost_usd", fee_usd + slippage_cost_usd) or 0.0),
                "fee_source": cost_details.get("fee_source"),
                "slippage_source": cost_details.get("slippage_source"),
                "slippage_bps": cost_details.get("slippage_bps"),
                "slippage_reference_price": cost_details.get("slippage_reference_price"),
                "order_id": order.id,
                "stop_loss": stop_loss,
                "take_profit": take_profit,
                "mode": self._current_trading_mode(),
                "action": "manual_order",
            }
            if close_reason:
                trade_record["close_reason"] = close_reason
            if reduce_only:
                trade_record.update(position_decision_link(existing_position))
            risk_manager.record_trade(trade_record)

        result = {
            "order_id": getattr(order, "cache_key", "") or order.id,
            "exchange_order_id": order.id,
            "status": order.status.value,
            "price": fill_price,
            "amount": order.amount,
            "filled": order.filled,
            "executed_quantity": float(exec_amount or 0.0),
            "exchange": exchange,
            "symbol": symbol,
            "side": side_lower,
            "account_id": account_id,
            "stop_loss": stop_loss,
            "take_profit": take_profit,
            "trailing_stop_pct": trailing_stop_pct,
            "trailing_stop_distance": trailing_stop_distance,
            "trigger_price": trigger_price,
            "order_mode": request.order_mode,
            "reduce_only": reduce_only,
            "fee_usd": fee_usd,
            "slippage_cost_usd": slippage_cost_usd,
            "cost_usd": float(cost_details.get("cost_usd", fee_usd + slippage_cost_usd) or 0.0),
            "fee_source": cost_details.get("fee_source"),
            "slippage_source": cost_details.get("slippage_source"),
            "slippage_bps": cost_details.get("slippage_bps"),
            "slippage_reference_price": cost_details.get("slippage_reference_price"),
        }
        if close_reason:
            result["close_reason"] = close_reason
        await self._notify_callbacks("manual_order_executed" if exec_amount > 0 else "manual_order_submitted", result)
        return result

    async def execute_manual_order(
        self,
        exchange: str,
        symbol: str,
        side: str,
        order_type: str,
        amount: float,
        price: Optional[float] = None,
        leverage: float = 1.0,
        stop_loss: Optional[float] = None,
        take_profit: Optional[float] = None,
        trailing_stop_pct: Optional[float] = None,
        trailing_stop_distance: Optional[float] = None,
        trigger_price: Optional[float] = None,
        order_mode: str = "normal",
        iceberg_parts: int = 1,
        algo_slices: int = 1,
        algo_interval_sec: int = 0,
        account_id: str = "main",
        reduce_only: bool = False,
        strategy: str = "manual",
    ) -> Optional[Dict[str, Any]]:
        mode = str(order_mode or "normal").lower()
        if mode not in {"normal", "conditional", "iceberg", "twap", "vwap"}:
            mode = "normal"
        if str(side).lower() not in {"buy", "sell"}:
            return None
        if str(order_type).lower() not in {"market", "limit"}:
            return None
        if float(amount or 0.0) <= 0:
            return None
        if float(leverage or 0.0) <= 0:
            return None
        account_id = str(account_id or "main")
        exchange = str(exchange or "").strip().lower()
        if not exchange:
            exchange = account_manager.resolve_exchange(account_id, "binance")

        if mode == "conditional":
            if trigger_price is None or trigger_price <= 0:
                return None
            last_price = await self._resolve_price(exchange, symbol, price)
            trigger_hit = (
                (str(side).lower() == "buy" and last_price >= float(trigger_price))
                or (str(side).lower() == "sell" and last_price <= float(trigger_price))
            )
            if not trigger_hit:
                conditional_trading_mode = self._resolve_account_trading_mode(
                    account_id,
                    fallback=self.get_trading_mode(),
                )
                return await self._queue_conditional_order(
                    exchange=exchange,
                    symbol=symbol,
                    side=side,
                    order_type=order_type,
                    amount=amount,
                    price=price,
                    leverage=leverage,
                    stop_loss=stop_loss,
                    take_profit=take_profit,
                    trailing_stop_pct=trailing_stop_pct,
                    trailing_stop_distance=trailing_stop_distance,
                    trigger_price=float(trigger_price),
                    account_id=account_id,
                    strategy=strategy,
                    reduce_only=reduce_only,
                    trading_mode=conditional_trading_mode,
                )

        if mode in {"iceberg", "twap", "vwap"}:
            parts = int(iceberg_parts if mode == "iceberg" else algo_slices)
            parts = max(1, min(parts, 50))
            if mode == "vwap":
                base = [float(i + 1) for i in range(parts)]
                s = sum(base) or 1.0
                chunks = [float(amount) * (x / s) for x in base]
            else:
                chunk = float(amount) / float(parts)
                chunks = [chunk] * parts

            child = []
            for idx, chunk_amount in enumerate(chunks):
                if chunk_amount <= 0:
                    continue
                item = await self._execute_manual_order_single(
                    exchange=exchange,
                    symbol=symbol,
                    side=side,
                    order_type=order_type,
                    amount=chunk_amount,
                    price=price,
                    leverage=leverage,
                    stop_loss=stop_loss,
                    take_profit=take_profit,
                    trailing_stop_pct=trailing_stop_pct,
                    trailing_stop_distance=trailing_stop_distance,
                    trigger_price=trigger_price,
                    order_mode=mode,
                    iceberg_parts=int(iceberg_parts or 1),
                    algo_slices=int(algo_slices or 1),
                    algo_interval_sec=int(algo_interval_sec or 0),
                    account_id=account_id,
                    reduce_only=reduce_only,
                    strategy=strategy,
                    params={
                        "algo_mode": mode,
                        "algo_part": idx + 1,
                        "algo_parts": parts,
                    },
                )
                if item:
                    child.append(item)
                if mode == "twap" and idx < len(chunks) - 1 and int(algo_interval_sec or 0) > 0:
                    await asyncio.sleep(max(0, int(algo_interval_sec)))

            if not child:
                return None

            filled = sum(float(x.get("filled") or 0.0) for x in child)
            notional = sum(float(x.get("filled") or 0.0) * float(x.get("price") or 0.0) for x in child)
            avg_price = (notional / filled) if filled > 0 else 0.0
            merged = {
                "order_id": f"{mode}_{datetime.now(timezone.utc).strftime('%Y%m%d%H%M%S%f')}",
                "status": ("closed" if filled >= float(amount) - 1e-12 else
                           "open" if any(str(x.get("status", "open")).lower() not in
                               {"closed", "canceled", "expired", "rejected"} for x in child) else "canceled"),
                "price": avg_price,
                "amount": float(amount),
                "filled": filled,
                "exchange": exchange,
                "symbol": symbol,
                "side": str(side).lower(),
                "account_id": account_id,
                "order_mode": mode,
                "child_orders": [x.get("order_id") for x in child],
            }
            await self._notify_callbacks("algo_order_executed", merged)
            return merged

        return await self._execute_manual_order_single(
            exchange=exchange,
            symbol=symbol,
            side=side,
            order_type=order_type,
            amount=amount,
            price=price,
            leverage=leverage,
            stop_loss=stop_loss,
            take_profit=take_profit,
            trailing_stop_pct=trailing_stop_pct,
            trailing_stop_distance=trailing_stop_distance,
            trigger_price=trigger_price,
            order_mode=mode,
            iceberg_parts=int(iceberg_parts or 1),
            algo_slices=int(algo_slices or 1),
            algo_interval_sec=int(algo_interval_sec or 0),
            account_id=account_id,
            reduce_only=reduce_only,
            strategy=strategy,
            params={
                "trigger_price": trigger_price,
                "order_mode": mode,
                "iceberg_parts": int(iceberg_parts or 1),
                "algo_slices": int(algo_slices or 1),
                "algo_interval_sec": int(algo_interval_sec or 0),
            },
        )
    async def _execute_protective_close(
        self,
        exchange: str,
        symbol: str,
        account_id: str,
        price: float,
        reason: str,
        strategy_name: Optional[str] = None,
    ) -> None:
        strategy_lookup = self._strategy_lookup_value(strategy_name)
        pos = position_manager.get_position(
            exchange,
            symbol,
            account_id=account_id,
            strategy=(strategy_lookup if strategy_name is not None else None),
        )
        if not pos:
            return
        close_side = "sell" if pos.side == PositionSide.LONG else "buy"
        result = await self._execute_manual_order_single(
            exchange=exchange,
            symbol=symbol,
            side=close_side,
            order_type="market",
            amount=pos.quantity,
            price=price,
            leverage=pos.leverage,
            stop_loss=None,
            take_profit=None,
            trailing_stop_pct=None,
            trailing_stop_distance=None,
            trigger_price=None,
            order_mode="normal",
            iceberg_parts=1,
            algo_slices=1,
            algo_interval_sec=0,
            account_id=account_id,
            reduce_only=True,
            strategy=pos.strategy or "risk",
            params={
                "close_reason": reason,
                "trading_mode": self._current_trading_mode(),
            },
        )
        if result:
            await self._notify_callbacks(
                "protective_close",
                {
                    "reason": reason,
                    "symbol": symbol,
                    "exchange": exchange,
                    "account_id": account_id,
                    "close_price": price,
                    "order_id": result.get("order_id"),
                },
            )

    async def tighten_profitable_position_protection(
        self,
        *,
        exchange: str,
        symbol: str,
        account_id: str = "main",
        strategy_name: Optional[str] = None,
        current_price: Optional[float] = None,
        reason: str = "model_feedback_outage",
    ) -> Dict[str, Any]:
        mode = self._resolve_account_trading_mode(account_id, fallback=self.get_trading_mode())
        async with self._mode_guard(mode):
            return await self._tighten_profitable_position_protection_in_active_mode(
                exchange=exchange,
                symbol=symbol,
                account_id=account_id,
                strategy_name=strategy_name,
                current_price=current_price,
                reason=reason,
            )

    async def _tighten_profitable_position_protection_in_active_mode(
        self,
        *,
        exchange: str,
        symbol: str,
        account_id: str = "main",
        strategy_name: Optional[str] = None,
        current_price: Optional[float] = None,
        reason: str = "model_feedback_outage",
    ) -> Dict[str, Any]:
        strategy_lookup = self._strategy_lookup_value(strategy_name)
        position = position_manager.get_position(
            exchange,
            symbol,
            account_id=account_id,
            strategy=(strategy_lookup if strategy_name is not None else None),
        )
        if position is None:
            return {"applied": False, "reason": "no_local_position"}

        price = self._safe_nonnegative_float(current_price, 0.0)
        if price <= 0:
            price = await self._resolve_price(exchange, symbol, getattr(position, "current_price", None))
        if price <= 0:
            price = self._safe_nonnegative_float(getattr(position, "current_price", 0.0), 0.0)
        if price <= 0:
            return {"applied": False, "reason": "price_unavailable"}

        position_manager.update_position_price(
            exchange=exchange,
            symbol=symbol,
            current_price=price,
            account_id=account_id,
            strategy=(strategy_lookup if strategy_name is not None else None),
        )
        position = position_manager.get_position(
            exchange,
            symbol,
            account_id=account_id,
            strategy=(strategy_lookup if strategy_name is not None else None),
        ) or position
        profit_pct = self._position_profit_pct(position)
        if profit_pct <= 0:
            return {"applied": False, "reason": "position_not_profitable", "profit_pct": float(profit_pct)}

        metadata = self._effective_profit_management_metadata(position)
        if metadata.get("outage_protection_enabled") is False:
            return {"applied": False, "reason": "outage_protection_disabled", "profit_pct": float(profit_pct)}

        base_lock_pct = self._safe_protective_pct(metadata.get("profit_protect_lock_pct"))
        if base_lock_pct is None:
            base_lock_pct = min(0.01, max(0.0005, profit_pct * 0.6))
        dynamic_lock_pct = min(float(base_lock_pct), max(0.0002, profit_pct * 0.75))

        base_trailing_pct = self._safe_protective_pct(metadata.get("outage_tight_trailing_stop_pct"))
        if base_trailing_pct is None:
            base_trailing_pct = self._safe_protective_pct(metadata.get("post_partial_trailing_stop_pct"))
        if base_trailing_pct is None:
            base_trailing_pct = min(0.01, max(0.001, profit_pct * 0.5))
        dynamic_trailing_pct = min(float(base_trailing_pct), max(0.0005, profit_pct * 0.5))

        applied_fields: List[str] = []
        lock_stop = self._entry_lock_stop_price(position, dynamic_lock_pct)
        if self._apply_position_stop_loss(
            position,
            stop_price=lock_stop,
            metadata_flag="outage_protection_armed",
            event=reason,
        ):
            applied_fields.append("stop_loss")
        if self._apply_position_trailing_pct(
            position,
            trailing_pct=dynamic_trailing_pct,
            current_price=price,
            event=reason,
        ):
            applied_fields.append("trailing_stop_pct")

        if applied_fields:
            metadata = dict(getattr(position, "metadata", {}) or {})
            now_iso = datetime.now(timezone.utc).isoformat()
            metadata["outage_protection_armed"] = True
            metadata["outage_protection_armed_at"] = metadata.get("outage_protection_armed_at") or now_iso
            metadata["outage_protection_last_applied_at"] = now_iso
            metadata["outage_protection_reason"] = reason
            position.metadata = metadata
            logger.warning(
                "Outage protection tightened profitable position "
                f"symbol={symbol} exchange={exchange} account_id={account_id} "
                f"profit_pct={profit_pct:.4%} fields={','.join(applied_fields)}"
            )
            await self._notify_callbacks(
                "profit_management_outage_protection",
                {
                    "symbol": symbol,
                    "exchange": exchange,
                    "account_id": account_id,
                    "profit_pct": float(profit_pct),
                    "applied_fields": list(applied_fields),
                    "reason": reason,
                },
            )
            return {
                "applied": True,
                "reason": "outage_protection_armed",
                "profit_pct": float(profit_pct),
                "applied_fields": list(applied_fields),
                "stop_loss": float(position.stop_loss or 0.0) if position.stop_loss is not None else None,
                "trailing_stop_pct": float(position.trailing_stop_pct or 0.0)
                if position.trailing_stop_pct is not None
                else None,
            }

        return {
            "applied": False,
            "reason": "already_protected",
            "profit_pct": float(profit_pct),
            "stop_loss": float(position.stop_loss or 0.0) if position.stop_loss is not None else None,
            "trailing_stop_pct": float(position.trailing_stop_pct or 0.0)
            if position.trailing_stop_pct is not None
            else None,
        }

    async def _check_protective_orders(self) -> None:
        current_mode = self._current_trading_mode()
        positions = [
            pos
            for pos in position_manager.get_all_positions()
            if self._resolve_position_trading_mode(pos, fallback=current_mode) == current_mode
        ]
        if not positions:
            return

        prices: Dict[Tuple[str, str], float] = {}
        for pos in positions:
            key = (pos.exchange, pos.symbol)
            if key not in prices:
                px = await self._resolve_price(pos.exchange, pos.symbol)
                if px > 0:
                    prices[key] = px

        for pos in positions:
            px = prices.get((pos.exchange, pos.symbol))
            if not px:
                continue
            updated_position = position_manager.update_position_price(
                exchange=pos.exchange,
                symbol=pos.symbol,
                current_price=px,
                account_id=pos.account_id,
                strategy=self._strategy_lookup_value(getattr(pos, "strategy", None)),
            )
            pos = updated_position or pos
            pos = await self._apply_position_profit_management(pos, px)
            pos = position_manager.get_position(
                pos.exchange,
                pos.symbol,
                account_id=pos.account_id,
                strategy=self._strategy_lookup_value(getattr(pos, "strategy", None)),
            ) or pos

            reason = None
            if pos.side == PositionSide.LONG:
                if pos.stop_loss is not None and px <= float(pos.stop_loss):
                    reason = "stop_loss"
                elif pos.trailing_stop_price is not None and px <= float(pos.trailing_stop_price):
                    reason = "trailing_stop"
                elif pos.take_profit is not None and px >= float(pos.take_profit):
                    reason = "take_profit"
            else:
                if pos.stop_loss is not None and px >= float(pos.stop_loss):
                    reason = "stop_loss"
                elif pos.trailing_stop_price is not None and px >= float(pos.trailing_stop_price):
                    reason = "trailing_stop"
                elif pos.take_profit is not None and px <= float(pos.take_profit):
                    reason = "take_profit"
            if reason is None and self._is_position_time_stop_due(pos):
                reason = "time_stop"

            if reason:
                await self._execute_protective_close(
                    pos.exchange,
                    pos.symbol,
                    pos.account_id,
                    px,
                    reason,
                    strategy_name=getattr(pos, "strategy", None),
                )

    async def _check_conditional_orders(self) -> None:
        if not self._conditional_orders:
            return

        runtime_mode = self._current_trading_mode()
        for cid in list(self._conditional_orders.keys()):
            cond = self._conditional_orders.get(cid)
            if not cond:
                continue
            stored_mode = self._stored_conditional_order_mode(cond)
            if stored_mode != runtime_mode:
                continue
            account_mode = self._conditional_account_mode(cond)
            if account_mode != stored_mode:
                if cid not in self._conditional_mode_mismatch_notified:
                    self._conditional_mode_mismatch_notified.add(cid)
                    reason = "account_trading_mode_changed"
                    logger.error(
                        "Conditional order frozen because its bound mode no longer matches the account: "
                        f"conditional_id={cid} account_id={getattr(cond, 'account_id', 'main')} "
                        f"stored_mode={stored_mode} current_mode={account_mode or 'unknown'}"
                    )
                    await self._notify_callbacks(
                        "conditional_frozen",
                        {
                            "conditional_id": cid,
                            "account_id": getattr(cond, "account_id", "main"),
                            "exchange": getattr(cond, "exchange", ""),
                            "symbol": getattr(cond, "symbol", ""),
                            "trading_mode": stored_mode,
                            "current_account_mode": account_mode or "unknown",
                            "status": "frozen",
                            "reason": reason,
                        },
                    )
                continue
            self._conditional_mode_mismatch_notified.discard(cid)
            current = await self._resolve_price(cond.exchange, cond.symbol, cond.price)
            if current <= 0:
                continue
            hit = (cond.side == "buy" and current >= cond.trigger_price) or (cond.side == "sell" and current <= cond.trigger_price)
            if not hit:
                continue

            result = await self._execute_manual_order_single(
                exchange=cond.exchange,
                symbol=cond.symbol,
                side=cond.side,
                order_type=cond.order_type,
                amount=cond.amount,
                price=cond.price,
                leverage=cond.leverage,
                stop_loss=cond.stop_loss,
                take_profit=cond.take_profit,
                trailing_stop_pct=cond.trailing_stop_pct,
                trailing_stop_distance=cond.trailing_stop_distance,
                trigger_price=cond.trigger_price,
                order_mode="conditional",
                iceberg_parts=1,
                algo_slices=1,
                algo_interval_sec=0,
                account_id=cond.account_id,
                reduce_only=cond.reduce_only,
                strategy=cond.strategy,
                params={"conditional_id": cid, "trigger_price": cond.trigger_price},
                bound_trading_mode=stored_mode,
            )
            if result:
                await self._notify_callbacks(
                    "conditional_triggered",
                    {
                        "conditional_id": cid,
                        "order_id": result.get("order_id"),
                        "symbol": cond.symbol,
                        "exchange": cond.exchange,
                        "trigger_price": cond.trigger_price,
                        "triggered_price": current,
                    },
                )
                self._conditional_orders.pop(cid, None)
                self._conditional_mode_mismatch_notified.discard(cid)

    def _background_tick_modes(self) -> List[str]:
        current = self._normalize_trading_mode(self.get_trading_mode())
        other = "live" if current == "paper" else "paper"
        modes = [current]
        if self._has_background_work_for_mode(other, fallback=current):
            modes.append(other)
        return modes

    def _has_background_work_for_mode(self, mode: str, *, fallback: str) -> bool:
        target = self._normalize_trading_mode(mode)
        for cond in self._conditional_orders.values():
            if self._stored_conditional_order_mode(cond) == target:
                return True
        try:
            return bool(position_manager.get_all_positions(scope=target))
        except Exception:
            return False

    async def _background_tick(self) -> None:
        now = datetime.now(timezone.utc)
        if self._last_bg_check_at and (now - self._last_bg_check_at).total_seconds() < self._bg_check_interval_seconds:
            return
        self._last_bg_check_at = now
        modes = self._background_tick_modes()
        for mode in modes:
            async with self._mode_guard(mode):
                if mode == "live":
                    await self._reconcile_local_positions_with_exchange()
                await self._check_conditional_orders()
                await self._check_protective_orders()

    async def _process_signal_queue(self) -> None:
        queue = self._ensure_signal_queue()
        _pending_signal = None
        while self._running:
            try:
                _pending_signal = await asyncio.wait_for(queue.get(), timeout=1.0)
                await self.execute_signal(_pending_signal)
                _pending_signal = None
            except asyncio.TimeoutError:
                _pending_signal = None
                await self._background_tick()
            except Exception as e:
                ctx = ""
                if _pending_signal is not None:
                    with contextlib.suppress(Exception):
                        ctx = (
                            f" [signal={getattr(_pending_signal, 'signal_type', '?')}"
                            f" symbol={getattr(_pending_signal, 'symbol', '?')}"
                            f" strategy={getattr(_pending_signal, 'strategy_name', '?')}]"
                        )
                    _pending_signal = None
                logger.error(f"Signal processing error{ctx}: {e}")

    async def _prime_live_equity(self) -> None:
        if self._current_trading_mode() == "paper":
            return
        try:
            await asyncio.wait_for(self._refresh_equity(), timeout=30.0)
            logger.info(f"Live equity primed: {float(self._cached_equity or 0.0):.4f}")
        except Exception as e:
            logger.warning(f"Live equity prime skipped: {e}")

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._default_paper_trading = runtime_state.is_paper_mode()
        self._activate_runtime_mode("paper" if self._default_paper_trading else "live", reset_baseline=False)
        await self._ensure_queue_worker()
        if not self._default_paper_trading:
            # Keep a strong reference so the one-shot prime task can't be
            # garbage-collected (and silently cancelled) mid-flight.
            self._prime_task = asyncio.create_task(
                self._prime_live_equity(), name="execution_prime_live_equity"
            )
        logger.info(f"Execution engine started (default trading mode: {self.get_trading_mode()})")

    async def stop(self) -> None:
        self._running = False
        self._conditional_orders.clear()
        self._conditional_mode_mismatch_notified.clear()
        if self._queue_task and not self._queue_task.done():
            self._queue_task.cancel()
            try:
                await asyncio.wait_for(self._queue_task, timeout=5.0)
            except asyncio.CancelledError:
                pass
            except asyncio.TimeoutError:
                logger.warning("Execution queue task did not finish within 5s after cancel")
        self._queue_task = None
        for exchange in exchange_manager.get_connected_exchanges():
            await order_manager.cancel_all_orders(
                exchange=exchange,
                trading_mode=self.get_trading_mode(),
            )
        with contextlib.suppress(Exception):
            position_manager.flush()
        logger.info("Execution engine stopped")

    def list_conditional_orders(self) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for cid, conditional in self._conditional_orders.items():
            serializer = getattr(conditional, "to_dict", None)
            row = dict(serializer()) if callable(serializer) else {
                "conditional_id": cid,
                "account_id": getattr(conditional, "account_id", "main"),
                "exchange": getattr(conditional, "exchange", ""),
                "symbol": getattr(conditional, "symbol", ""),
            }
            stored_mode = self._stored_conditional_order_mode(conditional)
            account_mode = self._conditional_account_mode(conditional)
            mode_mismatch = account_mode != stored_mode
            row["trading_mode"] = stored_mode
            row["current_account_mode"] = account_mode or "unknown"
            row["status"] = "frozen" if mode_mismatch else "queued"
            if mode_mismatch:
                row["freeze_reason"] = "account_trading_mode_changed"
            rows.append(row)
        return rows

    def cancel_conditional_order(self, conditional_id: str) -> bool:
        if conditional_id in self._conditional_orders:
            del self._conditional_orders[conditional_id]
            self._conditional_mode_mismatch_notified.discard(conditional_id)
            return True
        return False

    def clear_paper_runtime(self) -> Dict[str, int]:
        """Clear pending conditional/signal runtime state for paper reset."""
        paper_conditional_ids = [
            cid
            for cid, cond in self._conditional_orders.items()
            if self._stored_conditional_order_mode(cond) == "paper"
        ]
        conditional_count = len(paper_conditional_ids)
        fee_count = len(self._paper_fee_applied_orders)
        fee_total = float(self._paper_total_fees_usd or 0.0)
        for cid in paper_conditional_ids:
            self._conditional_orders.pop(cid, None)
            self._conditional_mode_mismatch_notified.discard(cid)
        queue_cleared = 0
        queue = self._signal_queue
        if queue is not None:
            retained_signals: List[Signal] = []
            while not queue.empty():
                try:
                    queued_signal = queue.get_nowait()
                    if self._resolve_signal_trading_mode(queued_signal) == "paper":
                        queue_cleared += 1
                    else:
                        retained_signals.append(queued_signal)
                except Exception:
                    break
            for queued_signal in retained_signals:
                with contextlib.suppress(Exception):
                    queue.put_nowait(queued_signal)
        self._last_bg_check_at = None
        self._paper_total_fees_usd = 0.0
        self._paper_fee_applied_orders.clear()
        self._paper_fee_ledger.clear()
        self._persist_paper_fee_ledger()
        if self._current_trading_mode() == "paper":
            # A paper reset is an explicit new-account operation. Do not carry
            # the previous risk/equity snapshot into the new virtual account;
            # otherwise "模拟盘清零" leaves the old balance intact.
            initial_equity = float(
                getattr(settings, "PAPER_INITIAL_EQUITY", 10000.0) or 10000.0
            )
            self._paper_equity_anchor = initial_equity
            self._cached_equity = initial_equity
            self._equity_updated_at = datetime.now(timezone.utc)
            risk_manager.update_equity(initial_equity)
        return {
            "conditional_orders_cleared": conditional_count,
            "queued_signals_cleared": queue_cleared,
            "paper_fee_orders_cleared": fee_count,
            "paper_fee_total_cleared": round(fee_total, 8),
        }

    @property
    def is_running(self) -> bool:
        return self._running

    def get_queue_size(self) -> int:
        queue = self._signal_queue
        if queue is None:
            return 0
        return queue.qsize()

    def get_signal_diagnostics(self) -> Dict[str, Any]:
        return dict(self._signal_diagnostics or {})

    async def prime_live_equity(self) -> None:
        await self._prime_live_equity()


execution_engine = ExecutionEngine()
