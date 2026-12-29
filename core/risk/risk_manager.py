"""Risk management module."""
from __future__ import annotations

import copy
import json
import math
import os
import threading
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Optional

from loguru import logger

from core.observability.execution_latency import timed
from config.settings import settings
from core.strategies import Signal
from core.utils.exposure import GROSS_EXPOSURE_ORDER_TOLERANCE, exceeds_gross_exposure_limit


def _position_manager():
    # Lazy import to avoid circular import during module initialization.
    from core.trading.position_manager import position_manager
    return position_manager


class RiskLevel(Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    CRITICAL = "critical"


@dataclass
class RiskMetrics:
    total_exposure: float = 0.0
    daily_pnl_usd: float = 0.0
    daily_pnl_ratio: float = 0.0
    daily_trades: int = 0
    open_positions: int = 0
    max_drawdown: float = 0.0
    risk_level: RiskLevel = RiskLevel.LOW
    trading_halted: bool = False


_AUTONOMY_PERSISTABLE_KEYS = frozenset(
    {
        "autonomy_daily_stop_buffer_ratio",
        "autonomy_max_drawdown_reduce_only",
        "autonomy_rolling_3d_drawdown_reduce_only",
        "autonomy_rolling_7d_drawdown_reduce_only",
    }
)

# Readings of the live exchange account. They are true only for the moment they
# were taken, and the state file is written on trades, halts and scope switches,
# not on every balance refresh, so after a restart it can hold a balance from
# weeks ago. On 2026-11-27 a cold start in live mode brought back a July balance
# as "current", about six times what the live account then held, and the balance
# guard then refused every real reading against it. The live balance refresh
# re-reads the account and supplies today's start-of-day baseline, so a live
# scope loaded from a file of an earlier UTC day starts without these. A restart
# within the same day keeps them, together with that day's halt state.
_LIVE_EQUITY_READING_KEYS = (
    "current_equity",
    "last_equity",
    "day_start_equity",
    "current_unrealized_pnl",
)


class RiskManager:
    """Centralized risk checks for signal/manual execution."""

    def __init__(self, *, use_persisted_overlay: Optional[bool] = None):
        self._state_lock = threading.RLock()

        # Limits
        self.max_position_size = float(settings.MAX_POSITION_SIZE or 0.1)  # ratio of equity
        self.max_daily_loss_ratio = float(settings.MAX_DAILY_LOSS or 0.02)
        self.max_daily_loss_usd = 0.0
        self.max_daily_trades = 200
        self.max_open_positions = max(1, int(getattr(settings, "MAX_OPEN_POSITIONS", 100) or 100))
        self.max_leverage = 3.0
        # Portfolio gross notional cap (all open positions combined, regardless of strategy count)
        self.max_gross_exposure_ratio = float(getattr(settings, "MAX_GROSS_EXPOSURE_RATIO", 0.8))
        self.balance_volatility_alert_pct = 0.12
        autonomy_thresholds = self._default_autonomy_threshold_values()
        self.autonomy_daily_stop_buffer_ratio = float(
            autonomy_thresholds["autonomy_daily_stop_buffer_ratio"]
        )
        self.autonomy_max_drawdown_reduce_only = float(
            autonomy_thresholds["autonomy_max_drawdown_reduce_only"]
        )
        self.autonomy_rolling_3d_drawdown_reduce_only = float(
            autonomy_thresholds["autonomy_rolling_3d_drawdown_reduce_only"]
        )
        self.autonomy_rolling_7d_drawdown_reduce_only = float(
            autonomy_thresholds["autonomy_rolling_7d_drawdown_reduce_only"]
        )
        overlay_env_path = str(os.environ.get("AI_AGENT_RISK_CONFIG_PATH") or "").strip()
        if use_persisted_overlay is None:
            self._use_persisted_overlay = bool(overlay_env_path)
        else:
            self._use_persisted_overlay = bool(use_persisted_overlay)
        self._autonomy_overlay_path = Path(
            overlay_env_path
            or os.environ.get(
                "AI_AGENT_RISK_CONFIG_PATH",
                str(Path(getattr(settings, "CACHE_PATH", "cache")) / "ai" / "autonomous_agent_risk_config.json"),
            )
        )
        if self._use_persisted_overlay:
            self._load_autonomy_threshold_overlay()

        self._trade_history_limit = 5000
        self._trade_history_store_root = Path(getattr(settings, "CACHE_PATH", "cache")) / "runtime_state"

        # Runtime state
        self._daily_trades = 0
        self._daily_realized_pnl = 0.0
        self._daily_start = self._day_start(datetime.now(timezone.utc))
        self._day_start_equity: Optional[float] = None
        self._current_equity: Optional[float] = None
        self._last_equity: Optional[float] = None
        self._current_unrealized_pnl: float = 0.0
        self._equity_curve: List[float] = []
        self._equity_timeline: List[Dict[str, Any]] = []
        self._trade_history: List[Dict[str, Any]] = []
        self._alerts: List[Dict[str, Any]] = []
        self._trading_halted = False
        self._halt_reason = ""
        self._governance_kill_switch = False
        self._daily_stop_guard_until: Optional[datetime] = None
        self._daily_stop_breach_count = 0
        self._daily_stop_required_breaches_paper = 2
        self._daily_stop_required_breaches_live = 4
        self._ignored_live_readings_logged = False
        self._risk_scope = self._normalize_scope(getattr(settings, "TRADING_MODE", "paper"))
        persisted_state = self._load_scope_state_from_disk(self._risk_scope)
        if persisted_state:
            restored_state = self._snapshot_runtime_state()
            restored_state.update(persisted_state)
            self._check_new_day_for_state(restored_state)
            self._restore_runtime_state(restored_state)
        self._scope_states: Dict[str, Dict[str, Any]] = {}
        self._scope_states[self._risk_scope] = self._snapshot_runtime_state()

    @staticmethod
    def _day_start(ts: datetime) -> datetime:
        return ts.replace(hour=0, minute=0, second=0, microsecond=0)

    @staticmethod
    def _normalize_scope(scope: str) -> str:
        return "live" if str(scope or "").strip().lower() == "live" else "paper"

    def get_account_scope(self) -> str:
        """Return the active risk-state scope without mutating it."""
        with self._state_lock:
            return self._normalize_scope(getattr(self, "_risk_scope", "paper"))

    def configure_storage(self, root: str | Path) -> Path:
        """Override the runtime trade-history storage root."""
        path = Path(root)
        with self._state_lock:
            self._trade_history_store_root = path
            self._trade_history_store_root.mkdir(parents=True, exist_ok=True)
        return path

    def _scope_state_copy(self, scope: str) -> Dict[str, Any]:
        normalized = self._normalize_scope(scope)
        if normalized == self._risk_scope:
            state = self._snapshot_runtime_state()
        else:
            state = copy.deepcopy(
                self._scope_states.get(normalized)
                or self._initial_scope_state(normalized)
            )
        return copy.deepcopy(state)

    def _save_scope_state_copy(self, scope: str, state: Dict[str, Any]) -> None:
        normalized = self._normalize_scope(scope)
        if normalized == self._risk_scope:
            self._restore_runtime_state(state)
        self._scope_states[normalized] = copy.deepcopy(state)

    def _persist_scope_trade_history(self, scope: str, state: Dict[str, Any]) -> None:
        normalized = self._normalize_scope(scope)
        if normalized == self._risk_scope:
            self._persist_trade_history(normalized)
            return
        rows = list((state or {}).get("trade_history") or [])
        path = self._trade_history_path(normalized)
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "scope": normalized,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "trade_history": rows[-self._trade_history_limit:],
                "runtime_state": self._serialize_persisted_runtime_state(state),
            }
            tmp = path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(payload, ensure_ascii=False, indent=2, default=str),
                encoding="utf-8",
            )
            tmp.replace(path)
        except Exception as exc:
            logger.warning(
                f"risk_manager: failed to persist trade history for scope={normalized}: {exc}"
            )

    @staticmethod
    def _scope_day_start(ts: datetime) -> datetime:
        return ts.replace(hour=0, minute=0, second=0, microsecond=0)

    def _check_new_day_for_state(self, state: Dict[str, Any]) -> None:
        now_day = self._scope_day_start(datetime.now(timezone.utc))
        current_day = state.get("daily_start")
        if not isinstance(current_day, datetime):
            current_day = now_day
        if now_day <= current_day:
            return

        current_equity = state.get("current_equity")
        state["daily_start"] = now_day
        state["daily_trades"] = 0
        state["daily_realized_pnl"] = 0.0
        state["alerts"] = []
        state["day_start_equity"] = (
            float(current_equity) if current_equity and float(current_equity) > 0 else None
        )
        state["trading_halted"] = False
        state["halt_reason"] = ""
        state["daily_stop_breach_count"] = 0

    def _trade_history_path(self, scope: Optional[str] = None) -> Path:
        normalized = self._normalize_scope(scope or self._risk_scope)
        return self._trade_history_store_root / f"risk_trade_history_{normalized}.json"

    def _load_persisted_trade_history(self, scope: Optional[str] = None) -> List[Dict[str, Any]]:
        state = self._load_persisted_scope_state(scope)
        rows = state.get("trade_history") if isinstance(state, dict) else None
        return list(rows or [])[-self._trade_history_limit:]

    @staticmethod
    def _parse_persisted_datetime(value: Any) -> Optional[datetime]:
        if isinstance(value, datetime):
            ts = value
        else:
            text = str(value or "").strip()
            if not text:
                return None
            try:
                ts = datetime.fromisoformat(text.replace("Z", "+00:00"))
            except (TypeError, ValueError):
                return None
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        return ts.astimezone(timezone.utc)

    def _load_persisted_scope_state(self, scope: Optional[str] = None) -> Dict[str, Any]:
        normalized = self._normalize_scope(scope or self._risk_scope)
        path = self._trade_history_path(normalized)
        try:
            if not path.exists():
                return {}
            raw = json.loads(path.read_text(encoding="utf-8"))
            rows = raw.get("trade_history") if isinstance(raw, dict) else raw
            if not isinstance(rows, list):
                rows = []
            out: List[Dict[str, Any]] = []
            for row in rows:
                if isinstance(row, dict):
                    out.append(dict(row))
            state: Dict[str, Any] = {"trade_history": out[-self._trade_history_limit:]}
            persisted = raw.get("runtime_state") if isinstance(raw, dict) else None
            if isinstance(persisted, dict):
                allowed = {
                    "daily_trades",
                    "daily_realized_pnl",
                    "daily_start",
                    "day_start_equity",
                    "current_equity",
                    "last_equity",
                    "current_unrealized_pnl",
                    "trading_halted",
                    "halt_reason",
                    "daily_stop_guard_until",
                    "daily_stop_breach_count",
                }
                state.update({key: value for key, value in persisted.items() if key in allowed})
                state["daily_start"] = self._parse_persisted_datetime(state.get("daily_start"))
                state["daily_stop_guard_until"] = self._parse_persisted_datetime(
                    state.get("daily_stop_guard_until")
                )
            return state
        except Exception as exc:
            logger.warning(
                f"risk_manager: failed to load persisted runtime state for scope={normalized}: {exc}"
            )
            return {}

    def _load_scope_state_from_disk(self, scope: str) -> Dict[str, Any]:
        """Persisted state for a scope that is not in memory yet.

        Counters, halt state and trade history carry over. The live account's
        equity readings only do when the file is from today (UTC): see
        ``_LIVE_EQUITY_READING_KEYS``.
        """
        normalized = self._normalize_scope(scope)
        state = self._load_persisted_scope_state(normalized)
        if normalized != "live":
            return state
        persisted_day = state.get("daily_start")
        if isinstance(persisted_day, datetime) and persisted_day >= self._day_start(
            datetime.now(timezone.utc)
        ):
            return state
        ignored = {key: state.pop(key) for key in _LIVE_EQUITY_READING_KEYS if key in state}
        stale = {key: value for key, value in ignored.items() if value not in (None, 0, 0.0)}
        if stale and not self._ignored_live_readings_logged:
            self._ignored_live_readings_logged = True
            logger.info(
                "risk_manager: live scope loaded without its persisted equity readings "
                f"{stale}; the next live balance refresh supplies current ones"
            )
        return state

    @staticmethod
    def _serialize_persisted_runtime_state(state: Dict[str, Any]) -> Dict[str, Any]:
        keys = (
            "daily_trades",
            "daily_realized_pnl",
            "daily_start",
            "day_start_equity",
            "current_equity",
            "last_equity",
            "current_unrealized_pnl",
            "trading_halted",
            "halt_reason",
            "daily_stop_guard_until",
            "daily_stop_breach_count",
        )
        payload = {key: state.get(key) for key in keys}
        for key in ("daily_start", "daily_stop_guard_until"):
            value = payload.get(key)
            payload[key] = value.isoformat() if isinstance(value, datetime) else None
        return payload

    def _persist_trade_history(self, scope: Optional[str] = None) -> None:
        normalized = self._normalize_scope(scope or self._risk_scope)
        try:
            path = self._trade_history_path(normalized)
            path.parent.mkdir(parents=True, exist_ok=True)
            if normalized == self._risk_scope:
                state = self._snapshot_runtime_state()
                rows = list(self._trade_history[-self._trade_history_limit:])
            else:
                state = self._scope_states.get(normalized) or self._initial_scope_state(normalized)
                rows = list(state.get("trade_history") or [])
            payload = {
                "scope": normalized,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "trade_history": rows[-self._trade_history_limit:],
                "runtime_state": self._serialize_persisted_runtime_state(state),
            }
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            tmp.replace(path)
        except Exception as exc:
            logger.warning(f"risk_manager: failed to persist trade history for scope={normalized}: {exc}")

    def _initial_scope_state(self, scope: str) -> Dict[str, Any]:
        state = {
            "daily_trades": 0,
            "daily_realized_pnl": 0.0,
            "daily_start": self._day_start(datetime.now(timezone.utc)),
            "day_start_equity": None,
            "current_equity": None,
            "last_equity": None,
            "current_unrealized_pnl": 0.0,
            "equity_curve": [],
            "equity_timeline": [],
            "trade_history": [],
            "alerts": [],
            "trading_halted": False,
            "halt_reason": "",
            "daily_stop_guard_until": None,
            "daily_stop_breach_count": 0,
        }
        state.update(self._load_scope_state_from_disk(scope))
        self._check_new_day_for_state(state)
        return state

    def _default_autonomy_threshold_values(self) -> Dict[str, float]:
        daily_loss_ratio = abs(float(self.max_daily_loss_ratio or 0.0))
        return {
            "autonomy_daily_stop_buffer_ratio": daily_loss_ratio * 0.7 if daily_loss_ratio > 0 else 0.0,
            "autonomy_max_drawdown_reduce_only": max(daily_loss_ratio * 2.5, 0.05),
            "autonomy_rolling_3d_drawdown_reduce_only": max(daily_loss_ratio * 3.0, 0.06),
            "autonomy_rolling_7d_drawdown_reduce_only": max(daily_loss_ratio * 4.5, 0.09),
        }

    def _load_autonomy_threshold_overlay(self) -> None:
        """Load persisted autonomy thresholds without restoring runtime risk state."""
        try:
            if not self._autonomy_overlay_path.exists():
                return
            raw = self._autonomy_overlay_path.read_text(encoding="utf-8")
            payload = json.loads(raw)
            if not isinstance(payload, dict):
                return
            safe = {key: payload[key] for key in _AUTONOMY_PERSISTABLE_KEYS if key in payload}
            for key, value in safe.items():
                setattr(self, key, float(value))
            self._normalize_autonomy_thresholds()
            logger.info(f"risk_manager: loaded {len(safe)} persisted autonomy thresholds")
        except Exception as exc:
            logger.warning(f"risk_manager: failed to load autonomy threshold overlay: {exc}")

    def _save_autonomy_threshold_overlay(self) -> None:
        """Atomically persist autonomy thresholds so risk governance survives restart."""
        if not self._use_persisted_overlay:
            return
        try:
            self._autonomy_overlay_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                key: value
                for key, value in self.get_autonomy_risk_config().items()
                if key in _AUTONOMY_PERSISTABLE_KEYS
            }
            tmp = self._autonomy_overlay_path.with_suffix(".tmp")
            tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
            tmp.replace(self._autonomy_overlay_path)
        except Exception as exc:
            logger.warning(f"risk_manager: failed to save autonomy threshold overlay: {exc}")

    def _normalize_autonomy_thresholds(self) -> None:
        self.autonomy_daily_stop_buffer_ratio = max(
            0.0,
            min(float(self.autonomy_daily_stop_buffer_ratio or 0.0), 1.0),
        )
        daily_loss_ratio = abs(float(self.max_daily_loss_ratio or 0.0))
        if daily_loss_ratio > 0:
            self.autonomy_daily_stop_buffer_ratio = min(self.autonomy_daily_stop_buffer_ratio, daily_loss_ratio)
        self.autonomy_max_drawdown_reduce_only = max(
            0.0,
            min(float(self.autonomy_max_drawdown_reduce_only or 0.0), 1.0),
        )
        self.autonomy_rolling_3d_drawdown_reduce_only = max(
            0.0,
            min(float(self.autonomy_rolling_3d_drawdown_reduce_only or 0.0), 1.0),
        )
        self.autonomy_rolling_7d_drawdown_reduce_only = max(
            0.0,
            min(float(self.autonomy_rolling_7d_drawdown_reduce_only or 0.0), 1.0),
        )

    def get_autonomy_risk_config(self) -> Dict[str, float]:
        return {
            "autonomy_daily_stop_buffer_ratio": round(float(self.autonomy_daily_stop_buffer_ratio or 0.0), 6),
            "autonomy_max_drawdown_reduce_only": round(float(self.autonomy_max_drawdown_reduce_only or 0.0), 6),
            "autonomy_rolling_3d_drawdown_reduce_only": round(
                float(self.autonomy_rolling_3d_drawdown_reduce_only or 0.0),
                6,
            ),
            "autonomy_rolling_7d_drawdown_reduce_only": round(
                float(self.autonomy_rolling_7d_drawdown_reduce_only or 0.0),
                6,
            ),
        }

    def _get_autonomy_discipline_thresholds(self) -> Dict[str, float]:
        config = self.get_autonomy_risk_config()
        return {
            "daily_stop_buffer_ratio": round(-abs(float(config.get("autonomy_daily_stop_buffer_ratio") or 0.0)), 6),
            "max_drawdown_reduce_only": round(
                float(config.get("autonomy_max_drawdown_reduce_only") or 0.0),
                6,
            ),
            "rolling_3d_drawdown_reduce_only": round(
                float(config.get("autonomy_rolling_3d_drawdown_reduce_only") or 0.0),
                6,
            ),
            "rolling_7d_drawdown_reduce_only": round(
                float(config.get("autonomy_rolling_7d_drawdown_reduce_only") or 0.0),
                6,
            ),
        }

    def _snapshot_runtime_state(self) -> Dict[str, Any]:
        return {
            "daily_trades": int(self._daily_trades),
            "daily_realized_pnl": float(self._daily_realized_pnl),
            "daily_start": self._daily_start,
            "day_start_equity": self._day_start_equity,
            "current_equity": self._current_equity,
            "last_equity": self._last_equity,
            "current_unrealized_pnl": float(self._current_unrealized_pnl or 0.0),
            "equity_curve": list(self._equity_curve),
            "equity_timeline": copy.deepcopy(self._equity_timeline),
            "trade_history": copy.deepcopy(self._trade_history),
            "alerts": copy.deepcopy(self._alerts),
            "trading_halted": bool(self._trading_halted),
            "halt_reason": str(self._halt_reason or ""),
            "daily_stop_guard_until": self._daily_stop_guard_until,
            "daily_stop_breach_count": int(self._daily_stop_breach_count or 0),
        }

    def _restore_runtime_state(self, state: Optional[Dict[str, Any]]) -> None:
        s = state or {}
        self._daily_trades = int(s.get("daily_trades", 0) or 0)
        self._daily_realized_pnl = float(s.get("daily_realized_pnl", 0.0) or 0.0)
        self._daily_start = s.get("daily_start") or self._day_start(datetime.now(timezone.utc))
        self._day_start_equity = s.get("day_start_equity")
        self._current_equity = s.get("current_equity")
        self._last_equity = s.get("last_equity")
        self._current_unrealized_pnl = float(s.get("current_unrealized_pnl", 0.0) or 0.0)
        self._equity_curve = list(s.get("equity_curve") or [])
        self._equity_timeline = list(s.get("equity_timeline") or [])
        self._trade_history = list(s.get("trade_history") or [])
        self._alerts = list(s.get("alerts") or [])
        self._trading_halted = bool(s.get("trading_halted", False))
        self._halt_reason = str(s.get("halt_reason", "") or "")
        self._daily_stop_guard_until = s.get("daily_stop_guard_until")
        self._daily_stop_breach_count = int(s.get("daily_stop_breach_count", 0) or 0)

    def set_account_scope(self, scope: str, reset_baseline: bool = False) -> None:
        """Switch runtime risk state between paper/live to avoid cross-mode contamination."""
        with self._state_lock:
            target = self._normalize_scope(scope)
            current = getattr(self, "_risk_scope", "paper")

            if target != current:
                self._scope_states[current] = self._snapshot_runtime_state()
                self._persist_trade_history(current)
                if target not in self._scope_states:
                    self._scope_states[target] = self._initial_scope_state(target)
                self._restore_runtime_state(self._scope_states.get(target))
                self._risk_scope = target
                logger.info(f"Risk manager scope switched: {current} -> {target}")

            if reset_baseline:
                self._daily_start = self._day_start(datetime.now(timezone.utc))
                self._daily_trades = 0
                self._daily_realized_pnl = 0.0
                self._alerts.clear()
                self._trading_halted = False
                self._halt_reason = ""
                self._daily_stop_guard_until = datetime.now(timezone.utc) + timedelta(seconds=90)
                self._daily_stop_breach_count = 0
                if self._current_equity and float(self._current_equity) > 0:
                    self._day_start_equity = float(self._current_equity)
                    self._last_equity = float(self._current_equity)
                else:
                    self._day_start_equity = None
                    self._last_equity = None
                self._current_unrealized_pnl = 0.0
                self._scope_states[self._risk_scope] = self._snapshot_runtime_state()
                logger.info(f"Risk manager baseline reset for scope={self._risk_scope}")

    def _check_new_day(self) -> None:
        now_day = self._day_start(datetime.now(timezone.utc))
        if now_day <= self._daily_start:
            return

        self._daily_start = now_day
        self._daily_trades = 0
        self._daily_realized_pnl = 0.0
        self._alerts.clear()

        # Start-of-day equity anchors drawdown stop.
        if self._current_equity and self._current_equity > 0:
            self._day_start_equity = self._current_equity
        else:
            self._day_start_equity = None

        self._trading_halted = False
        self._halt_reason = ""
        self._daily_stop_guard_until = datetime.now(timezone.utc) + timedelta(seconds=45)
        self._daily_stop_breach_count = 0
        self._current_unrealized_pnl = 0.0
        logger.info("Risk manager daily counters reset")

    def _add_alert(
        self,
        title: str,
        message: str,
        severity: str = "warning",
        data: Optional[Dict[str, Any]] = None,
    ) -> None:
        alert = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "title": title,
            "message": message,
            "severity": severity,
            "data": data or {},
        }
        self._alerts.append(alert)
        self._alerts = self._alerts[-200:]

        log_fn = logger.warning if severity in {"warning", "high"} else logger.error
        log_fn(f"[RiskAlert] {title}: {message}")

    def update_equity(
        self,
        total_usd: float,
        day_start_equity: Optional[float] = None,
        current_unrealized_pnl: Optional[float] = None,
        daily_realized_pnl: Optional[float] = None,
        scope: Optional[str] = None,
    ) -> None:
        """Feed latest account equity to risk manager for drawdown/volatility checks."""
        target_scope = self._normalize_scope(scope or self._risk_scope)
        if target_scope != self._risk_scope:
            self._update_equity_for_scope(
                target_scope,
                total_usd,
                day_start_equity=day_start_equity,
                current_unrealized_pnl=current_unrealized_pnl,
                daily_realized_pnl=daily_realized_pnl,
            )
            return

        self._check_new_day()

        equity = float(total_usd or 0.0)
        if equity <= 0:
            return

        if day_start_equity is not None:
            baseline = float(day_start_equity or 0.0)
            if baseline > 0:
                self._day_start_equity = baseline

        if self._day_start_equity is None:
            self._day_start_equity = equity

        if current_unrealized_pnl is not None:
            self._current_unrealized_pnl = float(current_unrealized_pnl or 0.0)

        if daily_realized_pnl is not None:
            self._daily_realized_pnl = float(daily_realized_pnl or 0.0)

        if self._last_equity and self._last_equity > 0:
            change_ratio = (equity - self._last_equity) / self._last_equity
            if abs(change_ratio) >= self.balance_volatility_alert_pct:
                direction = "上升" if change_ratio > 0 else "下降"
                self._add_alert(
                    title="账户波动预警",
                    message=f"账户权益短时{direction}{abs(change_ratio) * 100:.2f}%",
                    severity="warning",
                    data={
                        "last_equity": round(self._last_equity, 4),
                        "current_equity": round(equity, 4),
                        "change_ratio": round(change_ratio, 6),
                    },
                )

        self._last_equity = equity
        self._current_equity = equity
        self._equity_curve.append(equity)
        self._equity_curve = self._equity_curve[-5000:]
        self._equity_timeline.append(
            {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "equity": float(equity),
            }
        )
        self._equity_timeline = self._equity_timeline[-5000:]

        self._evaluate_daily_stop()

    def _update_equity_for_scope(
        self,
        scope: str,
        total_usd: float,
        *,
        day_start_equity: Optional[float] = None,
        current_unrealized_pnl: Optional[float] = None,
        daily_realized_pnl: Optional[float] = None,
    ) -> None:
        with self._state_lock:
            state = self._scope_state_copy(scope)
            self._check_new_day_for_state(state)
            equity = float(total_usd or 0.0)
            if equity <= 0:
                return

            if day_start_equity is not None:
                baseline = float(day_start_equity or 0.0)
                if baseline > 0:
                    state["day_start_equity"] = baseline

            if state.get("day_start_equity") is None:
                state["day_start_equity"] = equity

            if current_unrealized_pnl is not None:
                state["current_unrealized_pnl"] = float(current_unrealized_pnl or 0.0)

            if daily_realized_pnl is not None:
                state["daily_realized_pnl"] = float(daily_realized_pnl or 0.0)

            last_equity = state.get("last_equity")
            alerts = list(state.get("alerts") or [])
            if last_equity and float(last_equity) > 0:
                change_ratio = (equity - float(last_equity)) / float(last_equity)
                if abs(change_ratio) >= self.balance_volatility_alert_pct:
                    direction = "上升" if change_ratio > 0 else "下降"
                    alerts.append(
                        {
                            "timestamp": datetime.now(timezone.utc).isoformat(),
                            "title": "账户波动预警",
                            "message": f"账户权益短时{direction}{abs(change_ratio) * 100:.2f}%",
                            "severity": "warning",
                            "data": {
                                "scope": self._normalize_scope(scope),
                                "last_equity": round(float(last_equity), 4),
                                "current_equity": round(equity, 4),
                                "change_ratio": round(change_ratio, 6),
                            },
                        }
                    )
                    alerts = alerts[-200:]

            equity_curve = list(state.get("equity_curve") or [])
            equity_timeline = list(state.get("equity_timeline") or [])
            equity_curve.append(equity)
            equity_timeline.append(
                {
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "equity": float(equity),
                }
            )
            state["last_equity"] = equity
            state["current_equity"] = equity
            state["alerts"] = alerts
            state["equity_curve"] = equity_curve[-5000:]
            state["equity_timeline"] = equity_timeline[-5000:]
            self._save_scope_state_copy(scope, state)

    def discard_equity_readings(self, scope: Optional[str] = None, *, reason: str = "") -> int:
        """Forget a scope's equity readings once they are known to be wrong.

        Clears the current/last/day-start readings and the equity curve and
        timeline, so the next ``update_equity`` starts a fresh record: a wrong
        old peak must not turn into a drawdown, and the jump from it must not
        raise a balance-volatility alert. Counters, halt state and trade history
        stay. Returns the number of curve points dropped.
        """
        with self._state_lock:
            target = self._normalize_scope(scope or self._risk_scope)
            state = self._scope_state_copy(target)
            dropped = len(state.get("equity_curve") or [])
            previous = state.get("current_equity")
            state["current_equity"] = None
            state["last_equity"] = None
            state["day_start_equity"] = None
            state["equity_curve"] = []
            state["equity_timeline"] = []
            self._save_scope_state_copy(target, state)
        logger.warning(
            f"risk_manager: discarded equity readings for scope={target} "
            f"(current={previous}, curve_points={dropped}): {reason or 'unspecified'}"
        )
        return dropped

    def _evaluate_daily_stop(self) -> None:
        if self._daily_stop_guard_until and datetime.now(timezone.utc) < self._daily_stop_guard_until:
            return
        if not self._day_start_equity or self._day_start_equity <= 0 or not self._current_equity:
            return

        daily_pnl_ratio = (self._current_equity - self._day_start_equity) / self._day_start_equity
        daily_pnl_usd = self._current_equity - self._day_start_equity
        daily_realized_pnl = float(self._daily_realized_pnl or 0.0)
        current_unrealized_pnl = float(self._current_unrealized_pnl or 0.0)
        stop_basis_usd = daily_realized_pnl + min(0.0, current_unrealized_pnl)
        stop_basis_ratio = stop_basis_usd / self._day_start_equity if self._day_start_equity > 0 else 0.0

        # Profit or flat trading PnL must never trigger the circuit breaker.
        if stop_basis_usd >= 0:
            self._daily_stop_breach_count = 0
            return

        breach_ratio = stop_basis_ratio <= -abs(self.max_daily_loss_ratio)
        breach_usd = self.max_daily_loss_usd > 0 and stop_basis_usd <= -abs(self.max_daily_loss_usd)
        breached = bool(breach_ratio or breach_usd)
        # Catastrophic backstop must use the system-owned stop basis, not total
        # account equity. External/manual losses can be visible in equity while
        # still being outside this trading system's halt authority.
        catastrophic = bool(
            stop_basis_ratio <= -2.0 * abs(self.max_daily_loss_ratio or 0.0)
            and self.max_daily_loss_ratio > 0
        )
        # Only honour the "untracked external equity move" exemption when there is
        # NO open *system* position. A position opened on a prior day (so no trades
        # today and realized PnL was reset to 0 at midnight) that bleeds unrealized
        # today would otherwise escape the daily stop entirely until the 2x
        # catastrophic backstop — i.e. it could lose up to 2x the daily limit. An
        # open system position's loss IS ours and must not be exempted.
        try:
            _open_system_positions = int(_position_manager().get_position_count())
        except Exception:
            _open_system_positions = 1  # fail safe: assume a position exists -> do NOT exempt
        if (
            breached
            and str(getattr(self, "_risk_scope", "paper")) == "live"
            and self._daily_trades <= 0
            and abs(float(self._daily_realized_pnl or 0.0)) < 1e-9
            and _open_system_positions <= 0
            and not catastrophic
        ):
            # In live mode, external wallet transfers / manually-held exchange positions can move
            # total equity without going through the system's trade ledger. Those changes should
            # not trip the strategy circuit-breaker.
            self._add_alert(
                title="实盘权益异常波动已忽略",
                message=(
                    f"检测到未归因于系统成交的权益下降 {daily_pnl_ratio * 100:.2f}% "
                    f"({daily_pnl_usd:.2f} USDT)，但真实交易亏损仅 {stop_basis_usd:.2f} USDT，本次不触发熔断"
                ),
                severity="warning",
                data={
                    "daily_pnl_ratio": round(daily_pnl_ratio, 6),
                    "daily_pnl_usd": round(daily_pnl_usd, 4),
                    "stop_basis_usd": round(stop_basis_usd, 4),
                    "stop_basis_ratio": round(stop_basis_ratio, 6),
                    "daily_trades": int(self._daily_trades or 0),
                },
            )
            self._daily_stop_breach_count = 0
            return
        if catastrophic and self._daily_trades <= 0 and abs(float(self._daily_realized_pnl or 0.0)) < 1e-9:
            self._add_alert(
                title="灾难性权益跌幅触发熔断",
                message=(
                    f"权益跌幅 {daily_pnl_ratio * 100:.2f}% 达到日内止损 2× 阈值，"
                    f"无视系统未记录成交豁免，强制熔断以防失控"
                ),
                severity="critical",
                data={
                    "daily_pnl_ratio": round(daily_pnl_ratio, 6),
                    "daily_pnl_usd": round(daily_pnl_usd, 4),
                    "stop_basis_usd": round(stop_basis_usd, 4),
                    "stop_basis_ratio": round(stop_basis_ratio, 6),
                    "max_daily_loss_ratio": float(self.max_daily_loss_ratio or 0.0),
                },
            )
        if breached:
            self._daily_stop_breach_count += 1
        else:
            self._daily_stop_breach_count = 0
            return

        required_breaches = (
            self._daily_stop_required_breaches_live
            if str(getattr(self, "_risk_scope", "paper")) == "live"
            else self._daily_stop_required_breaches_paper
        )
        if self._daily_stop_breach_count < max(1, int(required_breaches)):
            return

        if breached and not self._trading_halted:
            self._trading_halted = True
            self._halt_reason = (
                f"触发日内止损，真实交易亏损 {stop_basis_ratio * 100:.2f}% "
                f"({stop_basis_usd:.2f} USDT)"
            )
            self._add_alert(
                title="触发日内风控熔断",
                message=self._halt_reason,
                severity="critical",
                data={
                    "daily_pnl_ratio": round(daily_pnl_ratio, 6),
                    "daily_pnl_usd": round(daily_pnl_usd, 4),
                    "stop_basis_ratio": round(stop_basis_ratio, 6),
                    "stop_basis_usd": round(stop_basis_usd, 4),
                    "current_unrealized_pnl": round(current_unrealized_pnl, 4),
                    "daily_realized_pnl": round(daily_realized_pnl, 4),
                },
            )
            self._scope_states[self._risk_scope] = self._snapshot_runtime_state()
            self._persist_trade_history(self._risk_scope)

    def reset_halt(self) -> None:
        self._trading_halted = False
        self._halt_reason = ""
        # Rebase daily anchor to current equity so stale baseline does not re-trigger instantly.
        if self._current_equity and self._current_equity > 0:
            self._day_start_equity = float(self._current_equity)
            self._last_equity = float(self._current_equity)
            self._daily_realized_pnl = 0.0
        guard_sec = 120 if str(getattr(self, "_risk_scope", "paper")) == "live" else 30
        self._daily_stop_guard_until = datetime.now(timezone.utc) + timedelta(seconds=guard_sec)
        self._daily_stop_breach_count = 0
        self._add_alert(
            title="手动解除熔断",
            message="风控熔断状态已解除，并已重置日内基线",
            severity="warning",
        )
        self._scope_states[self._risk_scope] = self._snapshot_runtime_state()
        self._persist_trade_history(self._risk_scope)

    def clear_runtime_history(self) -> Dict[str, int]:
        """Clear runtime trade/alert/equity history for paper reset."""
        with self._state_lock:
            trade_count = len(self._trade_history)
            alert_count = len(self._alerts)
            curve_count = len(self._equity_curve)

            self._trade_history.clear()
            self._alerts.clear()
            self._equity_curve.clear()
            self._equity_timeline.clear()
            self._daily_trades = 0
            self._daily_realized_pnl = 0.0
            self._daily_start = self._day_start(datetime.now(timezone.utc))
            self._day_start_equity = self._current_equity
            self._last_equity = self._current_equity
            self._current_unrealized_pnl = 0.0
            self._trading_halted = False
            self._halt_reason = ""
            self._daily_stop_guard_until = datetime.now(timezone.utc) + timedelta(seconds=30)
            self._daily_stop_breach_count = 0
            self._scope_states[self._risk_scope] = self._snapshot_runtime_state()
            self._persist_trade_history(self._risk_scope)

        return {
            "trade_history_cleared": trade_count,
            "alerts_cleared": alert_count,
            "equity_points_cleared": curve_count,
        }

    async def check_signal(
        self,
        signal: Signal,
        account_equity: Optional[float] = None,
        order_value: Optional[float] = None,
        leverage: float = 1.0,
        strategy_allocation: float = 1.0,
    ) -> bool:
        """Backward-compatible signal check entry."""
        return self.pre_trade_check(
            symbol=signal.symbol,
            side=signal.signal_type.value,
            strategy_name=signal.strategy_name,
            account_equity=account_equity,
            order_value=order_value,
            leverage=leverage,
            strategy_allocation=strategy_allocation,
            allow_close=signal.signal_type.value in {"close_long", "close_short"},
        )

    @timed("risk.pre_trade")
    def pre_trade_check(
        self,
        symbol: str,
        side: str,
        strategy_name: Optional[str],
        account_equity: Optional[float],
        order_value: Optional[float],
        leverage: float = 1.0,
        strategy_allocation: float = 1.0,
        allow_close: bool = False,
    ) -> bool:
        """Return True if an order can pass risk checks."""
        self._check_new_day()

        # Invalid arithmetic cannot be allowed to skip comparison-based caps.
        try:
            equity = float(account_equity if account_equity is not None else self._current_equity or 0.0)
            notional = float(order_value or 0.0)
            leverage = float(leverage)
            allocation_value = float(strategy_allocation)
            valid_numbers = all(math.isfinite(v) for v in (notional, leverage, allocation_value))
            valid_numbers = valid_numbers and (allow_close or math.isfinite(equity))
            if allow_close and not math.isfinite(equity):
                equity = 0.0  # Missing entry equity must not strand a legitimate reduce-only exit.
        except (TypeError, ValueError, OverflowError):
            valid_numbers = False
        if not valid_numbers or notional < 0 or leverage < 1 or allocation_value < 0:
            self._add_alert(title="无效订单数值", message="订单权益、金额、杠杆或分配比例不是有效有限数", severity="critical")
            return False

        if getattr(self, "_governance_kill_switch", False):
            self._add_alert(title="交易被阻止", message="governance kill_switch enabled",
                            severity="critical", data={"symbol": symbol, "side": side})
            return False

        if self._trading_halted and not (
            allow_close and self._is_daily_loss_halt_reason(self._halt_reason)
        ):
            self._add_alert(
                title="交易被阻止",
                message=self._halt_reason or "系统处于熔断状态",
                severity="critical",
                data={"symbol": symbol, "side": side},
            )
            return False

        if not allow_close and self._daily_trades >= self.max_daily_trades:
            self._add_alert(
                title="交易次数超限",
                message=f"当日交易次数已达上限 {self.max_daily_trades}",
                severity="warning",
            )
            return False

        position_manager = _position_manager()
        position_count = position_manager.get_position_count()
        if not allow_close and position_count >= self.max_open_positions:
            self._add_alert(
                title="持仓数超限",
                message=f"当前持仓 {position_count} 超过限制 {self.max_open_positions}",
                severity="warning",
            )
            return False

        if not allow_close and leverage > self.max_leverage:
            self._add_alert(
                title="杠杆超限",
                message=f"请求杠杆 {leverage:.2f}x 超过上限 {self.max_leverage:.2f}x",
                severity="critical",
            )
            return False

        # Fail-closed: a fresh entry whose size/equity cannot be verified must be
        # rejected rather than silently bypassing every notional cap below.
        # Closes/exits (allow_close) are always permitted — they reduce risk.
        if not allow_close and (equity <= 0 or notional <= 0):
            self._add_alert(
                title="风控信息不足已拒单",
                message=(
                    f"无法校验订单规模 (equity={equity:.2f}, order_value={notional:.2f})，"
                    f"为防止绕过额度限制已拒绝该入场单"
                ),
                severity="critical",
                data={"symbol": symbol, "side": side, "equity": equity, "order_value": notional},
            )
            return False

        # Allow tiny float/quote drift when comparing order notional to risk caps.
        epsilon = max(1e-4, float(equity) * 1e-6, 0.05)
        # Entry-only notional caps must not block exits; forced closes reduce
        # exposure even when the live position has grown past entry limits.
        if not allow_close and equity > 0 and notional > 0:
            single_limit = equity * self.max_position_size
            if notional > single_limit + epsilon:
                self._add_alert(
                    title="单笔仓位超限",
                    message=(
                        f"订单价值 {notional:.2f} USDT 超过单笔上限 {single_limit:.2f} USDT "
                        f"({self.max_position_size * 100:.1f}% 账户权益)"
                    ),
                    severity="critical",
                )
                return False

        if equity > 0 and notional > 0 and not allow_close:

            # Portfolio gross exposure cap — prevents N strategies all longing the same asset
            gross_cap = equity * self.max_gross_exposure_ratio
            position_manager = _position_manager()
            current_gross = float(sum(float(p.value or 0.0) for p in position_manager.get_all_positions()))
            if exceeds_gross_exposure_limit(current_gross, notional, gross_cap):
                tolerance = notional * GROSS_EXPOSURE_ORDER_TOLERANCE
                self._add_alert(
                    title="组合总敞口超限",
                    message=(
                        f"当前总敞口 {current_gross:.2f} + 本次 {notional:.2f} "
                        f"将超过上限 {gross_cap:.2f} ({self.max_gross_exposure_ratio * 100:.0f}% 权益)"
                        f"加本次订单容差 {tolerance:.2f} USDT"
                    ),
                    severity="critical",
                )
                return False

            if strategy_name:
                allocation = min(allocation_value, 1.0)
                if allocation == 0:
                    self._add_alert(
                        title="策略资金分配为零",
                        message=f"策略 {strategy_name} 没有可用于新增仓位的资金分配",
                        severity="warning",
                    )
                    return False
                if allocation > 0:
                    allocated_capital = equity * allocation
                    current_strategy_exposure = sum(
                        p.value for p in position_manager.get_positions_by_strategy(strategy_name)
                    )
                    if current_strategy_exposure + notional > allocated_capital + epsilon:
                        self._add_alert(
                            title="策略资金分配超限",
                            message=(
                                f"策略 {strategy_name} 当前敞口 {current_strategy_exposure:.2f} + "
                                f"本次 {notional:.2f} 超过分配额度 {allocated_capital:.2f}"
                            ),
                            severity="warning",
                        )
                        return False

        return True

    @staticmethod
    def _is_daily_loss_halt_reason(reason: str) -> bool:
        text = str(reason or "").strip().lower()
        if not text:
            return False
        markers = (
            "daily-loss-halt",
            "daily_loss_halt",
            "daily loss halt",
            "max_daily_drawdown",
            "max daily drawdown",
            "daily stop",
            "daily_stop",
            "日内止损",
        )
        return any(marker in text for marker in markers)

    def record_trade(self, trade: Dict[str, Any], scope: Optional[str] = None) -> None:
        with self._state_lock:
            if self._is_test_stub_trade(trade):
                logger.warning(
                    "risk_manager: skipped test stub trade history row "
                    f"symbol={trade.get('symbol')} strategy={trade.get('strategy')}"
                )
                return
            target_scope = self._normalize_scope(
                scope
                or (trade or {}).get("runtime_mode")
                or (trade or {}).get("trading_mode")
                or (trade or {}).get("mode")
                or self._risk_scope
            )
            order_id = str((trade or {}).get("order_id") or "").strip()
            if target_scope == "live" and order_id.startswith("paper_"):
                logger.warning(
                    "risk_manager: skipped paper order in live trade history "
                    f"symbol={trade.get('symbol')} strategy={trade.get('strategy')} order_id={order_id}"
                )
                return
            if target_scope != self._risk_scope:
                state = self._scope_state_copy(target_scope)
                self._check_new_day_for_state(state)
                state["daily_trades"] = int(state.get("daily_trades", 0) or 0) + 1
                pnl = float(trade.get("pnl", 0.0) or 0.0)
                state["daily_realized_pnl"] = float(
                    state.get("daily_realized_pnl", 0.0) or 0.0
                ) + pnl
                trade_history = list(state.get("trade_history") or [])
                trade_history.append(
                    {
                        **trade,
                        "mode": target_scope,
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                    }
                )
                state["trade_history"] = trade_history[-self._trade_history_limit:]
                self._save_scope_state_copy(target_scope, state)
                self._persist_scope_trade_history(target_scope, state)
                return

            self._check_new_day()
            self._daily_trades += 1

            pnl = float(trade.get("pnl", 0.0) or 0.0)
            self._daily_realized_pnl += pnl

            self._trade_history.append(
                {
                    **trade,
                    "mode": target_scope,
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                }
            )
            self._trade_history = self._trade_history[-self._trade_history_limit:]
            self._scope_states[self._risk_scope] = self._snapshot_runtime_state()
            self._persist_trade_history(self._risk_scope)

    @staticmethod
    def _is_test_stub_trade(trade: Dict[str, Any]) -> bool:
        strategy = str((trade or {}).get("strategy") or "").strip()
        account_id = str((trade or {}).get("account_id") or "").strip()
        if strategy != "stub":
            return False
        return account_id in {"", "acct_A"}

    def calculate_max_drawdown(self, equity_curve: List[float]) -> float:
        if not equity_curve:
            return 0.0

        peak = equity_curve[0]
        max_drawdown = 0.0
        for v in equity_curve:
            if v > peak:
                peak = v
            dd = (peak - v) / peak if peak > 0 else 0.0
            if dd > max_drawdown:
                max_drawdown = dd
        return max_drawdown

    @staticmethod
    def _parse_equity_point_timestamp(raw_value: Any) -> Optional[datetime]:
        text = str(raw_value or "").strip()
        if not text:
            return None
        try:
            ts = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except Exception:
            return None
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=timezone.utc)
        return ts.astimezone(timezone.utc)

    def _equity_window_points(
        self,
        *,
        hours: int,
        state: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        timeline = (
            list((state or {}).get("equity_timeline") or [])
            if state is not None
            else self._equity_timeline
        )
        if not timeline:
            return []
        window_hours = max(1, int(hours or 1))
        cutoff = datetime.now(timezone.utc) - timedelta(hours=window_hours)
        points: List[Dict[str, Any]] = []
        for row in timeline:
            if not isinstance(row, dict):
                continue
            ts = self._parse_equity_point_timestamp(row.get("timestamp"))
            if ts is None or ts < cutoff:
                continue
            try:
                equity = float(row.get("equity") or 0.0)
            except Exception:
                continue
            if equity <= 0:
                continue
            points.append(
                {
                    "timestamp": ts.isoformat(),
                    "equity": equity,
                }
            )
        return points

    def _drawdown_snapshot_for_points(self, points: List[Dict[str, Any]], *, hours: int) -> Dict[str, Any]:
        rows = [
            (str(row.get("timestamp") or ""), float(row.get("equity") or 0.0))
            for row in points
            if float(row.get("equity") or 0.0) > 0
        ]
        if not rows:
            return {
                "hours": int(hours),
                "drawdown": 0.0,
                "peak_equity": None,
                "trough_equity": None,
                "peak_ts": None,
                "trough_ts": None,
                "point_count": 0,
                "window_start": None,
                "window_end": None,
            }
        peak = rows[0][1]
        peak_ts = rows[0][0]
        trough = rows[0][1]
        max_drawdown = 0.0
        # Track the binding peak/trough pair WITH timestamps so a phantom
        # equity reading is identifiable at a glance (the 2026-07-07 false
        # portfolio trip was undiagnosable without them).
        peak_at = peak
        trough_at = trough
        peak_at_ts = peak_ts
        trough_at_ts = rows[0][0]
        for ts, equity in rows:
            if equity > peak:
                peak = equity
                peak_ts = ts
                trough = equity
            if equity < trough:
                trough = equity
            drawdown = (peak - equity) / peak if peak > 0 else 0.0
            if drawdown > max_drawdown:
                max_drawdown = drawdown
                peak_at = peak
                peak_at_ts = peak_ts
                trough_at = equity
                trough_at_ts = ts
        return {
            "hours": int(hours),
            "drawdown": round(float(max_drawdown), 6),
            "peak_equity": round(float(peak_at), 4),
            "trough_equity": round(float(trough_at), 4),
            "peak_ts": peak_at_ts or None,
            "trough_ts": trough_at_ts or None,
            "point_count": len(rows),
            "window_start": rows[0][0] or None,
            "window_end": rows[-1][0] or None,
        }

    def get_rolling_drawdown_snapshot(
        self,
        *,
        hours: int,
        state: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        points = self._equity_window_points(hours=hours, state=state)
        return self._drawdown_snapshot_for_points(points, hours=hours)

    def get_risk_metrics(self, scope: Optional[str] = None) -> RiskMetrics:
        target_scope = self._normalize_scope(scope or self._risk_scope)
        if target_scope != self._risk_scope:
            state = self._scope_state_copy(target_scope)
            self._check_new_day_for_state(state)
            return self._risk_metrics_from_state(target_scope, state)

        self._check_new_day()

        position_manager = _position_manager()
        positions = position_manager.get_all_positions()
        total_exposure = float(sum(float(p.value or 0.0) for p in positions))
        open_positions = len(positions)

        day_start = float(self._day_start_equity or 0.0)
        current = float(self._current_equity or 0.0)
        daily_pnl_usd = current - day_start if day_start > 0 else self._daily_realized_pnl
        stop_basis_usd = float(self._daily_realized_pnl or 0.0) + min(0.0, float(self._current_unrealized_pnl or 0.0))
        daily_pnl_ratio = (stop_basis_usd / day_start) if day_start > 0 else 0.0

        if self._trading_halted:
            level = RiskLevel.CRITICAL
        elif daily_pnl_ratio <= -abs(self.max_daily_loss_ratio) * 0.7:
            level = RiskLevel.HIGH
        elif open_positions >= int(self.max_open_positions * 0.7):
            level = RiskLevel.MEDIUM
        else:
            level = RiskLevel.LOW

        return RiskMetrics(
            total_exposure=total_exposure,
            daily_pnl_usd=daily_pnl_usd,
            daily_pnl_ratio=daily_pnl_ratio,
            daily_trades=self._daily_trades,
            open_positions=open_positions,
            max_drawdown=self.calculate_max_drawdown(self._equity_curve),
            risk_level=level,
            trading_halted=self._trading_halted or self._governance_kill_switch,
        )

    def _risk_metrics_from_state(self, scope: str, state: Dict[str, Any]) -> RiskMetrics:
        position_manager = _position_manager()
        positions = position_manager.get_all_positions(scope=scope)
        total_exposure = float(sum(float(p.value or 0.0) for p in positions))
        open_positions = len(positions)
        day_start = float(state.get("day_start_equity") or 0.0)
        current = float(state.get("current_equity") or 0.0)
        daily_realized = float(state.get("daily_realized_pnl", 0.0) or 0.0)
        current_unrealized = float(state.get("current_unrealized_pnl", 0.0) or 0.0)
        daily_pnl_usd = current - day_start if day_start > 0 else daily_realized
        stop_basis_usd = daily_realized + min(0.0, current_unrealized)
        daily_pnl_ratio = (stop_basis_usd / day_start) if day_start > 0 else 0.0

        if bool(state.get("trading_halted", False)):
            level = RiskLevel.CRITICAL
        elif daily_pnl_ratio <= -abs(self.max_daily_loss_ratio) * 0.7:
            level = RiskLevel.HIGH
        elif open_positions >= int(self.max_open_positions * 0.7):
            level = RiskLevel.MEDIUM
        else:
            level = RiskLevel.LOW

        return RiskMetrics(
            total_exposure=total_exposure,
            daily_pnl_usd=daily_pnl_usd,
            daily_pnl_ratio=daily_pnl_ratio,
            daily_trades=int(state.get("daily_trades", 0) or 0),
            open_positions=open_positions,
            max_drawdown=self.calculate_max_drawdown(
                list(state.get("equity_curve") or [])
            ),
            risk_level=level,
            trading_halted=bool(state.get("trading_halted", False)) or self._governance_kill_switch,
        )

    def _build_autonomy_discipline_contract(
        self,
        *,
        daily_stop_basis_ratio: float,
        max_drawdown: float,
        rolling_3d_drawdown: float,
        rolling_7d_drawdown: float,
    ) -> Dict[str, Any]:
        reasons: List[str] = []
        degrade_mode = "normal"
        fresh_entry_allowed = True
        reduce_only = False

        thresholds = self._get_autonomy_discipline_thresholds()
        warning_ratio = float(thresholds.get("daily_stop_buffer_ratio") or 0.0)
        drawdown_reduce_only_threshold = float(thresholds.get("max_drawdown_reduce_only") or 0.0)
        rolling_3d_reduce_only_threshold = float(thresholds.get("rolling_3d_drawdown_reduce_only") or 0.0)
        rolling_7d_reduce_only_threshold = float(thresholds.get("rolling_7d_drawdown_reduce_only") or 0.0)
        if self._trading_halted:
            fresh_entry_allowed = False
            reduce_only = True
            degrade_mode = "halted"
            reasons.append(str(self._halt_reason or "risk_trading_halted"))
        else:
            if warning_ratio < 0 and float(daily_stop_basis_ratio) <= warning_ratio:
                fresh_entry_allowed = False
                reduce_only = True
                degrade_mode = "reduce_only"
                reasons.append(
                    f"daily_stop_buffer_reached({float(daily_stop_basis_ratio):.6f}<={warning_ratio:.6f})"
                )
            if drawdown_reduce_only_threshold > 0 and float(max_drawdown) >= drawdown_reduce_only_threshold:
                fresh_entry_allowed = False
                reduce_only = True
                degrade_mode = "reduce_only"
                reasons.append(
                    f"max_drawdown_limit_exceeded({float(max_drawdown):.6f}>={drawdown_reduce_only_threshold:.6f})"
                )
            if rolling_3d_reduce_only_threshold > 0 and float(rolling_3d_drawdown) >= rolling_3d_reduce_only_threshold:
                fresh_entry_allowed = False
                reduce_only = True
                degrade_mode = "reduce_only"
                reasons.append(
                    f"rolling_3d_drawdown_limit_exceeded({float(rolling_3d_drawdown):.6f}>={rolling_3d_reduce_only_threshold:.6f})"
                )
            if rolling_7d_reduce_only_threshold > 0 and float(rolling_7d_drawdown) >= rolling_7d_reduce_only_threshold:
                fresh_entry_allowed = False
                reduce_only = True
                degrade_mode = "reduce_only"
                reasons.append(
                    f"rolling_7d_drawdown_limit_exceeded({float(rolling_7d_drawdown):.6f}>={rolling_7d_reduce_only_threshold:.6f})"
                )

        return {
            "fresh_entry_allowed": bool(fresh_entry_allowed),
            "reduce_only": bool(reduce_only),
            "degrade_mode": str(degrade_mode),
            "reasons": [item for item in reasons if str(item or "").strip()],
            "thresholds": thresholds,
        }

    def get_recent_alerts(self, limit: int = 20) -> List[Dict[str, Any]]:
        limit = max(1, min(limit, 200))
        return list(self._alerts[-limit:])

    def get_trade_history(
        self,
        limit: int = 5000,
        scope: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        limit = max(1, min(int(limit or 0), 50000))
        normalized = self._normalize_scope(scope or self._risk_scope)
        if normalized == self._risk_scope:
            return list(self._trade_history[-limit:])
        return list(self._load_persisted_trade_history(normalized)[-limit:])

    def get_risk_report(self, scope: Optional[str] = None) -> Dict[str, Any]:
        target_scope = self._normalize_scope(scope or self._risk_scope)
        state = (
            self._scope_state_copy(target_scope)
            if target_scope != self._risk_scope
            else None
        )
        metrics = self.get_risk_metrics(scope=target_scope)
        autonomy_thresholds = self.get_autonomy_risk_config()
        position_manager = _position_manager()
        if state is None:
            current_unrealized_pnl = float(position_manager.get_total_pnl() or 0.0)
            if abs(float(self._current_unrealized_pnl or 0.0)) > 0:
                current_unrealized_pnl = float(self._current_unrealized_pnl or 0.0)
            daily_realized_pnl = float(self._daily_realized_pnl or 0.0)
            current_equity = float(self._current_equity or 0.0)
            day_start_equity = float(self._day_start_equity or 0.0)
            last_equity = float(self._last_equity or 0.0)
            halt_reason = self._halt_reason
            guard_until = self._daily_stop_guard_until
            alerts = self.get_recent_alerts(30)
        else:
            current_unrealized_pnl = float(state.get("current_unrealized_pnl", 0.0) or 0.0)
            daily_realized_pnl = float(state.get("daily_realized_pnl", 0.0) or 0.0)
            current_equity = float(state.get("current_equity") or 0.0)
            day_start_equity = float(state.get("day_start_equity") or 0.0)
            last_equity = float(state.get("last_equity") or 0.0)
            halt_reason = str(state.get("halt_reason", "") or "")
            guard_until = state.get("daily_stop_guard_until")
            alerts = list(state.get("alerts") or [])[-30:]
        daily_total_pnl = float(metrics.daily_pnl_usd or 0.0)
        daily_stop_basis = daily_realized_pnl + min(0.0, current_unrealized_pnl)
        if current_equity <= 0 and last_equity > 0:
            current_equity = last_equity
        if day_start_equity <= 0 and current_equity > 0:
            day_start_equity = current_equity - daily_total_pnl
        daily_total_pnl_ratio = (daily_total_pnl / day_start_equity) if day_start_equity > 0 else 0.0
        daily_stop_basis_ratio = (daily_stop_basis / day_start_equity) if day_start_equity > 0 else 0.0
        # `daily_total_pnl` is equity-based, so the residual may include funding/fees/transfers.
        daily_unrealized_component = daily_total_pnl - daily_realized_pnl
        rolling_3d = self.get_rolling_drawdown_snapshot(hours=24 * 3, state=state)
        rolling_7d = self.get_rolling_drawdown_snapshot(hours=24 * 7, state=state)
        discipline = self._build_autonomy_discipline_contract(
            daily_stop_basis_ratio=daily_stop_basis_ratio,
            max_drawdown=float(metrics.max_drawdown or 0.0),
            rolling_3d_drawdown=float(rolling_3d.get("drawdown") or 0.0),
            rolling_7d_drawdown=float(rolling_7d.get("drawdown") or 0.0),
        )
        return {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scope": target_scope,
            "risk_level": metrics.risk_level.value,
            "trading_halted": metrics.trading_halted,
            "halt_reason": halt_reason or ("governance kill_switch enabled" if self._governance_kill_switch else ""),
            "governance_kill_switch": self._governance_kill_switch,
            "discipline": discipline,
            "drawdown": {
                "max_drawdown": round(float(metrics.max_drawdown), 6),
                "rolling_3d": rolling_3d,
                "rolling_7d": rolling_7d,
            },
            "daily_stop_guard_seconds": max(
                0,
                int((guard_until - datetime.now(timezone.utc)).total_seconds()),
            )
            if isinstance(guard_until, datetime)
            else 0,
            "equity": {
                "current": round(current_equity, 4),
                "day_start": round(day_start_equity, 4),
                "daily_pnl_usd": round(float(metrics.daily_pnl_usd), 4),
                "daily_total_pnl_usd": round(daily_total_pnl, 4),
                "daily_realized_pnl_usd": round(daily_realized_pnl, 4),
                "daily_unrealized_component_usd": round(daily_unrealized_component, 4),
                "current_unrealized_pnl_usd": round(current_unrealized_pnl, 4),
                "daily_stop_basis_usd": round(daily_stop_basis, 4),
                "daily_total_pnl_ratio": round(daily_total_pnl_ratio, 6),
                "daily_stop_basis_ratio": round(daily_stop_basis_ratio, 6),
                "daily_pnl_ratio": round(daily_stop_basis_ratio, 6),
                "max_drawdown": round(float(metrics.max_drawdown), 6),
                "rolling_3d_drawdown": round(float(rolling_3d.get("drawdown") or 0.0), 6),
                "rolling_7d_drawdown": round(float(rolling_7d.get("drawdown") or 0.0), 6),
                "pnl_scope_note": "daily_total_pnl_usd为今日权益变化；daily_stop_basis_usd=已实现盈亏+当前浮亏，仅该值用于熔断",
            },
            "limits": {
                "max_position_size": self.max_position_size,
                "max_daily_loss_ratio": self.max_daily_loss_ratio,
                "max_daily_loss_usd": self.max_daily_loss_usd,
                "max_daily_trades": self.max_daily_trades,
                "max_open_positions": self.max_open_positions,
                "max_leverage": self.max_leverage,
                "balance_volatility_alert_pct": self.balance_volatility_alert_pct,
                "autonomy_daily_stop_buffer_ratio": autonomy_thresholds["autonomy_daily_stop_buffer_ratio"],
                "autonomy_max_drawdown_reduce_only": autonomy_thresholds["autonomy_max_drawdown_reduce_only"],
                "autonomy_rolling_3d_drawdown_reduce_only": autonomy_thresholds[
                    "autonomy_rolling_3d_drawdown_reduce_only"
                ],
                "autonomy_rolling_7d_drawdown_reduce_only": autonomy_thresholds[
                    "autonomy_rolling_7d_drawdown_reduce_only"
                ],
                "autonomy_thresholds": autonomy_thresholds,
            },
            "utilization": {
                "daily_trade_utilization": (
                    metrics.daily_trades / self.max_daily_trades if self.max_daily_trades > 0 else 0
                ),
                "position_utilization": (
                    metrics.open_positions / self.max_open_positions if self.max_open_positions > 0 else 0
                ),
            },
            "alerts": alerts,
        }

    def update_parameters(self, params: Dict[str, Any]) -> None:
        mapping = {
            "max_position_size": "max_position_size",
            "max_daily_loss_ratio": "max_daily_loss_ratio",
            "max_daily_loss_usd": "max_daily_loss_usd",
            "max_daily_trades": "max_daily_trades",
            "max_open_positions": "max_open_positions",
            "max_leverage": "max_leverage",
            "balance_volatility_alert_pct": "balance_volatility_alert_pct",
            "autonomy_daily_stop_buffer_ratio": "autonomy_daily_stop_buffer_ratio",
            "autonomy_max_drawdown_reduce_only": "autonomy_max_drawdown_reduce_only",
            "autonomy_rolling_3d_drawdown_reduce_only": "autonomy_rolling_3d_drawdown_reduce_only",
            "autonomy_rolling_7d_drawdown_reduce_only": "autonomy_rolling_7d_drawdown_reduce_only",
        }

        autonomy_aliases = {
            "daily_stop_buffer_ratio": "autonomy_daily_stop_buffer_ratio",
            "max_drawdown_reduce_only": "autonomy_max_drawdown_reduce_only",
            "rolling_3d_drawdown_reduce_only": "autonomy_rolling_3d_drawdown_reduce_only",
            "rolling_7d_drawdown_reduce_only": "autonomy_rolling_7d_drawdown_reduce_only",
        }
        # Parse the entire payload before mutating limits. A later invalid field
        # must not leave earlier fields applied, or a NaN count installed after
        # its int conversion raises. Validate aliases even when they overwrite
        # another supplied name so malformed inputs always fail closed.
        updates: Dict[str, float] = {}
        input_mapping = {**mapping, **autonomy_aliases, "max_daily_loss": "max_daily_loss_ratio"}
        for key, attr in input_mapping.items():
            if key not in params or params[key] is None:
                continue
            try:
                value = float(params[key])
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError(f"{key} must be a finite number") from exc
            if not math.isfinite(value):
                raise ValueError(f"{key} must be a finite number")
            updates[attr] = int(value) if attr in {"max_daily_trades", "max_open_positions"} else value

        with self._state_lock:
            for attr, value in updates.items():
                setattr(self, attr, value)
            self.max_position_size = max(0.001, min(self.max_position_size, 1.0))
            self.max_daily_loss_ratio = max(0.001, min(self.max_daily_loss_ratio, 1.0))
            self.max_daily_loss_usd = max(0.0, self.max_daily_loss_usd)
            self.max_daily_trades = max(1, int(self.max_daily_trades))
            self.max_open_positions = max(1, int(self.max_open_positions))
            self.max_leverage = max(1.0, float(self.max_leverage))
            self.balance_volatility_alert_pct = max(0.01, min(float(self.balance_volatility_alert_pct), 1.0))
            self._normalize_autonomy_thresholds()
            self._save_autonomy_threshold_overlay()

        logger.info(f"Risk parameters updated: {params}")


risk_manager = RiskManager()
