"""Paper entry admission and fixed-horizon diagnostics for the autonomous agent."""
from __future__ import annotations

import asyncio
import hashlib
import json
import math
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from core.audit.gate_counterfactuals import iter_gate_counterfactuals, update_gate_counterfactual_outcomes


_BAR = timedelta(minutes=5)
_HORIZON = timedelta(hours=4)
_RETRYABLE = {"missing_closed_5m_bar", "market_data_read_failed", "unverified_candle_timezone"}
_ATTRIBUTION = (
    "agent_decision_id",
    "agent_paper_intent_id",
    "agent_provider",
    "agent_configured_model",
    "agent_model",
    "agent_model_backup",
    "agent_decision_source",
)


def fill_attribution(metadata: dict[str, Any]) -> dict[str, Any]:
    """Copy the decision identifiers and model provenance to the existing fill ledger."""
    if not metadata.get("agent_decision_id"):
        return {}
    return {key: metadata[key] for key in _ATTRIBUTION if key in metadata}


def position_decision_link(position: Any) -> dict[str, str]:
    decision_id = (getattr(position, "metadata", None) or {}).get("agent_decision_id")
    return {"position_agent_decision_id": str(decision_id)} if decision_id else {}


def entry_opportunity_id(
    *, strategy: str, account: str, store: str, symbol: str, timeframe: str, bar_at: datetime,
) -> str:
    # Direction and answering model are responses to the same flat-bar opportunity.
    key = [strategy, account, store, symbol, timeframe, bar_at.astimezone(timezone.utc).isoformat()]
    return hashlib.sha256(json.dumps(key, separators=(",", ":")).encode()).hexdigest()


def reserve_paper_entry(path: Path, intent_id: str, decision_id: str) -> bool:
    """Atomically admit one attempt, including across workers and restarts.

    A reservation precedes dispatch. A crash or ambiguous dispatch retains it,
    so replay of the same bar cannot create another paper order.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(path, timeout=2.0)) as db, db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS entry_intents ("
            "intent_id TEXT PRIMARY KEY, decision_id TEXT NOT NULL, "
            "reserved_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
        )
        result = db.execute(
            "INSERT INTO entry_intents (intent_id, decision_id) VALUES (?, ?) "
            "ON CONFLICT(intent_id) DO NOTHING",
            (intent_id, decision_id),
        )
        return result.rowcount == 1


def replay_terms(
    *, as_of: datetime, intent_id: str | None, store: str, symbol: str, action: str,
    reference_price: Any, round_trip_cost_bps: Any, ineligible_reason: str = "",
) -> dict[str, Any]:
    # First 5m close at or after four hours from this decision's observed price.
    due = as_of + _HORIZON
    close_seconds = math.ceil(due.timestamp() / _BAR.total_seconds()) * _BAR.total_seconds()
    close_at = datetime.fromtimestamp(close_seconds, timezone.utc)
    return {
        "intent_id": intent_id,
        "store": store,
        "symbol": symbol,
        "action": action,
        "reference_price": reference_price,
        "round_trip_cost_bps": round_trip_cost_bps,
        "close_at": close_at.isoformat(),
        "ineligible_reason": ineligible_reason,
    }


def _finite(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


async def _markout(terms: dict[str, Any], close_at: datetime) -> dict[str, Any]:
    from core.data import data_storage

    def unavailable(reason: str) -> dict[str, Any]:
        return {"status": "unavailable", "reason": reason}

    if terms.get("ineligible_reason"):
        return {"status": "ineligible", "reason": terms["ineligible_reason"]}
    if not terms.get("intent_id"):
        return unavailable("missing_decision_bar_or_market")
    entry = _finite(terms.get("reference_price"))
    if entry is None or entry <= 0:
        return unavailable("missing_reference_price")
    cost = _finite(terms.get("round_trip_cost_bps"))
    if cost is None or cost < 0:
        return unavailable("missing_round_trip_cost")

    target_bar = close_at - _BAR
    try:
        frame = await data_storage.load_klines_from_parquet(
            exchange=terms["store"], symbol=terms["symbol"], timeframe="5m",
            start_time=target_bar, end_time=target_bar, quarantine_corrupt=False,
        )
    except Exception:
        return unavailable("market_data_read_failed")
    if frame.empty or "close" not in frame:
        return unavailable("missing_closed_5m_bar")
    if frame.attrs.get("cts_timestamp_status") == "unverified_naive":
        return unavailable("unverified_candle_timezone")
    import pandas as pd

    matches = frame.loc[pd.to_datetime(frame.index, utc=True) == target_bar, "close"]
    exit_price = _finite(matches.iloc[0]) if len(matches) == 1 else None
    if exit_price is None or exit_price <= 0:
        return unavailable("missing_closed_5m_bar")
    direction = 1 if terms["action"] == "buy" else -1
    gross_bps = direction * (exit_price / entry - 1) * 10000
    if not math.isfinite(gross_bps):
        return unavailable("invalid_markout")
    return {
        "status": "marked",
        "kind": "fixed_horizon_markout",
        "reference_price": entry,
        "exit_close_price": exit_price,
        "exit_close_at": close_at.isoformat(),
        "gross_return_bps": gross_bps,
        "round_trip_cost_bps": cost,
        "net_markout_bps": gross_bps - cost,
    }


async def settle_paper_counterfactuals(
    *, path: Path | None = None, now: datetime | None = None, retry_missing: bool = False,
) -> dict[str, Any]:
    """Resolve only captured paper proposals and only from local closed candles."""
    rows = await asyncio.to_thread(_replay_rows, path)
    now = now or datetime.now(timezone.utc)
    primary: dict[str, str] = {}
    outcomes = []
    for trace_id, terms, previous in rows:
        intent_id = terms.get("intent_id")
        # Hard blocks are reported separately and cannot consume a later eligible replay.
        canonical = trace_id
        if intent_id and not terms.get("ineligible_reason"):
            canonical = primary.setdefault(intent_id, trace_id)
        retry = retry_missing and previous.get("reason") in _RETRYABLE
        if previous and not retry:
            continue
        close_at = terms["close_at"]
        if close_at > now:
            continue
        if canonical != trace_id:
            outcome = {"status": "duplicate", "primary_trace_id": canonical}
        else:
            outcome = await _markout(terms, close_at)
        if retry and outcome["status"] == "unavailable":
            continue
        outcomes.append({
            "trace_id": trace_id,
            "later_outcome_ref": f"paper_markout:{outcome['status']}",
            "replace_outcome_ref": "paper_markout:unavailable" if retry else None,
            **outcome,
        })
    if not outcomes:
        return {"updated": 0}
    return await asyncio.to_thread(update_gate_counterfactual_outcomes, outcomes, path=path)


def _replay_rows(path: Path | None) -> list[tuple[str, dict[str, Any], dict[str, Any]]]:
    rows = []
    for row in iter_gate_counterfactuals(path):
        if row.get("subject_type") != "autonomous_agent_decision" or not row.get("trace_id"):
            continue
        summary = row.get("input_summary")
        terms = summary.get("paper_replay") if isinstance(summary, dict) else None
        if not isinstance(terms, dict) or terms.get("action") not in {"buy", "sell"}:
            continue
        try:
            close_at = datetime.fromisoformat(terms.get("close_at", ""))
        except (TypeError, ValueError):
            continue
        if close_at.tzinfo is None:
            continue
        previous = row.get("later_outcome")
        rows.append((row["trace_id"], {**terms, "close_at": close_at}, previous if isinstance(previous, dict) else {}))
    return rows
