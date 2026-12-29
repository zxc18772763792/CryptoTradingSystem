from __future__ import annotations

import asyncio
import time
from typing import Optional

from fastapi import APIRouter, Depends

from web.api.auth import require_sensitive_ops_permissions
from web.api import trading as trading_api


router = APIRouter()

# A short-lived, read-only subscription list. Never displace a strategy's tickers
# or do ledger I/O inside the high-frequency market feed callback.
_mark_symbols: list[str] = []
_mark_until = 0.0


# Strategy and account tabs may be open in different windows. One refresh must not erase another's symbols.
_strategy_marks: dict[str, tuple[float, list[str]]] = {}


def mark_symbols() -> list[str]:
    now = time.monotonic()
    symbols = dict.fromkeys(_mark_symbols if now < _mark_until else [])
    for until, pairs in _strategy_marks.values():
        if now < until:
            symbols.update(dict.fromkeys(pairs))
    return list(symbols)[:100]


def _mark_pairs(rows) -> list[str]:
    symbols = {}
    for row in rows:
        if str(row.get("exchange") or "").lower() != "binance":
            continue
        symbol = str(row.get("symbol") or "").upper().split(":")[0].replace("/", "").replace("_", "")
        if symbol.endswith("USDT") and len(symbol) > 4 and symbol.isalnum():
            symbols[f"{symbol[:-4]}/USDT"] = None
    return list(symbols)[:100]


def _watch_positions(rows) -> None:
    global _mark_symbols, _mark_until
    _mark_symbols, _mark_until = _mark_pairs(rows), time.monotonic() + 75


def watch_strategy_marks(source: str, rows) -> None:
    _strategy_marks[source] = (time.monotonic() + 75, _mark_pairs(rows))


@router.get("/positions", dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))])
async def get_positions(mode: Optional[str] = None, preview: bool = False):
    if preview:
        result = await trading_api.get_positions(mode=mode, preview=True)
    else:
        result = await trading_api.get_positions(mode=mode)
    target = str((result.get("mode") if isinstance(result, dict) else None)
                 or mode or trading_api.execution_engine.get_trading_mode() or "").strip().lower()
    if target == "live" and isinstance(result, dict):
        from core.live_mirror.funding_view import main_position

        raw = result.get("positions") or []
        market = str(getattr(trading_api.settings, "BINANCE_DEFAULT_TYPE", "spot"))
        rows = [main_position(r, market) for r in raw]
        if any("price_pnl_usd" in r for r in rows):
            stats = dict(result.get("stats") or {})
            values = [float(r.get("unrealized_pnl") or 0) for r in rows]
            stats.update(total_unrealized_pnl=sum(values), winning_positions=sum(v > 0 for v in values),
                         losing_positions=sum(v < 0 for v in values))
            result = dict(result, positions=rows, stats=stats)
        result = await asyncio.to_thread(with_live_mirror_positions, result)
        _watch_positions(result.get("positions") or [])
    return result


def with_live_mirror_positions(result: dict) -> dict:
    """The live mirrors' open legs (their own sub-accounts, run by the ledger daemon) beside the engine's positions."""
    try:
        from core.live_mirror.records import positions as mirror_positions

        rows = mirror_positions()
    except Exception as exc:  # noqa: BLE001 - the engine's positions still stand
        trading_api.logger.warning(f"live mirror positions left out: {exc}")
        return result
    if not rows:
        return result
    out = dict(result)
    out["positions"] = list(result.get("positions") or []) + rows
    stats = dict(result.get("stats") or {})
    stats["position_count"] = int(stats.get("position_count") or 0) + len(rows)
    stats["total_value"] = float(stats.get("total_value") or 0) + sum(float(r["value"]) for r in rows)
    stats["total_unrealized_pnl"] = float(stats.get("total_unrealized_pnl") or 0) + sum(float(r["unrealized_pnl"]) for r in rows)
    stats["long_positions"] = int(stats.get("long_positions") or 0) + sum(r["side"] == "long" for r in rows)
    stats["short_positions"] = int(stats.get("short_positions") or 0) + sum(r["side"] == "short" for r in rows)
    stats["winning_positions"] = int(stats.get("winning_positions") or 0) + sum(float(r["unrealized_pnl"]) > 0 for r in rows)
    stats["losing_positions"] = int(stats.get("losing_positions") or 0) + sum(float(r["unrealized_pnl"]) < 0 for r in rows)
    out["stats"] = stats
    out["mirror_positions_count"] = len(rows)
    return out


@router.post("/positions/close", dependencies=[Depends(require_sensitive_ops_permissions("close_positions"))])
async def close_position(req: trading_api.PositionCloseRequest):
    return await trading_api.close_position(req)
