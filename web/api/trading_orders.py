from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Request

from web.api.auth import require_request_permissions, require_sensitive_ops_permissions
from web.api import trading as trading_api


router = APIRouter()


@router.post("/order", response_model=trading_api.OrderResponse, dependencies=[Depends(require_sensitive_ops_permissions("manage_orders"))])
async def create_order(request: Request, order: trading_api.OrderRequest):
    account_id = str(order.account_id or "main")
    mode = trading_api.account_manager.get_account_mode(
        account_id,
        default=trading_api.execution_engine.get_trading_mode(),
    )
    if mode == "live" and not bool(order.reduce_only):
        require_request_permissions(request, "approve_live")
    return await trading_api.create_order(order)


@router.get("/orders", dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))])
async def get_orders(
    symbol: Optional[str] = None,
    exchange: Optional[str] = None,
    include_history: bool = True,
    limit: int = 100,
):
    result = await trading_api.get_orders(
        symbol=symbol,
        exchange=exchange,
        include_history=include_history,
        limit=limit,
    )
    if include_history and not trading_api.execution_engine.is_paper_mode() and isinstance(result, dict):
        result = with_live_mirror_orders(result, symbol=symbol, exchange=exchange, limit=limit)
    return result


def _order_time(row: dict) -> float:
    value = row.get("timestamp")
    if isinstance(value, (int, float)):
        return float(value) / (1000.0 if value > 1e11 else 1.0)
    try:
        from datetime import datetime, timezone

        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
    except (TypeError, ValueError):
        return 0.0


def with_live_mirror_orders(result: dict, *, symbol: Optional[str], exchange: Optional[str], limit: int) -> dict:
    """The live mirrors' filled orders (their own sub-accounts) in the live order history, newest first."""
    if exchange and str(exchange).lower() != "binance":
        return result
    try:
        from core.live_mirror.records import orders as mirror_orders

        rows = mirror_orders(limit=max(1, int(limit or 100)))
    except Exception as exc:  # noqa: BLE001 - the engine's orders still stand
        trading_api.logger.warning(f"live mirror orders left out: {exc}")
        return result
    if symbol:
        wanted = str(symbol).upper().replace("_", "/").split(":")[0]
        rows = [r for r in rows if r["symbol"] == wanted]
    if not rows:
        return result
    out = dict(result)
    merged = list(result.get("orders") or []) + rows
    merged.sort(key=_order_time, reverse=True)
    out["orders"] = merged[:max(1, int(limit or 100))]
    out["mirror_orders_count"] = len(rows)
    return out


@router.get("/orders/conditional", dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))])
async def get_conditional_orders():
    return await trading_api.get_conditional_orders()


@router.delete("/orders/conditional/{conditional_id}", dependencies=[Depends(require_sensitive_ops_permissions("manage_orders"))])
async def cancel_conditional_order(conditional_id: str):
    return await trading_api.cancel_conditional_order(conditional_id)


@router.delete("/order/{order_id}", dependencies=[Depends(require_sensitive_ops_permissions("manage_orders"))])
async def cancel_order(
    order_id: str,
    symbol: str,
    exchange: str = "binance",
    account_id: Optional[str] = None,
):
    return await trading_api.cancel_order(order_id=order_id, symbol=symbol, exchange=exchange, account_id=account_id)


@router.delete("/orders", dependencies=[Depends(require_sensitive_ops_permissions("manage_orders"))])
async def cancel_all_orders(
    symbol: Optional[str] = None,
    exchange: str = "binance",
):
    return await trading_api.cancel_all_orders(symbol=symbol, exchange=exchange)
