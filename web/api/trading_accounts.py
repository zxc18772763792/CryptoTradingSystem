from __future__ import annotations

from typing import Any, Dict

from fastapi import APIRouter, Depends, HTTPException, Request

from web.api import trading as trading_api
from web.api.auth import require_request_permissions, require_sensitive_ops_permissions


router = APIRouter()


def _public_account(item: Dict[str, Any]) -> Dict[str, Any]:
    """Explicit output contract: credential metadata is write-only."""
    fields = ("account_id", "name", "exchange", "mode", "parent_account_id",
              "enabled", "created_at", "updated_at")
    public = {key: item[key] for key in fields if key in item}
    metadata = item.get("metadata") or {}
    safe = {key: metadata[key] for key in ("isolated", "sandbox")
            if type(metadata.get(key)) is bool}
    for key in ("default_type", "market_type"):
        if metadata.get(key) in ("spot", "margin", "swap", "future", "delivery"):
            safe[key] = metadata[key]
    public["metadata"] = safe
    return public


def _authorize_live_mutation(request: Request, current: Dict[str, Any], updates=None) -> None:
    modes = (current.get("mode"), (updates or {}).get("mode"))
    if any(str(mode or "").strip().lower() == "live" for mode in modes):
        require_request_permissions(request, "approve_live")


@router.get("/accounts", dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))])
async def list_accounts():
    return {"accounts": [_public_account(item) for item in trading_api.account_manager.list_accounts()]}


@router.post("/accounts", dependencies=[Depends(require_sensitive_ops_permissions("manage_accounts"))])
async def create_account(request: Request, req: trading_api.AccountCreateRequest):
    if str(req.mode or "").strip().lower() == "live":
        require_request_permissions(request, "approve_live")
    try:
        item = trading_api.account_manager.create_account(
            account_id=req.account_id,
            name=req.name,
            exchange=req.exchange,
            mode=req.mode,
            parent_account_id=req.parent_account_id,
            enabled=req.enabled,
            metadata=req.metadata,
        )
        return {"success": True, "account": _public_account(item)}
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.put("/accounts/{account_id}", dependencies=[Depends(require_sensitive_ops_permissions("manage_accounts"))])
async def update_account(request: Request, account_id: str, req: trading_api.AccountUpdateRequest):
    payload = req.model_dump(exclude_none=True)
    if str(payload.get("mode") or "").strip().lower() == "live":
        require_request_permissions(request, "approve_live")
    try:
        item = trading_api.account_manager.update_account(
            account_id, payload,
            authorize=lambda current: _authorize_live_mutation(request, current, payload),
        )
        return {"success": True, "account": _public_account(item)}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.delete("/accounts/{account_id}", dependencies=[Depends(require_sensitive_ops_permissions("manage_accounts"))])
async def delete_account(request: Request, account_id: str):
    try:
        ok = trading_api.account_manager.delete_account(
            account_id, authorize=lambda current: _authorize_live_mutation(request, current),
        )
        if not ok:
            raise HTTPException(status_code=404, detail="Account not found")
        return {"success": True, "account_id": account_id}
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get(
    "/accounts/summary",
    dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))],
)
async def account_summary():
    positions = [p.to_dict() for p in trading_api.position_manager.get_all_positions()]
    if not trading_api.execution_engine.is_paper_mode():
        from core.live_mirror.funding_view import main_position
        market = str(getattr(trading_api.settings, "BINANCE_DEFAULT_TYPE", "spot"))
        positions = [main_position(p, market) for p in positions]
    orders = [trading_api._serialize_order(o) for o in trading_api.order_manager.get_recent_orders(limit=1000)]
    agg: Dict[str, Dict[str, Any]] = {}

    for item in trading_api.account_manager.list_accounts():
        aid = item["account_id"]
        agg[aid] = {
            "account": _public_account(item),
            "positions": 0,
            "position_value": 0.0,
            "unrealized_pnl": 0.0,
            "orders": 0,
        }

    for p in positions:
        aid = p.get("account_id", "main")
        if aid not in agg:
            continue
        agg[aid]["positions"] += 1
        agg[aid]["position_value"] += float(p.get("value") or 0.0)
        agg[aid]["unrealized_pnl"] += float(p.get("unrealized_pnl") or 0.0)
        if "funding_usd" in p:
            agg[aid]["open_funding_usd"] = agg[aid].get("open_funding_usd", 0.) + (p["funding_usd"] or 0.)
            agg[aid]["funding_pending"] = bool(agg[aid].get("funding_pending") or p["funding_pending"])

    for o in orders:
        aid = o.get("account_id", "main")
        if aid in agg:
            agg[aid]["orders"] += 1

    return {"accounts": list(agg.values())}
