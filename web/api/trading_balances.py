from __future__ import annotations

import asyncio
import copy
import re
import time
from typing import Any, Dict, List, Optional

from fastapi import APIRouter, Depends

from core.utils.asset_valuation import build_currency_usd_quotes
from web.api import trading as trading_api
from web.api.auth import require_sensitive_ops_permissions


router = APIRouter()


@router.get("/balances/attribution", dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))])
async def get_balance_attribution():
    if not trading_api.execution_engine.is_paper_mode():
        try:
            from core.live_mirror.records import attribution as mirror_attribution

            rows = await asyncio.to_thread(mirror_attribution)
        except Exception as exc:  # noqa: BLE001
            trading_api.logger.warning(f"live mirror attribution unavailable: {exc}")
            rows = []
        attributed = sum(r["net_pnl"] for r in rows) if all(r["net_pnl"] is not None for r in rows) else None
        return {"mode": "live", "strategies": rows, "attributed_pnl": attributed,
                "scope_note": ("镜像成交账本核算。未平仓按标记价估值，计入已核对的资金费与入场费。下期预估不计入盈亏。"
                               "这不是子账户权益变化；权益还包含转入转出及非镜像交易。")}
    from core.trading.equity_attribution import build_paper_equity_attribution
    engine = trading_api.execution_engine
    equity = await engine.get_account_equity_snapshot()
    return build_paper_equity_attribution(
        equity=equity,
        initial_equity=trading_api.settings.PAPER_INITIAL_EQUITY,
        closed_positions=trading_api.position_manager.get_closed_positions(scope="paper"),
        open_positions=trading_api.position_manager.get_all_positions(scope="paper"),
        fee_rows=list(engine._paper_fee_ledger.values()),
        total_fees=engine._paper_total_fees_usd,
    )


_BALANCE_RESPONSE_CACHE_TTL_SEC = 10.0
_BALANCE_RESPONSE_STALE_TTL_SEC = 180.0
_BALANCE_RESPONSE_TIMEOUT_SEC = 5.0
_BALANCE_NOTIFICATION_TIMEOUT_SEC = 2.0
_BALANCE_RESPONSE_CACHE: Dict[str, Dict[str, Any]] = {}
_BALANCE_RESPONSE_TASKS: Dict[str, asyncio.Task] = {}
_MIRROR_ACCOUNTS_TIMEOUT_SEC = 8.0
_EMPTY_MIRROR_ACCOUNTS: Dict[str, Any] = {"accounts": [], "total_usd": 0.0, "unrealized_usd": 0.0, "position_count": 0}


def invalidate_account_snapshot(mode: str, exchange: str) -> None:
    # Keep the previous balance for a marked stale fallback, never a fresh cache hit.
    cached = _BALANCE_RESPONSE_CACHE.get(mode)
    if cached:
        cached["invalidated"] = True
    if mode == "live":
        wallet = trading_api._BALANCE_SNAPSHOT_CACHE.get(exchange)
        if wallet:
            wallet["invalidated"] = True
        trading_api._LIVE_POSITION_SNAPSHOT_CACHE["ts"] = 0.0
        trading_api._LIVE_POSITION_DETAILS_CACHE["ts"] = 0.0


async def _collect_mirror_accounts() -> Dict[str, Any]:
    """The live mirrors' Binance sub-accounts (read-only). A slow read keeps running in its thread and fills the cache;
    this call then answers from the cache so the balance payload is not held up."""
    from core.live_mirror import accounts as mirror_accounts

    try:
        return await asyncio.wait_for(
            asyncio.to_thread(mirror_accounts.snapshot), timeout=_MIRROR_ACCOUNTS_TIMEOUT_SEC
        )
    except Exception as exc:  # noqa: BLE001 - the main account still renders
        trading_api.logger.warning(f"live mirror sub-account snapshot slow or failed: {type(exc).__name__}")
    try:
        return await asyncio.to_thread(mirror_accounts.snapshot, network=False)
    except Exception:  # noqa: BLE001
        return dict(_EMPTY_MIRROR_ACCOUNTS)


def _mirror_account_entries(snapshot: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """Sub-accounts as rows of the balance payload's ``exchanges`` map (``sub_account`` marks them)."""
    entries: Dict[str, Dict[str, Any]] = {}
    for account in (snapshot or {}).get("accounts") or []:
        key = f"binance_sub{int(account.get('index') or 0)}"
        mirrors = [m.get("name") for m in account.get("mirrors") or [] if m.get("name")]
        live = [m.get("name") for m in account.get("mirrors") or [] if m.get("mode") == "live" and m.get("enabled")]
        entry: Dict[str, Any] = {
            "connected": bool(account.get("connected")),
            "sub_account": True,
            "label": str(account.get("label") or key),
            "account_key": account.get("key"),
            "mirrors": mirrors,
            "live_mirrors": live,
            "balances": [],
            "total_usd": 0.0,
            "from_cache": bool(account.get("from_cache")),
            "cache_age_sec": account.get("cache_age_sec", 0),
        }
        if account.get("error") == "no_keys":
            entry["note"] = "未配密钥"
        elif account.get("error"):
            entry["error"] = str(account["error"])
        if account.get("warning"):
            entry["warning"] = str(account["warning"])
        if entry["connected"] and "equity_usd" in account:
            balances = [dict(row) for row in account.get("assets") or []]
            entry.update(
                balances=balances,
                total_usd=round(trading_api._safe_float(account.get("equity_usd"), default=0.0), 2),
                wallet_usdt=round(trading_api._safe_float(account.get("wallet_usdt"), default=0.0), 4),
                unrealized_usd=round(trading_api._safe_float(account.get("unrealized_usd"), default=0.0), 4),
                available_usdt=round(trading_api._safe_float(account.get("available_usdt"), default=0.0), 4),
                positions=list(account.get("positions") or []),
                position_count=len(account.get("positions") or []),
                wallet_components={"futures": round(trading_api._safe_float(account.get("equity_usd"), default=0.0), 2)},
                valuation_coverage={
                    "priced_assets": sum(1 for row in balances if float(row.get("usd_value") or 0) > 0),
                    "unpriced_assets": sum(1 for row in balances if float(row.get("usd_value") or 0) <= 0),
                },
            )
        entries[key] = entry
    return entries


def _allocate_usdt_contract_margin(
    distribution: Dict[str, float],
    balances: List[Dict[str, Any]],
    positions: List[Dict[str, Any]],
    wallet_usdt: float,
) -> None:
    """Relabel an account's already-counted futures USDT, never add position notional."""
    collateral = 0.0
    for row in balances:
        if row.get("currency") != "USDT" or row.get("wallet_source") != "futures":
            continue
        available_to_split = max(0.0, trading_api._safe_float(row.get("usd_value")))
        if row.get("position_initial_margin") is not None:
            # Account V3 reports the USDT margin occupied by positions separately from open orders.
            occupied = max(0.0, trading_api._safe_float(row["position_initial_margin"]))
            available_to_split = min(available_to_split, occupied)
        collateral += available_to_split
    cap = min(wallet_usdt, collateral)
    if cap <= 0:
        return

    margins: Dict[str, float] = {}
    for pos in positions:
        symbol = str(pos.get("symbol") or "").strip().upper()
        contract = re.fullmatch(r"([^/\s:_-]+)/?USDT(?::USDT)?(?:[_-]([0-9]{6}))?", symbol)
        side = {"long": "多", "short": "空"}.get(pos.get("side"))
        margin = trading_api._safe_float(pos.get("position_initial_margin"))
        if not contract or not side or margin <= 0:
            continue
        base, delivery = contract.groups()
        name = f"{base} {delivery}" if delivery else base
        label = f"{name} {side}(合约)"
        margins[label] = margins.get(label, 0.0) + margin
    total_margin = sum(margins.values())
    if total_margin <= 0:
        return

    # If available equity is below the reported initial margin (e.g. floating loss),
    # shrink this account's slices proportionally rather than touching other wallets.
    allocated = min(total_margin, cap)
    for label, margin in margins.items():
        distribution[label] = distribution.get(label, 0.0) + allocated * (margin / total_margin)
    distribution["USDT"] -= allocated


def _live_mark_basis(snapshot, entries):
    """Only revalue complete exchange snapshots; never mix in local or netted mirror legs."""
    main = (snapshot.get("by_exchange") or {}).get("binance") or {}
    rows = list(main.get("mark_basis") or [])
    for entry in entries.values():
        if entry.get("error") == "no_keys" and not entry.get("live_mirrors"):
            continue
        if entry.get("error") or entry.get("warning"):
            return []
        for position in entry.get("positions") or []:
            qty = abs(trading_api._safe_float(position.get("amount")))
            notional = abs(trading_api._safe_float(position.get("notional")))
            if not qty or not notional:
                return []
            rows.append({"exchange": "binance", "symbol": position.get("symbol"), "side": position.get("side"),
                         "quantity": qty, "current_price": notional / qty, "unrealized_pnl": position.get("unrealized_pnl")})
    return rows if len(rows) == snapshot.get("position_count") else []


def _with_mirror_positions(snapshot: Dict[str, Any], entries: Dict[str, Dict[str, Any]]) -> Dict[str, Any]:
    """The engine's live position snapshot plus the sub-accounts' positions, counted as external (the mirrors own
    them, not the engine's strategies). Returns a copy; the cached snapshot is left alone."""
    out = copy.deepcopy(snapshot or {})
    count = 0
    unrealized = 0.0
    by_exchange = dict(out.get("by_exchange") or {})
    for key, entry in entries.items():
        positions = entry.get("positions") or []
        if not positions:
            continue
        pnl = sum(trading_api._safe_float(p.get("unrealized_pnl"), default=0.0) for p in positions)
        by_exchange[key] = {"position_count": len(positions), "unrealized_pnl_usd": round(pnl, 4), "sub_account": True}
        count += len(positions)
        unrealized += pnl
    if count:
        for field, value in (("position_count", count), ("external_position_count", count)):
            out[field] = int(out.get(field) or 0) + value
        for field in ("unrealized_pnl_usd", "external_unrealized_pnl_usd"):
            out[field] = trading_api._safe_float(out.get(field), default=0.0) + unrealized
        out["by_exchange"] = by_exchange
    return out


def _clone_balance_payload(
    mode_name: str, *, max_age_sec: float, stale_note: Optional[str] = None
) -> Optional[Dict[str, Any]]:
    cached = _BALANCE_RESPONSE_CACHE.get(str(mode_name or "").strip().lower())
    if not cached or (cached.get("invalidated") and not stale_note):
        return None
    age_sec = max(0.0, time.time() - float(cached.get("ts") or 0.0))
    if age_sec > max(0.0, float(max_age_sec or 0.0)):
        return None
    payload = copy.deepcopy(cached.get("payload") or {})
    payload["from_cache"] = True
    payload["cache_age_sec"] = round(age_sec, 2)
    if stale_note:
        payload["stale"] = True
        payload["warning"] = stale_note
    return payload


def _minimal_balance_payload(mode_name: str, note: str) -> Dict[str, Any]:
    resolved_mode = (
        str(
            mode_name
            or ("paper" if trading_api.execution_engine.is_paper_mode() else "live")
        )
        .strip()
        .lower()
    )
    is_paper_mode = resolved_mode == "paper"
    risk_report = trading_api.risk_manager.get_risk_report(scope=resolved_mode)
    exchanges = {}
    for exchange_name in ["gate", "binance", "okx"]:
        connector = trading_api.exchange_manager.get_exchange(exchange_name)
        exchanges[exchange_name] = {
            "connected": bool(getattr(connector, "is_connected", False)),
            "balances": [],
            "total_usd": 0.0,
            "error": note,
            "from_cache": False,
        }
    return {
        "exchanges": exchanges,
        "distribution": [],
        "total_usd_estimate": 0.0,
        "market_total_usd_estimate": 0.0,
        "binance_total_usd_estimate": 0.0,
        "paper_equity_estimate": 0.0 if is_paper_mode else None,
        "real_account_usd_estimate": 0.0,
        "virtual_account_usd_estimate": 0.0 if is_paper_mode else None,
        "active_account_type": "paper" if is_paper_mode else "live",
        "active_account_usd_estimate": 0.0,
        "inactive_account_usd_estimate": None,
        "paper_account": None,
        "risk_equity_input": 0.0,
        "live_day_start_equity": None,
        "live_daily_total_pnl_usd": None,
        "live_unrealized_pnl_usd": 0.0,
        "live_position_count": len(
            trading_api.position_manager.get_all_positions(scope=resolved_mode)
        )
        if is_paper_mode
        else 0,
        "unpriced_assets": 0,
        "connected_exchanges": trading_api.exchange_manager.get_connected_exchanges(),
        "mode": resolved_mode,
        "risk_report": risk_report,
        "risk": {
            "trading_halted": risk_report.get("trading_halted", False),
            "risk_level": risk_report.get("risk_level", "low"),
        },
        "notifications": {"triggered_count": 0},
        "warning": note,
        "stale": True,
        "from_cache": False,
    }


def _balance_response_fallback(mode_name: str, note: str) -> Dict[str, Any]:
    stale_payload = _clone_balance_payload(
        mode_name,
        max_age_sec=_BALANCE_RESPONSE_STALE_TTL_SEC,
        stale_note=note,
    )
    if stale_payload is not None:
        return stale_payload
    return _minimal_balance_payload(mode_name, note)


def _notification_total_usd_from_balance_payload(payload: Dict[str, Any]) -> float:
    safe_payload = payload if isinstance(payload, dict) else {}
    return float(
        safe_payload.get("active_account_usd_estimate")
        or safe_payload.get("total_usd_estimate")
        or 0.0
    )


def _risk_equity_stale_vs_baseline(
    prev_equity: float,
    day_start_baseline: float,
    *,
    baseline_source: str,
    live_unrealized_abs: float,
) -> bool:
    """Whether the risk manager's last live equity contradicts today's start.

    True when the balance guard in ``_build_all_balances_payload`` would refuse
    today's own start-of-day value measured against ``prev_equity`` (a drop
    below 60% of it, or a move of 55% or more) and open positions do not
    explain the gap: then ``prev_equity`` is the stale number, not the new
    reading. The thresholds are the guard's own. The baseline must come from
    an earlier reading ("snapshot" or "stored", see
    ``trading._resolve_live_equity_baseline``); one reset to the current
    reading would make a partial balance read look like the truth.
    """
    prev = float(prev_equity or 0.0)
    baseline = float(day_start_baseline or 0.0)
    if prev <= 0 or baseline <= 0 or baseline_source not in {"snapshot", "stored"}:
        return False
    gap = baseline - prev
    if float(live_unrealized_abs or 0.0) >= abs(gap) * 0.45:
        return False
    return baseline < prev * 0.6 or abs(gap) / prev >= 0.55


async def _latest_account_equity_from_history(mode_name: str) -> float:
    try:
        rows = await trading_api.account_snapshot_manager.get_history(
            hours=168,
            exchange="all",
            limit=1,
            mode=str(mode_name or "").strip().lower() or None,
        )
    except Exception:
        return 0.0
    if not rows:
        return 0.0
    try:
        return float((rows[-1] or {}).get("total_usd") or 0.0)
    except Exception:
        return 0.0


def _apply_display_equity_fallback(
    payload: Dict[str, Any],
    *,
    equity: float,
    source: str,
) -> None:
    if not isinstance(payload, dict):
        return
    numeric = float(equity or 0.0)
    if numeric <= 0:
        return
    for key in (
        "total_usd_estimate",
        "active_account_usd_estimate",
        "risk_equity_input",
    ):
        payload[key] = round(numeric, 2)
    if str(payload.get("active_account_type") or payload.get("mode") or "") == "live":
        payload["real_account_usd_estimate"] = round(numeric, 2)
    payload["display_equity_fallback_source"] = source
    risk_report = payload.get("risk_report")
    if isinstance(risk_report, dict):
        equity_payload = dict(risk_report.get("equity") or {})
        if float(equity_payload.get("current") or 0.0) <= 0:
            equity_payload["current"] = round(numeric, 4)
            equity_payload["current_source"] = source
            risk_report["equity"] = equity_payload


def _with_live_display_equity(
    risk_report: Dict[str, Any],
    *,
    display_total_usd: float,
    risk_equity_input: float,
) -> Dict[str, Any]:
    """Keep live dashboard display equity aligned with the live wallet snapshot.

    The risk manager may deliberately keep its internal equity at the previous
    value when a partial exchange fetch fails, to avoid false circuit-breaker
    trips. The dashboard should still show the live account value returned by
    the balance snapshot instead of leaking an older paper equity value.
    """
    out = copy.deepcopy(risk_report or {})
    equity = dict(out.get("equity") or {})
    display_current = trading_api._safe_float(display_total_usd, default=0.0)
    guarded_current = trading_api._safe_float(equity.get("current"), default=0.0)
    guarded_input = trading_api._safe_float(risk_equity_input, default=0.0)
    if display_current > 0:
        if guarded_current > 0 and abs(guarded_current - display_current) > 1e-6:
            equity["risk_current"] = round(guarded_current, 4)
        if guarded_input > 0 and abs(guarded_input - display_current) > 1e-6:
            equity["risk_equity_input"] = round(guarded_input, 4)
        equity["current"] = round(display_current, 4)
        equity["current_source"] = "live_balance_snapshot"
    out["equity"] = equity
    out["display_account_type"] = "live"
    return out


async def _build_notification_context_from_balance_payload(
    payload: Dict[str, Any]
) -> Dict[str, Any]:
    safe_payload = payload if isinstance(payload, dict) else {}
    return {
        "total_usd": _notification_total_usd_from_balance_payload(safe_payload),
        "prices": await trading_api._load_rule_prices(),
        "risk_report": safe_payload.get("risk_report")
        or trading_api.risk_manager.get_risk_report(),
        "position_count": trading_api.position_manager.get_position_count(),
        "connected_exchanges": safe_payload.get("connected_exchanges")
        or trading_api.exchange_manager.get_connected_exchanges(),
        "strategy_summary": trading_api.strategy_manager.get_dashboard_summary(
            signal_limit=10
        ),
    }


async def _evaluate_notifications_for_balance_payload(
    payload: Dict[str, Any]
) -> Dict[str, Any]:
    from web.api.altcoin import build_altcoin_notification_context

    safe_payload = payload if isinstance(payload, dict) else {}
    notification_rules = await trading_api.notification_manager.list_rules()
    altcoin_context = await build_altcoin_notification_context(notification_rules)
    context = await _build_notification_context_from_balance_payload(safe_payload)
    context["altcoin"] = altcoin_context
    rule_eval = await trading_api.notification_manager.evaluate_rules(context)
    safe_payload["notifications"] = {
        **dict(safe_payload.get("notifications") or {}),
        "triggered_count": int(rule_eval.get("triggered_count", 0) or 0),
    }
    return rule_eval


async def _evaluate_notifications_for_balance_payload_budgeted(
    payload: Dict[str, Any],
    *,
    timeout_sec: float = _BALANCE_NOTIFICATION_TIMEOUT_SEC,
) -> Dict[str, Any]:
    try:
        return await asyncio.wait_for(
            _evaluate_notifications_for_balance_payload(payload),
            timeout=max(0.1, float(timeout_sec or _BALANCE_NOTIFICATION_TIMEOUT_SEC)),
        )
    except asyncio.TimeoutError:
        existing = dict(payload.get("notifications") or {})
        existing.setdefault("eval_deferred", True)
        existing.setdefault("eval_deferred_reason", "notification_eval_timeout")
        payload["notifications"] = existing
    except Exception:
        pass
    return dict(payload.get("notifications") or {})


def _store_balance_response(mode_name: str, payload: Dict[str, Any]) -> None:
    if not isinstance(payload, dict):
        return
    key = str(mode_name or "").strip().lower()
    if not key:
        return
    _BALANCE_RESPONSE_CACHE[key] = {
        "ts": time.time(),
        "payload": copy.deepcopy(payload),
    }


def _mark_notification_eval_deferred(payload: Dict[str, Any], reason: str) -> None:
    if not isinstance(payload, dict):
        return
    existing = dict(payload.get("notifications") or {})
    existing.setdefault("eval_deferred", True)
    existing.setdefault("eval_deferred_reason", reason)
    payload["notifications"] = existing


def _consume_balance_response_task(mode_name: str, task: asyncio.Task) -> None:
    try:
        payload = task.result()
    except asyncio.CancelledError:
        return
    except Exception as exc:
        trading_api.logger.warning(f"balance response refresh task failed: {exc}")
        return
    finally:
        if _BALANCE_RESPONSE_TASKS.get(mode_name) is task:
            _BALANCE_RESPONSE_TASKS.pop(mode_name, None)
    _store_balance_response(mode_name, payload)


def _ensure_balance_response_task(mode_name: str) -> asyncio.Task:
    key = str(mode_name or "").strip().lower()
    existing = _BALANCE_RESPONSE_TASKS.get(key)
    if existing and not existing.done():
        return existing
    task = asyncio.create_task(_build_all_balances_payload())
    _BALANCE_RESPONSE_TASKS[key] = task
    task.add_done_callback(
        lambda done_task, task_mode=key: _consume_balance_response_task(
            task_mode, done_task
        )
    )
    return task


async def _balance_response_fallback_with_notifications(
    mode_name: str, note: str
) -> Dict[str, Any]:
    payload = _balance_response_fallback(mode_name, note)
    if (
        str(mode_name or "").strip().lower() == "live"
        and float(payload.get("active_account_usd_estimate") or 0.0) <= 0
    ):
        latest_equity = await _latest_account_equity_from_history(mode_name)
        _apply_display_equity_fallback(
            payload,
            equity=latest_equity,
            source="account_snapshot_cache",
        )
    # Notification eval can fan out into altcoin scans + cross-exchange ticker
    # fetches when rules are configured. The outer endpoint already took the
    # 5s `_BALANCE_RESPONSE_TIMEOUT_SEC` hit before deciding to enter
    # fallback — we must NOT let the notification chain re-do slow work that
    # would push the total response time past the client's 18-25s budget.
    # Cap at 2s; if it doesn't finish, return the stale payload anyway and
    # let the next /balances request (which will likely hit the warm cache)
    # re-evaluate notifications.
    _mark_notification_eval_deferred(payload, "balance_response_fast_path")
    return payload


@router.get("/balance", dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))])
async def get_balance(exchange: str = "gate"):
    connector = trading_api.exchange_manager.get_exchange(exchange)
    if not connector:
        return {
            "exchange": exchange,
            "balances": [],
            "error": "Exchange not connected",
        }

    try:
        balances = await connector.get_balance()
        return {
            "exchange": exchange,
            "balances": [
                {
                    "currency": b.currency,
                    "free": b.free,
                    "used": b.used,
                    "total": b.total,
                }
                for b in balances
            ],
        }
    except Exception as e:
        return {
            "exchange": exchange,
            "balances": [],
            "error": str(e),
        }


async def _build_all_balances_payload():
    snapshot_ms = int(time.time() * 1000)
    results: Dict[str, Dict[str, Any]] = {}
    total_usd = 0.0
    distribution_map: Dict[str, float] = {}
    exchange_total_map: Dict[str, float] = {}
    total_unpriced_assets = 0
    mode_name = trading_api.execution_engine.get_trading_mode()
    is_paper_mode = trading_api.execution_engine.is_paper_mode()
    risk_scope = trading_api.risk_manager.get_account_scope()
    paper_account: Optional[Dict[str, Any]] = None

    async def _collect_exchange(exchange_name: str):
        now_ts = time.time()
        cached = trading_api._BALANCE_SNAPSHOT_CACHE.get(exchange_name)
        if (
            cached and not cached.get("invalidated")
            and (now_ts - float(cached.get("ts", 0.0)))
            <= trading_api._BALANCE_SNAPSHOT_FAST_AGE_SEC
        ):
            age = max(0.0, now_ts - float(cached.get("ts", 0.0)))
            cached_result = dict(cached.get("result") or {})
            cached_result["from_cache"] = True
            cached_result["cache_age_sec"] = round(age, 2)
            return (
                exchange_name,
                cached_result,
                float(cached.get("total_usd", 0.0) or 0.0),
                dict(cached.get("distribution") or {}),
            )

        if exchange_name == "binance" and not is_paper_mode:
            try:
                fast_snapshot = await trading_api.asyncio.wait_for(
                    trading_api._fetch_binance_live_wallet_snapshot_fast(),
                    timeout=max(trading_api._BALANCE_FETCH_TIMEOUT_SEC, 10.5),
                )
                exchange_result = {
                    "connected": True,
                    "balances": list(fast_snapshot.get("balances") or []),
                    "total_usd": round(
                        trading_api._safe_float(
                            fast_snapshot.get("total_usd"), default=0.0
                        ),
                        2,
                    ),
                    "valuation_coverage": dict(
                        fast_snapshot.get("valuation_coverage") or {}
                    ),
                    "from_cache": False,
                    "fallback_used": True,
                    "wallet_components": dict(fast_snapshot.get("components") or {}),
                }
                warnings = [
                    str(x)
                    for x in (fast_snapshot.get("warnings") or [])
                    if str(x).strip()
                ]
                if warnings:
                    exchange_result["warning"] = " | ".join(warnings[:3])
                local_distribution = dict(fast_snapshot.get("distribution") or {})
                exchange_total_usd = float(fast_snapshot.get("total_usd") or 0.0)
                trading_api._BALANCE_SNAPSHOT_CACHE[exchange_name] = {
                    "ts": time.time(),
                    "result": {
                        "connected": exchange_result["connected"],
                        "balances": exchange_result["balances"],
                        "total_usd": exchange_result["total_usd"],
                        "wallet_components": exchange_result.get("wallet_components"),
                    },
                    "total_usd": exchange_total_usd,
                    "distribution": dict(local_distribution),
                }
                return (
                    exchange_name,
                    exchange_result,
                    exchange_total_usd,
                    local_distribution,
                )
            except Exception as fast_err:
                trading_api.logger.warning(
                    f"[binance] live fast wallet snapshot failed: {fast_err}"
                )
                if (
                    cached
                    and (time.time() - float(cached.get("ts", 0.0)))
                    <= trading_api._BALANCE_SNAPSHOT_CACHE_TTL_SEC
                ):
                    age = max(0.0, time.time() - float(cached.get("ts", 0.0)))
                    cached_result = dict(cached.get("result") or {})
                    cached_result["from_cache"] = True
                    cached_result["cache_age_sec"] = round(age, 2)
                    cached_result["warning"] = str(fast_err)
                    return (
                        exchange_name,
                        cached_result,
                        float(cached.get("total_usd", 0.0) or 0.0),
                        dict(cached.get("distribution") or {}),
                    )

        connector = trading_api.exchange_manager.get_exchange(exchange_name)
        if not connector:
            return (
                exchange_name,
                {
                    "connected": False,
                    "balances": [],
                    "total_usd": 0,
                    "from_cache": False,
                },
                0.0,
                {},
            )

        try:
            balances = await trading_api.asyncio.wait_for(
                connector.get_balance(),
                timeout=trading_api._BALANCE_FETCH_TIMEOUT_SEC,
            )
            exchange_balances: List[Dict[str, Any]] = []
            exchange_total_usd = 0.0
            local_distribution: Dict[str, float] = {}

            quote_map: Dict[str, float] = {}
            price_candidates: List[str] = []
            last_unit_usd: Dict[str, float] = {}
            if cached:
                for row in (cached.get("result") or {}).get("balances", []):
                    if not isinstance(row, dict):
                        continue
                    currency = str(row.get("currency") or "").upper()
                    total_prev = float(row.get("total") or 0.0)
                    usd_prev = float(row.get("usd_value") or 0.0)
                    if currency and total_prev > 0 and usd_prev > 0:
                        last_unit_usd[currency] = usd_prev / total_prev
            for b in balances:
                ccy = str(b.currency or "").upper()
                total = float(b.total or 0.0)
                if total <= 0:
                    continue
                if ccy in trading_api.STABLE_COINS:
                    continue
                if ccy not in price_candidates:
                    price_candidates.append(ccy)

            if price_candidates:
                quote_map = await build_currency_usd_quotes(
                    connector=connector,
                    currencies=price_candidates,
                    timeout_sec=trading_api._TICKER_FETCH_TIMEOUT_SEC,
                    max_parallel=2,
                )

            priced_assets = 0
            unpriced_assets = 0
            for b in balances:
                currency = str(b.currency or "").upper()
                total = float(b.total or 0.0)
                unit_usd = (
                    1.0
                    if currency in trading_api.STABLE_COINS
                    else float(quote_map.get(currency, 0.0) or 0.0)
                )
                valuation_source = (
                    "live"
                    if unit_usd > 0 and currency not in trading_api.STABLE_COINS
                    else "stable"
                )
                if unit_usd <= 0 and currency not in trading_api.STABLE_COINS:
                    fallback_unit = float(last_unit_usd.get(currency, 0.0) or 0.0)
                    if fallback_unit > 0:
                        unit_usd = fallback_unit
                        valuation_source = "cache"
                usd_value = (
                    float(total) * float(unit_usd)
                    if total > 0 and unit_usd > 0
                    else 0.0
                )
                if total > 0:
                    if usd_value > 0:
                        priced_assets += 1
                    else:
                        unpriced_assets += 1
                exchange_total_usd += usd_value
                local_distribution[currency] = (
                    local_distribution.get(currency, 0.0) + usd_value
                )
                exchange_balances.append(
                    {
                        "currency": currency,
                        "free": float(b.free or 0.0),
                        "used": float(b.used or 0.0),
                        "total": total,
                        "usd_value": round(usd_value, 4),
                        "unit_usd": round(float(unit_usd), 8) if unit_usd > 0 else 0.0,
                        "valuation_source": valuation_source,
                    }
                )

            exchange_balances.sort(key=lambda item: item["usd_value"], reverse=True)
            exchange_result = {
                "connected": True,
                "balances": exchange_balances,
                "total_usd": round(exchange_total_usd, 2),
                "valuation_coverage": {
                    "priced_assets": priced_assets,
                    "unpriced_assets": unpriced_assets,
                },
                "from_cache": False,
            }
            trading_api._BALANCE_SNAPSHOT_CACHE[exchange_name] = {
                "ts": time.time(),
                "result": {
                    "connected": exchange_result["connected"],
                    "balances": exchange_result["balances"],
                    "total_usd": exchange_result["total_usd"],
                },
                "total_usd": exchange_total_usd,
                "distribution": dict(local_distribution),
            }
            return (
                exchange_name,
                exchange_result,
                exchange_total_usd,
                local_distribution,
            )
        except Exception as e:
            cached = trading_api._BALANCE_SNAPSHOT_CACHE.get(exchange_name)
            if (
                cached
                and (time.time() - float(cached.get("ts", 0.0)))
                <= trading_api._BALANCE_SNAPSHOT_CACHE_TTL_SEC
            ):
                err_msg = (
                    f"balance request timeout after {trading_api._BALANCE_FETCH_TIMEOUT_SEC:.0f}s"
                    if isinstance(e, trading_api.asyncio.TimeoutError)
                    else str(e)
                )
                age = max(0.0, time.time() - float(cached.get("ts", 0.0)))
                cached_result = dict(cached.get("result") or {})
                cached_result["from_cache"] = True
                cached_result["cache_age_sec"] = round(age, 2)
                cached_result["warning"] = err_msg
                return (
                    exchange_name,
                    cached_result,
                    float(cached.get("total_usd", 0.0) or 0.0),
                    dict(cached.get("distribution") or {}),
                )

            if exchange_name == "binance":
                try:
                    trading_api.logger.warning(
                        f"[binance] primary balance fetch failed, trying readonly fallback: {e}"
                    )
                    balances = await trading_api.asyncio.wait_for(
                        trading_api._fetch_binance_balances_via_fallback(),
                        timeout=min(
                            max(trading_api._BALANCE_FETCH_TIMEOUT_SEC * 0.5, 5.0), 8.0
                        ),
                    )
                    if balances:
                        exchange_balances: List[Dict[str, Any]] = []
                        exchange_total_usd = 0.0
                        local_distribution: Dict[str, float] = {}
                        quote_map: Dict[str, float] = {}
                        price_candidates: List[str] = []
                        for b in balances:
                            ccy = str(getattr(b, "currency", "") or "").upper()
                            total = float(getattr(b, "total", 0.0) or 0.0)
                            if (
                                total > 0
                                and ccy not in trading_api.STABLE_COINS
                                and ccy not in price_candidates
                            ):
                                price_candidates.append(ccy)
                        if price_candidates:
                            quote_map = await build_currency_usd_quotes(
                                connector=connector,
                                currencies=price_candidates,
                                timeout_sec=trading_api._TICKER_FETCH_TIMEOUT_SEC,
                                max_parallel=2,
                            )
                        priced_assets = 0
                        unpriced_assets = 0
                        for b in balances:
                            currency = str(getattr(b, "currency", "") or "").upper()
                            total = float(getattr(b, "total", 0.0) or 0.0)
                            unit_usd = (
                                1.0
                                if currency in trading_api.STABLE_COINS
                                else float(quote_map.get(currency, 0.0) or 0.0)
                            )
                            valuation_source = (
                                "live"
                                if unit_usd > 0
                                and currency not in trading_api.STABLE_COINS
                                else "stable"
                            )
                            usd_value = (
                                float(total) * float(unit_usd)
                                if total > 0 and unit_usd > 0
                                else 0.0
                            )
                            if total > 0:
                                if usd_value > 0:
                                    priced_assets += 1
                                else:
                                    unpriced_assets += 1
                            exchange_total_usd += usd_value
                            local_distribution[currency] = (
                                local_distribution.get(currency, 0.0) + usd_value
                            )
                            exchange_balances.append(
                                {
                                    "currency": currency,
                                    "free": float(getattr(b, "free", 0.0) or 0.0),
                                    "used": float(getattr(b, "used", 0.0) or 0.0),
                                    "total": total,
                                    "usd_value": round(usd_value, 4),
                                    "unit_usd": round(float(unit_usd), 8)
                                    if unit_usd > 0
                                    else 0.0,
                                    "valuation_source": valuation_source,
                                }
                            )
                        exchange_balances.sort(
                            key=lambda item: item["usd_value"], reverse=True
                        )
                        exchange_result = {
                            "connected": True,
                            "balances": exchange_balances,
                            "total_usd": round(exchange_total_usd, 2),
                            "valuation_coverage": {
                                "priced_assets": priced_assets,
                                "unpriced_assets": unpriced_assets,
                            },
                            "from_cache": False,
                            "fallback_used": True,
                        }
                        trading_api._BALANCE_SNAPSHOT_CACHE[exchange_name] = {
                            "ts": time.time(),
                            "result": {
                                "connected": exchange_result["connected"],
                                "balances": exchange_result["balances"],
                                "total_usd": exchange_result["total_usd"],
                            },
                            "total_usd": exchange_total_usd,
                            "distribution": dict(local_distribution),
                        }
                        return (
                            exchange_name,
                            exchange_result,
                            exchange_total_usd,
                            local_distribution,
                        )
                except Exception as fallback_err:
                    trading_api.logger.error(
                        f"[binance] readonly fallback balance fetch failed: {fallback_err}"
                    )

            err_msg = (
                f"balance request timeout after {trading_api._BALANCE_FETCH_TIMEOUT_SEC:.0f}s"
                if isinstance(e, trading_api.asyncio.TimeoutError)
                else str(e)
            )
            trading_api.logger.error(
                f"[{exchange_name}] Failed to get balances: {err_msg}"
            )
            cached = trading_api._BALANCE_SNAPSHOT_CACHE.get(exchange_name)
            if (
                cached
                and (time.time() - float(cached.get("ts", 0.0)))
                <= trading_api._BALANCE_SNAPSHOT_CACHE_TTL_SEC
            ):
                age = max(0.0, time.time() - float(cached.get("ts", 0.0)))
                cached_result = dict(cached.get("result") or {})
                cached_result["from_cache"] = True
                cached_result["cache_age_sec"] = round(age, 2)
                cached_result["warning"] = err_msg
                return (
                    exchange_name,
                    cached_result,
                    float(cached.get("total_usd", 0.0) or 0.0),
                    dict(cached.get("distribution") or {}),
                )
            return (
                exchange_name,
                {
                    "connected": bool(getattr(connector, "is_connected", False)),
                    "error": err_msg,
                    "balances": [],
                    "total_usd": 0,
                    "from_cache": False,
                },
                0.0,
                {},
            )

    # Live: the mirrors trade on their own Binance sub-accounts, which the exchange connectors never read.
    mirror_task = (
        None if is_paper_mode else trading_api.asyncio.ensure_future(_collect_mirror_accounts())
    )
    rows = await trading_api.asyncio.gather(
        *[
            _collect_exchange(exchange_name)
            for exchange_name in ["gate", "binance", "okx"]
        ],
        return_exceptions=False,
    )
    mirror_entries: Dict[str, Dict[str, Any]] = {}
    if mirror_task is not None:
        try:
            mirror_entries = _mirror_account_entries(await mirror_task)
        except Exception as exc:  # noqa: BLE001 - never lose the main account over the sub-accounts
            trading_api.logger.warning(f"live mirror sub-accounts left out of balances: {exc}")
        for key, entry in mirror_entries.items():
            local = {}
            for row in entry.get("balances") or []:
                usd = trading_api._safe_float(row.get("usd_value"), default=0.0)
                if usd > 0:
                    local[str(row.get("currency") or "USDT")] = local.get(str(row.get("currency") or "USDT"), 0.0) + usd
            rows.append((key, entry, float(entry.get("total_usd") or 0.0), local))
    for exchange_name, exchange_result, exchange_total_usd, local_distribution in rows:
        results[exchange_name] = exchange_result
        total_usd += float(exchange_total_usd or 0.0)
        exchange_total_map[exchange_name] = float(exchange_total_usd or 0.0)
        coverage = (
            exchange_result.get("valuation_coverage")
            if isinstance(exchange_result, dict)
            else None
        )
        total_unpriced_assets += int(((coverage or {}).get("unpriced_assets") or 0))
        for ccy, val in local_distribution.items():
            distribution_map[ccy] = distribution_map.get(ccy, 0.0) + float(val or 0.0)

    market_total_usd = float(total_usd or 0.0)
    risk_report_before = trading_api.risk_manager.get_risk_report(scope=mode_name)
    prev_equity = float(
        ((risk_report_before.get("equity") or {}).get("current") or 0.0)
    )
    risk_equity_input = float(market_total_usd)
    paper_equity = 0.0
    live_position_snapshot: Dict[str, Any] = {
        "unrealized_pnl_usd": 0.0,
        "position_count": 0,
        "by_exchange": {},
    }
    live_equity_baseline: Dict[str, Any] = {}
    live_day_start_equity = 0.0
    live_daily_total_pnl = 0.0
    live_daily_realized_pnl: Optional[float] = None
    live_daily_realized_source = ""
    live_total_daily_realized_pnl: Optional[float] = None
    live_total_daily_realized_source = ""
    balance_warning_present = any(
        isinstance(v, dict) and (v.get("error") or v.get("warning"))
        for v in results.values()
    )
    binance_balance_issue = bool(
        isinstance(results.get("binance"), dict)
        and ((results["binance"].get("error")) or (results["binance"].get("warning")))
    )

    if is_paper_mode:
        try:
            paper_equity = float(
                await trading_api.execution_engine.get_account_equity_snapshot() or 0.0
            )
            if paper_equity > 0:
                risk_equity_input = paper_equity
        except Exception as e:
            trading_api.logger.warning(f"Failed to refresh paper equity snapshot: {e}")
    else:
        try:
            live_position_snapshot = await trading_api._collect_live_position_snapshot(
                force_refresh=False
            )
        except Exception as e:
            trading_api.logger.debug(
                f"Failed to collect live position snapshot before risk update: {e}"
            )
        if mirror_entries:
            live_position_snapshot = _with_mirror_positions(live_position_snapshot, mirror_entries)
        try:
            live_equity_baseline = await trading_api._resolve_live_equity_baseline(
                current_total_usd=market_total_usd,
                exchange_totals=exchange_total_map,
                live_snapshot=live_position_snapshot,
            )
            live_day_start_equity = trading_api._safe_float(
                live_equity_baseline.get("portfolio_total_usd"),
                default=0.0,
            )
            if live_day_start_equity > 0 and market_total_usd > 0:
                live_daily_total_pnl = float(market_total_usd) - float(
                    live_day_start_equity
                )
        except Exception as e:
            trading_api.logger.warning(f"Failed to resolve live equity baseline: {e}")
        try:
            realized_payload = await trading_api._resolve_live_daily_realized_pnl(
                force_refresh=False
            )
            resolved_realized = realized_payload.get("pnl")
            if resolved_realized is not None:
                live_total_daily_realized_pnl = float(resolved_realized)
            live_total_daily_realized_source = str(realized_payload.get("source") or "")
        except Exception as e:
            trading_api.logger.debug(f"Failed to resolve live realized PnL: {e}")
        try:
            system_realized_payload = trading_api._resolve_live_system_daily_realized_pnl()
            live_daily_realized_pnl = float(system_realized_payload.get("pnl") or 0.0)
            live_daily_realized_source = str(system_realized_payload.get("source") or "")
        except Exception as e:
            trading_api.logger.debug(f"Failed to resolve system realized PnL: {e}")

        main_positions = (
            (live_position_snapshot.get("by_exchange") or {}).get("binance") or {}
        ).get("position_margins") or []
        for exchange_name, exchange_result, _, wallet_distribution in rows:
            if exchange_name == "binance":
                positions = main_positions
            elif exchange_result.get("sub_account"):
                positions = exchange_result.get("positions") or []
            else:
                continue
            if positions:
                _allocate_usdt_contract_margin(
                    distribution_map,
                    exchange_result.get("balances") or [],
                    positions,
                    float(wallet_distribution.get("USDT") or 0.0),
                )

    # If risk_manager's cached `current_equity` is obviously stale/corrupt
    # (much smaller than today's known day_start baseline), DO NOT use it as
    # the comparison point for abnormal-cashflow detection. Otherwise a real
    # successful balance fetch (e.g. 5062 USDT) gets rejected as an "abnormal
    # transfer" against a phantom 1.15 prev value, and the UI stays at 1.15
    # forever. Observed live 2026-05-25.
    sanity_baseline = trading_api._safe_float(
        live_day_start_equity, default=0.0
    )
    # `prev_equity` is also unreliable when it is far from today's start-of-day
    # baseline in a way open positions do not explain, so the checks below
    # would refuse today's own starting value against it. Observed live
    # 2026-11-27: a months-old balance restored at startup, about six times the
    # account, refused every real reading near the day's known start. Only a baseline taken from
    # an earlier reading counts here; one reset to this very reading proves
    # nothing about it.
    prev_equity_stale_vs_baseline = (not is_paper_mode) and _risk_equity_stale_vs_baseline(
        prev_equity,
        sanity_baseline,
        baseline_source=str(live_equity_baseline.get("source") or ""),
        live_unrealized_abs=abs(
            float(live_position_snapshot.get("unrealized_pnl_usd") or 0.0)
        ),
    )
    # `prev_equity` is unreliable when (a) it's < $10 absolute (almost
    # certainly not a real account value) or (b) it's < 10% of a positive
    # day_start baseline. In either case fall back to the baseline.
    prev_equity_unreliable = (
        prev_equity < 0
        or (
            prev_equity > 0
            and (
                prev_equity < 10.0
                or (sanity_baseline > 0 and prev_equity < sanity_baseline * 0.1)
            )
        )
        or prev_equity_stale_vs_baseline
    )
    if prev_equity_unreliable:
        trading_api.logger.warning(
            f"Discarding stale risk equity (prev={prev_equity:.4f}) — "
            f"day_start_baseline={sanity_baseline:.4f}. Will use baseline as "
            f"reference for cashflow sanity check."
        )
        prev_equity_for_check = sanity_baseline if sanity_baseline > 0 else 0.0
    else:
        prev_equity_for_check = prev_equity

    if (
        (not is_paper_mode)
        and prev_equity_for_check > 0
        and risk_equity_input > 0
        and risk_equity_input < prev_equity_for_check * 0.6
        and (
            total_unpriced_assets > 0
            or balance_warning_present
            or binance_balance_issue
        )
    ):
        trading_api.logger.warning(
            f"Skip abnormal equity drop for risk update: prev={prev_equity_for_check:.4f}, "
            f"new={risk_equity_input:.4f}, unpriced_assets={total_unpriced_assets}, "
            f"balance_warning_present={balance_warning_present}"
        )
        risk_equity_input = prev_equity_for_check

    if (not is_paper_mode) and prev_equity_for_check > 0 and risk_equity_input > 0:
        delta_usd = risk_equity_input - prev_equity_for_check
        move_ratio = abs(delta_usd) / max(prev_equity_for_check, 1e-6)
        live_unrealized_abs = abs(
            float(live_position_snapshot.get("unrealized_pnl_usd") or 0.0)
        )
        pnl_explained = live_unrealized_abs >= abs(delta_usd) * 0.45
        if move_ratio >= 0.55 and (not pnl_explained):
            trading_api.logger.warning(
                "Skip abnormal equity move likely transfer/cashflow: "
                f"prev={prev_equity_for_check:.4f}, new={risk_equity_input:.4f}, "
                f"delta={delta_usd:.4f}, live_unrealized={live_unrealized_abs:.4f}, "
                f"warnings={balance_warning_present}, unpriced={total_unpriced_assets}"
            )
            risk_equity_input = prev_equity_for_check

    if (
        (not is_paper_mode)
        and prev_equity > 0
        and risk_equity_input <= 0
        and (balance_warning_present or binance_balance_issue)
    ):
        # A stale prev must not come back through the zero-reading fallback.
        hold_equity = (
            prev_equity_for_check if prev_equity_stale_vs_baseline else prev_equity
        )
        trading_api.logger.warning(
            f"Skip zero/negative equity update for risk: prev={hold_equity:.4f}, "
            f"new={risk_equity_input:.4f}, balance_warning_present={balance_warning_present}"
        )
        risk_equity_input = hold_equity

    if (
        (not is_paper_mode)
        and risk_equity_input <= 0
        and (balance_warning_present or binance_balance_issue)
    ):
        latest_equity = await _latest_account_equity_from_history(mode_name)
        if latest_equity > 0:
            trading_api.logger.warning(
                "Use latest persisted live account snapshot while private balances are unavailable: "
                f"equity={latest_equity:.4f}"
            )
            risk_equity_input = float(latest_equity)

    display_total_usd = (
        risk_equity_input
        if (is_paper_mode and risk_equity_input > 0)
        else market_total_usd
    )
    if (not is_paper_mode) and display_total_usd <= 0 and risk_equity_input > 0:
        display_total_usd = risk_equity_input

    paper_positions = (
        list(trading_api.position_manager.get_all_positions(scope=mode_name))
        if is_paper_mode
        else []
    )

    # A sub-account that could not be read is missing from the total (see the
    # snapshot record below). The live risk scope must not take that total
    # either, where it reads as a loss: hold the last complete reading, or with
    # none yet (a cold start) leave the scope to the next read. Seen 2026-11-28
    # right after a web restart: one sub-account's first read was still running
    # and the scope took a total a third short of the account.
    mirror_read_failed = any(entry.get("error") for entry in mirror_entries.values())
    feed_risk_scope = True
    if (not is_paper_mode) and mirror_read_failed:
        if prev_equity_for_check > 0:
            trading_api.logger.warning(
                "Hold live risk equity while a sub-account read failed: "
                f"held={prev_equity_for_check:.4f}, partial_total={market_total_usd:.4f}"
            )
            risk_equity_input = prev_equity_for_check
        else:
            trading_api.logger.warning(
                "Skip live risk update while a sub-account read failed and no complete "
                f"reading exists yet: partial_total={market_total_usd:.4f}"
            )
            feed_risk_scope = False

    if feed_risk_scope and prev_equity_stale_vs_baseline:
        # The curve still peaks at the stale value: keeping it would read the
        # step back to the real balance as a drawdown and an equity alert.
        trading_api.risk_manager.discard_equity_readings(
            scope=mode_name,
            reason=(
                f"stale equity {prev_equity:.4f} against today's start "
                f"{sanity_baseline:.4f}"
            ),
        )

    if feed_risk_scope:
        trading_api.risk_manager.update_equity(
            risk_equity_input,
            scope=mode_name,
            day_start_equity=(
                live_day_start_equity
                if (not is_paper_mode and live_day_start_equity > 0)
                else None
            ),
            current_unrealized_pnl=(
                float(
                    live_position_snapshot.get(
                        "system_unrealized_pnl_usd",
                        live_position_snapshot.get("unrealized_pnl_usd", 0.0),
                    )
                    or 0.0
                )
                if not is_paper_mode
                else sum(
                    float(getattr(pos, "unrealized_pnl", 0.0) or 0.0)
                    for pos in paper_positions
                )
            ),
            daily_realized_pnl=live_daily_realized_pnl if not is_paper_mode else None,
        )

    if is_paper_mode:
        asset_map: Dict[str, Dict[str, float]] = {}
        long_value_sum = 0.0
        for pos in paper_positions:
            side_name = str(
                getattr(getattr(pos, "side", None), "value", getattr(pos, "side", ""))
                or ""
            ).lower()
            if side_name != "long":
                continue
            symbol = str(getattr(pos, "symbol", "") or "").upper()
            base = symbol.split("/")[0].strip() if "/" in symbol else symbol.strip()
            if not base:
                continue
            qty = abs(float(getattr(pos, "quantity", 0.0) or 0.0))
            px = float(getattr(pos, "current_price", 0.0) or 0.0)
            if px <= 0:
                px = float(getattr(pos, "entry_price", 0.0) or 0.0)
            if qty <= 0 or px <= 0:
                continue
            usd_val = qty * px
            long_value_sum += usd_val
            slot = asset_map.setdefault(
                base, {"total": 0.0, "usd_value": 0.0, "unit_usd": 0.0}
            )
            slot["total"] += qty
            slot["usd_value"] += usd_val
            slot["unit_usd"] = px

        cash_usdt = max(0.0, float(display_total_usd) - float(long_value_sum))
        if cash_usdt > 0:
            slot = asset_map.setdefault(
                "USDT", {"total": 0.0, "usd_value": 0.0, "unit_usd": 1.0}
            )
            slot["total"] += cash_usdt
            slot["usd_value"] += cash_usdt
            slot["unit_usd"] = 1.0

        paper_balances: List[Dict[str, Any]] = []
        paper_distribution_map: Dict[str, float] = {}
        for ccy, row in asset_map.items():
            usd_val = float(row.get("usd_value", 0.0) or 0.0)
            if usd_val <= 0:
                continue
            total_val = float(row.get("total", 0.0) or 0.0)
            unit_usd = float(row.get("unit_usd", 0.0) or 0.0)
            paper_distribution_map[ccy] = paper_distribution_map.get(ccy, 0.0) + usd_val
            paper_balances.append(
                {
                    "currency": ccy,
                    "free": total_val,
                    "used": 0.0,
                    "total": total_val,
                    "usd_value": round(usd_val, 4),
                    "unit_usd": round(unit_usd, 8) if unit_usd > 0 else 0.0,
                    "valuation_source": "paper",
                }
            )
        paper_balances.sort(key=lambda item: item["usd_value"], reverse=True)
        paper_account = {
            "connected": True,
            "balances": paper_balances,
            "total_usd": round(float(display_total_usd), 2),
            "valuation_coverage": {
                "priced_assets": len(
                    [
                        x
                        for x in paper_balances
                        if float(x.get("usd_value", 0.0) or 0.0) > 0
                    ]
                ),
                "unpriced_assets": 0,
            },
        }
        distribution_map = paper_distribution_map

    # A sub-account that could not be read (and had no recent answer to fall back on) is missing from the total: do not
    # write that into the equity history, where it would show as a false drop (seen once on 2026-11-27, right after a
    # web restart, when one sub-account's first read timed out). The live risk scope above skips it the same way.
    if not mirror_read_failed:
        await trading_api.account_snapshot_manager.record_snapshot(
            total_usd=display_total_usd,
            exchanges=results,
            mode=mode_name,
        )

    distribution_total = float(display_total_usd if is_paper_mode else market_total_usd)
    if not is_paper_mode:
        dist_sum = sum(float(v or 0.0) for v in distribution_map.values())
        if dist_sum > 0:
            distribution_total = float(dist_sum)
    distribution = [
        {
            "currency": ccy,
            "usd_value": round(val, 4),
            "weight": round((val / distribution_total), 6)
            if distribution_total > 0
            else 0,
        }
        for ccy, val in sorted(
            distribution_map.items(), key=lambda x: x[1], reverse=True
        )
        if val > 0
    ]
    if not is_paper_mode and not live_position_snapshot:
        live_position_snapshot = await trading_api._collect_live_position_snapshot(
            force_refresh=False
        )
    risk_report = (
        trading_api._apply_live_snapshot_to_risk_report(
            trading_api.risk_manager.get_risk_report(scope=mode_name),
            live_position_snapshot,
            live_daily_total_pnl=live_daily_total_pnl,
            live_day_start_equity=live_day_start_equity,
            live_daily_realized_pnl=live_daily_realized_pnl,
            live_daily_realized_source=live_daily_realized_source,
        )
        if not is_paper_mode
        else trading_api.risk_manager.get_risk_report(scope=mode_name)
    )
    if not is_paper_mode:
        risk_report = _with_live_display_equity(
            risk_report,
            display_total_usd=display_total_usd,
            risk_equity_input=risk_equity_input,
        )
    payload = {
        "exchanges": results,
        "distribution": distribution,
        "total_usd_estimate": round(display_total_usd, 2),
        "market_total_usd_estimate": round(market_total_usd, 2),
        "binance_total_usd_estimate": round(
            trading_api._safe_float(exchange_total_map.get("binance"), default=0.0), 2
        ),
        "paper_equity_estimate": round(paper_equity, 2) if is_paper_mode else None,
        "real_account_usd_estimate": round(market_total_usd, 2),
        "virtual_account_usd_estimate": round(paper_equity, 2)
        if is_paper_mode
        else None,
        "active_account_type": "paper" if is_paper_mode else "live",
        "risk_scope": risk_scope,
        "active_account_usd_estimate": round(display_total_usd, 2),
        "inactive_account_usd_estimate": (
            round(market_total_usd, 2)
            if is_paper_mode
            else (round(paper_equity, 2) if paper_equity > 0 else None)
        ),
        "paper_account": paper_account,
        "risk_equity_input": round(risk_equity_input, 2),
        "live_day_start_equity": round(live_day_start_equity, 2)
        if not is_paper_mode
        else None,
        "live_daily_total_pnl_usd": round(live_daily_total_pnl, 2)
        if not is_paper_mode
        else None,
        "live_total_daily_realized_pnl_usd": (
            round(float(live_total_daily_realized_pnl or 0.0), 4)
            if (not is_paper_mode and live_total_daily_realized_pnl is not None)
            else None
        ),
        "live_total_daily_realized_source": live_total_daily_realized_source
        if not is_paper_mode
        else "",
        "live_system_daily_realized_pnl_usd": (
            round(float(live_daily_realized_pnl or 0.0), 4)
            if not is_paper_mode
            else None
        ),
        "live_system_daily_realized_source": live_daily_realized_source
        if not is_paper_mode
        else "",
        "live_unrealized_pnl_usd": (
            round(float(live_position_snapshot.get("unrealized_pnl_usd") or 0.0), 4)
            if not is_paper_mode
            else 0.0
        ),
        "live_system_unrealized_pnl_usd": (
            round(
                float(
                    live_position_snapshot.get(
                        "system_unrealized_pnl_usd",
                        live_position_snapshot.get("unrealized_pnl_usd", 0.0),
                    )
                    or 0.0
                ),
                4,
            )
            if not is_paper_mode
            else 0.0
        ),
        "live_external_unrealized_pnl_usd": (
            round(float(live_position_snapshot.get("external_unrealized_pnl_usd") or 0.0), 4)
            if not is_paper_mode
            else 0.0
        ),
        "live_position_count": (
            int(live_position_snapshot.get("position_count") or 0)
            if not is_paper_mode
            else len(paper_positions)
        ),
        "live_system_position_count": (
            int(live_position_snapshot.get("system_position_count") or 0)
            if not is_paper_mode
            else len(paper_positions)
        ),
        "live_external_position_count": (
            int(live_position_snapshot.get("external_position_count") or 0)
            if not is_paper_mode
            else 0
        ),
        "snapshot_ms": snapshot_ms,
        "live_mark_basis": _live_mark_basis(live_position_snapshot, mirror_entries) if not is_paper_mode else [],
        "unpriced_assets": total_unpriced_assets,
        "connected_exchanges": trading_api.exchange_manager.get_connected_exchanges(),
        "mode": mode_name,
        "risk_report": risk_report,
        "risk": {
            "trading_halted": risk_report.get("trading_halted", False),
            "risk_level": risk_report.get("risk_level", "low"),
        },
        "notifications": {
            "triggered_count": 0,
        },
    }
    _mark_notification_eval_deferred(payload, "balance_response_fast_path")
    return payload


@router.get("/balances", dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))])
async def get_all_balances(force_refresh: bool = False):
    mode_name = (
        str(trading_api.execution_engine.get_trading_mode() or "paper").strip().lower()
    )
    if mode_name not in {"paper", "live"}:
        mode_name = "paper" if trading_api.execution_engine.is_paper_mode() else "live"

    if not force_refresh:
        fresh_payload = _clone_balance_payload(
            mode_name, max_age_sec=_BALANCE_RESPONSE_CACHE_TTL_SEC
        )
        if fresh_payload is not None:
            _mark_notification_eval_deferred(
                fresh_payload, "balance_response_cache_hit"
            )
            return fresh_payload

        in_flight = _BALANCE_RESPONSE_TASKS.get(mode_name)
        if in_flight and not in_flight.done():
            stale_payload = _clone_balance_payload(
                mode_name,
                max_age_sec=_BALANCE_RESPONSE_STALE_TTL_SEC,
                stale_note="资产快照刷新中，已先返回最近缓存。",
            )
            if stale_payload is not None:
                _mark_notification_eval_deferred(
                    stale_payload, "balance_response_stale_cache"
                )
                return stale_payload
            try:
                return copy.deepcopy(
                    await asyncio.wait_for(
                        asyncio.shield(in_flight),
                        timeout=_BALANCE_RESPONSE_TIMEOUT_SEC,
                    )
                )
            except asyncio.CancelledError:
                if not in_flight.cancelled():
                    raise
            except Exception:
                pass

    task = _ensure_balance_response_task(mode_name)
    try:
        payload = await asyncio.wait_for(
            asyncio.shield(task), timeout=_BALANCE_RESPONSE_TIMEOUT_SEC
        )
        _store_balance_response(mode_name, payload)
        return payload
    except asyncio.TimeoutError:
        return await _balance_response_fallback_with_notifications(
            mode_name, "资产快照刷新超时，正在后台重试。"
        )
    except asyncio.CancelledError:
        if not task.cancelled():
            raise
        return await _balance_response_fallback_with_notifications(
            mode_name, "资产快照刷新任务已取消，已返回最近缓存。"
        )
    except Exception as exc:
        return await _balance_response_fallback_with_notifications(
            mode_name, f"资产快照刷新失败: {exc}"
        )

@router.get("/balances/history", dependencies=[Depends(require_sensitive_ops_permissions("read_trading_state"))])
async def get_balance_history(
    hours: int = 24,
    exchange: str = "all",
    limit: int = 500,
    mode: Optional[str] = None,
    max_points: Optional[int] = None,
):
    resolved_mode = (
        str(
            mode
            or ("paper" if trading_api.execution_engine.is_paper_mode() else "live")
        )
        .strip()
        .lower()
    )
    if resolved_mode not in {"paper", "live"}:
        resolved_mode = (
            "paper" if trading_api.execution_engine.is_paper_mode() else "live"
        )
    extra: Dict[str, Any] = {"max_points": int(max_points)} if max_points else {}
    history = await trading_api.account_snapshot_manager.get_history(
        hours=hours,
        exchange=exchange,
        limit=limit,
        mode=resolved_mode,
        **extra,
    )
    return {
        "exchange": exchange,
        "hours": hours,
        "points": len(history),
        "mode": resolved_mode,
        "history": history,
    }
