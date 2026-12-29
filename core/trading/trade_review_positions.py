"""Position-level views over the live execution journal."""
from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from typing import Any, Iterable


def number(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def timestamp(value: Any) -> float:
    try:
        dt = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return 0.0
    return (dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)).timestamp()


def scope(row: dict) -> tuple[str, ...]:
    return tuple(str(row.get(key) or "") for key in ("exchange", "account_id", "strategy", "symbol"))


def position_view(identity: str, key: tuple, source: str, side: str, fills: list[dict], status: str,
                  *, net: float | None = None, funding: float | None = None,
                  floating: float | None = None, funding_pending: bool = False) -> dict:
    entries = [x for x in fills if x["action"] in ("open", "add")]
    exits = [x for x in fills if x["action"] in ("reduce", "close")]

    def quantities(rows):
        priced = [r for r in rows if r.get("price") is not None]
        qty = math.fsum(r["quantity"] for r in rows)
        average = math.fsum(r["quantity"] * r["price"] for r in priced) / qty if qty and len(priced) == len(rows) else None
        return qty, average

    opened_qty, entry_price = quantities(entries)
    closed_qty, exit_price = quantities(exits)
    row_pnl = [x.get("pnl") for x in fills]
    recorded_net = math.fsum(row_pnl) if all(value is not None for value in row_pnl) else None
    return {
        **dict(zip(("exchange", "account_id", "strategy", "symbol"), key)),
        "id": identity, "source": source, "side": side, "status": status, "fills": fills,
        "opened_at": entries[0]["at"] if entries else None,
        "closed_at": exits[-1]["at"] if status == "closed" and exits else None,
        "last_exit_at": exits[-1]["at"] if exits else None,
        "last_at": fills[-1]["at"],
        "opened_qty": opened_qty, "closed_qty": closed_qty, "entry_price": entry_price, "exit_price": exit_price,
        "remaining_qty": max(0.0, opened_qty - closed_qty) if status in ("open", "closed") else None,
        "fee_usd": math.fsum(x.get("fee") or 0 for x in fills),
        "slippage_usd": math.fsum(x.get("slippage") or 0 for x in fills),
        "funding_usd": funding, "funding_pending": funding_pending, "floating_pnl_usd": floating,
        "net_pnl_usd": (net if net is not None else recorded_net) if status in ("open", "closed") else None,
    }


def position_summary(rows: Iterable[dict], previous: dict | None = None) -> dict:
    """Count the entire review window before each source limits its detail rows."""
    totals = dict(previous or {"closed": 0, "open": 0, "unverified": 0, "missing_pnl": 0,
                               "funding_pending": 0, "closed_net_usd": 0.0})
    amounts = [totals["closed_net_usd"]]
    for row in rows:
        status = row.get("status")
        totals[status if status in ("closed", "open") else "unverified"] += 1
        if status == "closed":
            net = number(row.get("net_pnl_usd"))
            if net is None:
                totals["missing_pnl"] += 1
            else:
                amounts.append(net)
            if row.get("funding_pending"):
                totals["funding_pending"] += 1
    totals["closed_net_usd"] = math.fsum(amounts)
    return totals


def replay(rows: Iterable[dict], *, cutoff: float, active_positions: Iterable[dict]) -> list[dict]:
    """Rebuild zero-to-zero cycles before applying the review window."""
    active = {scope(row): row for row in active_positions}
    books: dict[tuple, dict] = {}
    views = []

    def finish(key, book, status, floating=None):
        if timestamp(book["fills"][-1]["at"]) >= cutoff or status == "open":
            views.append(position_view(book["id"], key, "engine", book["side"], book["fills"], status, floating=floating))

    def detail(row, action, qty, *, fee, slip, pnl):
        price = number(row.get("fill_price"))
        return {"at": row["timestamp"], "action": action, "quantity": qty,
                "price": price if price and price > 0 else None, "fee": fee,
                "slippage": slip, "pnl": pnl, "order_id": row.get("order_id"),
                "reason": row.get("close_reason")}

    def start(key, row, direction, fill, suffix=""):
        identity = json.dumps(("engine", *key, row["timestamp"], row.get("order_id"), suffix), ensure_ascii=False)
        return {"id": identity, "side": direction, "qty": fill["quantity"], "fills": [fill]}

    for row in sorted(rows, key=lambda item: timestamp(item.get("timestamp"))):
        qty = number(row.get("quantity"))
        if qty is None or qty <= 0:
            continue
        key = scope(row)
        order_side = str(row.get("side") or "").lower()
        action = str(row.get("action") or "").lower()
        book = books.get(key)
        fee = number(row.get("fee_usd")) or 0.0
        slip = number(row.get("slippage_cost_usd")) or 0.0
        pnl = number(row.get("net_pnl_usd", row.get("pnl")))
        gross = number(row.get("gross_pnl_usd"))
        if gross is None and pnl is not None:
            gross = pnl + fee + slip
        direction = {"buy": "long", "sell": "short"}.get(order_side)
        signal = row.get("signal")
        meta = (signal.get("metadata") or {}) if isinstance(signal, dict) else {}
        close = (action in ("close", "reduce", "partial_close") or row.get("close_reason")
                 or (isinstance(meta, dict) and meta.get("reduce_only") is True))
        opens = action in ("open", "open_or_add", "add")
        if not all(key) or direction is None or (not close and not opens):
            if book:
                finish(key, books.pop(key), "incomplete")
            finish(key, start(key, row, direction or "", detail(row, "unknown", qty, fee=fee, slip=slip, pnl=pnl)), "incomplete")
            continue
        if not book:
            if close or (gross is not None and abs(gross) > 1e-9):
                inferred = "short" if direction == "long" else "long"
                finish(key, start(key, row, inferred, detail(row, "close", qty, fee=fee, slip=slip, pnl=pnl)), "incomplete")
            else:
                books[key] = start(key, row, direction, detail(row, "open", qty, fee=fee, slip=slip, pnl=pnl))
            continue
        if book["side"] == direction:
            if close:
                book["fills"].append(detail(row, "unknown", qty, fee=fee, slip=slip, pnl=pnl))
                finish(key, books.pop(key), "incomplete")
            else:
                book["qty"] += qty
                book["fills"].append(detail(row, "add", qty, fee=fee, slip=slip, pnl=pnl))
            continue

        equal = math.isclose(book["qty"], qty, rel_tol=1e-10, abs_tol=1e-12)
        if close and qty > book["qty"] and not equal:
            book["fills"].append(detail(row, "close", qty, fee=fee, slip=slip, pnl=pnl))
            finish(key, books.pop(key), "incomplete")
            continue
        closing = qty if equal else min(qty, book["qty"])
        remaining = qty - closing
        fraction = closing / qty
        closed = equal or qty >= book["qty"]
        exit_pnl = pnl if not remaining else (gross - (fee + slip) * fraction if gross is not None else None)
        book["fills"].append(detail(row, "close" if closed else "reduce", closing,
                                    fee=fee * fraction, slip=slip * fraction, pnl=exit_pnl))
        if closed:
            finish(key, books.pop(key), "closed")
        else:
            book["qty"] -= closing
        if remaining:
            fill = detail(row, "open", remaining, fee=fee * (1 - fraction), slip=slip * (1 - fraction),
                          pnl=-(fee + slip) * (1 - fraction))
            books[key] = start(key, row, direction, fill, suffix="reversal")

    for key, book in books.items():
        current = active.get(key)
        same = (current and current.get("side") == book["side"]
                and math.isclose(number(current.get("quantity")) or 0, book["qty"], rel_tol=1e-8)
                and 0 < timestamp(current.get("opened_at")) <= timestamp(book["fills"][0]["at"])
                and timestamp(book["fills"][0]["at"]) - timestamp(current.get("opened_at")) <= 60)
        finish(key, book, "open" if same else "unverified", number(current.get("unrealized_pnl")) if same else None)
    return sorted(views, key=lambda row: timestamp(row["last_at"]), reverse=True)
