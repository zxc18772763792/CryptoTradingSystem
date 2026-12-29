"""Read-only position reporting. No writes to engine objects, wallet balances or risk marks."""
from __future__ import annotations

import math
import time
from collections import Counter
from datetime import datetime, timezone

from core.research.funding_forward import estimate, pending_entry

DAY = 86_400_000
MAIN = "binance:main"
DERIVATIVES = {"future", "swap", "futures", "perp", "perpetual"}
# One immutable-by-convention snapshot per credential binding. No keys, orders or balances.
_income = {}
_main_rows = {}
_unknown = {}
_opened = {}


def symbol_of(value):
    return str(value or "").upper().split(":")[0].replace("/", "").replace("_", "")


def timestamp_ms(value):
    try:
        if isinstance(value, str):
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if isinstance(value, datetime):
            return int((value if value.tzinfo else value.replace(tzinfo=timezone.utc)).timestamp()*1000)
        return int(value or 0)
    except (TypeError, ValueError, OverflowError):
        return 0


def targets(legs):
    return [(str(l["symbol"]), int(l["entry"]["at"])) for l in legs
            if l.get("status") == "open" and (l.get("entry") or {}).get("at") and l.get("symbol")]


async def refresh(binding, positions, fetch, now):
    """Query income once per account. Reject incomplete pages rather than show a spurious zero."""
    if not positions:
        _income.pop(binding, None)
        return
    counts = Counter(symbol for symbol, _ in positions)
    start = min(at for _, at in positions)
    if start <= 0 or start >= now:
        return
    prior = _income.get(binding)
    if prior and prior[0] <= start and counts == prior[3]:
        # Refresh soon after hour boundaries and less frequently between settlements.
        age = now - prior[1]
        if 0 <= age < (25_000 if now % 3_600_000 < 180_000 else 180_000) and now//3_600_000 == prior[1]//3_600_000:
            return
    since = max(start, now-89*DAY)
    by_id = {}
    cursor = since
    while cursor <= now:
        end = min(now, cursor + 7*DAY - 1)
        page = 1
        while True:
            rows = await fetch(dict(incomeType="FUNDING_FEE", startTime=cursor, endTime=end, limit=1000, page=page))
            if not isinstance(rows, list):
                raise ValueError("unexpected income response")
            before = len(by_id)
            for row in rows:
                if row.get("incomeType") != "FUNDING_FEE" or row.get("symbol") not in counts:
                    continue
                if row.get("asset") != "USDT" or row.get("tranId") is None:
                    raise ValueError("unattributable payment")
                at, amount = int(row["time"]), float(row["income"])
                if not math.isfinite(amount) or not cursor <= at <= end:
                    raise ValueError("invalid funding payment")
                key = str(row["tranId"])
                payment = (row["symbol"], at, amount)
                if by_id.setdefault(key, payment) != payment:
                    raise ValueError("inconsistent duplicate funding transaction")
            if len(rows) < 1000:
                break
            if page >= 20 or (page > 1 and before == len(by_id)):
                raise ValueError("incomplete funding history")
            page += 1
        cursor = end+1
    _income[binding] = (since, now, tuple(by_id.values()), counts)


def fields(binding, symbol, side, qty, opened, now=None, *, close_ms=None):
    now = int(time.time()*1000) if now is None else now
    data = estimate(symbol, side, qty, now, close_ms=close_ms)
    data.update(funding_usd=None, funding_pending=True, funding_asof_ms=None)
    history = _income.get(binding)
    if not history or not opened:
        return data
    start, through, payments, counts = history
    if not start <= opened <= through or counts.get(symbol) != 1:
        return data
    amount = math.fsum(v for s, at, v in payments if s == symbol and opened < at <= through)
    stale = (now-through > 240_000 or through > now+5000 or
             now//3_600_000 != through//3_600_000 or now % 3_600_000 < 60_000)
    data.update(funding_usd=amount, funding_pending=stale, funding_asof_ms=through)
    return data


def mirror_view(state):
    """Copy only the displayed open legs. Preserve original ledger and already settled close rows."""
    binding = state.get("account_binding")
    legs = dict(state.get("legs") or {})
    for key, leg in legs.items():
        if leg.get("status") == "pending":
            preview = pending_entry(leg.get("symbol"), leg.get("side"), timestamp_ms(leg.get("open_at")),
                                    timestamp_ms(leg.get("close_at")), int(time.time()*1000))
            if preview:
                legs[key] = dict(leg, funding_entry_preview=preview)
            continue
        if leg.get("status") != "open" or not leg.get("entry") or "price_pnl_usd" in leg:
            continue
        base = leg.get("unrealized")
        data = fields(binding, leg.get("symbol"), leg.get("side"), float(leg.get("qty") or 0),
                      timestamp_ms(leg["entry"].get("at")), close_ms=timestamp_ms(leg.get("close_at")))
        if data["funding_usd"] is None and leg.get("funding") is not None:
            data["funding_usd"] = float(leg["funding"])
            data["funding_pending"] = bool(leg.get("funding_pending"))
        pnl = None if base is None else float(base) + (data["funding_usd"] or 0.)
        legs[key] = dict(leg, **data, price_pnl_usd=base, unrealized=pnl)
    return dict(state, legs=legs)


def details(leg):
    if leg.get("status") == "closed":
        return dict(funding_usd=leg.get("funding"), funding_pending=bool(leg.get("funding_pending")))
    return {k: v for k, v in leg.items() if k.startswith("funding_") or k in ("price_pnl_usd", "next_funding_ms")}


def total(held):
    return dict(open_funding_usd=math.fsum(l.get("funding_usd") or 0 for l in held),
                funding_pending=any(l.get("funding_pending") for l in held))


def main_position(row, default_market="", *, allow_watch=True):
    """Enrich detached API dictionaries only. Unattributed exchange rows remain visibly pending."""
    meta = row.get("metadata") or {}
    external = meta.get("source") == "exchange_live"
    if str(row.get("exchange", "")).lower() != "binance" or "price_pnl_usd" in row:
        return row
    market = str(row.get("market_type") or meta.get("market_type") or default_market).lower()
    if not external and market not in DERIVATIVES:
        return row
    symbol = symbol_of(row.get("symbol"))
    side = {"long": 1, "short": -1}.get(str(row.get("side")).lower())
    if not symbol.endswith("USDT") or not side:
        return row
    opened = timestamp_ms(row.get("opened_at") or row.get("entry_time"))
    qty = abs(float(row.get("quantity") or 0))
    main = row.get("account_id") in (None, "", "main", "exchange_live")
    if main and external and not opened and qty and allow_watch:
        identity = (symbol, side, qty, row.get("entry_price"))
        _unknown[identity] = time.monotonic()
        opened = _opened.get(identity, (0, 0))[0]
    if main and opened and allow_watch:
        _main_rows[symbol, side, opened] = time.monotonic()
    data = fields(MAIN if main else None, symbol, side, qty, opened, close_ms=timestamp_ms(row.get("close_at")))
    if main and sum(s == symbol for s, _, _ in list(_main_rows)) > 1:
        data.update(funding_usd=None, funding_pending=True)
    base = row.get("unrealized_pnl")
    row = dict(row, **data, price_pnl_usd=base)
    if base is not None:
        row["unrealized_pnl"] = float(base) + (data["funding_usd"] or 0.)
        notional = float(row.get("entry_price") or 0)*qty
        if notional and data["funding_usd"] is not None:
            row["unrealized_pnl_pct"] = row["unrealized_pnl"]/notional
    return row


def main_targets():
    for k,t in list(_main_rows.items()):
        if time.monotonic()-t > 150:
            _main_rows.pop(k, None)
    return [(s,opened) for s,_,opened in list(_main_rows)]


def entry_from_fills(symbol, side, qty, fills):
    """Walk a one-way position backwards to flat. Never infer an entry from updateTime."""
    from decimal import Decimal
    current = Decimal(str(qty)) * side
    seen = set()
    for fill in sorted(fills, key=lambda f: (int(f["time"]), int(f["id"])), reverse=True):
        if fill["symbol"] != symbol or fill.get("positionSide") != "BOTH":
            return 0
        if fill["id"] in seen:
            continue
        seen.add(fill["id"])
        direction = {"BUY": 1, "SELL": -1}[fill["side"]]
        current -= Decimal(str(fill["qty"])) * direction
        if current * side <= 0:
            return int(fill["time"])
    return 0


async def resolve_unknown(fetch):
    now = time.monotonic()
    for key, seen in list(_unknown.items()):
        if now-seen > 150:
            _unknown.pop(key, None)
            _opened.pop(key, None)
            continue
        if key in _opened and now-_opened[key][1] < 150:
            continue
        symbol, side, qty, _ = key
        fills = await fetch(symbol)
        opened = entry_from_fills(symbol, side, qty, fills)
        _opened[key] = (opened, now)
        if opened:
            _main_rows[symbol, side, opened] = now
