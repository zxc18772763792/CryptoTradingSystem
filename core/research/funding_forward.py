"""Point-in-time public Binance USD-M funding observations. No accounts or orders."""
from __future__ import annotations

import json
import math
import sqlite3
import time
import zlib
from pathlib import Path

DB = Path(__file__).resolve().parents[2] / "data/research/funding_forward/quotes.sqlite3"
MINUTE = 60_000
_quotes = {}
_trend = {}


def parse_quotes(rows, now):
    result = {}
    for row in rows:
        try:
            symbol = row["symbol"]
            if not symbol.endswith("USDT") or not symbol.isalnum():
                continue
            rate, price, index = (float(row[k]) for k in ("lastFundingRate", "markPrice", "indexPrice"))
            event, due = int(row["time"]), int(row["nextFundingTime"])
            if not (-5000 <= now - event <= 90_000 and now < due <= now + 24 * 3600000):
                continue
            if not (abs(rate) <= 1 and 0 < price < math.inf and 0 < index < math.inf):
                continue
            result[symbol] = (event, due, rate, price, index)
        except (TypeError, ValueError, KeyError, AttributeError, OverflowError):
            continue
    return result


def save(quotes, now, db=DB):
    if not quotes:
        return
    db.parent.mkdir(parents=True, exist_ok=True)
    # Public quotes only. A unique UTC minute also protects against overlapping workers.
    with sqlite3.connect(db, timeout=3) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS ticks (minute INTEGER PRIMARY KEY, received INTEGER, quotes BLOB)")
        conn.execute("INSERT OR IGNORE INTO ticks VALUES (?,?,?)", (
            now // MINUTE, now, zlib.compress(json.dumps(quotes, separators=(',', ':')).encode())))
    conn.close()


def snapshots(start, end, db=DB):
    if not db.is_file():
        return
    with sqlite3.connect(db) as conn:
        for now, payload in conn.execute("SELECT received, quotes FROM ticks WHERE minute BETWEEN ? AND ? ORDER BY minute",
                                         (start // MINUTE, end // MINUTE)):
            if start <= now <= end:
                yield now, json.loads(zlib.decompress(payload))
    conn.close()


def capture(market, db=DB):
    global _quotes, _trend
    expires, active = getattr(market, "_forward_universe", (0, set()))
    if time.monotonic() >= expires:
        active = {r["symbol"] for r in market.get("/fapi/v1/exchangeInfo")["symbols"]
                  if r.get("status") == "TRADING" and r.get("contractType") in {"PERPETUAL", "TRADIFI_PERPETUAL"}}
        if not active:
            raise ValueError("empty active contract universe")
        market._forward_universe = time.monotonic()+900, active
    rows = market.get("/fapi/v1/premiumIndex")
    now = int(time.time() * 1000)
    quotes = {k:v for k,v in parse_quotes(rows, now).items() if k in active}
    if not quotes:
        raise ValueError("no fresh perpetual quotes")
    _quotes = quotes
    save(quotes, now, db)
    # One bounded lookup off the request and order paths, including after a restart.
    target = now - 15 * MINUTE
    _trend = next(reversed(list(snapshots(target-90_000, target, db))), (0, {}))[1]
    return now, quotes


def payment_stage(cost, remaining):
    """Signed rate from the payer's perspective. Informational only."""
    if cost < .001 or not 0 < remaining <= 30 * MINUTE:
        return None
    return "final" if remaining <= 5 * MINUTE else "review" if remaining <= 15 * MINUTE else "watch"


def entry_quote(symbol, side, entry_ms, close_ms, quote):
    if not quote or side not in (-1, 1):
        return {}
    event, due, rate, price, index = quote
    if due <= entry_ms or (close_ms and close_ms < due):
        return {}
    return dict(rate=rate, event_ms=event, due_ms=due, per_1000=-side*rate*1000,
                basis_bp=(price/index-1)*10000, stage=payment_stage(side*rate, due-entry_ms))


def pending_entry(symbol, side, entry_ms, close_ms, now):
    quote = _quotes.get(symbol)
    if not quote or not now < entry_ms <= now + 30*MINUTE or not -5000 <= now-quote[0] <= 90_000:
        return {}
    return entry_quote(symbol, side, entry_ms, close_ms, quote)


def estimate(symbol, side, qty, now=None, *, close_ms=None):
    """Indicative cash only. A positive amount is a receipt. Never sum into book P&L."""
    now = int(time.time() * 1000) if now is None else now
    quote = _quotes.get(symbol)
    if not quote or side not in (-1, 1) or not math.isfinite(qty) or qty <= 0:
        return {}
    event, due, rate, price, index = quote
    if not (-5000 <= now - event <= 90_000 and due > now) or (close_ms and close_ms < due):
        return {}
    prior = _trend.get(symbol)
    # Never compare estimates for different funding cycles.
    change = ((rate-prior[2])*10000 if prior and prior[1] == due
              and 14*MINUTE <= event-prior[0] <= 17*MINUTE else None)
    return dict(funding_rate_estimate=rate, funding_estimate_usd=-side * qty * price * rate,
                funding_quote_ms=event, next_funding_ms=due,
                funding_basis_bp=(price/index-1)*10000, funding_change_bp=change,
                funding_stage=payment_stage(side*rate, due-now),
                funding_review=side * rate >= .01 and due - now <= 30 * MINUTE)


def checkpoints(start, end, db=DB):
    """Last quote visible by each horizon within 90s, even if the projected schedule later changes."""
    best = {}
    for now, quotes in snapshots(start - 61 * MINUTE - 30_000, end, db):
        for symbol, (event, due, rate, mark, index) in quotes.items():
            if not start <= due <= end:
                continue
            for minutes in (60, 30, 15, 5):
                target = due - minutes * MINUTE
                if 0 <= target - now <= 90_000 and event <= target:
                    best[symbol, due, minutes] = (now, rate, mark, index)
    return best
