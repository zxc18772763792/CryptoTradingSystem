"""Single paper-only example. Run with python -m core.research.xs_reversal_tracker."""
import argparse
import json
import math
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
import pandas as pd

from core.research.tracker_data_quality import funding_rate_sum
from core.utils.file_lock import advisory_file_lock

STATE = Path(__file__).resolve().parents[2] / "data/examples/xs_reversal.json"
HOUR = 3_600_000
DAY = 24 * HOUR
ROUND_TRIP_COST = 0.0015
EMA_SPAN = 21
MIN_COINS = 30


def reversal_signal(closes):
    ema = closes.ewm(span=EMA_SPAN, adjust=False, min_periods=10).mean()
    return ema.iloc[-1] / closes.iloc[-1] - 1.0


def pick_legs(signal):
    ranked = signal.dropna().sort_values(kind="mergesort")
    if len(ranked) < MIN_COINS:
        return None
    k = len(ranked) // 10
    return list(ranked.index[-k:]), list(ranked.index[:k])


def universe(get):
    active = {s["symbol"] for s in get("exchangeInfo")["symbols"]
              if s["contractType"] == "PERPETUAL" and s["quoteAsset"] == "USDT"
              and s["status"] == "TRADING"}
    tickers = sorted(get("ticker/24hr"), key=lambda t: -float(t["quoteVolume"]))
    symbols = [t["symbol"] for t in tickers if t["symbol"] in active][:50]
    if len(symbols) < MIN_COINS:
        raise ValueError("Too few active contracts")
    return symbols


def form(get, symbols, day, now):
    prices = {}
    for symbol in symbols:
        bars = get("klines", symbol=symbol, interval="1h", endTime=day-1, limit=200)
        if len(bars) < 50:
            continue
        index = [int(row[0]) for row in bars]
        if index != list(range(day-len(bars)*HOUR, day, HOUR)):
            continue
        values = [float(row[4]) for row in bars]
        if all(math.isfinite(v) and v > 0 for v in values):
            prices[symbol] = pd.Series(values, index=index)
    if len(prices) < MIN_COINS:
        return None
    frame = pd.DataFrame(prices).sort_index()
    longs, shorts = pick_legs(reversal_signal(frame))
    return {"entry_ms": day, "late": now-day > HOUR//2, "status": "open",
            "longs": {s: float(frame[s].iloc[-1]) for s in longs},
            "shorts": {s: float(frame[s].iloc[-1]) for s in shorts}}


def settle(get, book):
    start = book["entry_ms"]
    end = start + DAY
    total = 0.0
    for side, sign in (("longs", 1), ("shorts", -1)):
        for symbol, entry in book[side].items():
            bars = get("klines", symbol=symbol, interval="1h", startTime=end-HOUR, limit=1)
            if not bars or int(bars[0][0]) != end-HOUR:
                return
            price = float(bars[0][4])
            rows = get("fundingRate", symbol=symbol, startTime=start+1, endTime=end, limit=1000)
            if not rows or not math.isfinite(price) or price <= 0:
                return
            funding = funding_rate_sum(rows, start, end, symbol=symbol)
            total += sign * (price/entry - 1 - funding) / (2 * len(book[side]))
    book.update(status="settled", net=total-ROUND_TRIP_COST)


def read(path):
    return json.loads(path.read_text(encoding="utf8")) if path.exists() else {"books": {}}


def save(path, state):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, allow_nan=False), encoding="utf8")
    tmp.replace(path)


def update(get, now, path=STATE):
    day = now // DAY * DAY
    with advisory_file_lock(path):
        state = read(path)
        if "symbols" not in state:
            state["symbols"] = universe(get)
            save(path, state)
        books = state["books"]
        if str(day) not in books:
            book = form(get, state["symbols"], day, now)
            if book:
                books[str(day)] = book
                save(path, state)
        for book in books.values():
            age = now - book["entry_ms"]
            if book["status"] == "open" and age >= DAY + 300_000:
                if age > 4 * DAY:
                    book["status"] = "unresolved"
                else:
                    settle(get, book)
                save(path, state)


def summary(path=None):
    books = list(read(path or STATE)["books"].values())
    returns = [b["net"] for b in books if b["status"] == "settled" and not b["late"]]
    latest = books[-1] if books else None
    status = {"open": "模拟持仓", "settled": "已结算", "unresolved": "数据不足"}
    return {"name": "横截面反转 · 纸盘", "status": status[latest["status"]] if latest else "待启动",
            "samples": len(returns), "mean_net": sum(returns)/len(returns) if returns else None,
            "date": datetime.fromtimestamp(latest["entry_ms"]/1000, timezone.utc).date().isoformat() if latest else None,
            "late": bool(latest and latest["late"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--watch", action="store_true", help="check every five minutes")
    args = parser.parse_args()
    with httpx.Client(base_url="https://fapi.binance.com/fapi/v1/", timeout=20) as client:
        def get(endpoint, **params):
            response = client.get(endpoint, params=params)
            response.raise_for_status()
            return response.json()

        while True:
            try:
                update(get, int(time.time()*1000))
                print(summary(), flush=True)
            except (httpx.HTTPError, ValueError, KeyError) as exc:
                if not args.watch:
                    raise
                print("Paper update failed:", type(exc).__name__, flush=True)
            if not args.watch:
                break
            time.sleep(300)


if __name__ == "__main__":
    main()
