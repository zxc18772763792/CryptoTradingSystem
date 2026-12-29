"""Read-only 4h discovery screens. Use identical masks for the board and its trailing audit."""
from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

BAR = pd.Timedelta(hours=4)
DAY = 6
WINDOW = 20
LOOKBACK_DAYS = 30
MIN_PEERS = 5
MIN_TURNOVER = 1_000_000


def _history(mask: pd.DataFrame, forward: pd.DataFrame, benchmark: pd.Series) -> dict:
    """Take the first hit per coin, then skip hits until its 24h window ends."""
    hits = mask.iloc[-(LOOKBACK_DAYS * DAY + 1):-DAY]
    outcomes = forward.loc[hits.index].to_numpy()
    comparison = benchmark.loc[hits.index].to_numpy()
    next_allowed = np.zeros(len(hits.columns), dtype=int)
    returns, excess = [], []
    total = 0
    for t, coin in zip(*np.nonzero(hits.to_numpy(dtype=bool))):
        if t < next_allowed[coin]:
            continue
        next_allowed[coin] = t + DAY
        total += 1
        value = outcomes[t, coin]
        if np.isfinite(value) and np.isfinite(comparison[t]):
            returns.append(value)
            excess.append(value - comparison[t])
    return {
        "hits": total,
        "count": len(returns),
        "median_return": float(np.median(returns)) if returns else None,
        "median_excess": float(np.median(excess)) if returns else None,
        "beat_rate": float(np.mean(np.array(excess) > 0)) if returns else None,
    }


def build_closed_bar_screens(
    frames: Mapping[str, pd.DataFrame], rows: Sequence[Mapping[str, Any]], now: datetime,
) -> tuple[dict, dict]:
    """Align to Binance UTC open times. Never let a partial bar or a gap stand in for a close."""
    end = pd.to_datetime(now, utc=True).floor("4h")
    grid = pd.date_range(end=end - BAR, periods=LOOKBACK_DAYS * DAY + WINDOW + DAY, freq=BAR)
    fields = ["close", "high", "low", "volume"]
    aligned = {}
    for row in rows:
        symbol = row["symbol"]
        frame = frames.get(symbol)
        if (not row.get("alt_eligible") or row.get("is_alpha") or frame is None
                or not isinstance(frame.index, pd.DatetimeIndex) or not set(fields).issubset(frame)):
            continue
        part = frame.sort_index().iloc[-len(grid) - 2:][fields].copy()
        part.index = pd.to_datetime(part.index, utc=True)
        part = part[~part.index.duplicated(keep="last")].reindex(grid)
        aligned[symbol] = part.apply(pd.to_numeric, errors="coerce").astype(float)
    summary = {"closed_at": end.isoformat(), "days": LOOKBACK_DAYS, "ready": 0, "liquid": 0,
               "median_24h": None, "advancing": 0, "history": {}}
    if not aligned:
        return summary, {}

    panel = pd.concat(aligned, axis=1).replace([np.inf, -np.inf], np.nan)
    close, high, low, volume = (panel.xs(key, axis=1, level=1) for key in fields)
    good = (low > 0) & (low <= close) & (high >= close) & (volume > 0)
    close = close.where(good)
    ma = close.rolling(WINDOW).mean()
    prior_top = high.shift().rolling(WINDOW).max()
    ratio = volume / volume.shift().rolling(WINDOW).mean().where(lambda x: x > 0)
    turnover = (close * volume).rolling(WINDOW).mean()
    ret = close / close.shift(DAY) - 1
    ready = close.rolling(WINDOW + DAY).count().eq(WINDOW + DAY)
    liquid = ready & (turnover >= MIN_TURNOVER)
    median = ret.where(liquid).median(axis=1).where(liquid.sum(axis=1) >= MIN_PEERS)
    relative = ret.sub(median, axis=0)
    checks = {
        "breakout": [close > prior_top, ratio >= 1.5],
        "pullback": [ma > ma.shift(DAY), close < close.shift(), low <= ma * 1.01,
                     close >= ma, ratio < 1],
        "strength": [ret > 0, relative >= 0.02, close > ma],
    }
    # Use membership known at the screen time, never tomorrow's liquidity ranking.
    forward = (close.shift(-DAY) / close - 1).where(good.rolling(DAY).sum().shift(-DAY).eq(DAY))
    peers = forward.where(liquid)
    benchmark = peers.median(axis=1).where(peers.count(axis=1) >= MIN_PEERS)
    matches = {}
    for key, tests in checks.items():
        matches[key] = liquid & np.logical_and.reduce(tests)
        summary["history"][key] = _history(matches[key], forward, benchmark)
    summary.update(
        ready=int(ready.iloc[-1].sum()), liquid=int(liquid.iloc[-1].sum()),
        median_24h=float(median.iloc[-1]) if pd.notna(median.iloc[-1]) else None,
        advancing=int(((ret > 0) & liquid).iloc[-1].sum()),
    )
    result = {}
    for symbol in ready.columns[ready.iloc[-1]]:
        price = float(close[symbol].iloc[-1])
        current = [key for key, mask in matches.items() if mask[symbol].iloc[-1]]
        # A first valid bar after a gap cannot establish a change of state.
        comparable = [key for key in matches if ready[symbol].iloc[-2]
                      and (key != "strength" or median.iloc[-2:].notna().all())]
        previous = [key for key in comparable if matches[key][symbol].iloc[-2]]
        result[symbol] = {
            "close": price,
            "change_4h": float(price / close[symbol].iloc[-2] - 1),
            "change_24h": float(ret[symbol].iloc[-1]),
            "relative": float(relative[symbol].iloc[-1]) if pd.notna(median.iloc[-1]) else None,
            "ma20": float(ma[symbol].iloc[-1]),
            "ma20_prev": float(ma[symbol].iloc[-1 - DAY]),
            "prior_high": float(prior_top[symbol].iloc[-1]),
            "low": float(low[symbol].iloc[-1]),
            "volume_ratio": float(ratio[symbol].iloc[-1]),
            "turnover": float(turnover[symbol].iloc[-1]),
            "liquid": bool(liquid[symbol].iloc[-1]),
            "matches": current,
            "entered": [key for key in current if key in comparable and key not in previous],
            "exited": [key for key in previous if key not in current],
            "checks": {key: [bool(test[symbol].iloc[-1]) for test in tests] for key, tests in checks.items()},
            "closes": close[symbol].tail(WINDOW + DAY).tolist(),
        }
    return summary, result
