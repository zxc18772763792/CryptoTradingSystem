"""Public market and reference data with time and raw-response evidence."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, is_dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from core.research.quant_execution import Book, Funding, Instrument, decimal, order_levels, utc_now

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "data/research/quant_strategy_research"
BINANCE = "https://fapi.binance.com"
BYBIT = "https://api.bybit.com"
DERIBIT = "https://www.deribit.com/api/v2/public"
DAY = timedelta(days=1)


def millis(value: datetime) -> int:
    if value.tzinfo is None:
        raise ValueError("Missing timezone")
    return int(value.timestamp() * 1000)


def from_ms(value: int | str) -> datetime:
    return datetime.fromtimestamp(int(value) / 1000, timezone.utc)


def json_default(value):
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (Decimal, Path)):
        return str(value)
    if is_dataclass(value) and not isinstance(value, type):
        return asdict(value)
    raise TypeError(type(value).__name__)


def json_bytes(value, *, pretty=False) -> bytes:
    return json.dumps(
        value, default=json_default, ensure_ascii=False, allow_nan=False,
        indent=2 if pretty else None, sort_keys=True,
    ).encode("utf-8")


def digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def matches_text_digest(raw: bytes, expected: str) -> bool:
    """Accept Git checkout line endings without changing an existing text fingerprint."""
    lf = raw.replace(b"\r\n", b"\n")
    return expected in {digest(raw), digest(lf), digest(lf.replace(b"\n", b"\r\n"))}


def atomic_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        tmp = Path(out.name)
        out.write(data)
    try:
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def write_json(path: Path, value) -> None:
    atomic_bytes(path, json_bytes(value, pretty=True) + b"\n")


@dataclass(frozen=True)
class Response:
    url: str
    sent_ms: int
    received_ms: int
    rtt_ms: float
    sha256: str
    raw: bytes

    @property
    def json(self):
        return json.loads(self.raw)

    def metadata(self) -> dict:
        return {
            "url": self.url, "sent_at": from_ms(self.sent_ms), "seen_at": from_ms(self.received_ms),
            "rtt_ms": round(self.rtt_ms, 3), "sha256": self.sha256,
            "raw_path": f"raw/{self.sha256}.bin",
        }


class PublicData:
    def __init__(self, root: Path = DATA):
        self.root = root

    def get(self, endpoint: str, **params) -> Response:
        url = f"{endpoint}?{urlencode(params)}" if params else endpoint
        for attempt in range(3):
            started = utc_now()
            monotonic = time.monotonic()
            try:
                req = Request(url, headers={"User-Agent": "QuantResearch/1.0"})
                with urlopen(req, timeout=8) as reply:
                    raw = reply.read()
                received = utc_now()
                response = Response(
                    url, millis(started), millis(received), (time.monotonic() - monotonic) * 1000,
                    digest(raw), raw,
                )
                path = self.root / "raw" / f"{response.sha256}.bin"
                if not path.exists():
                    atomic_bytes(path, raw)
                return response
            except (HTTPError, URLError, TimeoutError) as exc:
                if attempt == 2 or isinstance(exc, HTTPError) and exc.code < 500 and exc.code != 429:
                    raise
                time.sleep(0.35 * (attempt + 1))
        raise AssertionError("unreachable")


def bybit_result(response: Response):
    body = response.json
    if body.get("retCode") != 0:
        raise ValueError(f"Bybit {body.get('retCode')}: {body.get('retMsg')}")
    return body["result"]


def parse_instrument(venue: str, row: dict) -> Instrument:
    if venue == "binance":
        if row["contractType"] != "PERPETUAL" or row["status"] != "TRADING":
            raise ValueError("inactive_instrument")
        rules = {rule["filterType"]: rule for rule in row["filters"]}
        lot = rules["MARKET_LOT_SIZE"]
        base, quote, settle = row["baseAsset"], row["quoteAsset"], row["marginAsset"]
        step, minimum, maximum = (decimal(lot[k]) for k in ("stepSize", "minQty", "maxQty"))
        min_notional = decimal(rules["MIN_NOTIONAL"]["notional"])
    else:
        if row["contractType"] != "LinearPerpetual" or row["status"] != "Trading":
            raise ValueError("inactive_instrument")
        base, quote, settle = row["baseCoin"], row["quoteCoin"], row["settleCoin"]
        lot = row["lotSizeFilter"]
        step, minimum, maximum = (decimal(lot[k]) for k in ("qtyStep", "minOrderQty", "maxMktOrderQty"))
        min_notional = decimal(lot["minNotionalValue"])
    if quote != "USDT" or settle != "USDT" or step <= 0:
        raise ValueError("incompatible_instrument")
    # Venue-native base units keep bundled tickers distinct unless an audited alias is available.
    return Instrument(venue, row["symbol"], base, step, minimum, min_notional, maximum)


def instrument_set(client: PublicData, wanted: list[tuple[str, str]]) -> tuple[dict, dict]:
    instruments, metadata = {}, {}
    binance = {symbol for venue, symbol in wanted if venue == "binance"}
    if binance:
        raw = client.get(f"{BINANCE}/fapi/v1/exchangeInfo")
        rows = {r["symbol"]: r for r in raw.json["symbols"] if r["symbol"] in binance}
        for symbol in sorted(binance):
            if symbol not in rows:
                continue
            try:
                item = parse_instrument("binance", rows[symbol])
            except ValueError:
                continue
            instruments[item.key] = item
            metadata[item.key] = {"source": raw.metadata(), "spec": rows[symbol]}
    for symbol in sorted({s for v, s in wanted if v == "bybit"}):
        raw = client.get(f"{BYBIT}/v5/market/instruments-info", category="linear", symbol=symbol)
        rows = bybit_result(raw)["list"]
        if not rows:
            continue
        item = parse_instrument("bybit", rows[0])
        instruments[item.key] = item
        metadata[item.key] = {"source": raw.metadata(), "spec": rows[0]}
    return instruments, metadata


def exchange_clock(client: PublicData, venue: str) -> tuple[float, float, dict]:
    if venue == "binance":
        raw = client.get(f"{BINANCE}/fapi/v1/time")
        server = int(raw.json["serverTime"])
    else:
        raw = client.get(f"{BYBIT}/v5/market/time")
        server = int(bybit_result(raw)["timeNano"]) / 1_000_000
    offset = server - (raw.sent_ms + raw.received_ms) / 2
    uncertainty = raw.rtt_ms / 2 + 2
    return offset, uncertainty, {**raw.metadata(), "server_ms": server, "offset_ms": offset, "uncertainty_ms": uncertainty}


def capture_books(client: PublicData, instruments: dict[str, Instrument]) -> tuple[dict[str, Book], dict]:
    def fetch(item: Instrument) -> Response:
        if item.venue == "binance":
            return client.get(f"{BINANCE}/fapi/v1/depth", symbol=item.symbol, limit=100)
        return client.get(f"{BYBIT}/v5/market/orderbook", category="linear", symbol=item.symbol, limit=100)

    books = {}
    evidence = {"clocks": {}, "books": {}, "errors": {}}
    venues = {item.venue for item in instruments.values()}
    calibrated = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        jobs = {venue: [pool.submit(exchange_clock, client, venue) for _ in range(3)] for venue in venues}
        for venue, measurements in jobs.items():
            valid = []
            for job in measurements:
                try:
                    valid.append(job.result())
                except (OSError, ValueError, KeyError) as exc:
                    evidence["errors"][f"{venue}:clock"] = str(exc)
            if valid:
                offset, uncertainty, chosen = min(valid, key=lambda result: result[1])
                calibrated[venue] = (offset, uncertainty)
                evidence["clocks"][venue] = {**chosen, "samples": [sample[2] for sample in valid]}
    with ThreadPoolExecutor(max_workers=min(24, max(4, len(instruments) + 2))) as pool:
        requests = {key: pool.submit(fetch, item) for key, item in instruments.items()}
        for key, job in requests.items():
            try:
                raw = job.result()
                evidence["books"][key] = raw.metadata()
                item = instruments[key]
                offset, uncertainty = calibrated[item.venue]
                if item.venue == "binance":
                    row = raw.json
                    bids, asks, stamp, seq = row["bids"], row["asks"], row["T"], row["lastUpdateId"]
                else:
                    row = bybit_result(raw)
                    bids, asks, stamp, seq = row["b"], row["a"], row["cts"], row["u"]
                books[key] = Book(
                    item, order_levels(bids, True), order_levels(asks, False), int(stamp),
                    raw.received_ms, offset, uncertainty, str(seq), raw.sha256,
                )
            except (OSError, ValueError, KeyError, TypeError) as exc:
                evidence["errors"][key] = str(exc)
    return books, evidence


def funding_history(client: PublicData, item: Instrument, start: datetime, end: datetime) -> tuple[list[Funding], list[dict]]:
    lo, hi = millis(start), millis(end) - 1
    results = {}
    evidence = []
    while lo <= hi:
        if item.venue == "binance":
            raw = client.get(f"{BINANCE}/fapi/v1/fundingRate", symbol=item.symbol, startTime=lo, endTime=hi, limit=1000)
            rows = raw.json
            time_key, page_limit = "fundingTime", 1000
        else:
            raw = client.get(
                f"{BYBIT}/v5/market/funding/history", category="linear", symbol=item.symbol,
                startTime=lo, endTime=hi, limit=200,
            )
            rows = bybit_result(raw)["list"]
            time_key, page_limit = "fundingRateTimestamp", 200
        evidence.append(raw.metadata())
        for row in rows:
            timestamp = int(row[time_key])
            if not lo <= timestamp <= hi or timestamp in results:
                raise ValueError("invalid_funding_pagination")
            raw_mark = row.get("markPrice")
            results[timestamp] = Funding(
                item.key, from_ms(timestamp), decimal(row["fundingRate"]),
                decimal(raw_mark) / item.multiplier if raw_mark not in (None, "") else None, raw.sha256,
            )
        if len(rows) < page_limit:
            break
        timestamps = [int(row[time_key]) for row in rows]
        if item.venue == "binance":
            lo = max(timestamps) + 1
        else:
            hi = min(timestamps) - 1
    return [results[t] for t in sorted(results)], evidence


def ticker(client: PublicData, item: Instrument) -> tuple[dict, dict]:
    if item.venue == "binance":
        raw = client.get(f"{BINANCE}/fapi/v1/premiumIndex", symbol=item.symbol)
        return raw.json, raw.metadata()
    raw = client.get(f"{BYBIT}/v5/market/tickers", category="linear", symbol=item.symbol)
    return bybit_result(raw)["list"][0], raw.metadata()


def dvol_history(client: PublicData, asset: str, start: datetime, end: datetime) -> tuple[dict[date, float], list[dict]]:
    cursor = start
    out = {}
    sources = []
    while cursor < end:
        stop = min(cursor + 180 * DAY, end)
        raw = client.get(
            f"{DERIBIT}/get_volatility_index_data", currency=asset,
            start_timestamp=millis(cursor), end_timestamp=millis(stop) - 1, resolution="1D",
        )
        sources.append(raw.metadata())
        data = raw.json["result"]
        if data.get("continuation"):
            raise ValueError("unexpected_dvol_pagination")
        for stamp, _, _, _, close in data["data"]:
            t = from_ms(stamp)
            if not cursor <= t < stop or t.time() != datetime.min.time() or t.date() in out or close <= 0:
                raise ValueError("invalid_dvol_candle")
            out[t.date()] = float(close)
        cursor = stop
    return out, sources


def binance_daily(client: PublicData, symbol: str, days: int, end: datetime) -> tuple[list, dict]:
    raw = client.get(
        f"{BINANCE}/fapi/v1/klines", symbol=symbol, interval="1d", limit=days,
        endTime=millis(end) - 1,
    )
    rows = raw.json
    if not isinstance(rows, list) or any(int(row[6]) >= millis(end) for row in rows):
        raise ValueError("invalid_closed_daily_bars")
    return rows, raw.metadata()


def daily_basis_history(client: PublicData, item: Instrument, end: datetime, days: int = 91) -> tuple[dict, list[dict]]:
    """Use fixed 01:00 UTC mark-bar opens as a historical basis-risk proxy."""
    cursor = end - days * DAY
    prices, sources = {}, []
    while cursor < end:
        stop = min(cursor + 25 * DAY, end)
        if item.venue == "binance":
            raw = client.get(
                f"{BINANCE}/fapi/v1/markPriceKlines", symbol=item.symbol, interval="1h",
                startTime=millis(cursor), endTime=millis(stop) - 1, limit=600,
            )
            rows = raw.json
        else:
            raw = client.get(
                f"{BYBIT}/v5/market/mark-price-kline", category="linear", symbol=item.symbol,
                interval="60", start=millis(cursor), end=millis(stop) - 1, limit=600,
            )
            rows = bybit_result(raw)["list"]
        sources.append(raw.metadata())
        for row in rows:
            t = from_ms(row[0])
            if cursor <= t < stop and t.hour == 1 and t.minute == 0:
                prices[t.date()] = decimal(row[1]) / item.multiplier
        cursor = stop
    return prices, sources


def bybit_settlement_mark_proxy(client: PublicData, item: Instrument, time: datetime) -> dict:
    """A one-minute mark open is an estimate, never an exact settlement mark."""
    start = millis(time.replace(second=0, microsecond=0))
    raw = client.get(
        f"{BYBIT}/v5/market/mark-price-kline", category="linear", symbol=item.symbol,
        interval="1", start=start, end=start + 59_999, limit=1,
    )
    rows = bybit_result(raw)["list"]
    if len(rows) != 1 or int(rows[0][0]) != start:
        raise ValueError("missing_minute_mark")
    mark = decimal(rows[0][1]) / item.multiplier
    if mark <= 0:
        raise ValueError("invalid_minute_mark")
    return {"mark": mark, "precision": "minute_open_proxy", "source": raw.metadata()}
