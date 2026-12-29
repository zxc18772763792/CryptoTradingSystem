"""Where a mirror's orders go.

``DryRunVenue`` places nothing: a market order is filled by walking the live public order book at that moment,
a stop is simulated on closed 1-minute bars. ``BinanceVenue`` trades a Binance USDⓈ-M account (Binance Demo
Trading or a real sub-account) through ccxt's ``binanceusdm`` class, which is perpetual/futures only, so the
``defaultType=future`` trap of later ccxt versions (docs: memory ccxt-future-semantics-pin) does not apply.

Both share ``PublicMarket`` for exchange rules, mark prices and funding history, read from the public mainnet API
through the project's proxy settings. Funding per leg is an estimate from the public rate history in every mode;
the account's real funding is reconciled separately.
"""
from __future__ import annotations

import logging
import math
import os
import re
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from typing import Any, Dict, Iterable, List, Optional, Tuple

from core.observability.execution_latency import Span

FAPI = "https://fapi.binance.com"
TAKER_FEE = 0.0005
STOP_SLIPPAGE = 0.001      # dry run: a triggered stop fills this far beyond its trigger (or the gap open)
BOOK_LIMIT = 50
RULES_TTL_SEC = 6 * 3600
FUNDING_CACHE_MS = 60_000
FUNDING_CACHE_SYMBOLS = 256
POSITION_READ_TIMEOUT_MS = 4_000
POSITION_READ_RETRY_DELAY_SEC = 0.25


class VenueError(RuntimeError):
    """An order or read that did not complete; the engine retries or records it."""


class OrderRejected(VenueError):
    """The exchange or local validation definitively rejected submission."""

    def __init__(self, message: str, *, code: Optional[str] = None):
        super().__init__(message)
        self.code = code


class StopInactive(VenueError):
    """The protective order ended with no execution."""


TERMINAL_ORDERS = {"closed", "filled", "canceled", "cancelled", "rejected", "expired", "expired_in_match"}
INACTIVE_STOPS = {"CANCELED", "CANCELLED", "EXPIRED", "REJECTED"}


REJECTED_ORDER_CODES = {
    "-1008", "-1013", "-1021", "-1022", "-1100", "-1102", "-1111", "-1116", "-1121",
    "-2014", "-2015", "-2018", "-2019", "-2021", "-2022", "-2024", "-2027", "-4061", "-4164",
}


def _submission_error(exc: Exception, action: str) -> VenueError:
    # Duplicate client IDs and ambiguous server errors can refer to an accepted order.
    code = re.search(r'"code"\s*:\s*(-\d+)', str(exc))
    kind = type(exc).__name__
    if (code and code[1] in REJECTED_ORDER_CODES) or kind in {
            "InvalidNonce", "InsufficientFunds", "AuthenticationError", "BadSymbol"}:
        return OrderRejected(f"{action} rejected: {code[1] if code else kind}", code=code[1] if code else None)
    return VenueError(f"{action} unconfirmed: {kind}")


def _order_missing(exc: Exception) -> bool:
    return "-2013" in str(exc) or type(exc).__name__ == "OrderNotFound"


def signed_positions(rows: Iterable[Dict[str, Any]]) -> Dict[str, float]:
    """Read one-way positions, preserving Binance's signed quantities."""
    out: Dict[str, float] = {}
    for row in rows:
        raw = row.get("info") or {}
        amount = raw.get("positionAmt")
        if amount is None:
            qty = float(row.get("contracts") or 0)
            side = row.get("side")
            if qty and side not in ("long", "short"):
                raise VenueError("position side unavailable")
            amount = qty if side == "long" else -qty
        qty = float(amount)
        if not math.isfinite(qty):
            raise VenueError("invalid position quantity")
        if not qty:
            continue
        symbol = raw.get("symbol") or row.get("symbol")
        if not symbol or symbol in out or raw.get("positionSide", "BOTH") != "BOTH":
            raise VenueError("positions are not a unique one-way book")
        out[symbol] = qty
    return out


@dataclass
class Fill:
    qty: float                 # base quantity traded (positive)
    price: float               # average price
    fee: float                 # USDT
    order_id: str
    at_ms: int
    info: Dict[str, Any] = field(default_factory=dict)


def _now_ms() -> int:
    return int(time.time() * 1000)


class PublicMarket:
    """Public USDⓈ-M endpoints (rules, books, 1m bars, marks, funding)."""

    def __init__(self, session=None):
        if session is None:
            import requests

            from config.settings import settings
            from core.utils.proxy_env import ensure_proxy_env

            ensure_proxy_env(settings)
            session = requests.Session()
        self.session = session
        self._rules: Optional[Dict[str, Dict[str, Any]]] = None
        self._rules_at = 0.0
        self._funding_cache: OrderedDict[str, Tuple[int, List[Tuple[int, float]]]] = OrderedDict()

    def get(self, path: str, **params: Any) -> Any:
        import requests

        for attempt in range(3):
            try:
                response = self.session.get(FAPI + path, params=params or None, timeout=10)
                if response.status_code >= 400:
                    raise VenueError(f"http_{response.status_code}:{path}")
                return response.json()
            except (requests.ConnectionError, requests.Timeout) as exc:
                if attempt == 2:
                    raise VenueError(f"transport:{type(exc).__name__}:{path}") from exc
                time.sleep(1 + attempt)
        raise VenueError("unreachable")

    def rules(self, symbol: str) -> Optional[Dict[str, Any]]:
        if self._rules is None or time.time() - self._rules_at > RULES_TTL_SEC:
            out: Dict[str, Dict[str, Any]] = {}
            for s in self.get("/fapi/v1/exchangeInfo")["symbols"]:
                f = {x["filterType"]: x for x in s.get("filters", [])}
                lot = f.get("MARKET_LOT_SIZE") or f.get("LOT_SIZE") or {}
                out[s["symbol"]] = {
                    "status": s.get("status"), "contract": s.get("contractType"),
                    "step": float(lot.get("stepSize") or 0), "min_qty": float(lot.get("minQty") or 0),
                    "max_qty": float(lot.get("maxQty") or 0) or math.inf,
                    "tick": float((f.get("PRICE_FILTER") or {}).get("tickSize") or 0),
                    "min_notional": float((f.get("MIN_NOTIONAL") or {}).get("notional") or 5.0),
                }
            self._rules, self._rules_at = out, time.time()
        return self._rules.get(symbol)

    def book(self, symbol: str) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]]]:
        d = self.get("/fapi/v1/depth", symbol=symbol, limit=BOOK_LIMIT)
        bids = [(float(p), float(q)) for p, q in d.get("bids", [])]
        asks = [(float(p), float(q)) for p, q in d.get("asks", [])]
        if not bids or not asks:
            raise VenueError(f"empty_book:{symbol}")
        return bids, asks

    def mid(self, symbol: str) -> float:
        bids, asks = self.book(symbol)
        return (bids[0][0] + asks[0][0]) / 2

    def marks(self, symbols: Iterable[str]) -> Dict[str, float]:
        wanted = set(symbols)
        if not wanted:
            return {}
        rows = self.get("/fapi/v1/premiumIndex")
        return {r["symbol"]: float(r["markPrice"]) for r in rows if r.get("symbol") in wanted and float(r.get("markPrice") or 0) > 0}

    def klines_1m(self, symbol: str, start_ms: int, end_ms: int) -> List[List[float]]:
        """Closed 1m bars [open_ms, open, high, low, close] with open in [start_ms, end_ms)."""
        out: List[List[float]] = []
        cursor = start_ms
        while cursor < end_ms:
            rows = self.get("/fapi/v1/klines", symbol=symbol, interval="1m", startTime=cursor, limit=1000)
            if not rows:
                break
            for r in rows:
                t = int(r[0])
                if t >= end_ms:
                    break
                out.append([t, float(r[1]), float(r[2]), float(r[3]), float(r[4])])
            nxt = int(rows[-1][0]) + 60_000
            if nxt <= cursor or len(rows) < 1000:
                break
            cursor = nxt
        return out

    def funding(self, symbol: str, side: int, qty: float, start_ms: int, end_ms: int) -> float:
        """Cash funding of a position over (start_ms, end_ms]: positive rate, longs pay and shorts receive.

        Only the ``limit`` form is used: the time-window form of fundingRate is refused by Binance's WAF
        (memory binance-funding-time-jitter); 1000 rows cover about 333 days of 8-hour settlements."""
        if end_ms <= start_ms:
            return 0.0
        fetched_at = _now_ms()
        cached = self._funding_cache.get(symbol)
        if cached and end_ms <= cached[0] and 0 <= fetched_at - cached[0] < FUNDING_CACHE_MS:
            rows = cached[1]
        else:
            response = self.get("/fapi/v1/fundingRate", symbol=symbol, limit=1000)
            rows = [(int(row["fundingTime"]), float(row["fundingRate"]) * float(row["markPrice"]))
                    for row in response if float(row.get("markPrice") or 0) > 0]
            self._funding_cache[symbol] = (fetched_at, rows)
        self._funding_cache.move_to_end(symbol)
        if len(self._funding_cache) > FUNDING_CACHE_SYMBOLS:
            self._funding_cache.popitem(last=False)
        return -side * qty * math.fsum(cash for at, cash in rows if start_ms < at <= end_ms)


def walk_book(levels: List[Tuple[float, float]], qty: float) -> Tuple[float, bool]:
    """Average price of taking ``qty`` from one side of the book; True if the book ran out (rest at +-1%)."""
    remaining, cost = qty, 0.0
    last = levels[0][0]
    for price, size in levels:
        take = min(remaining, size)
        cost += take * price
        remaining -= take
        last = price
        if remaining <= 1e-15:
            return cost / qty, False
    direction = 1 if len(levels) < 2 or levels[-1][0] >= levels[0][0] else -1
    cost += remaining * last * (1 + 0.01 * direction)
    return cost / qty, True


class DryRunVenue:
    """No orders: fills against the live book, stops on closed 1m bars."""

    mode = "dry_run"

    def __init__(self, market: Optional[PublicMarket] = None):
        self.market = market or PublicMarket()

    def rules(self, symbol: str) -> Optional[Dict[str, Any]]:
        return self.market.rules(symbol)

    def prepare(self, symbol: str, leverage: int) -> None:
        return None

    def mid(self, symbol: str) -> float:
        return self.market.mid(symbol)

    def book(self, symbol: str) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]]]:
        return self.market.book(symbol)

    def market_order(self, symbol: str, side: int, qty: float, reduce_only: bool, client_id: str) -> Fill:
        bids, asks = self.market.book(symbol)
        price, exhausted = walk_book(asks if side > 0 else bids, qty)
        return Fill(qty=qty, price=price, fee=qty * price * TAKER_FEE, order_id=f"dry-{client_id}", at_ms=_now_ms(),
                    info={"book_exhausted": exhausted, "best": (asks if side > 0 else bids)[0][0]})

    def find_order(self, symbol: str, client_id: str) -> Optional[Fill]:
        return None

    def place_stop(self, symbol: str, side: int, qty: float, stop_price: float, client_id: str) -> str:
        return f"dry-stop-{client_id}"

    def stop_triggered(self, leg: Dict[str, Any], now_ms: int) -> Optional[Fill]:
        stop = leg["stop"]
        start = int(stop.get("checked_to_ms") or leg["entry"]["at"])
        start = start // 60_000 * 60_000
        end = now_ms // 60_000 * 60_000          # bars that have closed
        if end <= start:
            return None
        bars = self.market.klines_1m(leg["symbol"], start, end)
        trigger = float(stop["price"])
        entry_at = int(leg["entry"]["at"])
        for t, o, h, l, _c in bars:
            if t + 60_000 <= entry_at:
                continue
            if leg["side"] < 0 and h >= trigger:   # short: buy stop above
                price = max(trigger, o if t >= entry_at else trigger) * (1 + STOP_SLIPPAGE)
            elif leg["side"] > 0 and l <= trigger:  # long: sell stop below
                price = min(trigger, o if t >= entry_at else trigger) * (1 - STOP_SLIPPAGE)
            else:
                continue
            qty = float(leg["qty"])
            return Fill(qty=qty, price=price, fee=qty * price * TAKER_FEE, order_id=str(stop.get("id")),
                        at_ms=t + 60_000, info={"bar_open_ms": t, "simulated": True})
        stop["checked_to_ms"] = bars[-1][0] + 60_000 if bars else start
        return None

    def cancel_stop(self, leg: Dict[str, Any], now_ms: int) -> Optional[Fill]:
        return self.stop_triggered(leg, now_ms)

    def marks(self, symbols: Iterable[str]) -> Dict[str, float]:
        return self.market.marks(symbols)

    def funding(self, symbol: str, side: int, qty: float, start_ms: int, end_ms: int) -> float:
        return self.market.funding(symbol, side, qty, start_ms, end_ms)

    def positions(self) -> Optional[Dict[str, float]]:
        return None


class BinanceVenue:
    """A Binance USDⓈ-M account: Binance Demo Trading (``demo``) or a real account (``live``).

    Isolated margin and fixed leverage per symbol; market orders carry the engine's client order id so an order
    whose response was lost can be found again; stops are reduce-only STOP_MARKET orders on the last price, which
    ccxt routes to Binance's conditional-order (algo) endpoint."""

    keep_stop_during_close = True
    requires_position_sync = True

    def __init__(self, mode: str, api_key: str, secret: str, market: Optional[PublicMarket] = None, exchange=None):
        if mode not in ("demo", "live"):
            raise ValueError(mode)
        self.mode = mode
        self.market = market or PublicMarket()
        if exchange is None:
            import ccxt

            exchange = ccxt.binanceusdm({
                "apiKey": api_key, "secret": secret, "enableRateLimit": True,
                "options": {"adjustForTimeDifference": True, "recvWindow": 10_000,
                            "fetchCurrencies": False},  # derive currencies from the USD-M markets
            })
            if mode == "demo":
                exchange.enable_demo_trading(True)
            proxy = os.environ.get("HTTPS_PROXY") or os.environ.get("https_proxy")
            if proxy:
                exchange.https_proxy = proxy
        self.ex = exchange
        self._prepared: Dict[str, int] = {}
        self._loaded = False
        self._one_way = False
        self.alert_context = None

    # -- helpers -----------------------------------------------------------------------------------------------
    def _load(self) -> None:
        if not self._loaded:
            self.ex.load_markets()
            self._loaded = True

    def _sym(self, symbol: str) -> str:
        self._load()
        found = self.ex.markets_by_id.get(symbol)
        if not found:
            raise VenueError(f"symbol_not_on_venue:{symbol}")
        market = found[0] if isinstance(found, list) else found
        return market["symbol"]

    def _fill_from_order(self, order: Dict[str, Any], symbol: str) -> Fill:
        qty = float(order.get("filled") or 0)
        price = float(order.get("average") or order.get("price") or 0)
        raw = order.get("info") or {}
        fill_at = raw.get("updateTime") or order.get("lastTradeTimestamp") or order.get("timestamp")
        timestamp_source = "exchange_order" if fill_at else "local_receipt"
        fee = 0.0
        fee_note = None
        try:
            trades = self.ex.fetch_my_trades(self._sym(symbol), params={"orderId": order["id"]})
            trade_qty = sum(float(t["amount"]) for t in trades)
            if qty > 0 and math.isclose(trade_qty, qty, rel_tol=1e-9, abs_tol=1e-12):
                price = sum(float(t["amount"]) * float(t["price"]) for t in trades) / qty
                fee, fee_note = self._fees_in_usdt(trades, qty * price)
                trade_times = [int(t["timestamp"]) for t in trades if t.get("timestamp")]
                if trade_times:
                    fill_at = max(trade_times)
                    timestamp_source = "exchange_trade"
            else:
                fee, fee_note = qty * price * TAKER_FEE, "estimated_incomplete_trades" if trades else "estimated_no_trades"
        except Exception:  # noqa: BLE001 - the order itself is the record; fees fall back to the taker rate
            fee, fee_note = qty * price * TAKER_FEE, "estimated_trades_unreadable"
        info = {"status": order.get("status"), "client_id": order.get("clientOrderId")}
        if fee_note:
            info["fee_note"] = fee_note
        info["timestamp_source"] = timestamp_source
        return Fill(qty=qty, price=price, fee=fee, order_id=str(order["id"]), at_ms=int(fill_at or _now_ms()),
                    info=info)

    def _fees_in_usdt(self, trades: List[Dict[str, Any]], notional: float) -> Tuple[float, Optional[str]]:
        """Trade fees in USDT. With the BNB fee discount on, Binance charges BNB: convert it at BNB's mark price.
        Any other fee asset, or a BNB price that cannot be read, falls back to the taker-rate estimate (marked)."""
        usdt, bnb, other = 0.0, 0.0, False
        for t in trades:
            fee = t.get("fee") or {}
            cost = float(fee.get("cost") or 0)
            currency = fee.get("currency")
            if not cost:
                continue
            if currency in (None, "USDT"):
                usdt += cost
            elif currency == "BNB":
                bnb += cost
            else:
                other = True
        if other:
            return notional * TAKER_FEE, "estimated_fee_asset"
        if bnb:
            try:
                price = float(self.market.marks(["BNBUSDT"])["BNBUSDT"])
            except Exception:  # noqa: BLE001
                return notional * TAKER_FEE, "estimated_bnb_price_unreadable"
            return usdt + bnb * price, "bnb_converted"
        return usdt, None

    # -- venue interface ---------------------------------------------------------------------------------------
    def rules(self, symbol: str) -> Optional[Dict[str, Any]]:
        rules = self.market.rules(symbol)
        if rules is None:
            return None
        try:
            self._sym(symbol)
        except VenueError:
            return {**rules, "status": "NOT_ON_VENUE"}
        return rules

    def _require_one_way(self) -> None:
        """The engine nets one position per symbol and closes with reduce-only orders: hedge mode breaks both."""
        if self._one_way:
            return
        if str(self.ex.fapiPrivateGetPositionSideDual().get("dualSidePosition")).lower() == "true":
            raise VenueError("hedge_mode_on: switch the futures account to one-way position mode")
        self._one_way = True

    def prepare(self, symbol: str, leverage: int) -> None:
        self._require_one_way()
        if self._prepared.get(symbol) == leverage:
            return
        sym = self._sym(symbol)
        try:
            self.ex.set_margin_mode("isolated", sym)
        except Exception as exc:  # noqa: BLE001 - "No need to change margin type" is success
            if "No need to change" not in str(exc) and "-4046" not in str(exc):
                raise VenueError(f"margin_mode:{exc}") from exc
        self.ex.set_leverage(int(leverage), sym)
        self._prepared[symbol] = leverage

    def mid(self, symbol: str) -> float:
        book = self.ex.fetch_order_book(self._sym(symbol), 5)
        if not book.get("bids") or not book.get("asks"):
            raise VenueError(f"empty_book:{symbol}")
        return (float(book["bids"][0][0]) + float(book["asks"][0][0])) / 2

    def _submit(self, symbol, sym, kind, side, qty, client_id, params):
        direction = "buy" if side > 0 else "sell"
        order, error = {}, None
        try:
            market = sym if sym is not None else self._sym(symbol)
            with Span(f"submit_ack.mirror.{self.mode}.{kind}") as timing:
                order = self.ex.create_order(market, kind, direction, qty, None, params)
                if not isinstance(order, dict) or not order.get("id"):
                    timing.outcome = "unknown"
                elif order.get("status") == "rejected":
                    timing.outcome = "rejected"
            return order
        except Exception as exc:
            error = _submission_error(exc, "stop" if kind == "STOP_MARKET" else "order")
            raise error from exc
        finally:
            # Notify on submission, not on trade retrieval or recovery (both can run repeatedly).
            if self.alert_context:
                try:
                    from core.order_alerts import order_notice

                    name, account = self.alert_context
                    status = "rejected" if isinstance(error, OrderRejected) else "unknown"
                    if order and order.get("id"):
                        status = order.get("status") or "open"
                    order_notice(mode=self.mode, exchange="binance", account=account, symbol=symbol,
                                 order_id=(order or {}).get("id") or client_id, side=direction, order_type=kind,
                                 amount=qty, strategy=f"镜像/{name}", status=status, filled=(order or {}).get("filled"),
                                 price=(order or {}).get("average"), reduce_only=params.get("reduceOnly"),
                                 trigger=params.get("stopPrice"), kind=f"mirror:{kind}")
                except Exception as exc:
                    logging.getLogger(__name__).warning("Mirror order alert unavailable: %s", type(exc).__name__)

    @staticmethod
    def _terminal(order: Dict[str, Any]) -> bool:
        return str(order.get("status") or (order.get("info") or {}).get("status") or "").lower() in TERMINAL_ORDERS

    def market_order(self, symbol: str, side: int, qty: float, reduce_only: bool, client_id: str) -> Fill:
        params = {"newClientOrderId": client_id, "newOrderRespType": "RESULT"}
        if reduce_only:
            params["reduceOnly"] = True
        sym = self._sym(symbol)
        order = self._submit(symbol, sym, "market", side, qty, client_id, params)
        if not self._terminal(order):
            order = self.ex.fetch_order(order["id"], sym)
        if not self._terminal(order):
            raise VenueError("order still working")
        return self._fill_from_order(order, symbol)

    def book(self, symbol: str) -> Tuple[List[Tuple[float, float]], List[Tuple[float, float]]]:
        return self.market.book(symbol)

    def find_order(self, symbol: str, client_id: str) -> Optional[Fill]:
        try:
            order = self.ex.fetch_order(None, self._sym(symbol), {"origClientOrderId": client_id})
        except Exception as exc:  # noqa: BLE001
            if _order_missing(exc):
                return None
            raise VenueError(f"find_order:{type(exc).__name__}") from exc
        return self._fill_from_order(order, symbol) if self._terminal(order) else None

    def external_reduce_only_close(self, symbol: str, side: int, qty: float, since_ms: int) -> Optional[Fill]:
        """Find a completed reduce-only account order that exactly flattened a mirror position.

        This is only used after position reconciliation observes that the mirror's entire signed
        quantity is gone. Exact order-side, reduce-only, and filled-quantity checks keep unrelated
        account trades from being booked into the mirror.
        """
        sym = self._sym(symbol)
        try:
            trades = self.ex.fetch_my_trades(sym, since=max(0, int(since_ms)), limit=1000)
        except Exception as exc:  # noqa: BLE001 - an unreadable trade history must leave the mismatch visible
            raise VenueError(f"external_close_history:{type(exc).__name__}") from exc

        expected_side = "buy" if side > 0 else "sell"
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for trade in trades:
            order_id = str(trade.get("order") or "")
            trade_side = str(trade.get("side") or "").lower()
            if order_id and trade_side == expected_side:
                grouped.setdefault(order_id, []).append(trade)

        candidates = sorted(
            grouped.items(),
            key=lambda item: max(int(trade.get("timestamp") or 0) for trade in item[1]),
            reverse=True,
        )
        for order_id, order_trades in candidates:
            traded_qty = sum(float(trade.get("amount") or 0) for trade in order_trades)
            if not math.isclose(traded_qty, float(qty), rel_tol=1e-9, abs_tol=1e-9):
                continue
            try:
                order = self.ex.fetch_order(order_id, sym)
            except Exception as exc:  # noqa: BLE001
                raise VenueError(f"external_close_order:{type(exc).__name__}") from exc
            info = order.get("info") or {}
            reduce_only = order.get("reduceOnly")
            if reduce_only is None:
                reduce_only = info.get("reduceOnly")
            reduce_only = str(reduce_only).strip().lower() in ("true", "1")
            if (str(order.get("id") or "") != order_id or not reduce_only
                    or str(order.get("side") or "").lower() != expected_side
                    or not self._terminal(order)):
                continue
            if not math.isclose(float(order.get("filled") or 0), float(qty), rel_tol=1e-9, abs_tol=1e-9):
                continue
            return self._fill_from_order(order, symbol)
        return None

    def find_stop(self, symbol: str, client_id: str) -> Optional[str]:
        try:
            raw = self.ex.fapiPrivateGetAlgoOrder({"clientAlgoId": client_id})
        except Exception as exc:  # noqa: BLE001
            if _order_missing(exc):
                return None
            raise
        if raw.get("symbol") not in (None, symbol) or raw.get("clientAlgoId") not in (None, client_id):
            raise VenueError("conditional order lookup returned a different order")
        if not raw.get("algoId"):
            raise VenueError("conditional order lookup has no algorithm ID")
        return str(raw["algoId"])

    def place_stop(self, symbol: str, side: int, qty: float, stop_price: float, client_id: str) -> str:
        params = {"stopPrice": stop_price, "reduceOnly": True, "workingType": "CONTRACT_PRICE", "clientAlgoId": client_id}
        order = self._submit(symbol, None, "STOP_MARKET", side, qty, client_id, params)
        if not order.get("id"):
            raise VenueError("stop response is missing the order ID")
        return str(order["id"])

    def _stop_fill(self, leg: Dict[str, Any], order: Dict[str, Any]) -> Optional[Fill]:
        info = order.get("info") or {}
        status = str(info.get("algoStatus") or order.get("status") or "").upper()
        actual = info.get("actualOrderId")
        if actual and str(actual) not in ("", "0"):
            real = self.ex.fetch_order(str(actual), self._sym(leg["symbol"]))
            if not self._terminal(real):
                raise VenueError(f"stop_execution_pending:{leg['symbol']}")
            if float(real.get("filled") or 0):
                return self._fill_from_order(real, leg["symbol"])
            raise StopInactive(f"stop_ended_without_fill:{leg['symbol']}")
        if status in INACTIVE_STOPS:
            raise StopInactive(f"stop_inactive:{leg['symbol']}:{status}")
        if status in ("FINISHED", "TRIGGERING", "TRIGGERED", "CLOSED", "FILLED"):
            raise VenueError(f"stop_triggered_without_fill:{leg['symbol']}")
        return None

    def stop_triggered(self, leg: Dict[str, Any], now_ms: int) -> Optional[Fill]:
        order = self.ex.fetch_order(str(leg["stop"]["id"]), self._sym(leg["symbol"]), {"trigger": True})
        return self._stop_fill(leg, order)

    def cancel_stop(self, leg: Dict[str, Any], now_ms: int) -> Optional[Fill]:
        sym = self._sym(leg["symbol"])
        stop_id = str(leg["stop"]["id"])
        try:
            with Span(f"cancel_ack.mirror.{self.mode}.stop") as timing:
                response = self.ex.cancel_order(stop_id, sym, {"trigger": True})
                info = (response or {}).get("info") or {}
                status = str(info.get("algoStatus") or (response or {}).get("status") or "").upper()
                if str(info.get("actualOrderId") or "") not in ("", "0") or status in (
                        "FINISHED", "TRIGGERING", "TRIGGERED", "CLOSED", "FILLED"):
                    timing.outcome = "trigger_race"
                elif status not in ("CANCELED", "CANCELLED") and not (
                        str(info.get("code")) == "200" and str(info.get("algoId")) == stop_id):
                    timing.outcome = "unconfirmed"
        except Exception:  # noqa: BLE001 - reconcile after an ambiguous reply or a concurrent trigger
            response = None
        if response:
            info = response.get("info") or {}
            actual_id = str(info.get("actualOrderId") or "")
            status = str(info.get("algoStatus") or response.get("status") or "").upper()
            if actual_id not in ("", "0") or status in ("FINISHED", "TRIGGERING", "TRIGGERED", "CLOSED", "FILLED"):
                return self._confirm_stop_ended(leg, response)
            if str(info.get("code")) == "200" and str(info.get("algoId")) == stop_id:
                return None
            if status in INACTIVE_STOPS:
                return None
        order = self.ex.fetch_order(stop_id, sym, {"trigger": True})
        return self._confirm_stop_ended(leg, order)

    def _confirm_stop_ended(self, leg: Dict[str, Any], order: Dict[str, Any]) -> Optional[Fill]:
        try:
            fill = self._stop_fill(leg, order)
        except StopInactive:
            return None
        if fill is None:
            raise VenueError(f"stop_cancel_unconfirmed:{leg['symbol']}")
        return fill

    def marks(self, symbols: Iterable[str]) -> Dict[str, float]:
        return self.market.marks(symbols)

    def funding(self, symbol: str, side: int, qty: float, start_ms: int, end_ms: int) -> float:
        return self.market.funding(symbol, side, qty, start_ms, end_ms)

    def positions(self) -> Dict[str, float]:
        from ccxt.base.errors import ExchangeNotAvailable, InvalidNonce, NetworkError, RequestTimeout

        # Reconciliation only needs signed quantities. The unified call also loads markets and leverage brackets.
        # This client belongs to one runner thread. Limit the time spent here before it can service the other mirrors.
        timeout = self.ex.timeout
        self.ex.timeout = min(timeout, POSITION_READ_TIMEOUT_MS)
        try:
            try:
                rows = self.ex.fapiPrivateV3GetPositionRisk()
            except NetworkError as exc:
                if isinstance(exc, InvalidNonce):
                    self.ex.load_time_difference()
                elif type(exc) in (NetworkError, RequestTimeout, ExchangeNotAvailable):
                    time.sleep(POSITION_READ_RETRY_DELAY_SEC)
                else:
                    raise
                rows = self.ex.fapiPrivateV3GetPositionRisk()
        finally:
            self.ex.timeout = timeout

        if not isinstance(rows, list) or any(
            not isinstance(row, dict) or not isinstance(row.get("symbol"), str) or not row["symbol"]
            or type(row.get("positionAmt")) not in (str, int, float)
            or row.get("positionSide") not in ("BOTH", "LONG", "SHORT")
            for row in rows
        ):
            raise VenueError("invalid positionRisk response")
        return signed_positions({"info": row} for row in rows)

    def balance(self) -> Dict[str, Any]:
        bal = self.ex.fetch_balance()
        usdt = bal.get("USDT") or {}
        return {"total": usdt.get("total"), "free": usdt.get("free")}

    def account_funds(self) -> Tuple[float, float]:
        """Futures wallet balance before unrealized P&L, and available order margin."""
        from ccxt.base.errors import InvalidNonce

        timeout = self.ex.timeout
        self.ex.timeout = min(timeout, POSITION_READ_TIMEOUT_MS)
        try:
            try:
                row = self.ex.fapiPrivateV3GetAccount()
            except InvalidNonce:
                self.ex.load_time_difference()
                row = self.ex.fapiPrivateV3GetAccount()
        finally:
            self.ex.timeout = timeout
        try:
            wallet_balance, free = float(row["totalWalletBalance"]), float(row["availableBalance"])
        except (KeyError, ValueError, TypeError) as exc:
            raise VenueError("invalid account funds response") from exc
        if not math.isfinite(wallet_balance) or not math.isfinite(free):
            raise VenueError("non-finite account funds response")
        self.account_equity_usdt = None
        try:
            equity = float(row["totalMarginBalance"])
            if math.isfinite(equity):
                self.account_equity_usdt = equity
        except (KeyError, ValueError, TypeError, OverflowError):
            pass
        return wallet_balance, max(0.0, free)
