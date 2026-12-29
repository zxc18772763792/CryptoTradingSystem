"""Price, fee and netting arithmetic for the read-only quantitative research."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_FLOOR
from math import lcm
from typing import Iterable, Mapping

ZERO = Decimal(0)
FEE = Decimal("0.001")  # declared paper fee per fill, independent of book spread


class IncompleteQuote(ValueError):
    """A paper fill cannot be inferred from the observed quotes."""


def decimal(value) -> Decimal:
    result = Decimal(str(value))
    if not result.is_finite():
        raise ValueError(f"Non-finite number: {value}")
    return result


def instant(value: str | datetime) -> datetime:
    result = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("Timestamp requires a timezone")
    return result.astimezone(timezone.utc)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass(frozen=True)
class Instrument:
    venue: str
    symbol: str
    underlying: str
    step: Decimal
    minimum: Decimal
    min_notional: Decimal
    maximum: Decimal
    multiplier: Decimal = Decimal(1)
    quote: str = "USDT"
    settlement: str = "USDT"
    market: str = "linear_perpetual"

    @property
    def key(self) -> str:
        return f"{self.venue}:{self.market}:{self.symbol}"

    @property
    def base_step(self) -> Decimal:
        return self.step * self.multiplier


@dataclass(frozen=True)
class Book:
    instrument: Instrument
    bids: tuple[tuple[Decimal, Decimal], ...]
    asks: tuple[tuple[Decimal, Decimal], ...]
    event_ms: int
    received_ms: int
    clock_offset_ms: float
    clock_uncertainty_ms: float
    sequence: str
    evidence: str

    @property
    def local_event_ms(self) -> float:
        return self.event_ms - self.clock_offset_ms

    @property
    def mid(self) -> Decimal:
        return (self.bids[0][0] + self.asks[0][0]) / 2 / self.instrument.multiplier


@dataclass(frozen=True)
class Fill:
    instrument: str
    quantity: Decimal
    price: Decimal
    turnover: Decimal
    fee: Decimal
    execution_loss: Decimal
    evidence: str


@dataclass(frozen=True)
class Funding:
    instrument: str
    time: datetime
    rate: Decimal
    mark: Decimal | None
    evidence: str


def order_levels(rows: Iterable, descending: bool) -> tuple[tuple[Decimal, Decimal], ...]:
    levels = [(decimal(price), decimal(size)) for price, size in rows]
    if not levels or any(price <= 0 or size <= 0 for price, size in levels):
        raise IncompleteQuote("invalid_depth")
    if len({price for price, _ in levels}) != len(levels):
        raise IncompleteQuote("duplicate_book_price")
    return tuple(sorted(levels, reverse=descending))


def check_group(
    books: Iterable[Book], *, target_ms: int | None = None,
    age_limit_ms: int = 2000, skew_limit_ms: int = 1000, window_ms: int = 30000,
) -> None:
    group = list(books)
    if not group:
        raise IncompleteQuote("no_books")
    observed = max(book.received_ms for book in group)
    for book in group:
        if book.bids[0][0] >= book.asks[0][0]:
            raise IncompleteQuote("crossed_book")
        age = observed - book.local_event_ms
        if age + book.clock_uncertainty_ms > age_limit_ms or age < -book.clock_uncertainty_ms:
            raise IncompleteQuote(f"stale_or_future_book:{book.instrument.key}")
        if target_ms is not None and not target_ms <= book.received_ms <= target_ms + window_ms:
            raise IncompleteQuote("outside_capture_window")
    venue_windows = {}
    for book in group:
        venue_windows.setdefault(book.instrument.venue, []).append(book)
    if len(venue_windows) == 1:
        times = [book.event_ms for book in group]
        skew = max(times) - min(times)
    else:
        # Different venue clocks do not share the same error.
        earliest = min(book.local_event_ms - book.clock_uncertainty_ms for book in group)
        latest = max(book.local_event_ms + book.clock_uncertainty_ms for book in group)
        skew = latest - earliest
    if skew > skew_limit_ms:
        raise IncompleteQuote("books_out_of_sync")


def floor_step(quantity: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        raise ValueError("Positive step required")
    return (quantity / step).to_integral_value(rounding=ROUND_FLOOR) * step


def common_quantity(books: Iterable[Book], notional: Decimal) -> Decimal:
    """Return the base quantity supported by the order-size grids of all legs."""
    legs = list(books)
    if not legs or notional <= 0:
        raise ValueError("Positive notional and at least one book required")
    steps = [book.instrument.base_step for book in legs]
    scale = Decimal(10) ** max(0, *[-step.as_tuple().exponent for step in steps])
    step = Decimal(lcm(*(int(s * scale) for s in steps))) / scale
    desired = min(notional / book.mid for book in legs)
    return floor_step(desired, step)


def sweep(book: Book, quantity: Decimal, fee_rate: Decimal = FEE) -> Fill:
    """Walk observed depth. Quantity is signed in underlying coin units."""
    instrument = book.instrument
    if fee_rate < 0:
        raise ValueError("Negative fee rate")
    contracts = abs(quantity) / instrument.multiplier
    if contracts <= 0 or contracts != floor_step(contracts, instrument.step):
        raise IncompleteQuote("quantity_step")
    if contracts < instrument.minimum or contracts > instrument.maximum:
        raise IncompleteQuote("quantity_limit")
    remaining, turnover = contracts, ZERO
    levels = book.asks if quantity > 0 else book.bids
    for price, size in levels:
        taken = min(size, remaining)
        turnover += price * taken
        remaining -= taken
        if remaining == 0:
            break
    if remaining > 0:
        raise IncompleteQuote("insufficient_visible_depth")
    if turnover < instrument.min_notional:
        raise IncompleteQuote("min_notional")
    price = turnover / abs(quantity)
    return Fill(
        instrument.key, quantity, price, turnover, turnover * fee_rate,
        (price - book.mid) * quantity, book.evidence,
    )


def simulate(
    books: Mapping[str, Book], targets: Mapping[str, Decimal], *,
    target_ms: int | None = None, fee_rate: Decimal = FEE,
) -> dict[str, Fill]:
    if not targets.keys() <= books.keys():
        raise IncompleteQuote("missing_leg")
    check_group((books[key] for key in targets), target_ms=target_ms)
    return {key: sweep(books[key], quantity, fee_rate) for key, quantity in targets.items()}


def funding_cash(
    quantity: Decimal, settlements: Iterable[Funding], entry: datetime, exit: datetime,
) -> tuple[Decimal, list[str]]:
    """Use [entry, exit) and retain evidence for settlements missing a mark."""
    total = ZERO
    missing = []
    seen = set()
    for item in settlements:
        if not entry <= item.time < exit:
            continue
        identity = (item.instrument, item.time)
        if identity in seen:
            raise ValueError("duplicate_funding_time")
        seen.add(identity)
        if item.mark is None or item.mark <= 0:
            missing.append(item.time.isoformat())
        else:
            total -= quantity * item.mark * item.rate
    return total, missing


def _share(amount: Decimal, demands: Mapping[str, Decimal]) -> dict[str, Decimal]:
    """Assign a Decimal total without leaving a rounding residual."""
    if not demands:
        return {}
    if not amount:
        return {key: ZERO for key in demands}
    scale = sum(demands.values(), ZERO)
    keys = sorted(demands)
    out = {}
    remaining = amount
    for key in keys[:-1]:
        piece = amount * demands[key] / scale
        out[key] = piece
        remaining -= piece
    out[keys[-1]] = remaining
    return out


def net_allocate(
    book: Book, changes: Mapping[str, Decimal], fee_rate: Decimal = FEE,
) -> dict:
    """Internally cross offsetting virtual changes and allocate the external fill."""
    positive = {key: value for key, value in changes.items() if value > 0}
    negative = {key: -value for key, value in changes.items() if value < 0}
    total_buy = sum(positive.values(), ZERO)
    total_sell = sum(negative.values(), ZERO)
    cross = min(total_buy, total_sell)
    net = total_buy - total_sell
    internal_buy = _share(cross, positive)
    internal_sell = _share(cross, negative)
    internal = {**internal_buy, **{key: -q for key, q in internal_sell.items()}}
    external = sweep(book, net, fee_rate) if net else None
    demands = {
        key: abs(changes[key] - internal.get(key, ZERO))
        for key in changes if changes[key] != internal.get(key, ZERO)
    }
    external_shares = _share(net, demands)
    fees = _share(external.fee if external else ZERO, demands)
    internal_cash = _share(cross * book.mid, internal_buy)
    internal_cash.update({k: -v for k, v in _share(cross * book.mid, internal_sell).items()})
    external_cash = _share(
        external.turnover if net > 0 else -external.turnover if external else ZERO, demands,
    )
    allocation = {
        key: {
            "internal_quantity": internal.get(key, ZERO),
            "external_quantity": external_shares.get(key, ZERO),
            "trade_cash": -internal_cash.get(key, ZERO) - external_cash.get(key, ZERO),
            "fee": fees.get(key, ZERO),
        }
        for key in sorted(changes)
    }
    return {
        "instrument": book.instrument.key, "internal_cross": cross,
        "mid": book.mid, "external": external, "allocation": allocation,
    }
