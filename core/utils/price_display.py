"""User-facing price labels. Order and ledger precision belong to their callers."""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, localcontext

_SUBSCRIPT = str.maketrans('0123456789', '₀₁₂₃₄₅₆₇₈₉')


def display_price(value: object) -> str:
    try:
        price = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return "—"
    if not price.is_finite():
        return "—"
    if price.is_zero():
        return "0"
    with localcontext() as ctx:
        ctx.prec = 4
        ctx.rounding = ROUND_HALF_UP
        rounded = +price
        zeros = -rounded.adjusted() - 1
        if zeros >= 3:
            digits = f"{abs(rounded):.3e}".split("e")[0].replace(".", "")
            sign = "-" if rounded.is_signed() else ""
            return f"{sign}0.0{str(zeros).translate(_SUBSCRIPT)}{digits}"
        if price.adjusted() >= 9:
            mantissa, exponent = f"{rounded:.3e}".split("e")
            return f"{mantissa}e{int(exponent)}"
        return f"{rounded:,.{max(0, 3 - rounded.adjusted())}f}"
