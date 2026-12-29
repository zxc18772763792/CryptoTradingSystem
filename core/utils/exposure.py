"""Shared gross-exposure check for opening orders."""

import math


GROSS_EXPOSURE_ORDER_TOLERANCE = 0.01


def exceeds_gross_exposure_limit(current: float, order: float, cap: float) -> bool:
    # Allow one rounding step at the inclusive boundary.
    limit = math.nextafter(cap + order * GROSS_EXPOSURE_ORDER_TOLERANCE, math.inf)
    return current + order > limit
