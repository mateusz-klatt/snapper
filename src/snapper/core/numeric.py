"""Shared predicates for validating numeric evidence."""

import math
from typing import TypeIs


def is_exact_zero(value: float) -> bool:
    """Return whether a floating-point value is exact zero (``+0.0`` or ``-0.0``).

    Args:
        value: Floating-point value to check.

    Returns:
        ``True`` for ``+0.0`` and ``-0.0``, and ``False`` otherwise.
    """
    return math.isclose(value, 0.0, rel_tol=0.0, abs_tol=0.0)


def is_positive_finite(value: float | None) -> TypeIs[float]:
    """Return whether a numeric value is present, finite, and positive.

    Args:
        value: Candidate numeric evidence.

    Returns:
        Whether ``value`` is a positive finite float.
    """
    return value is not None and math.isfinite(value) and value > 0.0


def covers_fill_quantity(booked: float, reported: float) -> bool:
    """Compare gross quantities in the same venue units, allowing float roundoff.

    Cap four ULPs at half the tenth decimal, the same absolute ceiling
    used for position rounding, to preserve real lot differences.

    Args:
        booked: Sum of booked fill deltas.
        reported: Venue's cumulative fill quantity.

    Returns:
        Whether the booked quantity covers the reported quantity.
    """
    tolerance = min(4 * math.ulp(reported), 5e-11)
    return booked >= reported or (booked > 0 and reported - booked <= tolerance)
