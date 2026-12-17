"""Per-instrument advisory locks that let candle writers of different instruments run apart.

Candle writers and reconcilers fence each other with a table lock on
``candles`` today, so a reconciliation of one instrument stops the live
writes of every other instrument. A transaction advisory lock per
instrument narrows that to the instruments a transaction touches.

Every candle writer and reconciler takes the lock of each instrument it
writes, or reads to decide a write, in every timeframe. A writer that
takes ``ROW EXCLUSIVE`` on the table takes the instrument locks shared,
so writers never block one another. A reconciler takes them exclusive, so
it excludes writers and reconcilers of the same instruments only. The
table lock is always taken first and the instrument locks after it, in
ascending key order, so every transaction acquires its locks in one
global order and no two of them can wait for each other in a cycle.

All the keys of a transaction are taken in one statement with one time
budget: each wait gets only what is left of :data:`CANDLE_INSTRUMENT_LOCK_BUDGET_MS`,
so a batch of many instruments waits no longer than one lock would. A
budget that runs out fails with ``lock_not_available`` (``55P03``), the
same error as a table lock timeout, which the candle writers already
retry. The session's ``lock_timeout`` is restored afterwards.

A key is the instrument's CRC-32 in the advisory key space
:data:`CANDLE_INSTRUMENT_LOCK_NAMESPACE`. Two instruments with the same
CRC-32 only serialise with each other, which is safe.
"""

import zlib
from collections.abc import Iterable
from typing import Final

CANDLE_INSTRUMENT_LOCK_NAMESPACE: Final[int] = 673
"""First half of every candle instrument advisory key; keeps them apart from other advisory locks."""

CANDLE_INSTRUMENT_LOCK_BUDGET_MS: Final[int] = 1000
"""Longest a transaction waits for all its instrument locks together, the candle fence's lock wait."""

_LOCK_FUNCTION: Final[dict[bool, str]] = {
    True: "pg_advisory_xact_lock",
    False: "pg_advisory_xact_lock_shared",
}


def candle_instrument_lock_keys(instrument_public_ids: Iterable[str]) -> list[int]:
    """Return the distinct advisory keys of a set of instruments in ascending order.

    Args:
        instrument_public_ids: Instruments a transaction writes or reads to decide a write.

    Returns:
        Signed 32-bit keys, as ``pg_advisory_xact_lock(integer, integer)`` takes them.
    """
    keys: set[int] = set()
    for instrument_public_id in instrument_public_ids:
        checksum = zlib.crc32(instrument_public_id.encode())
        keys.add(checksum - (1 << 32) if checksum >= 1 << 31 else checksum)
    return sorted(keys)


def candle_instrument_lock_sql(keys: list[int], *, exclusive: bool, budgeted: bool = True) -> str:
    """Return one PostgreSQL statement that takes every key, one after another, in ascending order.

    A loop in an anonymous code block takes the keys, so their order is
    the array's and does not depend on how a query would be evaluated.
    The keys are integers computed by :func:`candle_instrument_lock_keys`,
    so they are written into the statement as literals.

    Args:
        keys: Ascending keys, at least one.
        exclusive: Take the keys exclusive, for a reconciler, or shared, for a writer.
        budgeted: Share one :data:`CANDLE_INSTRUMENT_LOCK_BUDGET_MS` budget
            between all the waits. ``False`` keeps the session's own
            ``lock_timeout`` for each wait, for a maintenance writer that
            today waits for the table lock without a bound.

    Returns:
        The statement; when budgeted it raises ``lock_not_available`` once the budget runs out.
    """
    take = f"PERFORM {_LOCK_FUNCTION[exclusive]}({CANDLE_INSTRUMENT_LOCK_NAMESPACE}, k); "
    loop = f"FOREACH k IN ARRAY ARRAY[{','.join(str(key) for key in keys)}]::integer[] LOOP "
    if not budgeted:
        return (
            f"DO $candle_locks$ DECLARE k integer; BEGIN {loop}{take}END LOOP; END $candle_locks$"
        )
    return (
        "DO $candle_locks$ DECLARE "
        f"deadline timestamptz := clock_timestamp() + {CANDLE_INSTRUMENT_LOCK_BUDGET_MS} "
        "* interval '1 millisecond'; "
        "previous text := current_setting('lock_timeout'); "
        "remaining integer; k integer; "
        f"BEGIN {loop}"
        "remaining := ceil(extract(epoch FROM deadline - clock_timestamp()) * 1000); "
        "IF remaining < 1 THEN RAISE EXCEPTION 'candle instrument locks not granted in time' "
        "USING ERRCODE = 'lock_not_available'; END IF; "
        "PERFORM set_config('lock_timeout', remaining || 'ms', true); "
        f"{take}END LOOP; "
        "PERFORM set_config('lock_timeout', previous, true); "
        "END $candle_locks$"
    )
