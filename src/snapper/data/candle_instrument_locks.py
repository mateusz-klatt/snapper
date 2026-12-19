"""Per-instrument advisory locks that let candle writers of different instruments run apart.

Candle writers and reconcilers fence each other with a transaction advisory
lock per instrument, so a reconciliation of one instrument leaves the live
writes of every other instrument alone. A lock on the whole table would stop
them all.

Every candle writer and reconciler takes the lock of each instrument it
writes, or reads to decide a write, in every timeframe. A writer takes
the instrument locks shared, so writers never block one another. A
reconciler takes them exclusive, so it excludes writers of the same
instruments only. Both first take ``ROW EXCLUSIVE`` on the table, which
conflicts with a partition step and not with each other. The
table lock is always taken first and the instrument locks after it, in
ascending key order, so every transaction acquires its locks in one
global order and no two of them can wait for each other in a cycle.

All the keys of a transaction are taken in one statement with one time
budget: each wait gets only what is left of :data:`CANDLE_INSTRUMENT_LOCK_BUDGET_MS`
(or the session's existing ``lock_timeout`` when tighter), so a batch of
many instruments waits no longer than one lock would and never loosens a
tighter caller timeout. A budget that runs out fails with
``lock_not_available`` (``55P03``), the same error as a table lock timeout,
which the candle writers already retry. The session's ``lock_timeout`` is
restored afterwards.

A key is the CRC-32 of the instrument's canonical lowercase UUID string (or
the stripped string when not a UUID) in the advisory key space
:data:`CANDLE_INSTRUMENT_LOCK_NAMESPACE`. Two instruments with the same
CRC-32 only serialise with each other, which is safe.

Every key held occupies an entry of PostgreSQL's lock table, which all
sessions share. A writer or fenced read of more than
:data:`CANDLE_WIDE_LOCK_THRESHOLD` instruments therefore takes one wide
key shared in place of its instrument keys. A reconciler takes the wide
key exclusive before its instrument keys, so it excludes wide readers and
writers too. It keeps every instrument key whatever their number, because
a writer of few instruments does not take the wide key. Only one
reconciler at a time gets past the wide key, so
at most one large exclusive set exists at once; the largest is an archive
restore batch that spans every instrument. A writer of few instruments
waits only for a reconciler of its own instruments.
"""

import zlib
from collections.abc import Iterable
from typing import Final
from uuid import UUID

CANDLE_INSTRUMENT_LOCK_NAMESPACE: Final[int] = 673
"""First half of every candle instrument advisory key; keeps them apart from other advisory locks."""

CANDLE_WIDE_LOCK_NAMESPACE: Final[int] = 672
"""First half of the wide key, below the instrument namespace because it is taken first."""

CANDLE_WIDE_LOCK_THRESHOLD: Final[int] = 128
"""Most instrument keys a shared set holds before the wide key replaces them.

Above the live writer's default batch of 100 rows, so a live batch keeps its
instrument keys and waits only for a reconciler of its own instruments.
"""

CANDLE_INSTRUMENT_LOCK_BUDGET_MS: Final[int] = 1000
"""Longest a transaction waits for all its instrument locks together, the candle fence's lock wait."""

CANDLE_FENCE_MODES: Final[dict[bool, str]] = {
    True: "ROW EXCLUSIVE, INSTRUMENTS EXCLUSIVE",
    False: "ROW EXCLUSIVE, INSTRUMENTS SHARED",
}
"""Name of a reconciler's (``True``) and a writer's (``False``) locks in the slow fence log."""

_LOCK_FUNCTION: Final[dict[bool, str]] = {
    True: "pg_advisory_xact_lock",
    False: "pg_advisory_xact_lock_shared",
}


def _canonical_instrument_id(instrument_public_id: str) -> str:
    """Return the canonical lowercase UUID spelling when valid, else the stripped string.

    Args:
        instrument_public_id: Instrument identifier supplied by a repository caller.

    Returns:
        Canonical lowercase hyphenated UUID string if parseable as a UUID,
        otherwise the stripped input string.
    """
    stripped = instrument_public_id.strip()
    try:
        return str(UUID(stripped))
    except ValueError:
        return stripped


def candle_instrument_lock_keys(instrument_public_ids: Iterable[str]) -> list[int]:
    """Return the distinct advisory keys of a set of instruments in ascending order.

    Valid UUID strings are normalised to canonical lowercase hyphenated form
    before hashing so different spellings of the same PostgreSQL ``UUID``
    produce the same advisory key.

    Args:
        instrument_public_ids: Instruments a transaction writes or reads to decide a write.

    Returns:
        Signed 32-bit keys, as ``pg_advisory_xact_lock(integer, integer)`` takes them.
    """
    keys: set[int] = set()
    for instrument_public_id in instrument_public_ids:
        canonical = _canonical_instrument_id(instrument_public_id)
        checksum = zlib.crc32(canonical.encode())
        keys.add(checksum - (1 << 32) if checksum >= 1 << 31 else checksum)
    return sorted(keys)


def candle_fence_sql(instrument_public_ids: Iterable[str], *, exclusive: bool) -> list[str]:
    """Return the statements of a budgeted candle fence, the table lock first.

    The table lock alone excludes no candle writer. A writer without
    instruments writes nothing, so it may stop there. A reconciler without
    instruments would run unfenced, so it is refused.

    Args:
        instrument_public_ids: Instruments the transaction writes or reads to decide a write.
        exclusive: Take the instrument locks exclusive, for a reconciler, or shared, for a writer.

    Returns:
        The table lock, followed by the instrument locks when there is any instrument.

    Raises:
        ValueError: If ``exclusive`` is set and there is no instrument.
    """
    statements = ["LOCK TABLE public.candles IN ROW EXCLUSIVE MODE"]
    keys = candle_instrument_lock_keys(instrument_public_ids)
    if exclusive and not keys:
        raise ValueError("an exclusive candle fence requires at least one instrument")
    if keys:
        statements.append(candle_instrument_lock_sql(keys, exclusive=exclusive))
    return statements


def candle_instrument_lock_sql(keys: list[int], *, exclusive: bool, budgeted: bool = True) -> str:
    """Return one PostgreSQL statement that takes every key, one after another, in ascending order.

    A loop in an anonymous code block takes the keys, so their order is
    the array's and does not depend on how a query would be evaluated.
    The keys are integers computed by :func:`candle_instrument_lock_keys`,
    so they are written into the statement as literals. An exclusive set
    starts with the wide key; a shared set above
    :data:`CANDLE_WIDE_LOCK_THRESHOLD` is the wide key alone.

    Args:
        keys: Ascending keys, at least one.
        exclusive: Take the keys exclusive, for a reconciler, or shared, for a writer.
        budgeted: Share one :data:`CANDLE_INSTRUMENT_LOCK_BUDGET_MS` budget
            (clamped to any tighter existing ``lock_timeout``) between all the
            waits. ``False`` keeps the session's own ``lock_timeout`` for each
            wait, for a maintenance writer that today waits for the table lock
            without a bound.

    Returns:
        The statement; when budgeted it raises ``lock_not_available`` once the budget runs out.

    Raises:
        ValueError: If ``keys`` is empty.
    """
    if not keys:
        raise ValueError("candle_instrument_lock_sql requires at least one key")
    wide = (CANDLE_WIDE_LOCK_NAMESPACE, 0)
    pairs = [(CANDLE_INSTRUMENT_LOCK_NAMESPACE, key) for key in keys]
    if exclusive:
        pairs = [wide, *pairs]
    elif len(keys) > CANDLE_WIDE_LOCK_THRESHOLD:
        pairs = [wide]
    literals = ",".join(f"[{namespace},{key}]" for namespace, key in pairs)
    take = f"PERFORM {_LOCK_FUNCTION[exclusive]}(k[1], k[2]); "
    loop = f"FOREACH k SLICE 1 IN ARRAY ARRAY[{literals}]::integer[] LOOP "
    if not budgeted:
        return (
            f"DO $candle_locks$ DECLARE k integer[]; BEGIN {loop}{take}END LOOP; END $candle_locks$"
        )
    return (
        "DO $candle_locks$ DECLARE "
        "previous text := current_setting('lock_timeout'); "
        "budget interval := CASE "
        "WHEN previous::interval = interval '0' "
        f"OR previous::interval > {CANDLE_INSTRUMENT_LOCK_BUDGET_MS} * interval '1 millisecond' "
        f"THEN {CANDLE_INSTRUMENT_LOCK_BUDGET_MS} * interval '1 millisecond' "
        "ELSE previous::interval END; "
        "deadline timestamptz := clock_timestamp() + budget; "
        "remaining integer; k integer[]; "
        f"BEGIN {loop}"
        "remaining := ceil(extract(epoch FROM deadline - clock_timestamp()) * 1000); "
        "IF remaining < 1 THEN RAISE EXCEPTION 'candle instrument locks not granted in time' "
        "USING ERRCODE = 'lock_not_available'; END IF; "
        "PERFORM set_config('lock_timeout', remaining || 'ms', true); "
        f"{take}END LOOP; "
        "PERFORM set_config('lock_timeout', previous, true); "
        "END $candle_locks$"
    )
