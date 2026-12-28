"""What the database already holds for one venue, read at the start of an update.

A symbol update normally finds nothing new. Looking up every row on its own, and
locking it, took about 14 statements for each symbol. One run for Kraken Spot kept
its transaction open for two minutes, and a signal for one of those instruments
would have waited for the locked row.

An updater therefore reads the open rows of its venue in a few queries, right after
it has the catalog lock. A row that already says what the venue says is left alone,
without a query and without a lock. Everything else goes through the locked lookup,
which decides on what it finds there. So a stored row can spare work, but it never
leads to a write.

The rows belong to the updater's session. A version that this run closes is closed
here as well, because both are the same object.
"""

from collections.abc import Callable
from collections.abc import Mapping
from dataclasses import asdict
from dataclasses import dataclass
from dataclasses import field
from datetime import datetime
from itertools import batched
from typing import Any
from typing import Final
from typing import cast

from sqlalchemy import ColumnElement
from sqlalchemy import Select
from sqlalchemy import and_
from sqlalchemy import insert
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.orm import Session as SyncSession

from snapper.core.types import ExchangeEnum
from snapper.data.instrument_spec_observation_spans import SpecVersionKey
from snapper.data.instrument_spec_observation_spans import decide_observation_span_write
from snapper.data.instrument_spec_observation_spans import span_row_from_orm
from snapper.data.models import Base
from snapper.data.models import FundingRate
from snapper.data.models import Instrument
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import InstrumentSpec
from snapper.data.models import InstrumentSpecObservationSpan
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import TemporalMixin
from snapper.data.models import is_open_ended_version
from snapper.data.repository import InstrumentSpecInput
from snapper.data.repository import Scd2UpsertOutcome
from snapper.data.repository import Scd2UpsertSpec
from snapper.data.repository import _instrument_spec_values_equal
from snapper.data.repository import upsert_scd2_sync
from snapper.data.repository import where_open_version
from snapper.data.repository_types import InstrumentSpecObservationSpanRow
from snapper.messaging.infrastructure.publisher import SequenceTracker

_SESSION_KEY: Final = "stored_symbol_catalog"
_SPANS_PER_UPDATE: Final = 1_000

_NATURAL_KEYS: Final[Mapping[type[TemporalMixin], tuple[str, ...]]] = {
    Symbol: ("native_symbol",),
    SymbolAlias: ("symbol_public_id", "exchange", "channel"),
    SymbolExchangeCapability: ("symbol_public_id", "exchange"),
    Instrument: ("symbol_public_id", "exchange"),
    InstrumentSpec: ("instrument_public_id",),
    InstrumentOrderCapability: ("instrument_public_id", "exchange"),
}
"""Columns that name the one open row of an entity, in the order of its lookup key."""


@dataclass(frozen=True)
class _StoredCatalog:
    """Open rows of one venue, and what this run has seen unchanged.

    Attributes:
        rows: Open rows by model and natural key.
        aliases: Open aliases by channel and venue string.
        rollover_rates: Open spot margin rollover rates by instrument.
        spans: Latest observation span of each open specification.
        extended: Ids of the spans to extend, by the time of the observation.
        reopened: Specifications that need a new span, with the time of the observation.
    """

    rows: dict[tuple[type[object], tuple[str, ...]], TemporalMixin]
    aliases: dict[tuple[str, str], SymbolAlias]
    rollover_rates: dict[str, list[FundingRate]]
    spans: dict[SpecVersionKey, InstrumentSpecObservationSpanRow]
    extended: dict[datetime, set[int]] = field(default_factory=dict)
    reopened: list[tuple[InstrumentSpec, datetime]] = field(default_factory=list)


def load_stored_catalog(session: SyncSession, exchange: ExchangeEnum) -> None:
    """Read the open rows of one venue. Call it once, right after the catalog lock.

    Args:
        session: The updater transaction's session.
        exchange: Venue whose catalog is updated.
    """
    listed = select(SymbolExchangeCapability.symbol_public_id).where(
        SymbolExchangeCapability.exchange == exchange,
        where_open_version(SymbolExchangeCapability),
    )
    traded = select(Instrument.public_id).where(
        Instrument.exchange == exchange, where_open_version(Instrument)
    )
    of_venue: dict[type[TemporalMixin], ColumnElement[bool]] = {
        Symbol: Symbol.public_id.in_(listed),
        SymbolAlias: SymbolAlias.exchange == exchange,
        SymbolExchangeCapability: SymbolExchangeCapability.exchange == exchange,
        Instrument: Instrument.exchange == exchange,
        InstrumentSpec: InstrumentSpec.instrument_public_id.in_(traded),
        InstrumentOrderCapability: InstrumentOrderCapability.exchange == exchange,
    }
    catalog = _StoredCatalog({}, {}, {}, _latest_spans(session, traded))
    for model, columns in _NATURAL_KEYS.items():
        stored = select(model).where(where_open_version(model), of_venue[model])
        for row in session.execute(stored).scalars().all():
            catalog.rows[model, tuple(getattr(row, column) for column in columns)] = row
            if isinstance(row, SymbolAlias):
                catalog.aliases[row.channel, row.exchange_symbol] = row
    rates = select(FundingRate).where(
        where_open_version(FundingRate),
        FundingRate.exchange == exchange,
        FundingRate.rate_type == "spot_margin_rollover",
    )
    for rate in session.execute(rates).scalars().all():
        catalog.rollover_rates.setdefault(rate.instrument_public_id, []).append(rate)
    session.info[_SESSION_KEY] = catalog


def _latest_spans(
    session: SyncSession, instruments: Select[str]
) -> dict[SpecVersionKey, InstrumentSpecObservationSpanRow]:
    """Read the latest observation span of each open specification."""
    latest_last = (
        select(InstrumentSpecObservationSpan)
        .join(
            InstrumentSpec,
            and_(
                InstrumentSpecObservationSpan.instrument_public_id
                == InstrumentSpec.instrument_public_id,
                InstrumentSpecObservationSpan.spec_public_id == InstrumentSpec.public_id,
                InstrumentSpecObservationSpan.spec_timestamp == InstrumentSpec.timestamp,
            ),
        )
        .where(
            where_open_version(InstrumentSpec),
            InstrumentSpec.instrument_public_id.in_(instruments),
        )
        .order_by(InstrumentSpecObservationSpan.last_observed_at, InstrumentSpecObservationSpan.id)
    )
    return {
        (span.instrument_public_id, span.spec_public_id, span.spec_timestamp): span_row_from_orm(
            span
        )
        for span in session.execute(latest_last).scalars().all()
    }


def _catalog_of(session: Any) -> _StoredCatalog | None:
    """Return what was read for this session, if anything."""
    info = getattr(session, "info", None)
    catalog = info.get(_SESSION_KEY) if isinstance(info, dict) else None
    return cast(_StoredCatalog | None, catalog)


def _open_row[RowT: Base](session: Any, model: type[RowT], key: tuple[str, ...]) -> RowT | None:
    """Return a stored row that no write of this run has closed."""
    catalog = _catalog_of(session)
    row = catalog.rows.get((model, key)) if catalog is not None else None
    if row is None or not is_open_ended_version(row.known_to):
        return None
    return cast(RowT, row)


def upsert_unless_stored[RowT: Base](
    session: Any, spec: Scd2UpsertSpec[RowT], *key: str
) -> Scd2UpsertOutcome[RowT]:
    """Leave a row alone that already says what the venue says, otherwise upsert it.

    Args:
        session: The updater transaction's session.
        spec: The upsert, whose ``decide`` returns None for an unchanged row.
        key: Natural key of the row, in the order of its model's columns.

    Returns:
        ``unchanged`` with the stored row, or the outcome of the locked upsert.
    """
    stored = _open_row(session, spec.model, key)
    if stored is not None and spec.decide(stored) is None:
        return Scd2UpsertOutcome(outcome="unchanged", row=stored)
    return upsert_scd2_sync(session, spec)


def keep_unchanged_spec(
    session: Any,
    instrument_public_id: str,
    resolve_spec: Callable[[InstrumentSpec | None], InstrumentSpecInput],
) -> bool:
    """Leave a specification alone that already says what the venue says.

    Its observation is noted and written by :func:`write_observations`.

    Args:
        session: The updater transaction's session.
        instrument_public_id: Instrument of the specification.
        resolve_spec: Builds the wanted specification from the stored one.

    Returns:
        False when the locked revision has to decide, because nothing is stored or a
        value differs.
    """
    catalog = _catalog_of(session)
    stored = _open_row(session, InstrumentSpec, (instrument_public_id,))
    if catalog is None or stored is None:
        return False
    wanted = resolve_spec(stored)
    if not _instrument_spec_values_equal(stored, asdict(wanted)):
        return False
    if wanted.spec_observed_at is None:
        return True
    span = catalog.spans.get((instrument_public_id, stored.public_id, stored.timestamp))
    write = decide_observation_span_write(span, wanted.spec_observed_at)
    if write == "insert":
        catalog.reopened.append((stored, wanted.spec_observed_at))
    elif span is not None and write == "extend":
        catalog.extended.setdefault(wanted.spec_observed_at, set()).add(span["id"])
    return True


def write_observations(session: Any, tracker: SequenceTracker) -> None:
    """Store when the unchanged specifications were seen, in as few statements as possible.

    One statement extends many spans, so they share its sequence number. A span that
    somebody else has extended further in the meantime keeps its later time.

    Args:
        session: The updater transaction's session.
        tracker: The updater's provenance counters.
    """
    catalog = _catalog_of(session)
    if catalog is None:
        return
    if catalog.reopened:
        new_spans = [
            {
                "instrument_public_id": spec.instrument_public_id,
                "spec_public_id": spec.public_id,
                "spec_timestamp": spec.timestamp,
                "spec_version": spec.spec_version,
                "first_observed_at": observed_at,
                "last_observed_at": observed_at,
                "session_id": tracker.session_id,
                "sequence_id": tracker.next_sequence("specs"),
            }
            for spec, observed_at in catalog.reopened
        ]
        session.execute(insert(InstrumentSpecObservationSpan), new_spans)
    for observed_at, spans in catalog.extended.items():
        for batch in batched(sorted(spans), _SPANS_PER_UPDATE, strict=False):
            session.execute(
                update(InstrumentSpecObservationSpan)
                .where(
                    InstrumentSpecObservationSpan.id.in_(batch),
                    InstrumentSpecObservationSpan.last_observed_at < observed_at,
                )
                .values(
                    last_observed_at=observed_at,
                    session_id=tracker.session_id,
                    sequence_id=tracker.next_sequence("specs"),
                )
                .execution_options(synchronize_session=False)
            )


def another_symbol_may_hold(
    session: Any, channel: str, exchange_symbol: str, symbol_public_id: str
) -> bool:
    """Tell whether an alias string may still belong to another symbol.

    This knows the aliases of earlier runs. A string that was written in this run is
    not here, the run's own claims have to refuse a second owner.

    Args:
        session: The updater transaction's session.
        channel: Alias channel.
        exchange_symbol: The alias string.
        symbol_public_id: Symbol that is about to get the string.

    Returns:
        False when it was free or already belonged to the symbol. True when another
        symbol holds it or nothing was read.
    """
    catalog = _catalog_of(session)
    if catalog is None:
        return True
    alias = catalog.aliases.get((channel, exchange_symbol))
    return (
        alias is not None
        and alias.symbol_public_id != symbol_public_id
        and is_open_ended_version(alias.known_to)
    )


def stored_rollover_rates(session: Any, instrument_public_id: str) -> list[FundingRate] | None:
    """Return the open spot margin rollover rates of an instrument.

    Args:
        session: The updater transaction's session.
        instrument_public_id: Instrument to look up.

    Returns:
        The stored rates that this run has not closed, or None when nothing was read.
    """
    catalog = _catalog_of(session)
    if catalog is None:
        return None
    rates = catalog.rollover_rates.get(instrument_public_id, [])
    return [rate for rate in rates if is_open_ended_version(rate.known_to)]
