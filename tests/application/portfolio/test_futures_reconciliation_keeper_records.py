"""Tests for the futures drift check with the target keeper's records in the database.

They go the way of the futures executor: stored records, bundle, comparison, stored result.
The PostgreSQL cases run only when SNAPPER_PG_WITNESS_URL names a scratch database at the
current migration head. Every test has its own wallet and contracts and removes its rows.
"""

import os
from collections.abc import AsyncIterator
from collections.abc import Mapping
from collections.abc import Sequence
from dataclasses import dataclass
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import time
from datetime import timedelta
from datetime import timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid7

import pytest
from sqlalchemy import delete
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.engine import make_url

from snapper.application.portfolio.reconciliation_dispatch import dispatch_portfolio_reconciliation
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import ALARM_AFTER
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import REFUSED
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperScope
from snapper.data.futures_target_keeper_store import load_current_rounds
from snapper.data.futures_target_keeper_store import store_records
from snapper.data.models import FuturesKeeperRecord
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import PortfolioDriftEpisode
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import PortfolioReconciliationObservation
from snapper.data.models import PortfolioReconciliationState
from snapper.data.models import Position
from snapper.data.models import Symbol
from snapper.data.models import Wallet
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PortfolioReconciliationEvaluationRow
from snapper.infrastructure.exchanges.contracts import CapabilityStatus
from tests.application.portfolio.test_futures_reconciliation import _ACCOUNT
from tests.application.portfolio.test_futures_reconciliation import _NOW
from tests.application.portfolio.test_futures_reconciliation import _SESSION
from tests.application.portfolio.test_futures_reconciliation import _account
from tests.application.portfolio.test_futures_reconciliation import _instrument_evidence
from tests.application.portfolio.test_futures_reconciliation_keeper import _order
from tests.application.portfolio.test_futures_reconciliation_keeper import _positions
from tests.application.portfolio.test_reconciliation_dispatch import _config

_PG_URL = os.environ.get("SNAPPER_PG_WITNESS_URL", "").strip()
_POSTGRESQL = pytest.param(
    "postgresql", marks=pytest.mark.skipif(not _PG_URL, reason="SNAPPER_PG_WITNESS_URL is not set")
)
_MINUTE = timedelta(minutes=1)
_PERSISTED_AT = _NOW - 120 * _MINUTE
_ENDS_AT = _NOW + 60 * _MINUTE
_OPENED = _order("open", "0.015", "0.015")
_UNANSWERED = _order("open", "0.015", None)
_CLOSED = _order("close", "-0.015", "-0.015")
_CLOSING = _order("close", "-0.015", None)
_FINISHED = replace(_UNANSWERED[0], event=FINISHED, size=Decimal(0), ends_at=None)
_REFUSED = [_UNANSWERED[0], replace(_FINISHED, event=REFUSED)]


@dataclass(frozen=True, slots=True)
class _Desk:
    """A wallet and two contracts that only this test uses.

    Attributes:
        repository: The database.
        scope: Wallet and first contract.
        other: Canonical name of the second contract.
        instruments: Instrument of each contract.
    """

    repository: SQLAlchemyRepository
    scope: KeeperScope
    other: str
    instruments: Mapping[str, str]


def _contract(name: str, instrument_public_id: str) -> list[Symbol | Instrument | InstrumentSpec]:
    """Return the rows that make a contract known and certify its lot step."""
    symbol_public_id = str(uuid7())
    return [
        Symbol(
            native_symbol=name,
            base="ETH",
            quote="USD",
            asset_type="crypto",
            created_at=_PERSISTED_AT,
            public_id=symbol_public_id,
            session_id=_SESSION,
            sequence_id=1,
            timestamp=_PERSISTED_AT,
        ),
        Instrument(
            symbol_public_id=symbol_public_id,
            exchange="kraken_futures",
            public_id=instrument_public_id,
            session_id=_SESSION,
            sequence_id=2,
            timestamp=_PERSISTED_AT,
        ),
        InstrumentSpec(
            instrument_public_id=instrument_public_id,
            lot_size=0.001,
            status="active",
            instrument_kind="perpetual",
            contract_size=Decimal(1),
            quantity_unit="contract_count",
            native_order_quantity_unit="contract_count",
            spec_source="kraken_futures:rest.get_instruments",
            spec_version="s2a-v3:test",
            spec_observed_at=_PERSISTED_AT,
            unit_certified=True,
            public_id=str(uuid7()),
            session_id=_SESSION,
            sequence_id=3,
            timestamp=_PERSISTED_AT,
        ),
    ]


async def _remove(desk: _Desk) -> None:
    """Delete everything that belongs to the desk."""
    wallet = desk.scope.wallet_public_id
    names, instruments = list(desk.instruments), list(desk.instruments.values())
    async with desk.repository.session() as session:
        for statement in (
            delete(FuturesKeeperRecord).where(
                or_(
                    FuturesKeeperRecord.wallet_public_id == wallet,
                    FuturesKeeperRecord.instrument.in_(names),
                )
            ),
            delete(Symbol).where(Symbol.native_symbol.in_(names)),
            delete(Instrument).where(Instrument.public_id.in_(instruments)),
            delete(InstrumentSpec).where(InstrumentSpec.instrument_public_id.in_(instruments)),
            delete(Position).where(Position.wallet_public_id == wallet),
            delete(PortfolioDriftEpisode).where(PortfolioDriftEpisode.wallet_public_id == wallet),
            delete(PortfolioReconciliationState).where(
                PortfolioReconciliationState.wallet_public_id == wallet
            ),
            delete(PortfolioReconciliationObservation).where(
                PortfolioReconciliationObservation.wallet_public_id == wallet
            ),
            delete(PortfolioReconciliationMethodConfig).where(
                PortfolioReconciliationMethodConfig.wallet_public_id == wallet
            ),
            delete(Wallet).where(Wallet.public_id == wallet),
        ):
            await session.execute(statement)
        await session.commit()


@pytest.fixture(params=["sqlite", _POSTGRESQL])
async def desk(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[_Desk]:
    """Provide a wallet with two contracts in a new SQLite file or in PostgreSQL."""
    if request.param == "sqlite":
        url = f"sqlite+aiosqlite:///{(tmp_path / 'desk.db').as_posix()}"
    else:
        parsed = make_url(_PG_URL).set(drivername="postgresql+asyncpg")
        assert (parsed.database or "").endswith(("_witness", "_scratch"))
        url = parsed.render_as_string(hide_password=False)
    repository = SQLAlchemyRepository(url)
    if request.param == "sqlite":
        await repository.create_all()
    wallet = str(uuid7())
    first, second = (f"{letter}{wallet[-8:].upper()}-USD-PERP" for letter in "AB")
    instruments = {first: str(uuid7()), second: str(uuid7())}
    created = _Desk(repository, KeeperScope(wallet, "live", first), second, instruments)
    try:
        async with repository.session() as session:
            session.add_all(
                [
                    Wallet(
                        public_id=wallet,
                        label=f"desk-{wallet}",
                        session_id=_SESSION,
                        sequence_id=1,
                        timestamp=_PERSISTED_AT,
                    ),
                    PortfolioReconciliationMethodConfig(
                        wallet_public_id=wallet,
                        exchange="kraken_futures",
                        method="futures_position",
                        session_id=_SESSION,
                        sequence_id=2,
                        timestamp=_PERSISTED_AT,
                    ),
                    *_contract(first, instruments[first]),
                    *_contract(second, instruments[second]),
                ]
            )
            await session.commit()
        yield created
    finally:
        await _remove(created)
        await repository.engine.dispose()


async def _project(desk: _Desk, contract: str, quantity: float, watermark: int) -> None:
    """Store a position that follows from fills."""
    async with desk.repository.session() as session:
        session.add(
            Position(
                instrument_public_id=desk.instruments[contract],
                mode="live",
                wallet_public_id=desk.scope.wallet_public_id,
                quantity=quantity,
                realized_pnl=0.0,
                source_venue_event_id=watermark,
                public_id=str(uuid7()),
                session_id=_SESSION,
                sequence_id=watermark,
                timestamp=_PERSISTED_AT,
            )
        )
        await session.commit()


async def _keep(desk: _Desk, scope: KeeperScope, *orders: Sequence[KeeperRecord]) -> None:
    """Store the orders as those of this wallet, mode and contract."""
    records = [
        replace(record, order=replace(record.order, scope=scope))
        for order in orders
        for record in order
    ]
    assert await store_records(desk.repository, records) == len(records)


async def _break_size(desk: _Desk) -> None:
    """Give the answers of this wallet's orders a size that is no number."""
    async with desk.repository.session() as session:
        await session.execute(
            update(FuturesKeeperRecord)
            .where(FuturesKeeperRecord.wallet_public_id == desk.scope.wallet_public_id)
            .where(FuturesKeeperRecord.event == ACCEPTED)
            .values(size="a lot")
        )
        await session.commit()


async def _check(
    desk: _Desk, venue: Mapping[str, str], now: datetime = _NOW, sequence_id: int = 7
) -> PortfolioReconciliationEvaluationRow:
    """Compare Kraken's positions with the database, as the futures executor does."""
    wallet = desk.scope.wallet_public_id
    account = _account(positions=_positions(venue), sequence_id=sequence_id).model_copy(
        update={
            "wallet_public_id": wallet,
            "position_observed_at": now,
            "authoritative_until": now + 5 * _MINUTE,
        }
    )
    config = _config("futures_position", wallet_public_id=wallet, exchange="kraken_futures")
    return await dispatch_portfolio_reconciliation(
        desk.repository, account, config, CapabilityStatus.SUPPORTED, now
    )


def _named(text: str, desk: _Desk) -> str:
    """Put the contracts of the desk into a frozen text."""
    first, second = desk.scope.instrument, desk.other
    for name, value in (
        ("FIRST-ID", desk.instruments[first]),
        ("SECOND-ID", desk.instruments[second]),
        ("FIRST", first),
        ("SECOND", second),
    ):
        text = text.replace(name, value)
    return text


@pytest.mark.parametrize(
    ("mode", "is_own_wallet", "orders"),
    [
        pytest.param("live", True, [], id="empty_table"),
        pytest.param("dry_run", True, [_OPENED], id="dry_run"),
        pytest.param("live", False, [_OPENED], id="other_wallet"),
        pytest.param("live", True, [_OPENED, _CLOSED], id="closed"),
        pytest.param("live", True, [_OPENED, [_FINISHED]], id="finished"),
        pytest.param("live", True, [_REFUSED], id="refused"),
    ],
)
async def test_nothing_changes_without_a_current_round(
    desk: _Desk, mode: KeeperMode, is_own_wallet: bool, orders: list[list[KeeperRecord]]
) -> None:
    """Give the same result as before the keeper existed, to the last character.

    Given: Fills that make a position in two contracts. The keeper has no records, or none
        that lets it hold anything for this wallet.
    When: Kraken shows the right size in one contract and a wrong one in the other.
    Then: The result with its evidence is what the code of that time returned.
    """
    first = desk.scope.instrument
    await _project(desk, first, 0.01, 41)
    await _project(desk, desk.other, -0.002, 43)
    wallet = desk.scope.wallet_public_id if is_own_wallet else str(uuid7())
    if orders:
        await _keep(desk, KeeperScope(wallet, mode, first), *orders)
    result = await _check(desk, {first: "0.01", desk.other: "-0.005"})
    assert result == {
        "wallet_public_id": desk.scope.wallet_public_id,
        "exchange": "kraken_futures",
        "mode": "live",
        "method": "futures_position",
        "evaluation_status": "mismatched",
        "venue_account_state_public_id": _ACCOUNT,
        "venue_account_observation_id": 17,
        "account_authoritative_until": _NOW + 5 * _MINUTE,
        "source_watermark_kind": "venue_event_id",
        "source_watermark": 43,
        "anchor_public_id": None,
        "expected_json": _named(
            '{"instruments":[{"instrument_public_id":"FIRST-ID","signed_qty":"0.01","source_venue_event_id":41,"symbol":"FIRST"},{"instrument_public_id":"SECOND-ID","signed_qty":"-0.002","source_venue_event_id":43,"symbol":"SECOND"}]}',
            desk,
        ),
        "actual_json": _named(
            '{"instruments":[{"instrument_public_id":"FIRST-ID","side":"buy","signed_qty":"0.01","symbol":"FIRST"},{"instrument_public_id":"SECOND-ID","side":"sell","signed_qty":"-0.005","symbol":"SECOND"}]}',
            desk,
        ),
        "difference_json": _named(
            '{"instruments":[{"absolute_delta":"0","instrument_public_id":"FIRST-ID","signed_delta":"0","status":"matched","symbol":"FIRST"},{"absolute_delta":"0.003","instrument_public_id":"SECOND-ID","signed_delta":"0.003","status":"mismatched","symbol":"SECOND"}]}',
            desk,
        ),
        "tolerance_json": _named(
            '{"instruments":[{"absolute_tolerance":"0.001","contract_size":"1","instrument_public_id":"FIRST-ID","lot_step":"0.001","quantity_unit":"contract_count","spec_observed_at":"2026-07-14T10:00:00+00:00","spec_source":"kraken_futures:rest.get_instruments","spec_version":"s2a-v3:test","symbol":"FIRST"},{"absolute_tolerance":"0.001","contract_size":"1","instrument_public_id":"SECOND-ID","lot_step":"0.001","quantity_unit":"contract_count","spec_observed_at":"2026-07-14T10:00:00+00:00","spec_source":"kraken_futures:rest.get_instruments","spec_version":"s2a-v3:test","symbol":"SECOND"}],"tolerance_lots":1}',
            desk,
        ),
        "error": None,
        "session_id": _SESSION,
        "sequence_id": 7,
        "bus_time": _NOW,
    }


async def test_positions_of_the_keeper_match_and_are_stored(desk: _Desk) -> None:
    """Expect the keeper's positions in all of its contracts.

    Given: The keeper is long in one contract and short in another one, in which fills make a
        position too.
    When: Kraken shows the sums, and the result is stored.
    Then: The stored result is matched, with the same evidence. If Kraken shows no position
        any more, both contracts are looked up all the same, and each is a mismatch.
    """
    first = desk.scope.instrument
    await _keep(desk, desk.scope, _OPENED)
    await _keep(desk, replace(desk.scope, instrument=desk.other), _order("open", "-0.02", "-0.02"))
    await _project(desk, desk.other, 0.005, 41)
    result = await _check(desk, {first: "0.015", desk.other: "-0.015"})
    assert (result["evaluation_status"], result["source_watermark"]) == ("matched", 41)
    await desk.repository.record_portfolio_reconciliation(result)
    wallet = desk.scope.wallet_public_id
    stored = (await desk.repository.get_portfolio_reconciliation_states([wallet]))[0]
    assert stored["last_full_outcome"] == "matched"
    assert stored["expected_json"] == result["expected_json"]
    assert stored["difference_json"] == result["difference_json"]
    gone = await _check(desk, {})
    assert gone["evaluation_status"] == "mismatched"
    differences = _instrument_evidence(gone["difference_json"])
    assert [item["signed_delta"] for item in differences] == ["0.015", "-0.015"]


@pytest.mark.parametrize(
    ("orders", "venue", "before", "after"),
    [
        pytest.param([_OPENED], "0.015", "matched", "mismatched", id="held"),
        pytest.param([_OPENED], "0", "mismatched", "matched", id="gone"),
        pytest.param([_UNANSWERED], "0.015", "incomplete", "mismatched", id="opening_executed"),
        pytest.param([_UNANSWERED], "0", "matched", "matched", id="opening_not_executed"),
        pytest.param([_OPENED, _CLOSING], "0", "incomplete", "matched", id="closing_executed"),
        pytest.param(
            [_OPENED, _CLOSING], "0.015", "matched", "mismatched", id="closing_not_executed"
        ),
    ],
)
async def test_overdue_round_explains_nothing(
    desk: _Desk, orders: list[list[KeeperRecord]], venue: str, before: str, after: str
) -> None:
    """Stop believing the keeper when its position should have been closed long ago.

    Given: A round whose position is certain, or whose last order has no answer.
    When: The check runs right after the order, at the last moment before somebody has to be
        told that the round is still open, and at that moment.
    Then: The result stays the same for all the time before. From then on only the fills
        count, so a position that is still there is a mismatch.
    """
    await _keep(desk, desk.scope, *orders)
    overdue = _ENDS_AT + ALARM_AFTER
    for now, status in (
        (_NOW - 59 * _MINUTE, before),
        (overdue - timedelta(microseconds=1), before),
        (overdue, after),
    ):
        result = await _check(desk, {desk.scope.instrument: venue}, now)
        assert result["evaluation_status"] == status


async def test_missing_answer_alarms_once_the_round_is_overdue(desk: _Desk) -> None:
    """Count a position that nobody confirms as drift as soon as it is overdue.

    Given: An opening order without an answer, whose position Kraken shows.
    When: The check runs every four minutes, and its results are stored.
    Then: Nothing is counted while the order can explain the position. The third result after
        that opens the drift episode that leads to a page. Every result keeps its evidence.
    """
    await _keep(desk, desk.scope, _UNANSWERED)
    wallet = desk.scope.wallet_public_id
    counts, episodes, evidence = [], [], []
    for step in range(-2, 3):
        now = _ENDS_AT + ALARM_AFTER + step * 4 * _MINUTE
        result = await _check(desk, {desk.scope.instrument: "0.015"}, now, 10 + step)
        await desk.repository.record_portfolio_reconciliation(result)
        stored = (await desk.repository.get_portfolio_reconciliation_states([wallet]))[0]
        counts.append((stored["current_evaluation_status"], stored["consecutive_full_mismatches"]))
        episodes.append(stored["open_drift_episode_public_id"] is not None)
        evidence.append(result["difference_json"])
    assert counts == [
        ("incomplete", 0),
        ("incomplete", 0),
        ("mismatched", 1),
        ("mismatched", 2),
        ("mismatched", 3),
    ]
    assert episodes == [False, False, False, False, True]
    async with desk.repository.session() as session:
        observed = await session.scalars(
            select(PortfolioReconciliationObservation.difference_json)
            .where(PortfolioReconciliationObservation.wallet_public_id == wallet)
            .order_by(PortfolioReconciliationObservation.id)
        )
        assert observed.all() == evidence


@pytest.mark.parametrize(
    ("orders", "status"),
    [
        pytest.param([_OPENED], "incomplete", id="held"),
        pytest.param([_OPENED, _CLOSED], "matched", id="closed"),
    ],
)
async def test_unknown_contract_matters_only_with_a_position(
    desk: _Desk, orders: list[list[KeeperRecord]], status: str
) -> None:
    """Demand a known contract only for something that can be held.

    Given: Records in a contract that the database doesn't know.
    When: Kraken shows no position.
    Then: The account is incomplete if the keeper holds one, and matched if it has closed it.
    """
    unknown = f"C{desk.scope.instrument}"
    await _keep(desk, replace(desk.scope, instrument=unknown), *orders)
    assert (await _check(desk, {}))["evaluation_status"] == status


async def test_unreadable_records_are_an_error(desk: _Desk) -> None:
    """Never call an account matched if the records can't be read.

    Given: A position of the keeper that Kraken shows too, and a stored size that is no
        number.
    When: The check runs.
    Then: The result is an error without any evidence.
    """
    await _keep(desk, desk.scope, _OPENED)
    await _break_size(desk)
    result = await _check(desk, {desk.scope.instrument: "0.015"})
    assert result["evaluation_status"] == "error"
    assert result["error"]
    assert result["expected_json"] is result["difference_json"] is None


@pytest.mark.parametrize(
    ("days", "status"), [(0, "error"), (2, "error"), (3, "matched"), (300, "matched")]
)
async def test_unreadable_record_of_the_past_stops_nothing(
    desk: _Desk, days: int, status: str
) -> None:
    """Don't let one old record stop the check for good.

    Given: A closed round of today or of an earlier day, with a stored size that is no number.
    When: The check runs while Kraken shows no position.
    Then: The result is an error as long as the round could still explain a position somewhere
        in the world. An older one is not read any more.
    """
    day = _NOW.date() - timedelta(days=days)
    round_of_day = [
        [replace(record, order=replace(record.order, trading_day=day)) for record in order]
        for order in (_OPENED, _CLOSED)
    ]
    await _keep(desk, desk.scope, *round_of_day)
    await _break_size(desk)
    assert (await _check(desk, {}))["evaluation_status"] == status


@pytest.mark.parametrize(("zone", "clock"), [(-12, "23:59"), (14, "00:01")])
async def test_round_of_any_time_zone_is_read_until_it_is_overdue(
    desk: _Desk, zone: int, clock: str
) -> None:
    """Read the rounds of all calendars, although the check counts days in UTC.

    Given: A position in the zone that is furthest behind or ahead of UTC, which has to be
        closed at the end or the beginning of its day.
    When: The rounds are read in the last moment before this one is overdue, and at that
        moment.
    Then: The first look finds it, the second one doesn't.
    """
    ends_at = datetime.combine(
        _NOW.date(), time.fromisoformat(clock), timezone(timedelta(hours=zone))
    )
    opened = [
        replace(record, happened_at=ends_at - _MINUTE, ends_at=record.ends_at and ends_at)
        for record in _OPENED
    ]
    await _keep(desk, desk.scope, opened)
    overdue = (ends_at + ALARM_AFTER).astimezone(UTC)
    async with desk.repository.session() as session:
        for now, count in ((overdue - timedelta(microseconds=1), 1), (overdue, 0)):
            found = await load_current_rounds(session, desk.scope.wallet_public_id, now)
            assert len(found) == count


@pytest.mark.parametrize(("exchange", "rounds"), [("kraken_futures", 1), ("kraken", 0)])
async def test_only_kraken_futures_has_a_keeper(desk: _Desk, exchange: str, rounds: int) -> None:
    """Leave the accounts of other exchanges alone.

    Given: A position of the keeper.
    When: The bundle is read for the futures account and for another exchange of the wallet.
    Then: Only the futures account gets the round.
    """
    await _keep(desk, desk.scope, _OPENED)
    bundle = await desk.repository.get_futures_reconciliation_bundle(
        desk.scope.wallet_public_id, exchange, "live", _NOW, set()
    )
    assert bundle.error is None
    assert len(bundle.keeper_rounds) == rounds
