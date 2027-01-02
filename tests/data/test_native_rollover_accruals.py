"""Tests for the read-side projection of Kraken Spot rollover postings (snapper#1247).

The projection turns stored ``rollover`` ledger postings into the accrual rows
the P&L timeline charges. The pure rules are checked without a database. The
loader and the two repository reads that merge its rows run on SQLite.
"""

import hashlib
import json
from collections.abc import AsyncIterator
from dataclasses import asdict
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import event
from sqlalchemy.dialects import sqlite

from snapper.data.models import AccrualLedger
from snapper.data.models import Base
from snapper.data.models import Execution
from snapper.data.models import Order
from snapper.data.models import VenueLedgerEntry
from snapper.data.native_rollover_accruals import NativeRolloverPostingError
from snapper.data.native_rollover_accruals import NativeRolloverProjection
from snapper.data.native_rollover_accruals import NativeRolloverWindow
from snapper.data.native_rollover_accruals import RolloverCharge
from snapper.data.native_rollover_accruals import assign_rollover_charges
from snapper.data.native_rollover_accruals import estimated_rollover_exclusion
from snapper.data.native_rollover_accruals import holding_cost_fingerprint
from snapper.data.native_rollover_accruals import ledger_wallet
from snapper.data.native_rollover_accruals import load_native_rollover_accruals
from snapper.data.native_rollover_accruals import merge_timeline_accruals
from snapper.data.native_rollover_accruals import rollover_charges
from snapper.data.native_rollover_accruals import rollover_cost
from snapper.data.native_rollover_accruals import rollover_cost_asset
from snapper.data.native_rollover_accruals import rollover_time
from snapper.data.native_rollover_accruals import timeline_accrual_rows
from snapper.data.pnl_correction_state import IdAggregate
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import PnlTimelineAccrualRow
from snapper.data.repository_types import VenueHoldingCostRow
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_WALLET = "019d0000-0000-7000-8000-000000001247"
_OTHER_WALLET = "019d0000-0000-7000-8000-000000001299"
_XRP_EUR = "019d0000-0000-7000-8000-000000001249"
_SOL_EUR = "019d0000-0000-7000-8000-00000000124b"
_OBSERVATION = "019d0000-0000-7000-8000-00000000124a"
_XRP_TRADE = "TXRP01-AAAAA-BBBBBB"
_SOL_TRADE = "TSOL01-AAAAA-BBBBBB"
_T0 = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
_LAG = timedelta(seconds=90)
_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "margin_ledger_slice1.json"


def _seconds(at: datetime) -> str:
    """Spell an instant as Kraken's decimal Unix seconds."""
    return f"{int(at.timestamp())}.{at.microsecond:06d}"


def _posting(ledger_id: str, at: datetime, refid: str = _XRP_TRADE) -> VenueLedgerEntryRecord:
    """Build a EUR 0.0020 rollover posting that the collector stored 90 seconds later."""
    return VenueLedgerEntryRecord(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        venue_ledger_id=ledger_id,
        refid=refid,
        ledger_time_text=_seconds(at),
        ledger_type="rollover",
        subtype="",
        aclass="currency",
        asset="ZEUR",
        amount_text="0.0000",
        fee_text="0.0020",
        balance_text="100.0000",
        observed_at=at + _LAG,
        observation_id=_OBSERVATION,
    )


def _window(
    as_of: datetime,
    after_exclusive: datetime | None = None,
    through: datetime | None = None,
) -> NativeRolloverWindow:
    """Build a live read of the wallet with the given bounds."""
    return NativeRolloverWindow(_WALLET, "live", as_of, after_exclusive, through)


def _cost(ledger_id: str, instrument: str | None, at: datetime = _T0) -> VenueHoldingCostRow:
    """Build a EUR 0.0020 holding cost, observed 90 seconds after it was posted."""
    return {
        "wallet_public_id": _WALLET,
        "exchange": "kraken",
        "instrument_public_id": instrument,
        "accrual_type": "rollover",
        "accrued_at": at,
        "cost": Decimal("0.0020"),
        "asset": "EUR",
        "venue_posting_id": ledger_id,
        "observed_at": at + _LAG,
    }


def _stored_row(at: datetime, instrument: str = _XRP_EUR) -> PnlTimelineAccrualRow:
    """Build an accrual row as the ``accrual_ledger`` read returns it."""
    return {
        "instrument_public_id": instrument,
        "exchange": "kraken_futures",
        "mode": "live",
        "accrual_type": "funding",
        "accrued_at": at,
        "amount": 0.5,
        "amount_asset": "USD",
    }


def test_recorded_rollover_samples_are_charged_and_no_other_posting_is() -> None:
    """Kraken's recorded sample rows yield one cost per rollover posting.

    Given: every ledger row of the recorded margin slice, stored for one wallet,
    When: the rows are projected for a read that knows all of them,
    Then: only the two ``rollover`` rows are charged, each with its fee as the
        cost at its own ledger time, in EUR and in the traded coin; no trade,
        margin or ``collateralconversion`` row is charged.
    """
    recorded = json.loads(_FIXTURE.read_text(encoding="utf-8"))["ledgers"]
    postings = [
        replace(
            _posting(row["alias"], datetime.fromisoformat(row["at"]), row["refid"]),
            ledger_type=row["type"],
            asset=row["asset"],
            amount_text=row["amount"],
            fee_text=row["fee"],
        )
        for row in recorded
    ]

    charges = rollover_charges(postings, _window(_T0))

    assert {row["type"] for row in recorded} >= {"rollover", "collateralconversion", "margin"}
    assert charges == (
        RolloverCharge(
            venue_posting_id="L30",
            refid="T15",
            accrued_at=datetime(2017, 3, 23, 5, 20, 36, 169185, tzinfo=UTC),
            cost=Decimal("0.0473"),
            asset="EUR",
            observed_at=datetime(2017, 3, 23, 5, 22, 6, 169185, tzinfo=UTC),
        ),
        RolloverCharge(
            venue_posting_id="L32",
            refid="T16",
            accrued_at=datetime(2025, 1, 19, 20, 9, 22, 864278, tzinfo=UTC),
            cost=Decimal("0.0008411100"),
            asset="SOL",
            observed_at=datetime(2025, 1, 19, 20, 10, 52, 864278, tzinfo=UTC),
        ),
    )


def test_eurc_fee_counts_as_eur_and_its_conversion_pair_is_not_charged() -> None:
    """A fee paid from EURC is charged once, as EUR.

    Given: a ``rollover`` posting in EURC and, at the same time and for the same
        trade, the ``collateralconversion`` pair that moved EUR into EURC to pay it,
    When: the three postings are projected,
    Then: one cost of exactly the fee is charged in EUR; the conversion legs are
        a cash movement and add nothing.
    """
    fee = replace(_posting("L1", _T0), asset="EURC", fee_text="0.001700")
    credit = replace(
        _posting("L2", _T0),
        ledger_type="collateralconversion",
        asset="EURC",
        amount_text="0.001700",
        fee_text="0.000000",
    )
    debit = replace(
        _posting("L3", _T0),
        ledger_type="collateralconversion",
        amount_text="-0.0017",
        fee_text="0.0000",
    )

    charges = rollover_charges([credit, fee, debit], _window(_T0 + _LAG))

    assert [(charge.venue_posting_id, charge.cost, charge.asset) for charge in charges] == [
        ("L1", Decimal("0.001700"), "EUR")
    ]


@pytest.mark.parametrize(
    ("amount", "fee", "expected"),
    [
        ("0.0000", "0.0473", Decimal("0.0473")),
        ("-0.0100", "0", Decimal("0.0100")),
        ("0.0100", "0.0000", Decimal("-0.0100")),
        ("0.0001", "0.0005", Decimal("0.0004")),
        ("0", "2.5E-3", Decimal("0.0025")),
    ],
)
def test_cost_is_the_fee_minus_the_amount(amount: str, fee: str, expected: Decimal) -> None:
    """The signed cost is what the posting took from the account.

    Given: a rollover posting with an amount and a fee as Kraken spells them,
    When: its cost is computed,
    Then: the cost is the fee minus the amount, exactly: a fee or a debit is a
        charge and a credit is a negative cost.
    """
    posting = replace(_posting("L1", _T0), amount_text=amount, fee_text=fee)

    assert rollover_cost(posting) == expected


@pytest.mark.parametrize(
    ("asset", "expected"),
    [
        ("ZEUR", "EUR"),
        ("EURC", "EUR"),
        ("EUR", "EUR"),
        ("SOL.F", "SOL"),
        ("XXBT", "BTC"),
        ("XBT.F", "BTC"),
        ("XXRP", "XRP"),
        ("ZUSD", "USD"),
        ("ZGBP", "GBP"),
        ("ZJPY", "JPY"),
        ("ZCAD", "CAD"),
        ("ZAUD", "AUD"),
        (" zusd ", "USD"),
        ("USD", "USD"),
        ("ZCHF", "ZCHF"),
        ("USDC", "USDC"),
        ("EUR.HOLD", "EUR.HOLD"),
    ],
)
def test_fee_asset_becomes_a_currency_the_timeline_can_value(asset: str, expected: str) -> None:
    """EUR and EURC are EUR; every other asset takes its canonical ticker.

    Given: the asset code of a rollover posting,
    When: it is translated for the timeline,
    Then: ``ZEUR`` and ``EURC`` become ``EUR``, a prefixed fiat code becomes its
        currency, and an Earn balance or a legacy alias becomes the coin's
        ticker. Any other code stays as it is, such as the Frankencoin token
        ``ZCHF``, a dollar stablecoin or a held balance, so that it converts
        only at a proven rate.
    """
    assert rollover_cost_asset(asset) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("1490246436.169185", datetime(2017, 3, 23, 5, 20, 36, 169185, tzinfo=UTC)),
        ("1490246436.1691859", datetime(2017, 3, 23, 5, 20, 36, 169185, tzinfo=UTC)),
        ("1490246436", datetime(2017, 3, 23, 5, 20, 36, tzinfo=UTC)),
        ("1.5E+9", datetime(2017, 7, 14, 2, 40, tzinfo=UTC)),
        ("0", datetime(1970, 1, 1, tzinfo=UTC)),
        ("253402300799.999999", datetime(9999, 12, 31, 23, 59, 59, 999999, tzinfo=UTC)),
    ],
)
def test_ledger_time_converts_exactly(text: str, expected: datetime) -> None:
    """Kraken's decimal seconds become a UTC instant without float rounding.

    Given: the ledger time of a posting as stored text,
    When: it is converted,
    Then: the instant is exact to the microsecond and anything finer is cut.
    """
    assert rollover_time(replace(_posting("L1", _T0), ledger_time_text=text)) == expected


@pytest.mark.parametrize(
    ("changes", "field"),
    [
        ({"ledger_time_text": "yesterday"}, "ledger_time_text"),
        ({"ledger_time_text": "NaN"}, "ledger_time_text"),
        ({"ledger_time_text": "Infinity"}, "ledger_time_text"),
        ({"ledger_time_text": "-1"}, "ledger_time_text"),
        ({"ledger_time_text": "253402300800"}, "ledger_time_text"),
        ({"fee_text": "free"}, "fee_text"),
        ({"fee_text": "NaN"}, "fee_text"),
        ({"amount_text": ""}, "amount_text"),
        ({"amount_text": "-Infinity"}, "amount_text"),
        ({"fee_text": "1E+400"}, "cost"),
        ({"fee_text": "9E+999999", "amount_text": "-9E+999999"}, "cost"),
    ],
)
def test_a_posting_that_cannot_be_read_is_refused(changes: dict[str, str], field: str) -> None:
    """A stored rollover posting the ledger pass could not have written stops the read.

    Given: a visible rollover posting whose time or amount is not a usable number,
    When: the postings are projected,
    Then: the read fails and names the posting and the field, instead of
        dropping a cost silently.
    """
    posting = replace(_posting("L-BAD", _T0), **changes)

    with pytest.raises(NativeRolloverPostingError) as refusal:
        rollover_charges([posting], _window(_T0 + _LAG))

    assert str(refusal.value) == f"unreadable_rollover_posting: venue_ledger_id=L-BAD field={field}"


@pytest.mark.parametrize(
    "changes",
    [
        pytest.param({"ledger_type": "collateralconversion"}, id="conversion"),
        pytest.param({"ledger_type": "margin"}, id="margin"),
        pytest.param({"wallet_public_id": _OTHER_WALLET}, id="other-wallet"),
        pytest.param({"exchange": "kraken_futures"}, id="other-venue"),
        pytest.param({"mode": "paper"}, id="other-mode"),
        pytest.param(
            {"observed_at": _T0 + _LAG + timedelta(microseconds=1)}, id="not-yet-observed"
        ),
    ],
)
def test_a_posting_outside_the_account_or_the_horizon_is_never_read(
    changes: dict[str, str | datetime],
) -> None:
    """Only a known live Kraken rollover of the wallet is charged.

    Given: a posting that is not a rollover, belongs to another wallet, venue or
        mode, or was observed after the read's horizon, with an unreadable time,
    When: it is projected beside one valid rollover posting,
    Then: only the valid posting is charged and the other one is not even parsed.
    """
    ignored = replace(_posting("L-IGNORED", _T0), ledger_time_text="unreadable", **changes)

    charges = rollover_charges([ignored, _posting("L1", _T0)], _window(_T0 + _LAG))

    assert [charge.venue_posting_id for charge in charges] == ["L1"]


def test_time_bounds_match_the_accrual_read() -> None:
    """The window is ``after_exclusive < time <= through`` and ``time <= as_of``.

    Given: three rollover postings one minute apart, all observed by the horizon,
    When: they are projected with each bound set exactly on a posting,
    Then: the lower bound excludes its posting and both upper bounds include theirs.
    """
    first, second, third = _T0, _T0 + timedelta(minutes=1), _T0 + timedelta(minutes=2)
    postings = [_posting("L3", third), _posting("L1", first), _posting("L2", second)]
    known = third + _LAG

    def charged(window: NativeRolloverWindow) -> list[str]:
        """Return the posting IDs one window charges."""
        return [charge.venue_posting_id for charge in rollover_charges(postings, window)]

    assert charged(_window(known)) == ["L1", "L2", "L3"]
    assert charged(_window(known, after_exclusive=first)) == ["L2", "L3"]
    assert charged(_window(known, through=second)) == ["L1", "L2"]
    assert charged(_window(known, after_exclusive=first, through=second)) == ["L2"]
    assert charged(_window(known, after_exclusive=third)) == []
    late = [replace(posting, observed_at=first) for posting in postings]
    assert [charge.venue_posting_id for charge in rollover_charges(late, _window(second))] == [
        "L1",
        "L2",
    ]


def test_postings_of_one_instant_keep_a_stable_order() -> None:
    """Equal ledger times are ordered by posting ID, whatever order they are stored in.

    Given: two rollover postings with the same ledger time,
    When: they are projected from both storage orders,
    Then: both projections list them in the same order.
    """
    one, two = _posting("L-A", _T0), _posting("L-B", _T0)

    forward = rollover_charges([one, two], _window(_T0 + _LAG))
    backward = rollover_charges([two, one], _window(_T0 + _LAG))

    assert forward == backward
    assert [charge.venue_posting_id for charge in forward] == ["L-A", "L-B"]


@pytest.mark.parametrize(
    ("wallet", "mode", "expected"),
    [
        (_WALLET, "live", _WALLET),
        (_WALLET.upper(), "live", _WALLET),
        (_WALLET, "paper", None),
        ("paper-wallet", "live", None),
    ],
)
def test_only_a_live_wallet_has_a_ledger_scope(
    wallet: str, mode: str, expected: str | None
) -> None:
    """Paper and a wallet that is not a UUID have no venue postings.

    Given: the wallet and mode of an accrual read,
    When: the stored ledger scope is named,
    Then: a live UUID wallet yields its canonical spelling and anything else
        yields no scope, so no posting is charged.
    """
    window = NativeRolloverWindow(wallet, mode, _T0 + _LAG)

    assert ledger_wallet(window) == expected
    assert bool(rollover_charges([_posting("L1", _T0)], window)) is (expected is not None)


def test_each_charge_gets_the_instrument_of_its_opening_fill() -> None:
    """Two lots on two instruments are charged apart, and an unexplained fee to nothing.

    Given: charges for two opening trades on two instruments, two of them at the
        same instant, one for a trade no local fill carries, one whose trade ID
        names two instruments and one without a trade ID,
    When: the charges are assigned,
    Then: each explained charge carries its instrument in the given order and
        the other three are returned apart without an instrument.
    """
    later = _T0 + timedelta(hours=4)
    charges = rollover_charges(
        [
            _posting("L1", _T0),
            _posting("L2", later),
            _posting("L3", later, _SOL_TRADE),
            _posting("L4", later, "TGHOST-AAAAA-BBBBBB"),
            _posting("L5", later, "TTWICE-AAAAA-BBBBBB"),
            _posting("L6", later, ""),
        ],
        _window(later + _LAG),
    )

    projection = assign_rollover_charges(
        _WALLET,
        charges,
        {
            _XRP_TRADE: {_XRP_EUR},
            _SOL_TRADE: {_SOL_EUR},
            "TTWICE-AAAAA-BBBBBB": {_XRP_EUR, _SOL_EUR},
            "": {_XRP_EUR},
        },
    )

    assert [
        (row["venue_posting_id"], row["instrument_public_id"]) for row in projection.assigned
    ] == [
        ("L1", _XRP_EUR),
        ("L2", _XRP_EUR),
        ("L3", _SOL_EUR),
    ]
    assert [
        (row["venue_posting_id"], row["instrument_public_id"]) for row in projection.unassigned
    ] == [
        ("L4", None),
        ("L5", None),
        ("L6", None),
    ]
    assert projection.assigned[0] == _cost("L1", _XRP_EUR)


def test_timeline_rows_carry_the_cost_and_skip_an_unassigned_one() -> None:
    """A venue cost becomes a positive accrual amount on its instrument.

    Given: one assigned cost and one unassigned cost,
    When: they are shaped for the timeline,
    Then: the assigned cost is one live Kraken ``rollover`` accrual whose
        amount is the cost, and the unassigned cost yields no row.
    """
    rows = timeline_accrual_rows([_cost("L1", _XRP_EUR), _cost("L2", None)])

    assert rows == [
        {
            "instrument_public_id": _XRP_EUR,
            "exchange": "kraken",
            "mode": "live",
            "accrual_type": "rollover",
            "accrued_at": _T0,
            "amount": 0.002,
            "amount_asset": "EUR",
        }
    ]


def test_merge_orders_by_time_and_leaves_a_read_without_venue_costs_untouched() -> None:
    """Venue costs are merged by time, after a stored row of the same instant.

    Given: stored accrual rows and venue costs, some at the same instant,
    When: they are merged, once with costs and once with only an unassigned cost,
    Then: the merge is ordered by time with stored rows first at a tie and
        repeats identically; without a chargeable cost the stored list itself
        is returned.
    """
    minute = timedelta(minutes=1)
    stored = [_stored_row(_T0), _stored_row(_T0 + minute), _stored_row(_T0 + 3 * minute)]
    costs = [_cost("L1", _XRP_EUR, _T0 + minute), _cost("L2", _SOL_EUR, _T0 + 2 * minute)]

    merged = merge_timeline_accruals(stored, costs)

    assert [(row["accrued_at"], row["accrual_type"]) for row in merged] == [
        (_T0, "funding"),
        (_T0 + minute, "funding"),
        (_T0 + minute, "rollover"),
        (_T0 + 2 * minute, "rollover"),
        (_T0 + 3 * minute, "funding"),
    ]
    assert merge_timeline_accruals(stored, costs) == merged
    assert merge_timeline_accruals(stored, [_cost("L3", None)]) is stored
    assert merge_timeline_accruals(stored, []) is stored


def test_fingerprint_identifies_exactly_what_the_timeline_charges() -> None:
    """The aggregate changes with every change of the charged costs and with nothing else.

    Given: venue costs with and without an instrument,
    When: they are fingerprinted,
    Then: only assigned costs count; each identity is derived from the cost's
        content and lies above every 64-bit row ID; the latest timestamp is the
        latest observation; the order of the costs does not matter; and a new
        posting, another instrument, another cost and another time each change
        the aggregate.
    """
    first, second = _cost("L1", _XRP_EUR), _cost("L2", _SOL_EUR, _T0 + timedelta(hours=4))
    content = json.dumps(
        ["kraken", "L1", _XRP_EUR, "rollover", "2026-12-28T12:00:00+00:00", "0.0020", "EUR"],
        separators=(",", ":"),
    )
    identity = (1 << 64) + int.from_bytes(hashlib.sha256(content.encode()).digest()[:8], "big")

    one = holding_cost_fingerprint([first])
    both = holding_cost_fingerprint([first, second, _cost("L3", None)])

    assert holding_cost_fingerprint([]) == IdAggregate(0, 0, 0, None)
    assert holding_cost_fingerprint([_cost("L3", None)]) == IdAggregate(0, 0, 0, None)
    assert one == IdAggregate(1, identity, identity, _T0 + _LAG)
    assert identity > 2**63 - 1
    assert both.count == 2
    assert both.id_sum > one.id_sum
    assert both.max_timestamp == _T0 + timedelta(hours=4) + _LAG
    assert holding_cost_fingerprint([second, first]) == holding_cost_fingerprint([first, second])
    changed: list[VenueHoldingCostRow] = [
        {**first, "instrument_public_id": _SOL_EUR},
        {**first, "cost": Decimal("0.0021")},
        {**first, "accrued_at": _T0 + timedelta(microseconds=1)},
        {**first, "asset": "SOL"},
        {**first, "venue_posting_id": "L9"},
    ]
    assert len({holding_cost_fingerprint([cost]).id_sum for cost in [first, *changed]}) == 6


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("paper", []),
        ("backtest", []),
        (
            "live",
            [
                "NOT (accrual_ledger.exchange = 'kraken' AND accrual_ledger.accrual_type = 'rollover')"
            ],
        ),
    ],
)
def test_only_a_live_read_drops_the_stored_kraken_rollover_estimate(
    mode: str, expected: list[str]
) -> None:
    """The stored schedule estimate is excluded for live Kraken Spot and nowhere else.

    Given: the mode of an accrual read,
    When: the extra ``accrual_ledger`` predicates are built,
    Then: a live read excludes exactly the Kraken Spot ``rollover`` rows and
        every other mode adds no predicate, so its SQL is unchanged.
    """
    compiled = [
        str(clause.compile(dialect=sqlite.dialect(), compile_kwargs={"literal_binds": True}))
        for clause in estimated_rollover_exclusion(mode)
    ]

    assert compiled == expected


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an empty SQLite repository owned by one test."""
    created = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'rollover.db'}")
    await created.create_all()
    try:
        yield created
    finally:
        await created.engine.dispose()


def _stored(posting: VenueLedgerEntryRecord) -> VenueLedgerEntry:
    """Build the row the ledger pass stores for a posting."""
    return VenueLedgerEntry(**asdict(posting))


def _fill(
    sequence: int, trade_id: str, instrument: str, wallet: str = _WALLET
) -> tuple[Order, Execution]:
    """Build a filled live Kraken order and its execution, booked an hour before ``_T0``."""
    booked = _T0 - timedelta(hours=1)
    order_id = f"019d0000-0000-7000-8000-0000000{sequence:05d}"
    return (
        Order(
            public_id=order_id,
            timestamp=booked,
            session_id="s1",
            sequence_id=sequence,
            instrument_public_id=instrument,
            mode="live",
            wallet_public_id=wallet,
            client_order_id=f"cid-{sequence}",
            created_at=booked,
            side="sell",
            order_type="limit",
            size=10.0,
            status="filled",
            leverage=2,
        ),
        Execution(
            timestamp=booked,
            session_id="s1",
            sequence_id=sequence,
            order_public_id=order_id,
            wallet_public_id=wallet,
            exchange="kraken",
            mode="live",
            scope_sequence=sequence,
            exec_id=trade_id,
            trade_id=f"trade-{sequence}",
            side="sell",
            status="filled",
            price=2.0,
            size=10.0,
            fee=0.008,
            fee_asset="EUR",
            executed_at=booked,
        ),
    )


async def _store(repository: SQLAlchemyRepository, rows: list[Base]) -> None:
    """Commit rows in one transaction."""
    async with repository.session() as session, session.begin():
        session.add_all(rows)


async def _load(
    repository: SQLAlchemyRepository, window: NativeRolloverWindow
) -> NativeRolloverProjection:
    """Run the loader in a session of its own."""
    async with repository.session() as session:
        return await load_native_rollover_accruals(session, window)


def _ids(rows: tuple[VenueHoldingCostRow, ...]) -> list[tuple[str, str | None]]:
    """List posting ID and instrument of projected rows."""
    return [(row["venue_posting_id"], row["instrument_public_id"]) for row in rows]


async def test_loader_assigns_stored_postings_through_the_opening_fills(
    repository: SQLAlchemyRepository,
) -> None:
    """Stored postings are charged to the instrument of the fill their ``refid`` names.

    Given: two opening fills on two instruments, rollover postings for both, two
        of them at the same instant, one posting for an unknown trade and a
        ``collateralconversion`` row of a known trade,
    When: the loader reads the wallet twice,
    Then: each explained posting carries its fill's instrument, the unknown one
        is unassigned, the conversion is absent, and both reads are equal.
    """
    later = _T0 + timedelta(hours=4)
    conversion = replace(_posting("L5", later), ledger_type="collateralconversion")
    await _store(
        repository,
        [
            *_fill(1, _XRP_TRADE, _XRP_EUR),
            *_fill(2, _SOL_TRADE, _SOL_EUR),
            _stored(_posting("L3", later, _SOL_TRADE)),
            _stored(_posting("L2", later)),
            _stored(_posting("L1", _T0)),
            _stored(_posting("L4", later, "TGHOST-AAAAA-BBBBBB")),
            _stored(conversion),
        ],
    )

    projection = await _load(repository, _window(later + _LAG))

    assert _ids(projection.assigned) == [("L1", _XRP_EUR), ("L2", _XRP_EUR), ("L3", _SOL_EUR)]
    assert _ids(projection.unassigned) == [("L4", None)]
    assert projection.assigned[0] == _cost("L1", _XRP_EUR)
    assert await _load(repository, _window(later + _LAG)) == projection


async def test_loader_sees_a_posting_and_a_fill_only_from_when_they_were_known(
    repository: SQLAlchemyRepository,
) -> None:
    """``observed_at`` bounds the posting and the fill's own knowledge time bounds its use.

    Given: a rollover posting observed 90 seconds after its ledger time, and its
        opening fill booked only ten minutes after that,
    When: the loader reads before the observation, between observation and
        booking, and after the booking,
    Then: the posting is absent, then unassigned, then assigned.
    """
    observed = _T0 + _LAG
    booked = observed + timedelta(minutes=10)
    order, execution = _fill(1, _XRP_TRADE, _XRP_EUR)
    execution.timestamp = booked
    await _store(repository, [order, execution, _stored(_posting("L1", _T0))])

    before = await _load(repository, _window(observed - timedelta(microseconds=1)))
    between = await _load(repository, _window(booked - timedelta(microseconds=1)))
    after = await _load(repository, _window(booked))

    assert before == NativeRolloverProjection()
    assert (_ids(between.assigned), _ids(between.unassigned)) == ([], [("L1", None)])
    assert (_ids(after.assigned), _ids(after.unassigned)) == ([("L1", _XRP_EUR)], [])


async def test_loader_trusts_only_one_current_fill_lineage_of_the_same_account(
    repository: SQLAlchemyRepository,
) -> None:
    """A fill that is ambiguous, superseded or foreign assigns nothing.

    Given: postings whose trade ID is carried by two fills on one instrument, by
        fills on two instruments, only by a superseded fill version, only by a
        fill of another wallet, by a fill whose order belongs to another wallet,
        and only by a fill on another venue or in paper mode,
    When: the loader reads the wallet,
    Then: only the posting with one instrument is assigned.
    """
    rows: list[Base] = [
        *_fill(1, "TSAME1-AAAAA-BBBBBB", _XRP_EUR),
        *_fill(2, "TSAME1-AAAAA-BBBBBB", _XRP_EUR),
        *_fill(3, "TTWICE-AAAAA-BBBBBB", _XRP_EUR),
        *_fill(4, "TTWICE-AAAAA-BBBBBB", _SOL_EUR),
        *_fill(9, "TOTHER-AAAAA-BBBBBB", _XRP_EUR, _OTHER_WALLET),
    ]
    superseded = _fill(5, "TCLOSE-AAAAA-BBBBBB", _XRP_EUR)
    superseded[1].known_to = _T0
    crossed = _fill(6, "TCROSS-AAAAA-BBBBBB", _XRP_EUR)
    crossed[0].wallet_public_id = _OTHER_WALLET
    futures = _fill(7, "TFUTUR-AAAAA-BBBBBB", _XRP_EUR)
    futures[1].exchange = "kraken_futures"
    paper = _fill(8, "TPAPER-AAAAA-BBBBBB", _XRP_EUR)
    paper[1].mode = "paper"
    trades = ["TSAME1", "TTWICE", "TOTHER", "TCLOSE", "TCROSS", "TFUTUR", "TPAPER"]
    postings = [
        _stored(_posting(f"L{index}", _T0, f"{trade}-AAAAA-BBBBBB"))
        for index, trade in enumerate(trades)
    ]
    await _store(repository, [*rows, *superseded, *crossed, *futures, *paper, *postings])

    projection = await _load(repository, _window(_T0 + _LAG))

    assert _ids(projection.assigned) == [("L0", _XRP_EUR)]
    assert [row["venue_posting_id"] for row in projection.unassigned] == [
        "L1",
        "L2",
        "L3",
        "L4",
        "L5",
        "L6",
    ]


async def test_loader_reads_the_ledger_once_and_the_fills_only_for_a_charge(
    repository: SQLAlchemyRepository,
) -> None:
    """A read without a charge costs one indexed ledger statement, and paper costs none.

    Given: a wallet with one stored rollover posting and a recorder of every statement,
    When: the loader runs for paper, for a wallet that is not a UUID, for a wallet
        without postings, for bounds that exclude the posting and for bounds
        that include it,
    Then: it issues zero, zero, one, one and two statements, and the ledger
        statement filters the account, the posting type and the horizon.
    """
    await _store(repository, [*_fill(1, _XRP_TRADE, _XRP_EUR), _stored(_posting("L1", _T0))])
    statements: list[str] = []
    event.listen(
        repository.engine.sync_engine,
        "before_cursor_execute",
        lambda _connection, _cursor, statement, *_rest: statements.append(statement),
    )
    known = _T0 + _LAG

    async def issued(window: NativeRolloverWindow) -> int:
        """Count the ledger statements one load issues."""
        statements.clear()
        await _load(repository, window)
        return sum("venue_ledger_entries" in statement for statement in statements)

    assert await issued(NativeRolloverWindow(_WALLET, "paper", known)) == 0
    assert await issued(NativeRolloverWindow("paper-wallet", "live", known)) == 0
    assert await issued(NativeRolloverWindow(_OTHER_WALLET, "live", known)) == 1
    assert await issued(_window(known, after_exclusive=_T0)) == 1
    assert await issued(_window(known)) == 2
    ledger_read, fill_read = (
        statement for statement in statements if "venue_ledger_entries" in statement
    )
    assert " ".join(ledger_read.split("WHERE", 1)[1].split()) == (
        "venue_ledger_entries.wallet_public_id = ? AND venue_ledger_entries.exchange = ? "
        "AND venue_ledger_entries.mode = ? AND venue_ledger_entries.ledger_type = ? "
        "AND venue_ledger_entries.observed_at <= ?"
    )
    assert fill_read.startswith(
        "SELECT DISTINCT venue_ledger_entries.refid, orders.instrument_public_id"
    )


def _accrual(row_id: int, at: datetime, **changes: str) -> AccrualLedger:
    """Build a stored accrual row; by default a live Kraken Spot rollover estimate.

    The row ID is also the amount, so a returned amount names its row.
    """
    fields: dict[str, str] = {
        "mode": "live",
        "exchange": "kraken",
        "accrual_type": "rollover",
        "instrument_public_id": _XRP_EUR,
        **changes,
    }
    return AccrualLedger(
        id=row_id,
        timestamp=at,
        session_id="s1",
        sequence_id=row_id,
        wallet_public_id=_WALLET,
        accrued_at=at,
        amount=float(row_id),
        amount_asset="EUR",
        rate=0.0002,
        notional=20.0,
        position_quantity_at_accrual=10.0,
        **fields,
    )


def _futures_funding(row_id: int, at: datetime) -> AccrualLedger:
    """Build a stored live Kraken Futures funding accrual, which every read keeps."""
    return _accrual(row_id, at, exchange="kraken_futures", accrual_type="funding")


async def test_accrual_read_charges_venue_rollovers_and_never_adds_the_estimate(
    repository: SQLAlchemyRepository,
) -> None:
    """A live Kraken Spot position is charged what the venue posted, and only that.

    Given: a live wallet with a stored Kraken Spot rollover estimate, a Kraken
        Futures funding accrual, a Kraken Spot borrow accrual and a rollover
        accrual of another venue, a paper rollover estimate of the same wallet,
        one rollover posting a fill explains and one that no fill explains,
    When: the live and the paper accruals are read, twice each,
    Then: the live read returns the three other stored rows and the explained
        posting as a positive cost, ordered by time, but neither the estimate nor
        the unexplained posting; the paper read returns its estimate as before and
        no venue posting; repeated reads are equal.
    """
    hour = timedelta(hours=1)
    await _store(
        repository,
        [
            _accrual(1, _T0),
            _futures_funding(2, _T0 - hour),
            _accrual(3, _T0 + hour, accrual_type="borrow"),
            _accrual(4, _T0, mode="paper"),
            _accrual(5, _T0 + hour / 2, exchange="kraken_equities"),
            *_fill(1, _XRP_TRADE, _XRP_EUR),
            _stored(_posting("L1", _T0)),
            _stored(_posting("L2", _T0, "TGHOST-AAAAA-BBBBBB")),
        ],
    )
    known = _T0 + 2 * hour

    live = await repository.get_accruals_for_pnl(_WALLET, "live", known)
    paper = await repository.get_accruals_for_pnl(_WALLET, "paper", known)

    assert [(row["exchange"], row["accrual_type"], row["amount"]) for row in live] == [
        ("kraken_futures", "funding", 2.0),
        ("kraken", "rollover", 0.002),
        ("kraken_equities", "rollover", 5.0),
        ("kraken", "borrow", 3.0),
    ]
    assert live[1] == {
        "instrument_public_id": _XRP_EUR,
        "exchange": "kraken",
        "mode": "live",
        "accrual_type": "rollover",
        "accrued_at": _T0,
        "amount": 0.002,
        "amount_asset": "EUR",
    }
    assert [(row["mode"], row["accrual_type"], row["amount"]) for row in paper] == [
        ("paper", "rollover", 4.0)
    ]
    assert await repository.get_accruals_for_pnl(_WALLET, "live", known) == live
    assert await repository.get_accruals_for_pnl(_WALLET, "paper", known) == paper


async def test_accrual_read_bounds_venue_rollovers_like_stored_rows(
    repository: SQLAlchemyRepository,
) -> None:
    """Venue postings obey the bounds of the read and the knowledge horizon.

    Given: a stored funding accrual and a rollover posting at each of three
        instants, every posting observed 90 seconds after its ledger time,
    When: the live accruals are read with each combination of bounds and as
        known just before the second posting was observed,
    Then: both kinds obey ``after_exclusive < time <= through``, and the earlier
        horizon returns the second funding accrual without its posting.
    """
    first, second, third = _T0, _T0 + timedelta(hours=4), _T0 + timedelta(hours=8)
    rows: list[Base] = [*_fill(1, _XRP_TRADE, _XRP_EUR)]
    for index, at in enumerate((first, second, third), start=1):
        rows.extend([_futures_funding(index, at), _stored(_posting(f"L{index}", at))])
    await _store(repository, rows)
    known = third + _LAG

    async def read(
        as_of: datetime, after: datetime | None = None, through: datetime | None = None
    ) -> list[tuple[datetime, str]]:
        """Return time and type of the rows one bounded read returns."""
        found = await repository.get_accruals_for_pnl(
            _WALLET, "live", as_of, after_exclusive=after, through=through
        )
        return [(row["accrued_at"], row["accrual_type"]) for row in found]

    both = ["funding", "rollover"]
    assert await read(known) == [(at, kind) for at in (first, second, third) for kind in both]
    assert await read(known, after=first) == [(at, kind) for at in (second, third) for kind in both]
    assert await read(known, through=second) == [
        (at, kind) for at in (first, second) for kind in both
    ]
    assert await read(known, after=first, through=second) == [(second, kind) for kind in both]
    assert await read(second + _LAG - timedelta(microseconds=1)) == [
        (first, "funding"),
        (first, "rollover"),
        (second, "funding"),
    ]


async def test_late_posting_at_or_before_the_checkpoint_changes_the_fingerprint(
    repository: SQLAlchemyRepository,
) -> None:
    """A resumed replay cannot keep a prefix that lacks a fee that arrived late.

    Given: an anchor, a checkpoint minute, and rollover postings for a minute
        inside the prefix, for the checkpoint minute itself, for the anchor
        instant and for the first instant after the checkpoint, all stored by
        the collector only after the checkpoint was captured,
    When: the prefix fingerprint is computed at the capture's horizon and at a
        later horizon,
    Then: the capture's horizon still yields the empty aggregate; the later
        horizon counts exactly the two postings in ``(anchor, checkpoint]``,
        carries their latest observation, and equals the aggregate of the rows
        the accrual read returns for the same bounds.
    """
    anchor, checkpoint = _T0, _T0 + timedelta(minutes=10)
    captured_at = checkpoint + timedelta(minutes=1)
    arrived = captured_at + timedelta(minutes=5)
    times = {
        "L1": anchor + timedelta(minutes=3),
        "L2": checkpoint,
        "L3": anchor,
        "L4": checkpoint + timedelta(microseconds=1),
    }
    postings = [
        replace(_posting(ledger_id, at), observed_at=arrived + timedelta(seconds=index))
        for index, (ledger_id, at) in enumerate(times.items())
    ]
    await _store(repository, [*_fill(1, _XRP_TRADE, _XRP_EUR), *(_stored(row) for row in postings)])
    resumed_at = arrived + timedelta(minutes=1)

    captured = await repository.get_pnl_accrual_prefix_fingerprint(
        _WALLET, "live", anchor, checkpoint, captured_at
    )
    resumed = await repository.get_pnl_accrual_prefix_fingerprint(
        _WALLET, "live", anchor, checkpoint, resumed_at
    )
    charged = await repository.get_accruals_for_pnl(
        _WALLET, "live", resumed_at, after_exclusive=anchor, through=checkpoint
    )
    window = NativeRolloverWindow(_WALLET, "live", resumed_at, anchor, checkpoint)

    assert captured == IdAggregate(0, 0, 0, None)
    assert resumed.count == 2
    assert resumed.max_timestamp == arrived + timedelta(seconds=1)
    assert [row["accrued_at"] for row in charged] == [times["L1"], times["L2"]]
    assert resumed == holding_cost_fingerprint((await _load(repository, window)).assigned)
    assert (
        await repository.get_pnl_accrual_prefix_fingerprint(
            _WALLET, "live", anchor, checkpoint, resumed_at
        )
        == resumed
    )


async def test_fingerprint_counts_exactly_the_rows_the_read_charges(
    repository: SQLAlchemyRepository,
) -> None:
    """The fingerprint folds venue costs into the row aggregate and skips what is not charged.

    Given: inside the prefix a live Kraken Futures funding accrual, a stored live
        Kraken Spot rollover estimate, a paper rollover estimate, a posting a
        fill explains and a posting whose fill is booked only later,
    When: the live and the paper fingerprints are computed before and after the
        late fill is known,
    Then: the live fingerprint is the funding row's ID folded with the explained
        posting's identity, without the estimate and the unexplained posting;
        the paper fingerprint is its estimate's row ID as before; and once the
        late fill is known the live fingerprint counts its posting too.
    """
    anchor, checkpoint = _T0 - timedelta(minutes=1), _T0 + timedelta(minutes=10)
    known = checkpoint + timedelta(minutes=1)
    late_order, late_fill = _fill(2, _SOL_TRADE, _SOL_EUR)
    late_fill.timestamp = known + timedelta(minutes=1)
    await _store(
        repository,
        [
            _futures_funding(7, _T0 + timedelta(minutes=2)),
            _accrual(8, _T0 + timedelta(minutes=3)),
            _accrual(9, _T0 + timedelta(minutes=4), mode="paper"),
            *_fill(1, _XRP_TRADE, _XRP_EUR),
            late_order,
            late_fill,
            _stored(_posting("L1", _T0)),
            _stored(_posting("L2", _T0, _SOL_TRADE)),
        ],
    )
    venue_cost = holding_cost_fingerprint([_cost("L1", _XRP_EUR)])

    live = await repository.get_pnl_accrual_prefix_fingerprint(
        _WALLET, "live", anchor, checkpoint, known
    )
    paper = await repository.get_pnl_accrual_prefix_fingerprint(
        _WALLET, "paper", anchor, checkpoint, known
    )
    later = await repository.get_pnl_accrual_prefix_fingerprint(
        _WALLET, "live", anchor, checkpoint, late_fill.timestamp
    )

    assert venue_cost.max_timestamp == _T0 + _LAG
    assert live == IdAggregate(
        2, 7 + venue_cost.id_sum, venue_cost.max_id, _T0 + timedelta(minutes=2)
    )
    assert paper == IdAggregate(1, 9, 9, _T0 + timedelta(minutes=4))
    assert later.count == 3
    assert later.id_sum == live.id_sum + holding_cost_fingerprint([_cost("L2", _SOL_EUR)]).id_sum


async def test_unreadable_stored_posting_stops_the_live_reads_only(
    repository: SQLAlchemyRepository,
) -> None:
    """A corrupt rollover posting fails the live reads and leaves paper alone.

    Given: a stored rollover posting whose fee is not a number,
    When: the accruals and the fingerprint are read for live and for paper,
    Then: both live reads name the posting and refuse; both paper reads answer.
    """
    await _store(repository, [_stored(replace(_posting("L-BAD", _T0), fee_text="n/a"))])
    known = _T0 + _LAG

    with pytest.raises(NativeRolloverPostingError, match="venue_ledger_id=L-BAD field=fee_text"):
        await repository.get_accruals_for_pnl(_WALLET, "live", known)
    with pytest.raises(NativeRolloverPostingError, match="venue_ledger_id=L-BAD field=fee_text"):
        await repository.get_pnl_accrual_prefix_fingerprint(_WALLET, "live", _T0 - _LAG, _T0, known)
    assert await repository.get_accruals_for_pnl(_WALLET, "paper", known) == []
    assert await repository.get_pnl_accrual_prefix_fingerprint(
        _WALLET, "paper", _T0 - _LAG, _T0, known
    ) == IdAggregate(0, 0, 0, None)
