"""Branch coverage for one-shot evidence, claims, and admission."""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.application.oneshot_roundtrip.constants import acceptable_price
from snapper.application.oneshot_roundtrip.evidence import _order_verdict
from snapper.application.oneshot_roundtrip.evidence import _spec_accepts
from snapper.application.oneshot_roundtrip.evidence import checkpoint_reports_open_commands
from snapper.application.oneshot_roundtrip.evidence import execution_identity
from snapper.application.oneshot_roundtrip.evidence import execution_size
from snapper.application.oneshot_roundtrip.evidence import fills_are_exact
from snapper.application.oneshot_roundtrip.evidence import persisted_buy_proof
from snapper.application.oneshot_roundtrip.evidence import quote_asset
from snapper.application.oneshot_roundtrip.records import PriceSnapshot
from snapper.application.oneshot_roundtrip.records import RoundtripClaimLostError
from snapper.application.oneshot_roundtrip.workflow import _advance_row
from snapper.application.oneshot_roundtrip.workflow import _lock_journal
from snapper.application.oneshot_roundtrip.workflow import _unused_ids
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.core.partitioning import ShardOwnership
from snapper.data.models import Execution
from snapper.data.models import InstrumentSpec
from snapper.data.models import Order
from snapper.data.models import PairedExecutionHalt
from snapper.data.models import Setting
from snapper.data.models import VenueEvent
from snapper.data.models import journal_amount_text
from snapper.data.models import oneshot_journal_amounts
from snapper.data.models import read_journal_amount
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import begin_scd2_write
from snapper.data.repository import loaded_credential_setting_key
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import OPERATOR
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.support import shard_key


def test_price_and_text_helpers_reject_unusable_evidence() -> None:
    """Freshness, fees, lots, and open-command text fail closed.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Freshness, fees, lots, and open-command text fail closed.
    """
    now = NOW
    fresh = PriceSnapshot(100.0, now, now, "live", False)
    assert acceptable_price(fresh, now) == 100.0
    assert acceptable_price(None, now) is None
    assert acceptable_price(replace(fresh, origin="replay"), now) is None
    assert acceptable_price(replace(fresh, delayed=True), now) is None
    assert acceptable_price(replace(fresh, replay_window_start=now), now) is None
    assert acceptable_price(replace(fresh, replay_window_end=now), now) is None
    assert acceptable_price(replace(fresh, price=float("nan")), now) is None
    assert acceptable_price(replace(fresh, price=0.0), now) is None
    assert acceptable_price(replace(fresh, source_at=now + timedelta(seconds=1)), now) is None
    assert acceptable_price(replace(fresh, received_at=now + timedelta(seconds=1)), now) is None
    stale = replace(fresh, source_at=now - timedelta(seconds=16))
    assert acceptable_price(stale, now) is None
    old_receipt = replace(fresh, received_at=now - timedelta(seconds=16))
    assert acceptable_price(old_receipt, now) is None
    assert quote_asset("BTC-EUR") == "EUR"
    assert quote_asset("BTCEUR") is None
    assert quote_asset("-EUR") is None
    assert quote_asset("BTC-EUR-USD") is None
    assert checkpoint_reports_open_commands(None) is False
    assert checkpoint_reports_open_commands("  [] ") is False
    assert checkpoint_reports_open_commands("{") is True
    assert checkpoint_reports_open_commands('{"a": 1}') is True
    assert checkpoint_reports_open_commands('["command"]') is True
    execution = Execution(size=0.00006, size_decimal="0.00006")
    assert execution_size(execution) == Decimal("0.00006")
    assert execution_size(Execution(size=0.00006)) == Decimal("0.00006")


def test_journal_amounts_and_buy_identity_fail_closed() -> None:
    """Journal amounts and buy identity stay inside the stored columns.

    Given: Finite decimals, empty text, and execution public ids.
    When: The journal boundary and the buy-proof helpers read them.
    Then: In-range canonical values pass, and every other value is rejected.
    """
    with pytest.raises(ValueError, match="finite decimal"):
        journal_amount_text(1)
    assert journal_amount_text(Decimal("0.00006")) == "0.00006"
    assert oneshot_journal_amounts(Decimal("0.00006"), Decimal("1")) == ("0.00006", "1")
    assert read_journal_amount("0.00006") == Decimal("0.00006")
    with pytest.raises(ValueError, match="finite decimal"):
        journal_amount_text(Decimal("NaN"))
    with pytest.raises(ValueError, match="finite decimal"):
        oneshot_journal_amounts(Decimal("Infinity"), Decimal("1"))
    with pytest.raises(ValueError, match="does not fit"):
        journal_amount_text(Decimal("1" + "0" * 64))
    with pytest.raises(ValueError, match="greater than zero"):
        oneshot_journal_amounts(Decimal("0"), Decimal("1"))
    with pytest.raises(ValueError, match="at most one"):
        oneshot_journal_amounts(Decimal("2"), Decimal("2"))
    with pytest.raises(ValueError, match="at least the quantity"):
        oneshot_journal_amounts(Decimal("0.5"), Decimal("0.1"))
    with pytest.raises(ValueError, match="does not fit"):
        oneshot_journal_amounts(Decimal("1"), Decimal("1" + "0" * 64))
    with pytest.raises(ValueError, match="does not fit"):
        read_journal_amount(1)
    with pytest.raises(ValueError, match="does not fit"):
        read_journal_amount("")
    with pytest.raises(ValueError, match="does not fit"):
        read_journal_amount("1" * 65)
    with pytest.raises(ValueError, match="finite decimal"):
        read_journal_amount("nope")
    with pytest.raises(ValueError, match="finite decimal"):
        read_journal_amount("NaN")
    with pytest.raises(ValueError, match="finite decimal"):
        read_journal_amount("1e-5")
    assert execution_identity(["b", "a"]) == "a,b"
    assert execution_identity([]) is None
    assert execution_identity([""]) is None
    assert execution_identity(["x" * 513]) is None
    assert persisted_buy_proof(None, 1) is None
    assert persisted_buy_proof("exec", None) is None
    assert persisted_buy_proof("exec", 4) == ("exec", 4)


def test_spec_order_and_fill_evidence_fails_closed() -> None:
    """Lot, order, and fill evidence fails closed.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Lot, order, and fill evidence fails closed.
    """
    spot = InstrumentSpec(
        instrument_kind="spot",
        quantity_unit="base_asset",
        native_order_quantity_unit="base_asset",
        lot_size=1e-8,
        min_order_size=float(QUANTITY),
    )
    assert _spec_accepts(spot, QUANTITY) is True
    assert _spec_accepts(replace_spec(spot, "instrument_kind", "future"), QUANTITY) is False
    assert _spec_accepts(replace_spec(spot, "quantity_unit", "contracts"), QUANTITY) is False
    assert _spec_accepts(replace_spec(spot, "lot_size", True), QUANTITY) is False
    assert _spec_accepts(replace_spec(spot, "min_order_size", True), QUANTITY) is False
    assert _spec_accepts(replace_spec(spot, "lot_size", 0.0), QUANTITY) is False
    assert (
        _spec_accepts(replace_spec(spot, "min_order_size", float(QUANTITY) * 2), QUANTITY) is False
    )
    assert _spec_accepts(replace_spec(spot, "lot_size", 0.00007), QUANTITY) is False
    order = Order(status="open", filled_size=0.00003)
    assert _order_verdict(order, QUANTITY) == "waiting"
    assert _order_verdict(Order(status="open", filled_size=float(QUANTITY)), QUANTITY) == (
        "quantity-mismatch"
    )
    assert _order_verdict(Order(status="closed", filled_size=0.00003), QUANTITY) == "partial-fill"
    assert _order_verdict(Order(status="closed", filled_size=1.0), QUANTITY) == "quantity-mismatch"
    assert _order_verdict(Order(status="weird", filled_size=0.0), QUANTITY) == "partial-fill"
    assert fills_are_exact([], QUANTITY, "EUR", "buy") == "partial-fill"
    bad = Execution(status="partial", side="buy", fee_asset="EUR", size=float(QUANTITY))
    assert fills_are_exact([bad], QUANTITY, "EUR", "buy") == "ready"
    fee = Execution(status="filled", side="buy", fee_asset="BTC", size=float(QUANTITY))
    assert fills_are_exact([fee], QUANTITY, "EUR", "buy") == "fee-asset"
    small = Execution(status="filled", side="buy", fee_asset="eur", size=0.00003)
    assert fills_are_exact([small], QUANTITY, "EUR", "buy") == "partial-fill"
    large = Execution(status="filled", side="buy", fee_asset="EUR", size=1.0)
    assert fills_are_exact([large], QUANTITY, "EUR", "buy") == "quantity-mismatch"
    usd_exec = Execution(
        status="filled", side="buy", fee=0.011, fee_asset="USD", size=float(QUANTITY)
    )
    eur_event = VenueEvent(payload_json='[{"asset": "EUR", "quantity": "0.01"}]')
    btc_event = VenueEvent(payload_json='[{"asset": "BTC", "quantity": "0.000001"}]')
    empty_event = VenueEvent(payload_json="[]")
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy") == "fee-asset"
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [eur_event]) == "ready"
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", []) == "fee-asset"
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [empty_event]) == "fee-asset"
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [btc_event]) == "fee-asset"
    assert fills_are_exact([fee], QUANTITY, "EUR", "buy", [eur_event]) == "fee-asset"
    zero_exec = Execution(status="filled", side="buy", fee=0.0, fee_asset="", size=float(QUANTITY))
    nonzero_blank = Execution(
        status="filled", side="buy", fee=0.01, fee_asset="", size=float(QUANTITY)
    )
    assert fills_are_exact([zero_exec], QUANTITY, "EUR", "buy", [empty_event]) == "ready"
    assert fills_are_exact([nonzero_blank], QUANTITY, "EUR", "buy", [empty_event]) == "fee-asset"


def replace_spec(spec: InstrumentSpec, name: str, value: object) -> InstrumentSpec:
    """Return a spec copy with one attribute changed."""
    copied = InstrumentSpec(
        instrument_kind=spec.instrument_kind,
        quantity_unit=spec.quantity_unit,
        native_order_quantity_unit=spec.native_order_quantity_unit,
        lot_size=spec.lot_size,
        min_order_size=spec.min_order_size,
    )
    setattr(copied, name, value)
    return copied


def test_unused_signal_ids_fail_closed() -> None:
    """Admission proof never allocates a signal.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Admission proof never allocates a signal.
    """
    with pytest.raises(RuntimeError, match="must not allocate"):
        _unused_ids()


async def test_idle_when_the_buy_is_not_admissible(repo: SQLAlchemyRepository) -> None:
    """A poll that fails a precondition does not write a journal row.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A poll that fails a precondition does not write a journal row.
    """
    odd = Poll(quantity=Decimal("0.0000600000000000001"))
    cases = (
        replace(request(), exchange="coinbase"),
        request(Poll(price=None)),
        request(Poll(allow_publish=False)),
        request(Poll(quantity=Decimal(0))),
        request(Poll(quantity=Decimal("2"))),
        request(odd),
    )
    odd.cap = odd.quantity
    low_cap = Poll()
    low_cap.cap = Decimal("0.00001")
    cases = (*cases, request(low_cap))
    for item in cases:
        assert (await advance_oneshot(repo, item)).envelope is None
    assert await journal(repo) is None


async def test_buy_waits_when_trading_scope_or_credential_is_not_ready(
    repo: SQLAlchemyRepository,
) -> None:
    """Disabled trading, a halt, a busy scope, or two credentials do not claim.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Disabled trading, a halt, a busy scope, or two credentials do not claim.
    """
    await _set_value(repo, "live_trading_mode", "halted")
    assert (await advance_oneshot(repo, request())).envelope is None
    await _set_value(repo, "live_trading_mode", "enabled")
    await persist(repo, _halt())
    assert (await advance_oneshot(repo, request())).envelope is None
    await _close_halts(repo)
    await set_position(repo, float(QUANTITY), None)
    assert (await advance_oneshot(repo, request())).envelope is None
    await set_position(repo, 0.0, None)
    async with repo.session() as session:
        witness = await session.scalar(
            select(Setting).where(Setting.key == loaded_credential_setting_key(WALLET))
        )
        assert witness is not None
        witness.value = "{}"
        await session.commit()
    assert (await advance_oneshot(repo, request())).envelope is None
    assert await journal(repo) is None


async def test_missing_journal_and_foreign_shard_do_not_insert(
    repo: SQLAlchemyRepository,
) -> None:
    """Admission ignores an absent journal and refuses a foreign shard.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: Admission ignores an absent journal and refuses a foreign shard.
    """
    absent = await admit_oneshot(repo, admission(str(uuid7())))
    assert absent.handled is False
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    owned = admission(claimed.envelope.public_id)
    foreign = replace(owned, ownership=ShardOwnership(0, 8))
    if foreign.ownership is not None and foreign.ownership.owns(shard_key()):
        foreign = replace(owned, ownership=ShardOwnership(1, 8))
    with pytest.raises(Exception, match="shard"):
        await admit_oneshot(repo, foreign)


async def test_sqlite_lock_statement_and_unknown_phase(repo: SQLAlchemyRepository) -> None:
    """An unknown phase incidents, and the postgres lock clause is selectable on SQLite.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: The unknown phase incidents. SQLite ignores FOR UPDATE, so this is not a postgres proof.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    async with repo.session() as session:
        await begin_scd2_write(session)
        await _lock_journal(session, "postgresql", NAME)
        row = await _lock_journal(session, "sqlite", NAME)
        assert row is not None
        row.phase = "nope"
        done = await _advance_row(repo, session, row, request())
    assert done.outcome == "incident"


async def test_lost_buy_claim_publishes_nothing(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A unique-name race returns idle and does not publish.

    Given: The one-shot round-trip scope used by this test.
    When: The scenario described above is exercised.
    Then: A unique-name race returns idle and does not publish.
    """

    async def lost(session: object) -> None:
        del session
        raise RoundtripClaimLostError("race")

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow._commit_session", lost)
    assert (await advance_oneshot(repo, request())).envelope is None
    monkeypatch.undo()
    assert await journal(repo) is None


async def _set_value(repository: SQLAlchemyRepository, key: str, value: str) -> None:
    async with repository.session() as session:
        row = await session.scalar(select(Setting).where(Setting.key == key))
        assert row is not None
        row.value = value
        await session.commit()


def _halt() -> PairedExecutionHalt:
    return PairedExecutionHalt(
        public_id=str(uuid7()),
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=NOW,
        wallet_public_id=WALLET,
        operator_public_id=OPERATOR,
        strategy_id=NAME,
        mode="live",
        group_key="oneshot",
        group_public_id=str(uuid7()),
        reason="operator halt",
        created_at=NOW,
    )


async def _close_halts(repository: SQLAlchemyRepository) -> None:
    async with repository.session() as session:
        rows = (await session.scalars(select(PairedExecutionHalt))).all()
        for row in rows:
            row.known_to = NOW
        await session.commit()
