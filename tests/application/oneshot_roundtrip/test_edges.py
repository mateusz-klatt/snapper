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
from snapper.application.oneshot_roundtrip.evidence import native_fees_are_quote
from snapper.application.oneshot_roundtrip.evidence import persisted_buy_proof
from snapper.application.oneshot_roundtrip.evidence import quote_asset
from snapper.application.oneshot_roundtrip.records import PriceSnapshot
from snapper.application.oneshot_roundtrip.records import RoundtripClaimLostError
from snapper.application.oneshot_roundtrip.records import SignalRefusal
from snapper.application.oneshot_roundtrip.workflow import _advance_row
from snapper.application.oneshot_roundtrip.workflow import _lock_journal
from snapper.application.oneshot_roundtrip.workflow import _unused_ids
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.application.oneshot_roundtrip.workflow import refuse_oneshot_signal
from snapper.core.partitioning import ShardOwnership
from snapper.core.partitioning import ShardOwnershipError
from snapper.data.models import Execution
from snapper.data.models import InstrumentSpec
from snapper.data.models import OneshotRoundtripJournal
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
from tests.application.oneshot_roundtrip.support import Admit
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import record_venue_observation
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.support import set_position
from tests.application.oneshot_roundtrip.support import shard_key
from tests.application.oneshot_roundtrip.test_review_fixes import _prove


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
        exec_id="exec-usd-1",
        trade_id="trade-usd-1",
        status="filled",
        side="buy",
        fee=0.011,
        fee_asset="USD",
        size=float(QUANTITY),
    )
    eur_event = VenueEvent(
        exec_id="exec-usd-1",
        trade_id="trade-usd-1",
        client_order_id="cid-1",
        payload_json='[{"asset": "EUR", "quantity": "0.01"}]',
    )
    btc_event = VenueEvent(
        exec_id="exec-usd-1",
        trade_id="trade-usd-1",
        client_order_id="cid-1",
        payload_json='[{"asset": "BTC", "quantity": "0.000001"}]',
    )
    empty_event = VenueEvent(
        exec_id="exec-usd-1",
        trade_id="trade-usd-1",
        client_order_id="cid-1",
        payload_json="[]",
    )
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy") == "fee-asset"
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [eur_event]) == "ready"
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", []) == "fee-asset"
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [empty_event]) == "fee-asset"
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [btc_event]) == "fee-asset"
    assert fills_are_exact([fee], QUANTITY, "EUR", "buy", [eur_event]) == "fee-asset"
    zero_exec = Execution(
        exec_id="exec-zero-1",
        status="filled",
        side="buy",
        fee=0.0,
        fee_asset="",
        size=float(QUANTITY),
    )
    zero_event = VenueEvent(
        exec_id="exec-zero-1",
        client_order_id="cid-1",
        payload_json="[]",
    )
    nonzero_blank = Execution(
        exec_id="exec-nz-1",
        status="filled",
        side="buy",
        fee=0.01,
        fee_asset="",
        size=float(QUANTITY),
    )
    nonzero_event = VenueEvent(
        exec_id="exec-nz-1",
        client_order_id="cid-1",
        payload_json="[]",
    )
    assert fills_are_exact([zero_exec], QUANTITY, "EUR", "buy", [zero_event]) == "ready"
    assert fills_are_exact([nonzero_blank], QUANTITY, "EUR", "buy", [nonzero_event]) == "fee-asset"


def test_per_fill_fee_proof_rejects_mixed_partials_and_conflicting_identities() -> None:
    """Require per-fill event matching and reject conflicting client or venue order ids.

    Given: Mixed EUR and unproven-USD partial fills, conflicting client_order_id
        or trade_id events, mismatched exchange_order_ids, and unproven non-zero events.
    When: Checking fills_are_exact and native_fees_are_quote.
    Then: Every ambiguous or conflicting case returns fee-asset while matched
        trade_id USD normalization succeeds.
    """
    usd_exec = Execution(
        exec_id="exec-usd-1",
        trade_id="trade-usd-1",
        status="filled",
        side="buy",
        fee=0.011,
        fee_asset="USD",
        size=float(QUANTITY),
    )
    eur_event = VenueEvent(
        exec_id="exec-usd-1",
        trade_id="trade-usd-1",
        client_order_id="cid-1",
        payload_json='[{"asset": "EUR", "quantity": "0.01"}]',
    )
    half = float(QUANTITY / 2)
    partial_eur = Execution(
        exec_id="exec-p1",
        status="partial",
        side="buy",
        fee=0.005,
        fee_asset="EUR",
        size=half,
    )
    partial_usd = Execution(
        exec_id="exec-p2",
        status="filled",
        side="buy",
        fee=0.006,
        fee_asset="USD",
        size=half,
    )
    p1_eur_event = VenueEvent(
        exec_id="exec-p1",
        client_order_id="cid-mix",
        payload_json='[{"asset": "EUR", "quantity": "0.005"}]',
    )
    p2_empty_event = VenueEvent(
        exec_id="exec-p2",
        client_order_id="cid-mix",
        payload_json="[]",
    )
    assert (
        fills_are_exact(
            [partial_eur, partial_usd],
            QUANTITY,
            "EUR",
            "buy",
            [p1_eur_event, p2_empty_event],
        )
        == "fee-asset"
    )
    assert fills_are_exact([partial_eur, partial_usd], QUANTITY, "EUR", "buy", [p1_eur_event]) == (
        "fee-asset"
    )
    conflict_coid = VenueEvent(
        exec_id="exec-usd-1",
        trade_id="trade-usd-1",
        client_order_id="other-cid",
        payload_json='[{"asset": "EUR", "quantity": "0.01"}]',
    )
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [eur_event, conflict_coid]) == (
        "fee-asset"
    )
    assert native_fees_are_quote([eur_event, conflict_coid], "BTC-EUR") == "fee-asset"
    conflict_trade = VenueEvent(
        exec_id="exec-usd-1",
        trade_id="other-trade",
        client_order_id="cid-1",
        payload_json='[{"asset": "EUR", "quantity": "0.01"}]',
    )
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [conflict_trade]) == "fee-asset"
    trade_only_exec = Execution(
        exec_id=None,
        trade_id="trade-only-1",
        status="filled",
        side="buy",
        fee=0.01,
        fee_asset="USD",
        size=float(QUANTITY),
    )
    trade_only_event = VenueEvent(
        exec_id=None,
        trade_id="trade-only-1",
        client_order_id="cid-1",
        payload_json='[{"asset": "EUR", "quantity": "0.01"}]',
    )
    assert fills_are_exact([trade_only_exec], QUANTITY, "EUR", "buy", [trade_only_event]) == "ready"
    unidentified_usd = Execution(
        status="filled", side="buy", fee=0.01, fee_asset="USD", size=float(QUANTITY)
    )
    assert fills_are_exact([unidentified_usd], QUANTITY, "EUR", "buy", [eur_event]) == "fee-asset"
    unidentified_eur = Execution(
        status="filled", side="buy", fee=0.01, fee_asset="EUR", size=float(QUANTITY)
    )
    assert fills_are_exact([unidentified_eur], QUANTITY, "EUR", "buy", [p2_empty_event]) == "ready"
    oid_a = VenueEvent(
        exec_id="exec-usd-1",
        exchange_order_id="oid-1",
        client_order_id="cid-1",
        payload_json='[{"asset": "EUR", "quantity": "0.01"}]',
    )
    oid_b = VenueEvent(
        exec_id="exec-usd-2",
        exchange_order_id="oid-2",
        client_order_id="cid-1",
        payload_json='[{"asset": "EUR", "quantity": "0.01"}]',
    )
    assert fills_are_exact([usd_exec], QUANTITY, "EUR", "buy", [oid_a, oid_b]) == "fee-asset"
    nonzero_empty = VenueEvent(
        exec_id="exec-nz-native", client_order_id="cid-1", fee=0.01, payload_json="[]"
    )
    assert native_fees_are_quote([nonzero_empty], "BTC-EUR") == "fee-asset"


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
    """A poll that fails a precondition says which one and writes no journal row.

    Given: Polls without a price, publisher, ask, known instrument or usable quantity.
    When: Each of them tries to claim the buy.
    Then: Each names its reason to wait, and the journal stays empty.
    """
    odd = Poll(quantity=Decimal("0.0000600000000000001"))
    low_cap = Poll()
    low_cap.cap = Decimal("0.00001")
    cases = (
        (request(Poll(price=None)), "price"),
        (request(Poll(allow_publish=False)), "publisher"),
        (replace(request(), exchange="coinbase"), "config"),
        (request(Poll(quantity=Decimal(0))), "config"),
        (request(Poll(quantity=Decimal("2"))), "config"),
        (request(odd), "spec"),
        (request(low_cap), "config"),
        (replace(request(), instrument="NO-SUCH"), "spec"),
        (replace(request(), ask_price=None), "ask-price"),
    )
    for item, reason in cases:
        result = await advance_oneshot(repo, item)
        assert result.envelope is None and result.waiting == reason
    assert await journal(repo) is None


async def test_buy_waits_when_trading_scope_or_credential_is_not_ready(
    repo: SQLAlchemyRepository,
) -> None:
    """Disabled trading, a halt, a busy scope, or no loaded credential do not claim.

    Given: A scope that is ready to buy.
    When: One condition after the other is broken and repaired again.
    Then: Each poll names the broken condition and claims nothing.
    """
    await _set_value(repo, "live_trading_mode", "halted")
    assert (await advance_oneshot(repo, request())).waiting == "trading-mode"
    await _set_value(repo, "live_trading_mode", "enabled")
    await persist(repo, _halt())
    assert (await advance_oneshot(repo, request())).waiting == "halt"
    await _close_halts(repo)
    await set_position(repo, float(QUANTITY), None)
    assert (await advance_oneshot(repo, request())).waiting == "open-order"
    await set_position(repo, 0.0, None)
    async with repo.session() as session:
        witness = await session.scalar(
            select(Setting).where(Setting.key == loaded_credential_setting_key(WALLET))
        )
        assert witness is not None
        witness.value = "{}"
        await session.commit()
    assert (await advance_oneshot(repo, request())).waiting == "credential"
    assert await journal(repo) is None


async def test_buy_waits_when_the_price_ages_during_the_checks(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A price that was fresh for the poll can be too old once the evidence is read.

    Given: A poll with a fresh price.
    When: Reading the evidence takes sixteen seconds.
    Then: The poll waits for a newer price and claims nothing.
    """
    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow.utc_now",
        lambda: NOW + timedelta(seconds=16),
    )
    assert (await advance_oneshot(repo, request())).waiting == "price-stale"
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
    """Close active halts in repository."""
    async with repository.session() as session:
        rows = (await session.scalars(select(PairedExecutionHalt))).all()
        for row in rows:
            row.known_to = NOW
        await session.commit()


async def test_drifted_unclaimed_leg_admission_incidents(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Admitting a drifted unclaimed buy or sell closes the journal cleanly.

    Given: Claimed buy or sell signals whose engine position or quantity drifted
        before command admission.
    When: Calling admit_oneshot on those drifted unclaimed legs.
    Then: The legs transition immediately to incident without inserting commands.
    """
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: NOW)
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    sig_id = claimed.envelope.public_id

    admitted_pos = await admit_oneshot(repo, admission(sig_id, Admit(position=float(QUANTITY))))
    assert admitted_pos.handled and admitted_pos.command_public_id is None
    pos_row = await journal(repo)
    assert pos_row is not None and pos_row.incident_reason == "engine-position"

    async with repo.session() as session:
        row = await session.scalar(select(OneshotRoundtripJournal))
        assert row is not None
        row.phase = "buy_sent"
        row.outcome = None
        row.incident_reason = None
        row.buy_command_public_id = None
        await session.commit()
    admitted_qty = await admit_oneshot(
        repo, admission(sig_id, Admit(quantity=QUANTITY * 2, position=0.0))
    )
    assert admitted_qty.handled and admitted_qty.command_public_id is None
    qty_row = await journal(repo)
    assert qty_row is not None and qty_row.incident_reason == "quantity-mismatch"

    async with repo.session() as session:
        row = await session.scalar(select(OneshotRoundtripJournal))
        assert row is not None
        await session.delete(row)
        await session.commit()

    await _prove(repo)
    proven_row = await journal(repo)
    assert proven_row is not None and proven_row.buy_command_public_id is not None
    await record_venue_observation(repo, proven_row.buy_command_public_id, "ready")
    sell_now = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_now)
    sell_claimed = await advance_oneshot(repo, request(Poll(now=sell_now)))
    assert sell_claimed.envelope is not None and sell_claimed.phase == "sell_sent"
    admitted_sell = await admit_oneshot(
        repo,
        admission(
            sell_claimed.envelope.public_id,
            Admit(now=sell_now, strength=0.0, command_side="sell", position=0.0),
        ),
    )
    assert admitted_sell.handled and admitted_sell.command_public_id is None
    sell_row = await journal(repo)
    assert sell_row is not None and sell_row.incident_reason == "engine-position"


async def test_drifted_sell_claim_and_done_journal_admission_outcomes(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close unclaimed drifted sell claims and ignore already-done journals.

    Given: A done journal row and a reset sell_sent claim receiving a drifted signal.
    When: Calling admit_oneshot on each state.
    Then: The done row is ignored cleanly and the drifted sell transitions to incident.
    """
    await _prove(repo)
    proven_row = await journal(repo)
    assert proven_row is not None and proven_row.buy_command_public_id is not None
    await record_venue_observation(repo, proven_row.buy_command_public_id, "ready")
    sell_now = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_now)
    sell_claimed = await advance_oneshot(repo, request(Poll(now=sell_now)))
    assert sell_claimed.envelope is not None and sell_claimed.phase == "sell_sent"
    admitted_sell = await admit_oneshot(
        repo,
        admission(
            sell_claimed.envelope.public_id,
            Admit(now=sell_now, strength=0.0, command_side="sell", position=0.0),
        ),
    )
    assert admitted_sell.handled and admitted_sell.command_public_id is None

    done_ignored = await admit_oneshot(
        repo,
        admission(
            sell_claimed.envelope.public_id,
            Admit(now=sell_now, strength=0.0, command_side="sell", position=0.0),
        ),
    )
    assert done_ignored.handled and done_ignored.command_public_id is None

    async with repo.session() as session:
        row = await session.scalar(select(OneshotRoundtripJournal))
        assert row is not None
        row.phase = "sell_sent"
        row.outcome = None
        row.incident_reason = None
        row.sell_command_public_id = None
        await session.commit()
    drifted_sell = await admit_oneshot(
        repo,
        admission(
            sell_claimed.envelope.public_id,
            Admit(now=sell_now, strength=0.1, command_side="sell", position=float(QUANTITY)),
        ),
    )
    assert drifted_sell.handled and drifted_sell.command_public_id is None
    drifted_row = await journal(repo)
    assert drifted_row is not None and drifted_row.incident_reason == "engine-position"


async def test_direct_refusal_of_claimed_leg_incidents(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Exercise refuse_oneshot_signal validation, ownership, sell refusal, and missing-row guards.

    Given: Claimed buy/sell legs alongside mismatched scopes and foreign ownership.
    When: Calling refuse_oneshot_signal across each guard branch.
    Then: Missing/unowned rows refuse safely and owned sell claims record incidents.
    """
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: NOW)
    expected_shard = f"kraken.BTC-EUR.live.w{WALLET[-12:]}"
    refusal = SignalRefusal(
        strategy_name=NAME,
        signal_public_id="sig-1",
        wallet_public_id=WALLET,
        exchange="kraken",
        instrument="BTC-EUR",
        shard_key=expected_shard,
        reason="drawdown",
    )
    assert await refuse_oneshot_signal(repo, refusal) is False
    assert await refuse_oneshot_signal(repo, replace(refusal, signal_public_id="")) is False

    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    sig_id = claimed.envelope.public_id

    assert (
        await refuse_oneshot_signal(
            repo, replace(refusal, signal_public_id=sig_id, wallet_public_id="other")
        )
        is False
    )
    foreign_instance = 0 if ShardOwnership(1, 2).owns(expected_shard) else 1
    with pytest.raises(ShardOwnershipError):
        await refuse_oneshot_signal(
            repo,
            replace(
                refusal, signal_public_id=sig_id, ownership=ShardOwnership(foreign_instance, 2)
            ),
        )

    async with repo.session() as session:
        row = await session.scalar(select(OneshotRoundtripJournal))
        assert row is not None
        await session.delete(row)
        await session.commit()

    await _prove(repo)
    proven_row = await journal(repo)
    assert proven_row is not None and proven_row.buy_command_public_id is not None
    await record_venue_observation(repo, proven_row.buy_command_public_id, "ready")
    sell_now = NOW + timedelta(seconds=6)
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: sell_now)
    sell_claimed = await advance_oneshot(repo, request(Poll(now=sell_now)))
    assert sell_claimed.envelope is not None and sell_claimed.phase == "sell_sent"
    assert (
        await refuse_oneshot_signal(
            repo, replace(refusal, signal_public_id=sell_claimed.envelope.public_id)
        )
        is True
    )
    refused_sell = await journal(repo)
    assert (
        refused_sell is not None
        and refused_sell.phase == "done"
        and refused_sell.incident_reason == "drawdown"
    )

    async with repo.session() as session:
        row = await session.scalar(select(OneshotRoundtripJournal))
        assert row is not None
        await session.delete(row)
        await session.commit()

    async def _fake_exists(_repo: object, _name: str) -> bool:
        return True

    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow._journal_exists", _fake_exists
    )
    assert await refuse_oneshot_signal(repo, replace(refusal, signal_public_id="sig-x")) is False
