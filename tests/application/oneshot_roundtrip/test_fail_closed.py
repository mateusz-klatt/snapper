"""Fail-closed parsers and the branches a normal round trip does not take."""

import asyncio
import json
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import cast

import pytest
from sqlalchemy import select

from snapper.application.oneshot_roundtrip.constants import acceptable_price
from snapper.application.oneshot_roundtrip.evidence import _fee_assets
from snapper.application.oneshot_roundtrip.evidence import _flat_funded_balances
from snapper.application.oneshot_roundtrip.evidence import _untouched_scope
from snapper.application.oneshot_roundtrip.evidence import active_spec
from snapper.application.oneshot_roundtrip.evidence import base_asset
from snapper.application.oneshot_roundtrip.evidence import fill_event_total
from snapper.application.oneshot_roundtrip.evidence import native_fees_are_quote
from snapper.application.oneshot_roundtrip.evidence import positive_cash_proof
from snapper.application.oneshot_roundtrip.evidence import scope_evidence_current
from snapper.application.oneshot_roundtrip.records import PriceSnapshot
from snapper.application.oneshot_roundtrip.workflow import _admit_sell
from snapper.application.oneshot_roundtrip.workflow import _buy_block
from snapper.application.oneshot_roundtrip.workflow import _config_matches
from snapper.application.oneshot_roundtrip.workflow import _config_matches_request
from snapper.application.oneshot_roundtrip.workflow import _filled_progress
from snapper.application.oneshot_roundtrip.workflow import _live_parameters
from snapper.application.oneshot_roundtrip.workflow import _parameters_match
from snapper.application.oneshot_roundtrip.workflow import _pinned_fields
from snapper.application.oneshot_roundtrip.workflow import _quantity_value
from snapper.application.oneshot_roundtrip.workflow import _sell_block
from snapper.application.oneshot_roundtrip.workflow import _sell_succeeded
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.core.json_types import JsonObject
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import OneshotRoundtripJournal
from snapper.data.models import PortfolioSpotReconciliationAnchor
from snapper.data.models import Setting
from snapper.data.models import TradeCommand
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueEvent
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _loaded_credential_payload
from snapper.data.repository import loaded_credential_setting_key
from snapper.data.repository import oneshot_max_venue_event_id
from snapper.data.repository import read_loaded_credential_witness
from snapper.data.repository import write_loaded_credential_witness
from tests.application.oneshot_roundtrip.conftest import REAL_UTC_NOW
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NAME
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Admit
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import _process_config
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import later
from tests.application.oneshot_roundtrip.support import persist
from tests.application.oneshot_roundtrip.support import request
from tests.application.oneshot_roundtrip.test_review_fixes import _prove
from tests.application.oneshot_roundtrip.test_review_fixes import _unnamed_event


def test_admission_clock_is_aware_utc() -> None:
    """The unpatched admission clock is timezone-aware UTC.

    Given: The real admission clock, before the fixture freezes it.
    When: The clock is read.
    Then: The stamp carries UTC.
    """
    assert REAL_UTC_NOW().tzinfo is UTC


def test_price_scope_and_fee_parsers_fail_closed() -> None:
    """Venue, instrument, fee text, and balance text that cannot be proven are refused.

    Given: A fresh price and several unusable fee and balance payloads.
    When: The parsers read them.
    Then: Each unusable value is refused.
    """
    fresh = PriceSnapshot(100.0, NOW, NOW, "live", False, venue="kraken", instrument=INSTRUMENT)
    assert acceptable_price(fresh, NOW, exchange="kraken", instrument=INSTRUMENT) == 100.0
    assert acceptable_price(fresh, NOW, exchange="kraken_futures", instrument=INSTRUMENT) is None
    assert acceptable_price(fresh, NOW, exchange="kraken", instrument="ETH-EUR") is None
    assert base_asset("BTCEUR") is None
    assert fill_event_total([], QUANTITY) == "partial-fill"
    assert fill_event_total([_size(None)], QUANTITY) == "partial-fill"
    assert fill_event_total([_size(0.0)], QUANTITY) == "partial-fill"
    assert fill_event_total([_size(1.0)], QUANTITY) == "quantity-mismatch"
    assert fill_event_total([_size(0.00001)], QUANTITY) == "partial-fill"
    assert native_fees_are_quote([_size(0.00006)], "BTCEUR") == "spec"
    assert native_fees_are_quote([], INSTRUMENT) == "fee-asset"
    broken_fee = _size(float(QUANTITY))
    broken_fee.payload_json = "{"
    assert native_fees_are_quote([broken_fee], INSTRUMENT) == "fee-asset"
    assert _fee_assets(None) is None
    assert _fee_assets("  ") is None
    assert _fee_assets("{") is None
    assert _fee_assets('{"asset": "EUR"}') is None
    assert _fee_assets("[1]") is None
    assert _fee_assets('[{"asset": "", "quantity": "1"}]') is None
    assert _fee_assets('[{"asset": "EUR", "quantity": "nope"}]') is None
    assert _fee_assets('[{"asset": "EUR", "quantity": "NaN"}]') is None
    assert _fee_assets('[{"asset": "EUR", "quantity": "0"}]') == []
    assert _flat_funded_balances("{}", "BTCEUR") is False
    assert _flat_funded_balances("{", INSTRUMENT) is False
    assert _flat_funded_balances("[]", INSTRUMENT) is False
    assert _flat_funded_balances('{"EUR": "nope", "BTC": "0"}', INSTRUMENT) is False
    assert scope_evidence_current(None, 1) is False
    assert scope_evidence_current(_mark(None), None) is True
    assert scope_evidence_current(_mark(None), 4) is False
    assert scope_evidence_current(_mark(4), 4) is True


def test_quantity_text_rejects_values_outside_the_leg(monkeypatch: pytest.MonkeyPatch) -> None:
    """A configured quantity must be a finite number in the open unit interval.

    Given: Boolean, non-finite, non-decimal, and out-of-range quantities.
    When: The quantity parser reads them.
    Then: Each value is refused.
    """

    def _broken(_value: object) -> Decimal:
        raise ArithmeticError

    assert _quantity_value(True) is None
    assert _quantity_value("0.1") is None
    assert _quantity_value(float("nan")) is None
    assert _quantity_value(0) is None
    assert _quantity_value(2) is None
    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.Decimal", _broken)
    assert _quantity_value(0.1) is None


def test_loaded_credential_payload_keeps_only_complete_entries() -> None:
    """An unreadable witness map does not invent a credential revision.

    Given: Broken JSON and a map with one complete entry and one partial entry.
    When: The witness payload is read.
    Then: Broken text is empty and only the complete entry remains.
    """
    assert _loaded_credential_payload("{") == {}
    assert _loaded_credential_payload("[]") == {}
    kept = _loaded_credential_payload(
        json.dumps(
            {
                EXCHANGE: {"public_id": "cred", "timestamp": NOW.isoformat()},
                "partial": {"public_id": "cred"},
                "skip": "cred",
            }
        )
    )
    assert kept == {EXCHANGE: {"public_id": "cred", "timestamp": NOW.isoformat()}}


async def test_witness_reader_rejects_unusable_rows(repo: SQLAlchemyRepository) -> None:
    """A witness that is missing or not a timestamped revision does not prove cash.

    Given: The seeded witness overwritten with unusable documents, and one venue event.
    When: The reader loads each document and the event's command.
    Then: Every document is refused, an empty command has no watermark, and the event does.
    """
    key = loaded_credential_setting_key(WALLET)
    for raw in (
        "{",
        "[]",
        "{}",
        json.dumps({EXCHANGE: "cred"}),
        json.dumps({EXCHANGE: {"public_id": "", "timestamp": NOW.isoformat()}}),
        json.dumps({EXCHANGE: {"public_id": "cred", "timestamp": "yesterday"}}),
        json.dumps({EXCHANGE: {"public_id": "cred", "timestamp": "2026-11-30T12:00:00"}}),
    ):
        await _set_witness(repo, key, raw)
        async with repo.session() as session:
            assert await read_loaded_credential_witness(session, WALLET, EXCHANGE) is None
            assert await oneshot_max_venue_event_id(session, "missing-command") is None
    event = _unnamed_event()
    event.command_public_id = "cmd-with-event"
    await persist(repo, event)
    async with repo.session() as session:
        found = await oneshot_max_venue_event_id(session, "cmd-with-event")
    assert found is not None and found > 0


async def test_witness_insert_replaces_a_closed_row(repo: SQLAlchemyRepository) -> None:
    """An open witness is updated, and a closed witness is replaced by an insert.

    Given: The seeded witness is open, then closed.
    When: The executor writes the revision it loaded in each state.
    Then: The update sticks, a missing row proves nothing, and the insert is the open row.
    """
    await write_loaded_credential_witness(repo, WALLET, EXCHANGE, "still-open", NOW)
    async with repo.session() as session:
        updated = await read_loaded_credential_witness(session, WALLET, EXCHANGE)
    assert updated == ("still-open", NOW)
    key = loaded_credential_setting_key(WALLET)
    async with repo.session() as session:
        row = await session.scalar(
            select(Setting).where(Setting.key == key, Setting.known_to == KNOWN_TO_MAX)
        )
        assert row is not None
        row.known_to = NOW
        await session.commit()
    async with repo.session() as session:
        assert await read_loaded_credential_witness(session, WALLET, EXCHANGE) is None
    await write_loaded_credential_witness(repo, WALLET, EXCHANGE, "loaded-cred", NOW)
    async with repo.session() as session:
        found = await read_loaded_credential_witness(session, WALLET, EXCHANGE)
    assert found == ("loaded-cred", NOW)


async def test_witness_merges_two_exchanges_concurrently(repo: SQLAlchemyRepository) -> None:
    """Concurrent witness writes for different exchanges preserve both entries.

    Given: One wallet with executors for two exchanges writing concurrently,
        followed by a repeat identical write and an older-timestamp update.
    When: Each executor publishes its loaded credential revision.
    Then: Both exchange entries survive under one active SCD2 witness row.
    """
    other_wallet = "00000000-0000-7000-8000-000000000077"
    other_repo = SQLAlchemyRepository(repo.db_url)
    later_stamp = NOW + timedelta(seconds=5)
    earlier_stamp = NOW - timedelta(seconds=5)
    try:
        await asyncio.gather(
            write_loaded_credential_witness(repo, other_wallet, "kraken", "cred-spot", later_stamp),
            write_loaded_credential_witness(
                other_repo, other_wallet, "kraken_futures", "cred-fut", NOW
            ),
        )
    finally:
        await other_repo.engine.dispose()
    await write_loaded_credential_witness(repo, other_wallet, "kraken", "cred-spot", later_stamp)
    await write_loaded_credential_witness(
        repo, other_wallet, "kraken_futures", "cred-fut-old", earlier_stamp
    )
    key = loaded_credential_setting_key(other_wallet)
    async with repo.session() as session:
        assert await read_loaded_credential_witness(session, other_wallet, "kraken") == (
            "cred-spot",
            later_stamp,
        )
        assert await read_loaded_credential_witness(session, other_wallet, "kraken_futures") == (
            "cred-fut-old",
            earlier_stamp,
        )
        active = list(
            await session.scalars(
                select(Setting).where(Setting.key == key, Setting.known_to == KNOWN_TO_MAX)
            )
        )
        assert len(active) == 1


async def test_cash_proof_refuses_stale_balances(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Cash proof fails when the balance observation has expired.

    Given: A loaded revision whose cash-only permissions are attested.
    When: The private venue balance observation is no longer current.
    Then: The proof is refused.
    """
    async with repo.session() as session:
        revision = await read_loaded_credential_witness(session, WALLET, EXCHANGE)
    assert revision is not None

    async def _busy(*_args: object) -> bool:
        return True

    async def _no_specs(*_args: object) -> list[object]:
        return []

    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.evidence.scope_has_foreign_live", _busy
    )
    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.evidence.oneshot_open_specs", _no_specs
    )
    async with repo.session() as session:
        assert await _untouched_scope(session, request()) is False
        assert await active_spec(session, request()) is None
        stale = request(Poll(now=NOW + timedelta(minutes=5, seconds=1)))
        assert await positive_cash_proof(session, stale, revision) is False
        wrong = (revision[0], revision[1] + timedelta(seconds=1))
        assert await positive_cash_proof(session, request(), wrong) is False


async def test_unknown_instrument_has_no_spec(repo: SQLAlchemyRepository) -> None:
    """A symbol with no instrument row cannot host the order.

    Given: A poll for an instrument the catalog does not list.
    When: The spec lookup runs.
    Then: No spec is returned.
    """
    polled = replace(request(), instrument="NO-SUCH")
    await _set_witness(repo, loaded_credential_setting_key(WALLET), "{}")
    async with repo.session() as session:
        assert await active_spec(session, polled) is None
        assert await _untouched_scope(session, request()) is False
    await persist(repo, _unnamed_event())
    async with repo.session() as session:
        assert await _untouched_scope(session, request()) is False


async def test_buy_filled_waits_when_scope_evidence_lags(repo: SQLAlchemyRepository) -> None:
    """A newer venue event after the buy is proven waits instead of selling.

    Given: A proven buy and one newer venue event the checkpoint has not consumed.
    When: The poll runs inside the exit window.
    Then: The phase stays buy_filled and no incident is written.
    """
    await _prove(repo)
    await persist(repo, _unnamed_event())
    waiting = await advance_oneshot(repo, request(Poll(now=NOW + timedelta(seconds=20))))
    stored = await journal(repo)
    assert waiting.phase == "buy_filled" and waiting.outcome is None
    assert stored is not None and stored.incident_reason is None


async def test_poll_scope_drift_incidents_before_the_sell(repo: SQLAlchemyRepository) -> None:
    """A poll that no longer names the pinned quantity does not sell.

    Given: A proven buy and a poll whose quantity differs from the journal.
    When: The exit is considered.
    Then: The run incidents as a retarget and no sell signal is published.
    """
    await _prove(repo)
    drifted = Poll(now=NOW + timedelta(seconds=20), quantity=Decimal("0.00007"))
    result = await advance_oneshot(repo, request(drifted))
    stored = await journal(repo)
    assert result.envelope is None
    assert stored is not None and stored.incident_reason == "retarget"


async def test_sell_block_refuses_a_margin_anchor(repo: SQLAlchemyRepository) -> None:
    """The sell block refuses a cash close when the anchor is no longer cash.

    Given: An open journal and an anchor whose margin status is not cash.
    When: The sell block is evaluated.
    Then: The reason is cash-proof.
    """
    await advance_oneshot(repo, request())
    async with repo.session() as session:
        anchor = await session.scalar(select(PortfolioSpotReconciliationAnchor))
        row = await session.scalar(select(OneshotRoundtripJournal))
        assert anchor is not None and row is not None
        anchor.margin_status = "unsupported_margin"
        await session.flush()
        assert await _sell_block(session, row, request()) == "cash-proof"


async def test_matching_process_config_owns_the_pin(repo: SQLAlchemyRepository) -> None:
    """The enabled process document matches the journal pin field for field.

    Given: A claimed journal and the seeded process document.
    When: The document is compared with the pin.
    Then: The comparison succeeds.
    """
    await advance_oneshot(repo, request())
    stored = await journal(repo)
    assert stored is not None
    config = json.loads(_process_config())
    assert isinstance(config, dict)
    assert _config_matches(cast(JsonObject, config), stored) is True


async def test_progress_and_admission_branches_fail_closed(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Incomplete fills, a halted book, and a late clock do not send an order.

    Given: A claimed buy and helpers that report incomplete evidence.
    When: Progress, admission, and the parameter fence are evaluated.
    Then: Each path refuses without treating the evidence as ready.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    calls = {"count": 0}

    def clock() -> datetime:
        calls["count"] += 1
        if calls["count"] == 1:
            return NOW
        return later()

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.utc_now", clock)
    expired = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert expired.client_order_id is None
    await persist(repo, _unnamed_event())

    async def _stopped(_session: object) -> bool:
        return False

    monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow.trading_enabled", _stopped)
    async with repo.session() as session:
        row = await session.scalar(select(OneshotRoundtripJournal))
        assert row is not None
        assert await _sell_succeeded(session, row) is False
        assert await _buy_block(repo, session, row, admission(claimed.envelope.public_id)) == "halt"
        monkeypatch.setattr("snapper.application.oneshot_roundtrip.workflow._leg_events", _empty)
        command = cast(TradeCommand, SimpleNamespace())
        assert await _filled_progress(session, row, command, "buy", True) == "waiting"
        monkeypatch.setattr(
            "snapper.application.oneshot_roundtrip.workflow.command_executions", _empty
        )
        monkeypatch.setattr(
            "snapper.application.oneshot_roundtrip.workflow._leg_events", _oversized
        )
        monkeypatch.setattr(
            "snapper.application.oneshot_roundtrip.workflow.fills_are_exact", _ready_text
        )
        assert await _filled_progress(session, row, command, "buy", True) == "quantity-mismatch"
        monkeypatch.setattr(
            "snapper.application.oneshot_roundtrip.workflow.fill_event_total", _ready_text
        )
        monkeypatch.setattr(
            "snapper.application.oneshot_roundtrip.workflow.consumed_watermark", _yes
        )
        monkeypatch.setattr(
            "snapper.application.oneshot_roundtrip.workflow._one_checkpoint", _missing
        )
        assert await _filled_progress(session, row, command, "buy", True) == "waiting"


async def test_config_fence_rejects_a_bad_quantity_and_an_unreadable_row(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The fence refuses a quantity it cannot parse and a process row it cannot read.

    Given: The seeded process document.
    When: The quantity parser fails and the process load then fails.
    Then: The parameter match and the request match are both refused.
    """
    await advance_oneshot(repo, request())
    stored = await journal(repo)
    assert stored is not None
    loaded = json.loads(_process_config())
    assert isinstance(loaded, dict)
    parameters = _live_parameters(NAME, cast(JsonObject, loaded))
    assert parameters is not None
    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow._quantity_value", lambda _value: None
    )
    assert _parameters_match(parameters, _pinned_fields(stored)) is False

    async def _unreadable(_session: object) -> dict[str, object]:
        raise ValueError("unreadable")

    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow.load_current_process_configs",
        _unreadable,
    )
    async with repo.session() as session:
        assert await _config_matches_request(repo, session, request()) is False


async def test_sell_admission_refuses_lagging_scope(repo: SQLAlchemyRepository) -> None:
    """Sell admission incidents when the checkpoint has not consumed the scope.

    Given: A proven buy and a newer venue event.
    When: The sell is admitted.
    Then: The reason is open-order and no sell command is stored.
    """
    await _prove(repo)
    await persist(repo, _unnamed_event())
    chosen = Admit(
        now=NOW + timedelta(seconds=20),
        strength=0.0,
        command_side="sell",
        position=float(QUANTITY),
    )
    async with repo.session() as session:
        row = await session.scalar(select(OneshotRoundtripJournal))
        assert row is not None
        result = await _admit_sell(repo, session, row, admission("sell-signal", chosen), NOW)
    assert result.client_order_id is None
    stored = await journal(repo)
    assert stored is not None and stored.incident_reason == "open-order"


async def _empty(*_args: object) -> list[VenueEvent]:
    """Return no fill events."""
    return []


async def _oversized(*_args: object) -> list[VenueEvent]:
    """Return one fill larger than the order."""
    return [_size(1.0)]


async def _missing(*_args: object) -> None:
    """Return no checkpoint."""
    return None


def _ready_text(*_args: object) -> str:
    """Report a check as ready."""
    return "ready"


def _yes(*_args: object) -> bool:
    """Report a watermark as consumed."""
    return True


def _size(fill_size: float | None) -> VenueEvent:
    """Return a fill event whose only meaningful field is the fill size."""
    event = _unnamed_event()
    event.id = 1
    event.event_type = "fill_observed"
    event.fill_size = fill_size
    event.payload_json = "[]"
    return event


def _mark(watermark: int | None) -> TradeProjectionCheckpoint:
    """Return a checkpoint row that exposes only the watermark."""
    return cast(TradeProjectionCheckpoint, SimpleNamespace(last_venue_event_id=watermark))


async def _set_witness(repo: SQLAlchemyRepository, key: str, raw: str) -> None:
    """Overwrite the open witness document."""
    async with repo.session() as session:
        row = await session.scalar(
            select(Setting).where(Setting.key == key, Setting.known_to == KNOWN_TO_MAX)
        )
        assert row is not None
        row.value = raw
        await session.commit()
