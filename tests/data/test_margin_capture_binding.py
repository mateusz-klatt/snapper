"""Exercise both reads of the Kraken cash capture binding against real SQLite rows."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime
from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy import update

from snapper.config.credentials import CredentialVersion
from snapper.data.margin_capture_binding import MarginCaptureBinding
from snapper.data.margin_capture_binding import MarginCaptureIdentity
from snapper.data.margin_capture_binding import load_margin_capture_binding
from snapper.data.margin_capture_binding import margin_execution_tip
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import VenueAccountObservation
from snapper.data.models import VenueAccountState
from snapper.data.models import Wallet
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueAccountAttemptRow
from tests.helpers.order_resolution import NOW
from tests.helpers.order_resolution import SESSION
from tests.helpers.order_resolution import WALLET

_KEY_TIME = NOW - timedelta(hours=1)
_END = NOW + timedelta(minutes=5)


def _attempt(sequence: int = 5) -> VenueAccountAttemptRow:
    """Supply one account observation with independently sourced fresh components."""
    return {
        "wallet_public_id": WALLET,
        "exchange": "kraken",
        "mode": "live",
        "balance_status": "observed",
        "position_status": "observed",
        "valuation_status": "native_only",
        "balances_json": '[{"currency":"EUR","total":10}]',
        "open_positions_json": "[]",
        "balance_observed_at": NOW,
        "position_observed_at": NOW,
        "authoritative_until": _END,
        "error": None,
        "session_id": SESSION,
        "sequence_id": sequence,
        "bus_time": NOW,
    }


@asynccontextmanager
async def capture_database(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Build the real live wallet and schema inside a temporary database."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'binding.db'}")
    try:
        await repo.create_all()
        async with repo.session() as session:
            session.add(
                Wallet(
                    public_id=WALLET,
                    label="capture",
                    is_paper=False,
                    session_id=SESSION,
                    sequence_id=1,
                    timestamp=_KEY_TIME,
                )
            )
            await session.commit()
        yield repo
    finally:
        await repo.engine.dispose()


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide one isolated database to each binding test."""
    async with capture_database(tmp_path) as repo:
        yield repo


async def _observe(
    repo: SQLAlchemyRepository, method: str = "margin_ledger_replay"
) -> MarginCaptureIdentity:
    """Commit a credential, classification and one genuine account version."""
    key = await repo.create_wallet_credential(
        wallet_public_id=WALLET,
        exchange="kraken",
        credential_type="api_key_secret",
        encrypted_payload="unused",
        label=None,
        session_id=SESSION,
        sequence_id=2,
        timestamp=_KEY_TIME,
        reconciliation_method=method,
    )
    revision = CredentialVersion(key["public_id"], WALLET, "kraken", "api_key_secret", _KEY_TIME)
    state_id = await repo.record_venue_account_snapshot(_attempt())
    return MarginCaptureIdentity(WALLET, state_id, SESSION, 5, revision)


async def _read(
    repo: SQLAlchemyRepository, identity: MarginCaptureIdentity, now: datetime = NOW
) -> MarginCaptureBinding | None:
    """Read without transaction pins as the observer does before the venue calls."""
    async with repo.session() as session:
        return await load_margin_capture_binding(session, identity, now)


async def _pin(
    repo: SQLAlchemyRepository, identity: MarginCaptureIdentity
) -> MarginCaptureBinding | None:
    """Revalidate while the actual writer transaction holds the execution fence."""
    async with repo.live_wallet_writer(WALLET) as session:
        result = await load_margin_capture_binding(session, identity, NOW, pin=True)
        assert session.in_transaction()
        return result


async def test_same_poll_has_identical_bindings(repository: SQLAlchemyRepository) -> None:
    """Check all public and physical identities on both reads.

    Given: A complete, observed account state and a current method and key.
    When: The observer reads before and inside the wallet fence.
    Then: Both reads identify the exact immutable attempt and method revision.
    """
    identity = await _observe(repository)
    state = await repository.get_venue_account_state_version(identity.state_id)
    assert state is not None
    async with repository.session() as session:
        method = (await session.scalars(select(PortfolioReconciliationMethodConfig))).one()
        expected = MarginCaptureBinding(
            identity,
            method.public_id,
            method.id,
            state["public_id"],
            state["current_attempt_observation_id"],
            _END,
        )
    assert await _read(repository, identity) == await _pin(repository, identity) == expected
    assert await _read(repository, identity, _END) is None
    assert await _read(repository, identity, NOW - timedelta(microseconds=1)) is None
    assert await _read(repository, identity, NOW.replace(tzinfo=None)) is None


async def test_identity_must_match_current_versions(repository: SQLAlchemyRepository) -> None:
    """Reject identifiers for older or foreign data.

    Given: One credential and one observation of its wallet.
    When: A caller supplies another session, sequence, scope or credential.
    Then: No field can independently select older evidence.
    """
    identity = await _observe(repository)
    key = identity.credential
    for other in (
        replace(identity, session_id=WALLET),
        replace(identity, sequence_id=6),
        replace(identity, credential=replace(key, public_id=SESSION)),
        replace(identity, credential=replace(key, timestamp=NOW)),
        replace(identity, credential=replace(key, wallet_public_id=SESSION)),
        replace(identity, credential=replace(key, exchange="kraken_futures")),
        replace(identity, credential=replace(key, credential_type="paper")),
    ):
        assert await _read(repository, other) is None


@pytest.mark.parametrize("method", ["unclassified", "spot_execution_replay"])
async def test_only_margin_replay_is_eligible(
    repository: SQLAlchemyRepository, method: str
) -> None:
    """Limit account reads to the selected method.

    Given: A live spot credential without the margin replay classification.
    When: Both phases try to acquire the binding.
    Then: Neither phase makes the account eligible.
    """
    identity = await _observe(repository, method)
    assert await _read(repository, identity) is None
    assert await _pin(repository, identity) is None


async def test_key_rotation_cannot_rebind_the_old_attempt(repository: SQLAlchemyRepository) -> None:
    """Do not transfer authority to another key.

    Given: A binding acquired before rotation.
    When: The key is replaced after the poll but before the pin.
    Then: Both the old key and the replacement lack authority over the old poll.
    """
    identity = await _observe(repository)
    assert await _read(repository, identity) is not None
    later = NOW + timedelta(seconds=1)
    rotated = await repository.rotate_wallet_credential(
        identity.credential.public_id, "unused-rotation", None, SESSION, 7, later
    )
    updated = replace(identity.credential, public_id=rotated["public_id"], timestamp=later)
    assert await _pin(repository, identity) is None
    assert await _read(repository, replace(identity, credential=updated), later) is None


async def test_replaced_attempt_and_retained_payload_are_refused(
    repository: SQLAlchemyRepository,
) -> None:
    """Reject a superseded poll even when a successor retains a component.

    Given: A valid poll followed by a failed positions read.
    When: The caller checks the old state and its replacement.
    Then: Neither old identity nor the retained positions prove a current snapshot.
    """
    identity = await _observe(repository)
    assert await _read(repository, identity) is not None
    failed = _attempt(6)
    failed.update(
        {"position_status": "error", "open_positions_json": None, "position_observed_at": None}
    )
    state_id = await repository.record_venue_account_snapshot(failed)
    assert await _pin(repository, identity) is None
    assert await _read(repository, replace(identity, state_id=state_id, sequence_id=6)) is None
    absent = _attempt(7)
    absent.update(
        {
            "position_status": "unsupported",
            "open_positions_json": None,
            "position_observed_at": None,
        }
    )
    state_id = await repository.record_venue_account_snapshot(absent)
    assert await _read(repository, replace(identity, state_id=state_id, sequence_id=7)) is None


@pytest.mark.parametrize("model", [VenueAccountState, VenueAccountObservation])
async def test_both_original_attempt_and_state_must_be_current(
    repository: SQLAlchemyRepository, model: type[VenueAccountState] | type[VenueAccountObservation]
) -> None:
    """Require the state even with a valid live credential.

    Given: A state or its original attempt was retired after the preflight.
    When: An otherwise valid identity requests a cut.
    Then: The historical evidence no longer qualifies.
    """
    identity = await _observe(repository)
    async with repository.session() as session:
        await session.execute(update(model).values(known_to=NOW + timedelta(seconds=5)))
        await session.commit()
    assert await _read(repository, identity) is None


async def test_duplicated_attempt_is_ambiguous(repository: SQLAlchemyRepository) -> None:
    """Refuse two polls using one producer identity.

    Given: Two immutable attempts with the same scope, session, sequence and clock.
    When: The caller names the second state exactly.
    Then: The competing attempt prevents the capture.
    """
    identity = await _observe(repository)
    second = await repository.record_venue_account_snapshot(_attempt())
    assert await _pin(repository, replace(identity, state_id=second)) is None


async def test_unclosed_reservation_prevents_a_cut(repository: SQLAlchemyRepository) -> None:
    """Give precedence to any live order that may still reach the venue.

    Given: A fresh account followed by a new reservation.
    When: The observer checks again before and after the close fact.
    Then: Only the recorded close restores eligibility.
    """
    identity = await _observe(repository)
    expected = await _read(repository, identity)
    assert expected is not None
    async with repository.live_wallet_writer(WALLET) as session:
        session.add(
            LiveWalletReservation(wallet_id=WALLET, client_id="a", intent={}, upper_eur="1")
        )
        await session.commit()
    assert await _read(repository, identity) is None
    assert await _pin(repository, identity) is None
    async with repository.live_wallet_writer(WALLET) as session:
        session.add(
            LiveWalletReservationFact(
                wallet_id=WALLET, client_id="a", fact="closed", recorded_at=NOW
            )
        )
        await session.commit()
    assert await _pin(repository, identity) == expected


async def test_same_public_method_id_cannot_hide_reclassification(
    repository: SQLAlchemyRepository,
) -> None:
    """Distinguish two identical classifications after an intervening change.

    Given: The first read finds margin replay before any evaluation exists.
    When: The operator switches away and back with the same timestamp.
    Then: The pinned binding differs even though the public method ID survives.
    """
    identity = await _observe(repository)
    first = await _read(repository, identity)
    assert first is not None
    for sequence, method in enumerate(("spot_execution_replay", "margin_ledger_replay"), 6):
        await repository.set_portfolio_reconciliation_method_config(
            WALLET, "kraken", "live", method, SESSION, sequence, NOW
        )
    second = await _pin(repository, identity)
    assert second is not None
    assert second.method_config_revision_id != first.method_config_revision_id
    assert replace(second, method_config_revision_id=first.method_config_revision_id) == first


async def test_all_sources_pointing_to_another_wallet_still_fail(
    repository: SQLAlchemyRepository,
) -> None:
    """Match immutable evidence against the wallet even when all source IDs agree.

    Given: Two wallets observed with the same producer sequence, payload and clocks.
    When: An inconsistent state points every source at the other wallet's observation.
    Then: Neither stage accepts the foreign evidence.
    """
    identity = await _observe(repository)
    other = _attempt()
    other["wallet_public_id"] = SESSION
    foreign_id = await repository.record_venue_account_snapshot(other)
    foreign = await repository.get_venue_account_state_version(foreign_id)
    state = await repository.get_venue_account_state_version(identity.state_id)
    assert state is not None and foreign is not None
    observation = foreign["current_attempt_observation_id"]
    state["current_attempt_observation_id"] = observation
    state["balance_payload_source_observation_id"] = observation
    state["position_payload_source_observation_id"] = observation
    async with repository.session() as session:
        await session.execute(
            update(VenueAccountState)
            .where(VenueAccountState.id == identity.state_id)
            .values(known_to=NOW)
        )
        successor = VenueAccountState(**state)
        session.add(successor)
        await session.flush()
        replaced = replace(identity, state_id=successor.id)
        await session.commit()
    assert await _read(repository, replaced) is None
    assert await _pin(repository, replaced) is None


async def test_method_reclassified_after_account_poll_cannot_authorize_older_state(
    repository: SQLAlchemyRepository,
) -> None:
    """Require the observed account snapshot to postdate the active method revision.

    Given: An account observation recorded at NOW under a prior method revision.
    When: The reconciliation method is changed away and back at a later timestamp.
    Then: Neither unpinned nor pinned binding accepts the pre-revision observation, and execution tip reads cleanly.
    """
    identity = await _observe(repository)
    later = NOW + timedelta(seconds=1)
    for sequence, method in enumerate(("spot_execution_replay", "margin_ledger_replay"), 6):
        await repository.set_portfolio_reconciliation_method_config(
            WALLET, "kraken", "live", method, SESSION, sequence, later
        )
    assert await _read(repository, identity, later) is None
    async with repository.live_wallet_writer(WALLET) as session:
        assert await load_margin_capture_binding(session, identity, later, pin=True) is None
        assert await margin_execution_tip(session, WALLET) == 0
