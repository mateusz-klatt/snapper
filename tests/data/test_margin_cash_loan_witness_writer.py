"""Verify the Kraken Spot loan witness repository writer with SQLite evidence."""

import json
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from uuid import UUID
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.data.margin_cash_loan_baseline import MarginCashLoanWitness
from snapper.data.margin_cash_loan_baseline import PortfolioMarginCashLoanBaseline
from snapper.data.margin_cash_loan_baseline import kraken_spot_loan_account_hash
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioReconciliationMethodConfig
from snapper.data.models import VenueLedgerWindowObservation
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository

_WALLET = str(uuid7())
_CREDENTIAL = str(uuid7())
_SESSION = str(uuid7())
_ACCOUNT = "AA01 1111 2222 3333"
_NOW = datetime(2026, 12, 29, 13, tzinfo=UTC)
_CREDENTIAL_AT = _NOW - timedelta(days=1)
_REVISION = (_CREDENTIAL, _CREDENTIAL_AT)


def _credential_at(timestamp: datetime, *, known_to: datetime) -> WalletCredential:
    """Create one version of the same credential, using no real key material."""
    return WalletCredential(
        public_id=_CREDENTIAL,
        wallet_public_id=_WALLET,
        exchange="kraken",
        credential_type="api_key_secret",
        encrypted_payload="synthetic-witness-fixture",
        session_id=str(uuid7()),
        sequence_id=1,
        timestamp=timestamp,
        known_to=known_to,
    )


@pytest.fixture
async def repository(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Create only the wallet, expected credential and current reconciliation method."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'loan-witness-writer.db'}")
    try:
        await repo.create_all()
        async with repo.session() as session:
            session.add_all(
                [
                    Wallet(
                        public_id=_WALLET,
                        label="synthetic-kraken-loan-witness",
                        is_paper=False,
                        session_id=_SESSION,
                        sequence_id=1,
                        timestamp=_CREDENTIAL_AT,
                        known_to=KNOWN_TO_MAX,
                    ),
                    _credential_at(_CREDENTIAL_AT, known_to=KNOWN_TO_MAX),
                    PortfolioReconciliationMethodConfig(
                        wallet_public_id=_WALLET,
                        exchange="kraken",
                        mode="live",
                        method="margin_ledger_replay",
                        session_id=_SESSION,
                        sequence_id=1,
                        timestamp=_CREDENTIAL_AT,
                        known_to=KNOWN_TO_MAX,
                    ),
                ]
            )
            await session.commit()
        yield repo
    finally:
        await repo.engine.dispose()


async def _seed_completed_receipt(
    repository: SQLAlchemyRepository, completed_at: datetime, *, retain_page: bool = True
) -> None:
    """Retain a successful terminal cursor page with exact credential scope."""
    requested_at = completed_at - timedelta(seconds=1)
    window_end = int(requested_at.timestamp()) - 60
    window_start = window_end - 59
    evidence = {
        "format": "kraken_native_cursor_v1",
        "scope": {
            "account_id": _ACCOUNT,
            "credential_public_id": _CREDENTIAL,
            "credential_timestamp": _CREDENTIAL_AT.isoformat(),
        },
        "logical_start_second": window_start + 1,
        "resume_token": None,
        "next_token": None,
        "seen_tokens": [],
        "pages": (
            [
                {
                    "requested_cursor": None,
                    "next_cursor": None,
                    "requested_at": requested_at.isoformat(),
                    "completed_at": completed_at.isoformat(),
                    "entries": [],
                }
            ]
            if retain_page
            else []
        ),
    }
    async with repository.session() as session:
        session.add(
            VenueLedgerWindowObservation(
                observation_id=str(uuid7()),
                wallet_public_id=_WALLET,
                exchange="kraken",
                mode="live",
                window_start=window_start,
                window_end=window_end,
                first_offset=0,
                next_offset=0,
                received_count=0,
                started_at=requested_at,
                completed_at=completed_at,
                pages_json=json.dumps(evidence),
            )
        )
        await session.commit()


def _witnesses(account: str = _ACCOUNT) -> tuple[MarginCashLoanWitness, MarginCashLoanWitness]:
    """Provide two affirmative fresh observations scoped to the requested digest."""
    first = MarginCashLoanWitness(
        witness_name="Witness One",
        witness_ref="private/evidence-one",
        account_hash=kraken_spot_loan_account_hash(account),
        observed_at=_NOW - timedelta(seconds=20),
        flexline_loans_absent=True,
        onchain_loans_absent=True,
        snapshot_digest="a" * 64,
    )
    return first, replace(
        first,
        witness_name="Witness Two",
        witness_ref="private/evidence-two",
        observed_at=_NOW - timedelta(seconds=10),
        snapshot_digest="b" * 64,
    )


async def _persisted_ids(repository: SQLAlchemyRepository) -> list[str]:
    """Read the actual stored identities from a new transaction."""
    async with repository.session() as session:
        return list(await session.scalars(select(PortfolioMarginCashLoanBaseline.public_id)))


async def test_exact_witness_replay_keeps_one_immutable_record(
    repository: SQLAlchemyRepository,
) -> None:
    """Return one UUID for the same pair across reordered replies and later attempts."""
    await _seed_completed_receipt(repository, _NOW - timedelta(seconds=2))
    first, second = _witnesses()
    initial = await repository.record_kraken_spot_loan_witnesses(
        _WALLET, _REVISION, (first, second), now=_NOW
    )
    assert str(UUID(initial)) == initial
    replayed = await repository.record_kraken_spot_loan_witnesses(
        _WALLET, _REVISION, (second, first), now=_NOW + timedelta(seconds=1)
    )
    assert replayed == initial
    with pytest.raises(ValueError, match="different evidence"):
        await repository.record_kraken_spot_loan_witnesses(
            _WALLET, _REVISION, (first, replace(second, snapshot_digest="c" * 64)), now=_NOW
        )
    assert await _persisted_ids(repository) == [initial]


async def test_witnesses_for_another_account_digest_write_nothing(
    repository: SQLAlchemyRepository,
) -> None:
    """Reject two mutually consistent witness digests for a different native account."""
    await _seed_completed_receipt(repository, _NOW - timedelta(seconds=2))
    with pytest.raises(ValueError, match="different account"):
        await repository.record_kraken_spot_loan_witnesses(
            _WALLET, _REVISION, _witnesses("AA01 1111 2222 4444"), now=_NOW
        )
    assert await _persisted_ids(repository) == []


async def test_read_only_witness_inspection_returns_digest_and_receipt_time(
    repository: SQLAlchemyRepository,
) -> None:
    """Use a native account receipt without storing any witness or returning the account ID.

    Given: The configured wallet has one complete receipt for its current Kraken credential.
    When: The operator inspects that credential's reconciliation scope.
    Then: The receipt time and normalized account digest are returned without any write.
    """
    receipt_at = _NOW - timedelta(seconds=2)
    await _seed_completed_receipt(repository, receipt_at)

    assert await repository.inspect_kraken_spot_loan_scope(_WALLET, _REVISION, now=_NOW) == (
        kraken_spot_loan_account_hash(_ACCOUNT),
        receipt_at,
    )
    assert await _persisted_ids(repository) == []


async def test_a_credential_rotation_invalidates_the_prior_native_receipt(
    repository: SQLAlchemyRepository,
) -> None:
    """Reject the old credential and refuse a replacement with only its predecessor's receipt."""
    await _seed_completed_receipt(repository, _NOW - timedelta(seconds=2))
    rotated_at = _NOW - timedelta(seconds=1)
    async with repository.session() as session:
        credential = (
            await session.scalars(
                select(WalletCredential).where(WalletCredential.public_id == _CREDENTIAL)
            )
        ).one()
        credential.known_to = rotated_at
        await session.flush()
        session.add(_credential_at(rotated_at, known_to=KNOWN_TO_MAX))
        await session.commit()
    with pytest.raises(RuntimeError, match="credential has changed"):
        await repository.record_kraken_spot_loan_witnesses(
            _WALLET, _REVISION, _witnesses(), now=_NOW
        )
    with pytest.raises(RuntimeError, match="observer has not used"):
        await repository.record_kraken_spot_loan_witnesses(
            _WALLET, (_CREDENTIAL, rotated_at), _witnesses(), now=_NOW
        )
    assert await _persisted_ids(repository) == []


async def test_stale_native_receipt_cannot_bind_fresh_witnesses(
    repository: SQLAlchemyRepository,
) -> None:
    """Reject a once-complete native receipt whose account scope is now stale."""
    await _seed_completed_receipt(repository, _NOW - timedelta(minutes=16))
    with pytest.raises(RuntimeError, match="No recent complete native Kraken ledger receipt"):
        await repository.record_kraken_spot_loan_witnesses(
            _WALLET, _REVISION, _witnesses(), now=_NOW
        )
    assert await _persisted_ids(repository) == []


async def test_terminal_marker_without_a_retained_page_writes_nothing(
    repository: SQLAlchemyRepository,
) -> None:
    """Require a retained native page as well as a terminal marker."""
    await _seed_completed_receipt(repository, _NOW - timedelta(seconds=2), retain_page=False)
    with pytest.raises(ValueError, match="no retained page"):
        await repository.record_kraken_spot_loan_witnesses(
            _WALLET, _REVISION, _witnesses(), now=_NOW
        )
    assert await _persisted_ids(repository) == []
