"""Cash-only permission attestation and private balance proof for one-shot entry."""

from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from sqlalchemy import select

from snapper.application.oneshot_roundtrip.cash_attestation import CASH_ATTESTATION_KEY_PREFIX
from snapper.application.oneshot_roundtrip.cash_attestation import CashAttestationRefusedError
from snapper.application.oneshot_roundtrip.cash_attestation import attest_cash_credential
from snapper.application.oneshot_roundtrip.cash_attestation import cash_attested_at
from snapper.application.oneshot_roundtrip.constants import BUY_CASH_BUFFER_RATE
from snapper.application.oneshot_roundtrip.constants import BUY_FEE_RATE
from snapper.application.oneshot_roundtrip.evidence import _flat_funded_balances
from snapper.application.oneshot_roundtrip.evidence import positive_cash_proof
from snapper.application.oneshot_roundtrip.evidence import required_buy_quote
from snapper.application.oneshot_roundtrip.venue import OneShotVenue
from snapper.application.oneshot_roundtrip.venue import refresh_venue_evidence
from snapper.application.oneshot_roundtrip.workflow import admit_oneshot
from snapper.application.oneshot_roundtrip.workflow import advance_oneshot
from snapper.config.credentials import CredentialVersion
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import PortfolioSpotReconciliationAnchor
from snapper.data.models import Setting
from snapper.data.models import TradeProjectionCheckpoint
from snapper.data.models import VenueAccountState
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import read_loaded_credential_witness
from snapper.data.repository import write_loaded_credential_witness
from tests.application.oneshot_roundtrip.support import EXCHANGE
from tests.application.oneshot_roundtrip.support import INSTRUMENT
from tests.application.oneshot_roundtrip.support import NOW
from tests.application.oneshot_roundtrip.support import QUANTITY
from tests.application.oneshot_roundtrip.support import WALLET
from tests.application.oneshot_roundtrip.support import Poll
from tests.application.oneshot_roundtrip.support import admission
from tests.application.oneshot_roundtrip.support import journal
from tests.application.oneshot_roundtrip.support import request


async def test_fresh_wallet_claim_requires_explicit_attestation(repo: SQLAlchemyRepository) -> None:
    """An untouched wallet starts from private account balances after attestation.

    Given: A funded flat Kraken account with no open checkpoint or attestation.
    When: The strategy polls before and after the operator attests the loaded revision.
    Then: The later poll claims the buy and records a flat checkpoint.
    """
    async with repo.session() as session:
        anchor = await session.scalar(select(PortfolioSpotReconciliationAnchor))
        checkpoint = await session.scalar(select(TradeProjectionCheckpoint))
        attestation = await session.scalar(
            select(Setting).where(Setting.key == f"{CASH_ATTESTATION_KEY_PREFIX}{WALLET}")
        )
        revision = await read_loaded_credential_witness(session, WALLET, EXCHANGE)
        assert anchor is not None and checkpoint is not None and attestation is not None
        assert revision is not None
        anchor.known_to = NOW
        checkpoint.known_to = NOW
        attestation.known_to = NOW
        await session.commit()

    assert (await advance_oneshot(repo, request())).envelope is None
    assert await journal(repo) is None
    await attest_cash_credential(repo, WALLET, revision, NOW)
    assert (await advance_oneshot(repo, request())).envelope is not None
    async with repo.session() as session:
        flat = await session.scalar(
            select(TradeProjectionCheckpoint).where(
                TradeProjectionCheckpoint.known_to == KNOWN_TO_MAX
            )
        )
    assert flat is not None and flat.position_qty == 0


async def test_attestation_is_exact_and_idempotent(
    repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A rotated timestamp or credential ID needs a distinct attestation.

    Given: A loaded and attested credential with a current private balance observation.
    When: The operator repeats the attestation and the executor later loads a new revision.
    Then: Repeating preserves the old attestation time, and the new revision needs its own
        matching attestation followed by a fresh balance observation before entry.
    """
    async with repo.session() as session:
        original = await read_loaded_credential_witness(session, WALLET, EXCHANGE)
    assert original is not None
    rotated_at = NOW + timedelta(seconds=1)
    monkeypatch.setattr(
        "snapper.application.oneshot_roundtrip.workflow.utc_now", lambda: rotated_at
    )
    await attest_cash_credential(repo, WALLET, original, rotated_at)
    with pytest.raises(CashAttestationRefusedError, match="not loaded"):
        await attest_cash_credential(repo, WALLET, (str(uuid7()), NOW), rotated_at)
    async with repo.session() as session:
        assert await cash_attested_at(session, WALLET, original) == NOW
        assert not await positive_cash_proof(
            session, replace(request(), exchange="walutomat"), original
        )
    await write_loaded_credential_witness(repo, WALLET, EXCHANGE, original[0], rotated_at)
    later = request(Poll(now=rotated_at))
    assert (await advance_oneshot(repo, later)).envelope is None
    with pytest.raises(CashAttestationRefusedError, match="not loaded"):
        await attest_cash_credential(repo, WALLET, original, rotated_at)
    new_revision = (original[0], rotated_at)
    await attest_cash_credential(repo, WALLET, new_revision, rotated_at)
    async with repo.session() as session:
        assert await cash_attested_at(session, WALLET, original) is None
        assert await cash_attested_at(session, WALLET, new_revision) == rotated_at
    assert (await advance_oneshot(repo, later)).envelope is None
    async with repo.session() as session:
        account = await session.scalar(select(VenueAccountState))
        assert account is not None
        account.balance_observed_at = rotated_at
        account.position_observed_at = rotated_at
        await session.commit()
    assert (await advance_oneshot(repo, later)).envelope is None
    revision = CredentialVersion(original[0], WALLET, EXCHANGE, "api_key_secret", rotated_at)
    client = MagicMock(spec=OneShotVenue)
    client.has_oneshot_open_orders = AsyncMock(return_value=False)
    await refresh_venue_evidence(repo, client, revision, rotated_at)
    assert (await advance_oneshot(repo, later)).envelope is not None


async def test_buy_admission_rechecks_private_balances(repo: SQLAlchemyRepository) -> None:
    """A claim cannot become a command after the private funding proof changes.

    Given: A committed buy claim and a current private account observation.
    When: Available quote funds disappear before trader admission.
    Then: Admission records a cash-proof incident and inserts zero commands.
    """
    claimed = await advance_oneshot(repo, request())
    assert claimed.envelope is not None
    async with repo.session() as session:
        account = await session.scalar(select(VenueAccountState))
        assert account is not None
        account.balances_json = '[{"currency":"EUR","total":1,"free":0,"used":1}]'
        await session.commit()
    result = await admit_oneshot(repo, admission(claimed.envelope.public_id))
    assert result.handled and result.command_public_id is None
    row = await journal(repo)
    assert row is not None and row.incident_reason == "cash-proof"


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ('[{"currency":"EUR","free":2.5},{"currency":"BTC","total":0}]', True),
        (
            '[{"currency":"EUR","free":2.5},{"currency":"BTC","total":0,"total_decimal":"1e-12"}]',
            False,
        ),
        ('[{"currency":"EUR","free":0}]', False),
        ('[{"currency":"EUR","free":NaN}]', False),
        ('[{"currency":"EUR","free":1},{"currency":"EUR","free":2}]', False),
        ('[{"currency":"BTC","total":0}]', False),
        ('[{"currency":"EUR"}]', False),
    ],
)
def test_native_balance_requires_flat_base_and_positive_free_quote(
    payload: str, expected: bool
) -> None:
    """Validate base and free quote using the exact native value when available.

    Given: A private balance payload with a representative base and quote balance.
    When: The cash proof checks those balances.
    Then: Only an unambiguous flat base and positive free quote balance allow entry.
    """
    assert _flat_funded_balances(payload, INSTRUMENT) is expected


def test_required_buy_quote_rejects_invalid_inputs_and_adds_fee_buffer() -> None:
    """Require notional plus fee and safety buffer and fail closed on invalid operands.

    Given: Invalid quantities or prices alongside a valid buy quantity and price.
    When: Calculating the required quote cash.
    Then: Invalid operands return None and valid operands include fee and buffer.
    """
    assert required_buy_quote(Decimal("0"), 80_000.0) is None
    assert required_buy_quote(Decimal("NaN"), 80_000.0) is None
    assert required_buy_quote(QUANTITY, None) is None
    assert required_buy_quote(QUANTITY, 0.0) is None
    assert required_buy_quote(QUANTITY, float("nan")) is None
    expected = (QUANTITY * Decimal("80000.0")) * (Decimal(1) + BUY_FEE_RATE + BUY_CASH_BUFFER_RATE)
    assert required_buy_quote(QUANTITY, 80_000.0) == expected


@pytest.mark.parametrize(
    ("free_eur", "price", "should_claim"),
    [
        ("4.80", 80_000.0, False),
        ("4.8192", 80_000.0, False),
        ("4.8672", 80_000.0, True),
        ("10.0", 80_000.0, True),
    ],
)
async def test_claim_gates_free_quote_against_notional_fee_and_buffer(
    repo: SQLAlchemyRepository, free_eur: str, price: float, should_claim: bool
) -> None:
    """Refuse before the claim unless free quote covers notional, fee, and buffer.

    Given: An attested cash account with varying free EUR balance for 0.00006 BTC.
    When: The strategy polls at price 80,000 EUR.
    Then: Insufficient free cash refuses before claiming; sufficient cash proceeds.
    """
    async with repo.session() as session:
        account = await session.scalar(select(VenueAccountState))
        revision = await read_loaded_credential_witness(session, WALLET, EXCHANGE)
        assert account is not None and revision is not None
        account.balances_json = f'[{{"currency":"EUR","total":{free_eur},"free":{free_eur},"free_decimal":"{free_eur}","used":0}}]'
        await session.commit()
        assert await positive_cash_proof(session, request(Poll(price=None)), revision) is False
        assert (
            await positive_cash_proof(session, request(Poll(price=price)), revision) is should_claim
        )
    result = await advance_oneshot(repo, request(Poll(price=price)))
    if should_claim:
        assert result.envelope is not None
        assert await journal(repo) is not None
    else:
        assert result.envelope is None
        assert await journal(repo) is None
