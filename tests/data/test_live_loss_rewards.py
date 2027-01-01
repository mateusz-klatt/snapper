"""Exercise the scope and valuation boundaries of the staking review allowance."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from uuid import uuid7

import pytest
from sqlalchemy.dialects import postgresql

from snapper.application.trade.live_loss_sampler import _note_rewards
from snapper.data.live_loss_rewards import _matches
from snapper.data.live_loss_rewards import _postings
from snapper.data.live_loss_store import LossPosition
from snapper.data.models import VenueLedgerEntry
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.live_loss import loss_anchor
from tests.helpers.live_loss import loss_funding
from tests.helpers.live_loss import loss_sample


def _position() -> LossPosition:
    """Prepare a group at the exact cap with gross credit and a separate fee."""
    wallet = str(uuid7())
    anchor = loss_anchor(loss_sample(wallet, age=3600))
    btc = loss_funding(wallet, "0.000003", asset="BTC", age=900)
    eth = loss_funding(wallet, "0.00035", asset="ETH", age=300)
    btc.entry_type = eth.entry_type = "staking"
    btc.fee = "0.000001"
    sample = loss_sample(wallet)
    sample.evidence = {
        "holdings": {"BTC": {"price_eur": "50000"}},
        "other_prices_eur": {"ETH": "1000"},
    }
    return LossPosition(
        anchor,
        sample,
        [btc, eth],
        Decimal(50),
        None,
        None,
        False,
        frozenset((btc.ledger_id, eth.ledger_id)),
    )


def test_aggregate_credit_at_cap_and_high_water() -> None:
    """Preserve the highest gross amount in both review and loss.

    Given two rewards worth exactly fifty cents before fees,
    When the earlier mark of one reward exceeds its current price,
    Then the later credit needs review even if the net amount still fits.
    """
    position = _position()
    now = datetime.now(UTC)
    assert position.funding_for_review(now) == []
    assert position.loss == Decimal("0.50")
    position.pending[0].detected_eur = "0.15000001"
    assert position.funding_for_review(now) == [position.pending[1]]
    assert position.loss == Decimal("0.50000001")


def test_staking_requires_fresh_initial_mark() -> None:
    """Require a current valuation of each reward even with a known earlier price.

    Given two proven credits and prior price evidence,
    When one price is stale, absent, invalid or from before detection,
    Then only the proven and freshly priced credit can qualify.
    """
    position = _position()
    now = datetime.now(UTC)
    sample = position.sample
    assert sample is not None
    assert not position.small_rewards(now + timedelta(minutes=2))
    assert not replace(position, disputed=True).small_rewards(now)
    assert not replace(position, sample=None).small_rewards(now)
    assert not replace(position, sample=loss_sample(sample.wallet_id, age=950)).small_rewards(now)
    position.pending[0].detected_eur = "0.15"
    for price, stale in (("50000", True), ("NaN", False), ("0", False)):
        sample.evidence = {
            "holdings": {"BTC": {"price_eur": price, "stale": stale}},
            "other_prices_eur": {"ETH": "1000"},
        }
        assert position.funding_for_review(now) == [position.pending[0]]
    sample.evidence = {"holdings": {}, "other_prices_eur": {"BTC": "50000"}}
    assert position.funding_for_review(now) == [position.pending[1]]


def test_staking_evidence_on_consecutive_samples() -> None:
    """Preserve an accepted credit with a known gross value through a missing mark.

    Given a valid sample accepting the group,
    When a second sample repeats the proof and a third lacks prices,
    Then the third keeps only the credit with a stored high water.
    """
    position = _position()
    first = position.sample
    assert first is not None and first.evidence is not None
    _note_rewards(replace(position, sample=None), first, first.timestamp)
    assert first.evidence["small_staking_rewards"] == sorted(position.rewards)
    next_sample = loss_sample(first.wallet_id)
    next_sample.evidence = {"holdings": {}, "other_prices_eur": {"BTC": "50000", "ETH": "1000"}}
    _note_rewards(position, next_sample, next_sample.timestamp)
    assert next_sample.evidence["small_staking_rewards"] == sorted(position.rewards)
    position.pending[0].detected_eur = "0.15"
    assert replace(position, disputed=True).small_rewards(first.timestamp) == position.rewards
    third = loss_sample(first.wallet_id)
    _note_rewards(position, third, third.timestamp)
    assert third.evidence is not None
    assert third.evidence["small_staking_rewards"] == [position.pending[0].ledger_id]
    position.pending[0].detected_eur = "0.51"
    fourth = loss_sample(first.wallet_id)
    _note_rewards(position, fourth, fourth.timestamp)
    assert fourth.evidence is not None and "small_staking_rewards" not in fourth.evidence


@pytest.mark.parametrize(
    ("native", "canonical"), [("XXBT", "BTC"), ("XETH", "ETH"), ("USDC", "USDC")]
)
def test_posting_identity(native: str, canonical: str) -> None:
    """Check all retained fields and reject malformed or ambiguous evidence.

    Given a Kraken asset and its canonical funding row,
    When the scope, reference, currency, time or amount differs,
    Then that posting cannot prove a reward.
    """
    row = loss_funding(str(uuid7()), "0.0001", asset=canonical)
    row.entry_type = "staking"
    scope = {
        "account_id": ACCOUNT_A,
        "credential_public_id": str(uuid7()),
        "credential_timestamp": row.timestamp.isoformat(),
    }
    entry = VenueLedgerEntry(
        refid="R",
        ledger_type="staking",
        subtype="",
        aclass="currency",
        asset=native,
        ledger_time_text=str(row.ledger_time.timestamp()),
        amount_text=row.amount,
        fee_text=row.fee,
    )
    assert _matches(row, entry, scope)
    assert not _matches(row, entry, None)
    assert not _matches(row, entry, {})
    for field, value in (
        ("ledger_time_text", "invalid"),
        ("ledger_time_text", "1"),
        ("refid", " "),
        ("asset", native + ".S"),
        ("ledger_type", "deposit"),
        ("subtype", "allocation"),
        ("amount_text", "0.2"),
        ("fee_text", "0.01"),
        ("aclass", "other"),
    ):
        original = getattr(entry, field)
        setattr(entry, field, value)
        assert not _matches(row, entry, scope)
        setattr(entry, field, original)


def test_native_postgres_projection() -> None:
    """Limit the admission read to matching postings and their receipt scope.

    Given a Postgres database with retained pages stored as text,
    When compiling the query for a single staking entry,
    Then it checks JSON before casting and restricts the joined receipt by wallet and ledger ID.
    """
    query = _postings(str(uuid7()), ["L1"], "postgresql")
    sql = str(query.compile(dialect=postgresql.dialect(), compile_kwargs={"literal_binds": True}))
    assert "pg_input_is_valid" in sql and "'jsonb'" in sql
    assert " AS JSONB" in sql and "'scope'" in sql
    assert "kraken_native_cursor_v1" in sql and "IN ('L1')" in sql
    assert (
        "venue_ledger_window_observations.wallet_public_id = venue_ledger_entries.wallet_public_id"
        in sql
    )
