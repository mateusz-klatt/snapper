"""Check witnessed Kraken ledger totals against native Spot opening balances."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from uuid import uuid7

import pytest

from snapper.application.portfolio.margin_cash_anchor_consistency import (
    check_margin_cash_opening_ledger_balances,
)
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.core.json_types import JsonObject
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord
from snapper.infrastructure.exchanges.kraken_ledger import KrakenTradeBalance

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_WALLET = str(uuid7())
_RECEIPT = str(uuid7())
_SCOPE = NativeLedgerScope("AA99SNAPTEST1234", str(uuid7()), _EPOCH.isoformat())
_CAPTURE = MarginCutCapture(
    wallet_public_id=_WALLET,
    scope=_SCOPE,
    watermark_before=0,
    watermark_after=0,
    started_at=_EPOCH + timedelta(seconds=90),
    completed_at=_EPOCH + timedelta(seconds=95),
    balances_json='{"ZEUR":{"balance":"10.0000","hold_trade":"0"}}',
    trade_balance=KrakenTradeBalance("10.0000", "10.0000", "0", "0", "0", "0", None, "0"),
    position_ids=(),
    order_ids=(),
)
_HISTORY = NativeWindowProof(
    certified=True,
    reason=None,
    wallet_public_id=_WALLET,
    exchange="kraken",
    mode="live",
    scope=_SCOPE,
    wire_start_second=8,
    logical_start_second=9,
    wire_end_second=100,
    terminal_observation_id=_RECEIPT,
    chain_terminal_ids=(_RECEIPT,),
    witness_since=_EPOCH + timedelta(seconds=10, microseconds=123_456),
)
_POSTING = VenueLedgerEntryRecord(
    wallet_public_id=_WALLET,
    exchange="kraken",
    mode="live",
    venue_ledger_id="posting",
    refid="trade",
    ledger_time_text="20.0000000000",
    ledger_type="trade",
    subtype="tradespot",
    aclass="currency",
    asset="ZEUR",
    amount_text="1.0000",
    fee_text="0.0000",
    balance_text="10.0000",
    observed_at=_EPOCH + timedelta(seconds=161),
    observation_id=_RECEIPT,
)


def test_empty_and_prewitness_ledgers_leave_opening_totals_to_snapshot_checks() -> None:
    """Use only the witnessed interval and ignore logical overfetch.

    Given: A verified history with an older margin posting just before the witness.
    When: The ledger cross-check considers the opening and its dated observation.
    Then: The exact pre-witness posting and lower overfetch cannot affect the total.
    """
    previous = replace(
        _POSTING,
        ledger_time_text="10.1234559999999999999",
        ledger_type="margin",
        subtype="",
        balance_text="99.00",
    )
    outside = replace(_POSTING, asset="XXRP", ledger_time_text="8.5", balance_text="1.0000")
    for proof in (_HISTORY, replace(_HISTORY, postings=(previous,), overfetch_postings=(outside,))):
        assert check_margin_cash_opening_ledger_balances(_CAPTURE, proof) is None


def test_latest_raw_asset_balance_uses_exact_time_and_preserves_input_order() -> None:
    """Select the last witnessed posting by exact time, irrespective of posting order.

    Given: A later verified EUR posting and two conflicting earlier rows for that raw asset.
    When: The latest row precedes the older rows in the supplied proof.
    Then: Its exact timestamp wins, and the proof's posting order remains unchanged.
    """
    last = replace(_POSTING, ledger_time_text="20.000000000000000000000001", balance_text="10.0")
    earlier_a = replace(_POSTING, venue_ledger_id="earlier-a", balance_text="9.00")
    earlier_b = replace(_POSTING, venue_ledger_id="earlier-b", balance_text="11.00")
    rows = (last, earlier_a, earlier_b)
    proof = replace(_HISTORY, postings=rows)
    assert check_margin_cash_opening_ledger_balances(_CAPTURE, proof) is None
    assert proof.postings is rows


def test_witness_boundary_and_balance_comparisons_are_exact() -> None:
    """Include a posting exactly at the witness with no rounding allowance.

    Given: A supported raw asset posting whose time exactly equals the witness clock.
    When: The ledger balance differs from BalanceEx by a small decimal fraction.
    Then: The exact discrepancy prevents the opening.
    """
    posting = replace(
        _POSTING, ledger_time_text="10.123456000", balance_text="10.000000000000000001"
    )
    proof = replace(_HISTORY, postings=(posting,))
    assert (
        check_margin_cash_opening_ledger_balances(_CAPTURE, proof)
        == "cash_opening_ledger_balance_mismatch"
    )


@pytest.mark.parametrize(
    ("last_balance", "reason"), [("10.0", None), ("9.9999", "cash_opening_ledger_balance_conflict")]
)
def test_same_instant_totals_agree_or_fail_closed(last_balance: str, reason: str | None) -> None:
    """Treat tied timestamps as ambiguous unless their exact balances agree.

    Given: Two ordinary Spot postings for the same raw asset and same instant.
    When: Their balances are compared without selecting an arbitrary tie winner.
    Then: Equivalent decimal spellings agree and conflicting amounts are refused.
    """
    tied = replace(
        _POSTING, venue_ledger_id="tie", ledger_time_text="20", balance_text=last_balance
    )
    assert (
        check_margin_cash_opening_ledger_balances(
            _CAPTURE, replace(_HISTORY, postings=(_POSTING, tied))
        )
        == reason
    )


@pytest.mark.parametrize(
    "last",
    [
        replace(_POSTING, ledger_type="margin", subtype=""),
        replace(_POSTING, ledger_type="unknown", subtype=""),
        replace(_POSTING, subtype="other"),
        replace(_POSTING, aclass="tokenized_asset"),
        replace(_POSTING, ledger_type="staking", subtype="stakingfromspot"),
        replace(_POSTING, ledger_type="staking", subtype="", amount_text="-1.0000"),
    ],
)
def test_later_unsupported_posting_cannot_reuse_an_earlier_comparable_balance(
    last: VenueLedgerEntryRecord,
) -> None:
    """Do not reach back to a known balance past a more recent unsupported posting.

    Given: An earlier verified trade and a later same-asset noncomparable movement.
    When: The final witnessed evidence for the raw asset is evaluated.
    Then: The unsupported last movement prevents the use of the earlier balance.
    """
    later = replace(last, venue_ledger_id="latest", ledger_time_text="20.00000000001")
    for posting in (later, replace(later, ledger_time_text=_POSTING.ledger_time_text)):
        proof = replace(_HISTORY, postings=(_POSTING, posting))
        assert (
            check_margin_cash_opening_ledger_balances(_CAPTURE, proof)
            == "cash_opening_ledger_posting_unsupported"
        )


@pytest.mark.parametrize(
    ("stamp", "before", "after", "reason"),
    [
        ("21", "9.0000", "10.0000", None),
        ("21", "10.0000", "11.0000", "cash_opening_ledger_balance_mismatch"),
        ("20", "9.0000", "10.0000", "cash_opening_ledger_balance_conflict"),
    ],
)
def test_final_staking_reward_names_the_opening_balance(
    stamp: str, before: str, after: str, reason: str | None
) -> None:
    """Compare a final staking reward with BalanceEx like a final trade.

    Given: A trade at second 20 and a reward of 1 EUR in the same second or after it.
    When: BalanceEx shows 10 EUR, the balance after the reward or the one before it.
    Then: Only the balance after a later reward agrees, and a tie with two balances is refused.
    """
    trade = replace(_POSTING, balance_text=before)
    reward = replace(
        _POSTING,
        venue_ledger_id="reward",
        ledger_time_text=stamp,
        ledger_type="staking",
        subtype="",
        balance_text=after,
    )
    proof = replace(_HISTORY, postings=(trade, reward))
    assert check_margin_cash_opening_ledger_balances(_CAPTURE, proof) == reason


def test_zero_can_be_omitted_but_an_alias_cannot_satisfy_a_nonzero_raw_asset() -> None:
    """Compare distinct native asset keys without display-name normalization.

    Given: BalanceEx has the display alias EUR and the ledger reports raw ZEUR.
    When: Its final balance is zero or nonzero under the exact raw asset code.
    Then: Only zero can be omitted from BalanceEx.
    """
    capture = replace(_CAPTURE, balances_json='{"EUR":{"balance":"10.0000"}}')
    zero = replace(_POSTING, balance_text="0.0000")
    assert (
        check_margin_cash_opening_ledger_balances(capture, replace(_HISTORY, postings=(zero,)))
        is None
    )
    assert (
        check_margin_cash_opening_ledger_balances(capture, replace(_HISTORY, postings=(_POSTING,)))
        == "cash_opening_ledger_asset_missing"
    )


@pytest.mark.parametrize(
    "history",
    [
        replace(_HISTORY, certified=False, reason="witness_history_gap"),
        replace(_HISTORY, scope=replace(_SCOPE, credential_public_id=str(uuid7()))),
        replace(_HISTORY, mode="paper"),
        replace(_HISTORY, witness_since=None),
        replace(_HISTORY, witness_since=_EPOCH.replace(tzinfo=None)),
        replace(_HISTORY, witness_since=_EPOCH + timedelta(seconds=91)),
        replace(_HISTORY, logical_start_second=11),
        replace(_HISTORY, wire_end_second=94),
        replace(_HISTORY, chain_terminal_ids=(str(uuid7()),)),
        replace(_HISTORY, postings=(replace(_POSTING, wallet_public_id=str(uuid7())),)),
    ],
)
def test_opening_requires_verified_dated_coverage_of_the_same_account(
    history: NativeWindowProof,
) -> None:
    """Refuse evidence that is unrelated, unsigned by the proof, or incomplete.

    Given: One invalid scope, clock, terminal link, or coverage fact.
    When: That proof is used to validate an opening.
    Then: It cannot support the opening comparison.
    """
    assert (
        check_margin_cash_opening_ledger_balances(_CAPTURE, history)
        == "cash_opening_ledger_scope_unproven"
    )


@pytest.mark.parametrize(
    ("row", "reason"),
    [
        (replace(_POSTING, ledger_time_text="20e0"), "cash_opening_ledger_posting_invalid"),
        (
            replace(_POSTING, ledger_time_text="100.00000000001"),
            "cash_opening_ledger_posting_invalid",
        ),
        (replace(_POSTING, asset=" ZEUR"), "cash_opening_ledger_posting_invalid"),
        (replace(_POSTING, balance_text="NaN"), "cash_opening_ledger_balance_invalid"),
    ],
)
def test_malformed_witnessed_posting_cannot_be_ignored(
    row: VenueLedgerEntryRecord, reason: str
) -> None:
    """Validate the exact stored time, raw asset identity, and decimal balance text.

    Given: A row with malformed native evidence or time outside the covered interval.
    When: It is encountered in the verified posting collection.
    Then: The helper returns a bounded refusal for the invalid row.
    """
    assert (
        check_margin_cash_opening_ledger_balances(_CAPTURE, replace(_HISTORY, postings=(row,)))
        == reason
    )


@pytest.mark.parametrize(
    "balances",
    ['{"ZEUR":{"balance":10}}', '{"ZEUR":null}', '{"ZEUR":{}}', "[]", "{"],
)
def test_malformed_raw_balance_cannot_satisfy_a_known_final_total(balances: str) -> None:
    """Require exact native decimal text for a comparable raw BalanceEx row.

    Given: A valid witnessed posting and invalid BalanceEx evidence for its asset.
    When: The opening attempts to reuse that ledger balance.
    Then: No comparable opening is returned.
    """
    capture = replace(_CAPTURE, balances_json=balances)
    assert (
        check_margin_cash_opening_ledger_balances(capture, replace(_HISTORY, postings=(_POSTING,)))
        == "cash_opening_ledger_balance_invalid"
    )


_PUBLIC_ASSETS: JsonObject = {
    "ZEUR": {"aclass": "currency", "altname": "EUR", "decimals": 4, "status": "enabled"},
    "ZUSD": {"aclass": "currency", "altname": "USD", "decimals": 4, "status": "enabled"},
    "TSLAx": {
        "aclass": "tokenized_asset",
        "altname": "TSLAx",
        "decimals": 10,
        "status": "enabled",
    },
}


def test_futures_results_do_not_displace_spot_opening_ledger_balances() -> None:
    """Exclude futures-wallet results before, after, and tied with Spot postings.

    Given: Witnessed futures-wallet postings in ZUSD carrying the futures-wallet balance
        before, at the exact same instant as, and after a Spot ZUSD trade.
    When: Opening ledger agreement is checked against Spot BalanceEx with and without Spot rows.
    Then: Futures-only ledgers pass, Spot ZUSD totals still govern agreement, and transfers refuse.
    """
    capture = replace(
        _CAPTURE,
        balances_json=(
            '{"XOLD":{"balance":"0.0000000000","hold_trade":"0.0000000000"},'
            '"ZEUR":{"balance":"10.0000","hold_trade":"0"},'
            '"ZUSD":{"balance":"5.0000","hold_trade":"0"}}'
        ),
    )
    spot_usd = replace(
        _POSTING,
        venue_ledger_id="spot-usd",
        asset="ZUSD",
        ledger_time_text="20.0000000000",
        balance_text="5.0000",
    )
    futures_before = replace(
        spot_usd,
        venue_ledger_id="fut-before",
        ledger_time_text="15.0000000000",
        ledger_type="derivativesflexconversion",
        subtype="",
        balance_text="42.1500",
    )
    futures_tied = replace(
        futures_before,
        venue_ledger_id="fut-tied",
        ledger_time_text="20.0000000000",
        ledger_type="derivativesfuturestrade",
        balance_text="41.9000",
    )
    futures_after = replace(
        futures_before,
        venue_ledger_id="fut-after",
        ledger_time_text="25.0000000000",
        ledger_type="derivativesfundingratechange",
        balance_text="41.8800",
    )
    futures_only = replace(_HISTORY, postings=(futures_before, futures_tied, futures_after))
    assert (
        check_margin_cash_opening_ledger_balances(
            capture, futures_only, native_assets=_PUBLIC_ASSETS
        )
        is None
    )
    combined = replace(_HISTORY, postings=(futures_before, spot_usd, futures_tied, futures_after))
    assert (
        check_margin_cash_opening_ledger_balances(capture, combined, native_assets=_PUBLIC_ASSETS)
        is None
    )
    mismatch_capture = replace(
        _CAPTURE,
        balances_json='{"ZEUR":{"balance":"10.0000","hold_trade":"0"},"ZUSD":{"balance":"4.9999","hold_trade":"0"}}',
    )
    assert (
        check_margin_cash_opening_ledger_balances(
            mismatch_capture, combined, native_assets=_PUBLIC_ASSETS
        )
        == "cash_opening_ledger_balance_mismatch"
    )
    for bad_row in (
        replace(
            futures_after,
            venue_ledger_id="derivativescrossexchangetransfer",
            ledger_type="derivativescrossexchangetransfer",
        ),
        replace(futures_after, venue_ledger_id="transfer", ledger_type="transfer"),
        replace(
            futures_after,
            venue_ledger_id="bad-sub",
            ledger_type="derivativesfuturestrade",
            subtype="spotfromfutures",
        ),
        replace(
            futures_after,
            venue_ledger_id="bad-class",
            ledger_type="derivativesfuturestrade",
            aclass="tokenized_asset",
        ),
    ):
        assert (
            check_margin_cash_opening_ledger_balances(
                capture,
                replace(_HISTORY, postings=(spot_usd, bad_row)),
                native_assets=_PUBLIC_ASSETS,
            )
            == "cash_opening_ledger_posting_unsupported"
        )


@pytest.mark.parametrize(
    ("asset", "balance_text", "reason"),
    [
        ("XOLD", "0.0000000000", "unknown_asset"),
        ("TSLAx", "0.0000000000", "unsupported_asset_class"),
    ],
)
def test_witnessed_spot_posting_in_unlisted_or_noncurrency_asset_is_refused(
    asset: str, balance_text: str, reason: str
) -> None:
    """Refuse witnessed Spot postings in unlisted or non-currency assets even at zero balance.

    Given: A witnessed Spot trade posting ending at zero in an unlisted or tokenized asset.
    When: Opening ledger agreement is checked against Kraken's public asset catalog.
    Then: The opening is refused with the catalog's exact asset classification reason.

    Args:
        asset: Raw asset code on the witnessed Spot posting.
        balance_text: Final balance reported by that posting.
        reason: Expected refusal reason from the public asset list check.
    """
    capture = replace(
        _CAPTURE,
        balances_json=(
            '{"XOLD":{"balance":"0.0000000000","hold_trade":"0.0000000000"},'
            '"ZEUR":{"balance":"10.0000","hold_trade":"0"}}'
        ),
    )
    unlisted_posting = replace(
        _POSTING, venue_ledger_id=f"spot-{asset}", asset=asset, balance_text=balance_text
    )
    assert (
        check_margin_cash_opening_ledger_balances(
            capture,
            replace(_HISTORY, postings=(_POSTING, unlisted_posting)),
            native_assets=_PUBLIC_ASSETS,
        )
        == reason
    )
