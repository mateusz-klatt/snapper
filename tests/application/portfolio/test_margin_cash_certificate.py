"""Verify the Kraken cash certificate boundary with independently specified ledger legs."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import localcontext

import pytest

from snapper.application.portfolio import margin_cash_certificate
from snapper.application.portfolio.margin_cash_certificate import CashCertificateRequest
from snapper.application.portfolio.margin_cash_certificate import CashCutCertificate
from snapper.application.portfolio.margin_cash_certificate import CashCutInput
from snapper.application.portfolio.margin_cash_certificate import LocalCashExecutionRow
from snapper.application.portfolio.margin_cash_certificate import certify_cash_cut
from snapper.application.portfolio.margin_cash_replay import CashAsset
from snapper.application.portfolio.margin_cash_replay import CashBalance
from snapper.application.portfolio.margin_cash_replay import CashComparison
from snapper.application.portfolio.margin_cash_replay import CashHalfUpPolicy
from snapper.application.portfolio.margin_cash_replay import CashReplay
from snapper.application.portfolio.margin_cash_replay import CashResult
from snapper.application.portfolio.margin_cash_replay import evaluate_cash_replay
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_BASE = CashAsset("spot", "currency", "SOL.F")
_QUOTE = CashAsset("spot", "currency", "ZEUR")
_EURC = CashAsset("spot", "currency", "EURC")
_ANCHOR = CashCutInput(
    wallet_public_id="wallet",
    account_scope="account",
    certificate_id="opening",
    time_text="100.25",
    source_watermark=7,
    balances=(CashBalance(_BASE, "0"), CashBalance(_QUOTE, "100"), CashBalance(_EURC, "500")),
    attempt_id="opening-attempt",
    flat_confirmed=True,
    open_orders_absent=True,
    liabilities_absent=True,
    certified=True,
)
_CURRENT = replace(
    _ANCHOR,
    certificate_id="closing",
    time_text="120.125",
    source_watermark=9,
    balances=(CashBalance(_BASE, "0"), CashBalance(_QUOTE, "100.98"), CashBalance(_EURC, "500")),
    attempt_id="closing-attempt",
)
_BUY = LocalCashExecutionRow(
    wallet_public_id="wallet",
    exchange="kraken",
    mode="live",
    scope_sequence=8,
    instrument="SOL.F/ZEUR",
    refid="buy-ref",
    side="buy",
    size_decimal="1.0050",
    counter_amount_decimal="10.3050",
    fee_decimal="0.0050",
    fee_asset="SOL.F",
    numeric_provenance="venue_raw",
)
_SELL = replace(
    _BUY,
    scope_sequence=9,
    refid="sell-ref",
    side="sell",
    size_decimal="1",
    counter_amount_decimal="11.305",
    fee_decimal="0.015",
    fee_asset="ZEUR",
)


def _posting(
    ledger_id: str, refid: str, time_text: str, asset: CashAsset, values: tuple[str, str, str]
) -> VenueLedgerEntryRecord:
    """Supply ledger legs using venue amounts, charges and running balances."""
    amount, fee, balance = values
    return VenueLedgerEntryRecord(
        wallet_public_id="wallet",
        exchange="kraken",
        mode="live",
        venue_ledger_id=ledger_id,
        refid=refid,
        ledger_time_text=time_text,
        ledger_type="trade",
        subtype="tradespot",
        aclass=asset.aclass,
        asset=asset.asset,
        amount_text=amount,
        fee_text=fee,
        balance_text=balance,
        observed_at=datetime(2026, 1, 1, tzinfo=UTC),
        observation_id="observation",
    )


_BUY_BASE = _posting("z-buy", "buy-ref", "110.001", _BASE, ("1.01", "0.01", "1"))
_BUY_QUOTE = _posting("a-buy", "buy-ref", "110.001", _QUOTE, ("-10.31", "0", "89.69"))
_SELL_BASE = _posting("z-sell", "sell-ref", "120.125", _BASE, ("-1", "0", "0"))
_SELL_QUOTE = _posting("a-sell", "sell-ref", "120.125", _QUOTE, ("11.31", "0.02", "100.98"))
_LEDGER = (_BUY_BASE, _BUY_QUOTE, _SELL_BASE, _SELL_QUOTE)
_MANIFEST = ("z-buy", "a-buy", "z-sell", "a-sell")
_REQUEST = CashCertificateRequest(
    anchor=_ANCHOR,
    current=_CURRENT,
    anchor_time_text="100.25",
    current_time_text="120.125",
    ledger_rows=_LEDGER,
    execution_rows=(_BUY, _SELL),
    instrument_assets={"SOL.F/ZEUR": (_BASE, _QUOTE)},
    fee_assets={"SOL.F": _BASE, "ZEUR": _QUOTE},
    posting_streams={("currency", "SOL.F"): "spot", ("currency", "ZEUR"): "spot"},
    window_history_proven=True,
    anchor_bucket_complete=True,
    anchor_flat_proven=True,
    current_flat_proven=True,
    interval_margin_free_proven=True,
    open_orders_absent=True,
    liabilities_absent=True,
    account_scope_proven=True,
    posting_rules=(CashHalfUpPolicy(_BASE, 2, 2), CashHalfUpPolicy(_QUOTE, 2, 2)),
)


def _assert_incomplete(request: CashCertificateRequest, reason: str) -> None:
    """Check that unproven evidence yields a named refusal without comparisons."""
    result = certify_cash_cut(request)
    assert result.status == "incomplete"
    assert result.reason == reason
    assert result.comparisons == ()


def test_matched_certificate_binds_both_attempts_and_the_exact_manifest() -> None:
    """Round native buy and sell legs once and preserve independent stream totals.

    Given: Sealed opening and closing cuts with matching flat inventory and native legs.
    When: certify_cash_cut evaluates the request.
    Then: It returns matched with both attempt IDs, exact manifest, and stream totals.
    """
    assert certify_cash_cut(_REQUEST) == CashCutCertificate(
        status="matched",
        reason=None,
        anchor_certificate_id="opening",
        current_certificate_id="closing",
        anchor_attempt_id="opening-attempt",
        current_attempt_id="closing-attempt",
        source_watermark=9,
        venue_ledger_ids=_MANIFEST,
        comparisons=(
            CashComparison(_BASE, Decimal(0), Decimal(0), Decimal(0)),
            CashComparison(_QUOTE, Decimal("100.98"), Decimal("100.98"), Decimal("100.98")),
            CashComparison(_EURC, Decimal(500), Decimal(500), Decimal(500)),
        ),
    )


def test_replay_receives_unmodified_native_decimal_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pass exact native size, cost and fee spelling through the replay boundary.

    Given: A valid request and a spy wrapping evaluate_cash_replay.
    When: certify_cash_cut builds and submits the replay payload.
    Then: The fill preserves exact native decimal strings and explicit asset identities.
    """

    def inspect_replay(replay: CashReplay) -> CashResult:
        """Check the mapped fill before delegating to the real replay."""
        buy, sell = replay.fills
        assert (buy.size_text, buy.counter_amount_text, buy.fee_text) == (
            "1.0050",
            "10.3050",
            "0.0050",
        )
        assert (buy.base, buy.quote, buy.fee_asset, sell.fee_asset) == (
            _BASE,
            _QUOTE,
            _BASE,
            _QUOTE,
        )
        return evaluate_cash_replay(replay)

    monkeypatch.setattr(margin_cash_certificate, "evaluate_cash_replay", inspect_replay)
    assert certify_cash_cut(_REQUEST).status == "matched"


def test_cutoffs_and_watermarks_select_only_the_half_open_interval() -> None:
    """Exclude the anchor and after-current rows while including both closing legs.

    Given: Extra ledger and execution rows outside (anchor, current] and the watermark range.
    When: certify_cash_cut evaluates the request.
    Then: It returns matched using only the manifest inside the half-open interval.
    """
    before = replace(_BUY_BASE, venue_ledger_id="before", ledger_time_text="100.2499999")
    at_anchor = replace(_BUY_BASE, venue_ledger_id="at-anchor", ledger_time_text="100.2500")
    after = replace(
        _SELL_QUOTE,
        venue_ledger_id="after",
        ledger_time_text="120.1250001",
        ledger_type="flexlineinterest",
    )
    historical = replace(_BUY, scope_sequence=7, counter_amount_decimal=None)
    future = replace(_SELL, scope_sequence=10, leverage=2)
    result = certify_cash_cut(
        replace(
            _REQUEST,
            anchor_time_text="100.250",
            ledger_rows=(before, at_anchor, *_LEDGER, after),
            execution_rows=(historical, _BUY, _SELL, future),
        )
    )
    assert result.status == "matched"
    assert result.venue_ledger_ids == _MANIFEST


def test_cutoffs_preserve_long_decimal_lexemes_under_low_ambient_precision() -> None:
    """Use the declared time width and compare times without ambient context rounding.

    Given: 60-digit timestamps that differ only in the last digit and ambient precision 3.
    When: certify_cash_cut evaluates the request inside that Decimal context.
    Then: Exact comparison succeeds and returns matched.
    """
    anchor = replace(_ANCHOR, time_text="1" + "0" * 59 + ".125")
    current = replace(_CURRENT, time_text="1" + "0" * 59 + ".126")
    request = replace(
        _REQUEST,
        anchor=anchor,
        current=current,
        anchor_time_text=anchor.time_text,
        current_time_text=current.time_text,
        ledger_rows=tuple(replace(row, ledger_time_text=current.time_text) for row in _LEDGER[:2]),
        execution_rows=(_BUY,),
    )
    request = replace(
        request,
        current=replace(
            current,
            source_watermark=8,
            balances=(
                CashBalance(_BASE, "1"),
                CashBalance(_QUOTE, "89.69"),
                CashBalance(_EURC, "500"),
            ),
        ),
    )
    with localcontext(prec=3):
        assert certify_cash_cut(request).status == "matched"


def test_sealed_empty_interval_can_match_without_posting_rules() -> None:
    """Equal independent balances and a stable watermark certify a quiet interval.

    Given: Equal opening and closing balances, unchanged watermark, and no ledger or fill rows.
    When: certify_cash_cut evaluates the request without posting_rules.
    Then: It returns matched with an empty manifest and the unchanged watermark.
    """
    current = replace(_CURRENT, source_watermark=7, balances=_ANCHOR.balances)
    request = replace(
        _REQUEST, current=current, ledger_rows=(), execution_rows=(), posting_rules=()
    )
    result = certify_cash_cut(request)
    assert result.status == "matched"
    assert result.venue_ledger_ids == ()
    assert result.source_watermark == 7


@pytest.mark.parametrize(
    "evidence,reason",
    [
        (replace(_REQUEST, window_history_proven=False), "window_history_unproven"),
        (replace(_REQUEST, window_history_proven=1), "window_history_unproven"),
        (replace(_REQUEST, account_scope_proven=False), "account_scope_unproven"),
        (replace(_REQUEST, open_orders_absent=False), "open_orders_not_excluded"),
        (replace(_REQUEST, liabilities_absent=False), "liabilities_not_excluded"),
        (replace(_REQUEST, anchor_flat_proven=False), "anchor_not_flat"),
        (replace(_REQUEST, current_flat_proven=False), "current_not_flat"),
        (replace(_REQUEST, interval_margin_free_proven=False), "interval_margin_not_excluded"),
    ],
)
def test_request_proofs_fail_closed_before_replay(
    evidence: CashCertificateRequest, reason: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Require affirmative proof for each prerequisite independently.

    Given: A request with one prerequisite proof flag false or non-boolean.
    When: certify_cash_cut runs with a failing spy replacing evaluate_cash_replay.
    Then: It refuses incomplete with the expected reason without calling replay.
    """

    def unexpected_replay(replay: CashReplay) -> CashResult:
        """Fail if unproven evidence reaches the replay evaluator."""
        pytest.fail(f"Replay received unproven evidence for {replay.current.certificate_id}")

    monkeypatch.setattr(margin_cash_certificate, "evaluate_cash_replay", unexpected_replay)
    _assert_incomplete(evidence, reason)


@pytest.mark.parametrize(
    "anchor,current,reason",
    [
        (replace(_ANCHOR, certified=False), _CURRENT, "uncertified_cut"),
        (_ANCHOR, replace(_CURRENT, certified=False), "uncertified_cut"),
        (replace(_ANCHOR, open_orders_absent=False), _CURRENT, "open_orders_not_excluded"),
        (_ANCHOR, replace(_CURRENT, open_orders_absent=False), "open_orders_not_excluded"),
        (replace(_ANCHOR, liabilities_absent=False), _CURRENT, "liabilities_not_excluded"),
        (_ANCHOR, replace(_CURRENT, liabilities_absent=False), "liabilities_not_excluded"),
        (replace(_ANCHOR, flat_confirmed=False), _CURRENT, "anchor_not_flat"),
        (_ANCHOR, replace(_CURRENT, flat_confirmed=False), "current_not_flat"),
        (replace(_ANCHOR, attempt_id=""), _CURRENT, "missing_anchor_attempt_id"),
        (_ANCHOR, replace(_CURRENT, attempt_id=" "), "missing_current_attempt_id"),
        (_ANCHOR, replace(_CURRENT, wallet_public_id="another"), "account_scope_mismatch"),
        (_ANCHOR, replace(_CURRENT, account_scope="another"), "account_scope_mismatch"),
        (replace(_ANCHOR, source_watermark=-1), _CURRENT, "invalid_watermark"),
        (_ANCHOR, replace(_CURRENT, source_watermark=True), "invalid_watermark"),
        (_ANCHOR, replace(_CURRENT, source_watermark=6), "missing_executions"),
        (replace(_ANCHOR, time_text="100.24"), _CURRENT, "cut_time_mismatch"),
        (_ANCHOR, replace(_CURRENT, time_text="120.126"), "cut_time_mismatch"),
        (replace(_ANCHOR, time_text="NaN"), _CURRENT, "invalid_decimal"),
    ],
)
def test_cut_evidence_must_bind_to_the_same_scope_and_proven_times(
    anchor: CashCutInput, current: CashCutInput, reason: str
) -> None:
    """Refuse inconsistent cut metadata even with affirmative request flags.

    Given: Opening or closing cuts with invalid flags, IDs, scope, watermark, or time text.
    When: certify_cash_cut evaluates the request.
    Then: It returns incomplete with the named refusal reason and no comparisons.
    """
    _assert_incomplete(replace(_REQUEST, anchor=anchor, current=current), reason)


def test_missing_anchor_keeps_current_attempt_identity() -> None:
    """A missing opening certificate cannot erase the closing attempt association.

    Given: A request whose anchor is None.
    When: certify_cash_cut evaluates the request.
    Then: It returns incomplete missing_anchor while retaining current attempt and watermark.
    """
    result = certify_cash_cut(replace(_REQUEST, anchor=None))
    assert result == CashCutCertificate(
        status="incomplete",
        reason="missing_anchor",
        anchor_certificate_id=None,
        current_certificate_id="closing",
        anchor_attempt_id=None,
        current_attempt_id="closing-attempt",
        source_watermark=9,
        venue_ledger_ids=(),
        comparisons=(),
    )


@pytest.mark.parametrize(
    "text", [None, "", " 100.25", "100.25 ", "+100", "1e2", "١٠٠", "1_00", "1" * 65]
)
def test_cutoffs_reject_invalid_lexemes(text: str | None) -> None:
    """Reject malformed or oversized cutoff text before interval comparison.

    Given: Invalid, whitespace-padded, scientific, non-ASCII, or oversized cutoff strings.
    When: certify_cash_cut receives them as anchor_time_text or current_time_text.
    Then: Both cases fail closed with incomplete invalid_decimal.
    """
    _assert_incomplete(replace(_REQUEST, anchor_time_text=text), "invalid_decimal")
    _assert_incomplete(replace(_REQUEST, current_time_text=text), "invalid_decimal")


@pytest.mark.parametrize("start,end", [("-0.01", "120"), ("100", "100.0"), ("101", "100")])
def test_cutoffs_must_form_a_nonnegative_increasing_interval(start: str, end: str) -> None:
    """Reject negative opening cutoffs and empty or reversed time intervals.

    Given: Cutoff pairs that are negative, equal, or decreasing.
    When: certify_cash_cut validates the interval bounds.
    Then: It returns incomplete invalid_cut_order.
    """
    _assert_incomplete(
        replace(_REQUEST, anchor_time_text=start, current_time_text=end), "invalid_cut_order"
    )


@pytest.mark.parametrize("text", ["NaN", "1.2e2", "120 ", "1" * 65])
def test_posting_time_requires_a_strict_decimal_even_for_extra_rows(text: str) -> None:
    """Refuse a row whose interval membership cannot be determined.

    Given: An extra ledger row carrying an invalid ledger_time_text lexeme.
    When: certify_cash_cut inspects the supplied ledger rows.
    Then: It returns incomplete invalid_decimal.
    """
    row = replace(_SELL_QUOTE, venue_ledger_id="extra", ledger_time_text=text)
    _assert_incomplete(replace(_REQUEST, ledger_rows=(*_LEDGER, row)), "invalid_decimal")


@pytest.mark.parametrize("stamp", ["100", "100.25", "100.25000000001", "100.99999"])
def test_unproven_anchor_bucket_refuses_rows_on_both_sides_of_the_cut(stamp: str) -> None:
    """Treat the whole venue clock second as ambiguous without bucket proof.

    Given: anchor_bucket_complete is False and a row sits in the anchor second.
    When: certify_cash_cut evaluates the request.
    Then: It returns incomplete anchor_bucket_incomplete.
    """
    row = replace(_BUY_BASE, venue_ledger_id="ambiguous", ledger_time_text=stamp)
    _assert_incomplete(
        replace(_REQUEST, anchor_bucket_complete=False, ledger_rows=(row, *_LEDGER)),
        "anchor_bucket_incomplete",
    )


def test_unproven_anchor_bucket_refuses_even_without_rows_in_that_second() -> None:
    """Fail closed without anchor-bucket proof because a late row may not be observed yet.

    Given: anchor_bucket_complete is False and no supplied row sits in the anchor second.
    When: certify_cash_cut checks the request prerequisites.
    Then: It still refuses with incomplete anchor_bucket_incomplete.
    """
    earlier = replace(_BUY_BASE, venue_ledger_id="earlier", ledger_time_text="99.999")
    first = (
        replace(_BUY_BASE, ledger_time_text="101"),
        replace(_BUY_QUOTE, ledger_time_text="101"),
    )
    request = replace(
        _REQUEST, anchor_bucket_complete=False, ledger_rows=(earlier, *first, *_LEDGER[2:])
    )
    _assert_incomplete(request, "anchor_bucket_incomplete")


def test_same_native_version_is_idempotent_across_observations() -> None:
    """Deduplicate by ID and native content while keeping the first occurrence's order.

    Given: Repeated identical native postings recorded under different observation metadata.
    When: certify_cash_cut deduplicates the ledger stream.
    Then: It returns matched with the original unique manifest order.
    """
    repeated = replace(
        _BUY_BASE, observation_id="another-read", observed_at=datetime(2026, 1, 2, tzinfo=UTC)
    )
    result = certify_cash_cut(
        replace(_REQUEST, ledger_rows=(_BUY_BASE, _BUY_BASE, *_LEDGER[1:], repeated))
    )
    assert result.status == "matched"
    assert result.venue_ledger_ids == _MANIFEST


@pytest.mark.parametrize(
    "changed",
    [
        replace(_BUY_BASE, balance_text="1.0"),
        replace(_BUY_BASE, ledger_time_text="110.0010"),
        replace(_BUY_BASE, ledger_time_text="99.99"),
        replace(_BUY_BASE, wallet_public_id="foreign"),
    ],
)
def test_differing_native_version_refuses_even_if_one_row_is_outside_the_window(
    changed: VenueLedgerEntryRecord,
) -> None:
    """Reject different native content for the same ID before selecting postings.

    Given: Two rows sharing a venue_ledger_id with differing immutable content or scope.
    When: certify_cash_cut deduplicates ledger rows before window selection.
    Then: It returns incomplete source_version_conflict.
    """
    _assert_incomplete(
        replace(_REQUEST, ledger_rows=(*_LEDGER, changed)), "source_version_conflict"
    )


@pytest.mark.parametrize(
    "kind,subtype",
    [("flexlinetransfer", ""), ("flexlineinterest", ""), ("flexlineinterest", "future-subtype")],
)
def test_selected_flexline_postings_are_unsupported(kind: str, subtype: str) -> None:
    """Refuse loan movements in the interval despite the flat endpoint claims.

    Given: A selected ledger row with ledger_type flexlinetransfer or flexlineinterest.
    When: certify_cash_cut builds the replay postings.
    Then: It returns incomplete flexline_posting_unsupported.
    """
    loan = replace(_BUY_BASE, ledger_type=kind, subtype=subtype)
    _assert_incomplete(
        replace(_REQUEST, ledger_rows=(loan, *_LEDGER[1:])), "flexline_posting_unsupported"
    )


@pytest.mark.parametrize(
    "row,reason",
    [
        (replace(_BUY, counter_amount_decimal=None), "missing_counter_amount_decimal"),
        (replace(_BUY, counter_amount_decimal=""), "missing_counter_amount_decimal"),
        (replace(_BUY, counter_amount_decimal="  "), "missing_counter_amount_decimal"),
        (replace(_BUY, counter_amount_decimal=" 10.305"), "missing_counter_amount_decimal"),
        (replace(_BUY, counter_amount_decimal="10.305 "), "missing_counter_amount_decimal"),
        (replace(_BUY, counter_amount_decimal="1e1"), "invalid_decimal"),
        (replace(_BUY, size_decimal=None), "missing_size_decimal"),
        (replace(_BUY, size_decimal=""), "missing_size_decimal"),
        (replace(_BUY, fee_decimal=None), "missing_fee_decimal"),
        (replace(_BUY, fee_decimal=" "), "missing_fee_decimal"),
        (replace(_BUY, numeric_provenance="legacy_float"), "unproven_numeric_source"),
        (replace(_BUY, numeric_provenance=None), "unproven_numeric_source"),
        (replace(_BUY, refid=None), "missing_trade_refid"),
        (replace(_BUY, refid=""), "missing_trade_refid"),
        (replace(_BUY, refid=" \t"), "missing_trade_refid"),
        (replace(_BUY, leverage=1), "margin_execution"),
        (replace(_BUY, leverage=0), "margin_execution"),
        (replace(_BUY, side="BUY"), "invalid_side"),
        (replace(_BUY, wallet_public_id="foreign"), "foreign_fill"),
        (replace(_BUY, exchange="Kraken"), "foreign_fill"),
        (replace(_BUY, mode="paper"), "foreign_fill"),
        (replace(_BUY, instrument="SOL/ZEUR"), "unmapped_instrument_asset"),
        (replace(_BUY, fee_asset="SOL"), "unmapped_fee_asset"),
        (replace(_BUY, fee_asset="EUR"), "unmapped_fee_asset"),
        (replace(_BUY, fee_asset="EURC"), "unmapped_fee_asset"),
        (replace(_BUY, scope_sequence=True), "execution_gap"),
        (replace(_BUY, scope_sequence=0), "execution_gap"),
    ],
)
def test_execution_rows_require_exact_native_evidence(
    row: LocalCashExecutionRow, reason: str
) -> None:
    """Refuse legacy costs, unmatched asset aliases, margin activity and foreign fills.

    Given: An execution row missing exact fields, using an alias, leverage, or foreign scope.
    When: certify_cash_cut maps the selected executions for replay.
    Then: It returns incomplete with the specific refusal reason.
    """
    _assert_incomplete(replace(_REQUEST, execution_rows=(row, _SELL)), reason)


def test_foreign_execution_outside_prefix_still_refuses() -> None:
    """The supplied execution source must be scoped even for adjacent sequences.

    Given: A paper-mode execution row positioned before anchor.source_watermark.
    When: certify_cash_cut validates the execution sequence scopes.
    Then: It returns incomplete foreign_fill.
    """
    foreign = replace(_BUY, scope_sequence=7, mode="paper")
    _assert_incomplete(replace(_REQUEST, execution_rows=(foreign, _BUY, _SELL)), "foreign_fill")


@pytest.mark.parametrize(
    "rows,reason",
    [
        ((_BUY,), "missing_executions"),
        ((_BUY, _BUY), "execution_gap"),
        ((_SELL, _BUY), "execution_gap"),
        ((_BUY, replace(_SELL, refid=_BUY.refid)), "duplicate_execution"),
    ],
)
def test_selected_execution_sequences_must_cover_the_prefix_once_in_order(
    rows: tuple[LocalCashExecutionRow, ...], reason: str
) -> None:
    """Let replay enforce consecutive, unique executions in the supplied order.

    Given: Selected execution rows with a gap, wrong order, or duplicate refid.
    When: certify_cash_cut invokes evaluate_cash_replay.
    Then: It returns incomplete with the corresponding replay reason.
    """
    _assert_incomplete(replace(_REQUEST, execution_rows=rows), reason)


@pytest.mark.parametrize(
    "aclass,asset", [("currency", "SOL"), ("currency", "EUR"), ("token", "SOL.F")]
)
def test_posting_stream_mapping_uses_raw_class_and_asset(aclass: str, asset: str) -> None:
    """Require a stream for the exact pair, including prefixes and suffixes.

    Given: A selected ledger posting whose (aclass, asset) tuple is absent from posting_streams.
    When: certify_cash_cut maps postings without normalizing codes.
    Then: It returns incomplete unmapped_posting_stream.
    """
    row = replace(_BUY_BASE, aclass=aclass, asset=asset)
    _assert_incomplete(
        replace(_REQUEST, ledger_rows=(row, *_LEDGER[1:])), "unmapped_posting_stream"
    )


def test_explicit_fee_and_stream_mappings_remain_economically_distinct() -> None:
    """Replay rejects a third-asset fee and validates the mapped balance stream.

    Given: Requests mapping a fee to EURC or a posting stream to an unknown balance stream.
    When: certify_cash_cut runs replay on each request.
    Then: It refuses with unsupported_fee_asset and unknown_balance_stream respectively.
    """
    _assert_incomplete(
        replace(
            _REQUEST,
            execution_rows=(replace(_BUY, fee_asset="EURC"), _SELL),
            fee_assets={**_REQUEST.fee_assets, "EURC": _EURC},
        ),
        "unsupported_fee_asset",
    )
    _assert_incomplete(
        replace(
            _REQUEST, posting_streams={**_REQUEST.posting_streams, ("currency", "SOL.F"): "other"}
        ),
        "unknown_balance_stream",
    )


@pytest.mark.parametrize(
    "ledger_rows,reason",
    [
        (_LEDGER[:-1], "unattributed_trade_legs"),
        ((*_LEDGER[:3], replace(_SELL_QUOTE, refid="foreign-trade")), "unattributed_trade_legs"),
        ((*_LEDGER[:3], replace(_SELL_QUOTE, balance_text="100.97")), "native_balance_chain_break"),
        (
            (replace(_SELL_QUOTE, ledger_time_text="110"), *_LEDGER[:3]),
            "native_balance_chain_break",
        ),
        ((replace(_BUY_BASE, mode="paper"), *_LEDGER[1:]), "foreign_posting"),
    ],
)
def test_replay_checks_native_order_balance_chains_and_two_way_attribution(
    ledger_rows: tuple[VenueLedgerEntryRecord, ...], reason: str
) -> None:
    """Preserve native evidence and replay's precise reason for each failure.

    Given: Ledger rows with missing legs, foreign refid, broken balance chain, bad order, or mode.
    When: certify_cash_cut evaluates the replay.
    Then: It returns incomplete with the exact reason, empty comparisons, and input manifest IDs.
    """
    result = certify_cash_cut(replace(_REQUEST, ledger_rows=ledger_rows))
    assert result.status == "incomplete"
    assert result.reason == reason
    assert result.comparisons == ()
    assert result.venue_ledger_ids == tuple(row.venue_ledger_id for row in ledger_rows)


def test_postings_from_newest_to_oldest_lead_to_the_same_certificate() -> None:
    """Kraken lists the newest posting first.

    Given: The ledger of a matching interval as Kraken sends it.
    When: certify_cash_cut evaluates the request.
    Then: The result is the same as for postings from oldest to newest, with the same
        manifest.
    """
    result = certify_cash_cut(replace(_REQUEST, ledger_rows=tuple(reversed(_LEDGER))))
    assert result.status == "matched"
    assert result.venue_ledger_ids == _MANIFEST
    assert result == certify_cash_cut(_REQUEST)


def test_the_first_moment_starts_from_the_opening_balance() -> None:
    """A purchase and a sale of one moment can lead back to the same quantity.

    Given: An account with 3 coins, 4 more of them in another wallet, and one moment that
        goes up to 4 and back to 3.
    When: certify_cash_cut gets the ledger from oldest to newest and the other way round,
        with the other wallet as the first or the last balance.
    Then: All of them match, because the opening balance of the same wallet tells where to
        start.
    """
    when = "110.001"
    rows = (
        _posting("a-sold", "sell-ref", when, _BASE, ("-1", "0", "3")),
        _posting("b-bought", "buy-ref", when, _BASE, ("1.01", "0.01", "4")),
        _posting("d-paid", "buy-ref", when, _QUOTE, ("-10.31", "0", "89.69")),
        _posting("c-earned", "sell-ref", when, _QUOTE, ("11.31", "0.02", "100.98")),
    )
    coins = CashBalance(_BASE, "3")
    elsewhere = CashBalance(replace(_BASE, stream="reserve"), "4")
    opening = (elsewhere, coins, *_ANCHOR.balances[1:])
    closing = (elsewhere, coins, *_CURRENT.balances[1:])
    for given, step in ((rows, 1), (rows, -1), (rows[::-1], 1), (rows[::-1], -1)):
        request = replace(
            _REQUEST,
            anchor=replace(_ANCHOR, balances=opening[::step]),
            current=replace(_CURRENT, balances=closing[::step]),
            ledger_rows=given,
        )
        result = certify_cash_cut(request)
        assert result.status == "matched"
        assert result.venue_ledger_ids == ("b-bought", "a-sold", "d-paid", "c-earned")


def test_replay_requires_independently_proven_rounding_rules() -> None:
    """A valid trade and matching balances still require posting precision evidence.

    Given: A valid request whose posting_rules tuple is empty.
    When: certify_cash_cut evaluates the replay.
    Then: It returns incomplete missing_posting_rule.
    """
    _assert_incomplete(replace(_REQUEST, posting_rules=()), "missing_posting_rule")


def test_replay_mismatch_preserves_independent_comparisons_and_attempts() -> None:
    """A different exact cost changes the execution comparison even with valid ledger legs.

    Given: Valid ledger legs and a buy fill whose exact counter_amount_decimal disagrees.
    When: certify_cash_cut evaluates the replay.
    Then: It returns mismatched execution_ledger_mismatch keeping attempts, manifest, and comparison.
    """
    buy = replace(_BUY, counter_amount_decimal="10.30")
    result = certify_cash_cut(replace(_REQUEST, execution_rows=(buy, _SELL)))
    assert result.status == "mismatched"
    assert result.reason == "execution_ledger_mismatch"
    assert result.anchor_attempt_id == "opening-attempt"
    assert result.current_attempt_id == "closing-attempt"
    assert result.venue_ledger_ids == _MANIFEST
    assert result.comparisons[1] == CashComparison(
        _QUOTE, Decimal("100.99"), Decimal("100.98"), Decimal("100.98")
    )


def test_replay_detects_different_closing_balance_with_agreeing_legs() -> None:
    """Convey closing inventory disagreement separately from execution disagreement.

    Given: Agreeing execution and ledger legs alongside a shifted closing quote balance.
    When: certify_cash_cut evaluates the replay.
    Then: It returns mismatched closing_balance_mismatch with the exact quote comparison.
    """
    balances = (_CURRENT.balances[0], CashBalance(_QUOTE, "101"), _CURRENT.balances[2])
    result = certify_cash_cut(replace(_REQUEST, current=replace(_CURRENT, balances=balances)))
    assert result.status == "mismatched"
    assert result.reason == "closing_balance_mismatch"
    assert result.comparisons[1] == CashComparison(
        _QUOTE, Decimal("100.98"), Decimal("100.98"), Decimal("101")
    )


def test_certificate_rejects_inconsistent_verdict_payloads() -> None:
    """Enforce result invariants even for certificates built outside the adapter.

    Given: A matched CashCutCertificate instance.
    When: Callers construct a matched certificate with a reason or incomplete with comparisons.
    Then: __post_init__ raises ValueError in both cases.
    """
    matched = certify_cash_cut(_REQUEST)
    with pytest.raises(ValueError, match="matched cash certificate"):
        replace(matched, reason="unexpected")
    with pytest.raises(ValueError, match="incomplete cash certificate"):
        replace(matched, status="incomplete", reason="unexpected")


def test_certificate_settles_a_trade_with_leverage() -> None:
    """Pass the leverage of every execution and its proof on to the comparison.

    Given a trade with leverage whose opening fee was booked in EURC and paid with its coin,
    When the leverage of every execution is proven, or when it isn't,
    Then the certificate matches with the coin that Kraken took, or it is refused.
    """
    rows = (
        ("close", "sell-ref", "120.125", _QUOTE, ("1", "0.03", "100.97")),
        ("open", "buy-ref", "110", _EURC, ("0", "0.02", "500")),
        ("debit", "buy-ref", "110.00", _BASE, ("-0.002", "0", "0.998")),
        ("credit", "buy-ref", "110.0", _EURC, ("0.02", "0", "500.02")),
    )
    postings = tuple(
        replace(
            _posting(*row),
            ledger_type="margin" if row[0] in ("open", "close") else "collateralconversion",
            subtype="",
        )
        for row in rows
    )
    euros, coins, stable = Decimal("100.97"), Decimal("0.998"), Decimal(500)
    request = replace(
        _REQUEST,
        anchor=replace(_ANCHOR, balances=(CashBalance(_BASE, "1"), *_ANCHOR.balances[1:])),
        current=replace(
            _CURRENT,
            balances=(
                CashBalance(_BASE, "0.998"),
                CashBalance(_QUOTE, "100.97"),
                _CURRENT.balances[2],
            ),
        ),
        ledger_rows=postings,
        execution_rows=(
            replace(
                _BUY,
                leverage=2,
                size_decimal="1",
                counter_amount_decimal="10",
                fee_decimal="0.02",
                fee_asset="ZEUR",
            ),
            replace(_SELL, leverage=2, counter_amount_decimal="11", fee_decimal="0.03"),
        ),
        interval_margin_free_proven=False,
        execution_leverage_proven=True,
        posting_streams={**_REQUEST.posting_streams, ("currency", "EURC"): "spot"},
        posting_rules=(
            CashHalfUpPolicy(_BASE, 8, 8),
            CashHalfUpPolicy(_QUOTE, 4, 4),
            CashHalfUpPolicy(_EURC, 6, 6),
        ),
    )
    result = certify_cash_cut(request)
    assert (result.status, result.reason) == ("matched", None)
    assert set(result.venue_ledger_ids) == {"debit", "credit", "open", "close"}
    assert result.comparisons == (
        CashComparison(_BASE, coins, coins, coins),
        CashComparison(_QUOTE, euros, euros, euros),
        CashComparison(_EURC, stable, stable, stable),
    )
    _assert_incomplete(
        replace(request, execution_leverage_proven=False), "interval_margin_not_excluded"
    )


def test_certificate_ignores_futures_results_inside_the_selected_window() -> None:
    """Filter futures-wallet result rows out of direct cash certificate verification.

    Given: A matching Spot trade interval accompanied by all three futures result posting types.
    When: certify_cash_cut evaluates the combined ledger rows.
    Then: The certificate matches with the identical Spot manifest and comparisons.
    """
    futures_rows = (
        replace(
            _posting("fut-conv", "fut-1", "105.000", _QUOTE, ("0.50", "0", "250.50")),
            ledger_type="derivativesflexconversion",
            subtype="",
        ),
        replace(
            _posting("fut-trade", "fut-2", "110.001", _QUOTE, ("-0.20", "0.01", "250.29")),
            ledger_type="derivativesfuturestrade",
            subtype="",
        ),
        replace(
            _posting("fut-fund", "fut-3", "120.125", _QUOTE, ("-0.01", "0", "250.28")),
            ledger_type="derivativesfundingratechange",
            subtype="",
        ),
    )
    result = certify_cash_cut(
        replace(
            _REQUEST,
            ledger_rows=(
                futures_rows[0],
                *_LEDGER[:2],
                futures_rows[1],
                *_LEDGER[2:],
                futures_rows[2],
            ),
        )
    )
    assert result == certify_cash_cut(_REQUEST)


@pytest.mark.parametrize("step", [1, -1], ids=["oldest first", "newest first"])
@pytest.mark.parametrize(
    ("when", "bought", "rewarded"),
    [("115", "1", "1.04"), ("110.001", "1", "1.04"), ("110.001", "1.04", "0.04")],
    ids=["after the purchase", "same time, booked after it", "same time, booked before it"],
)
def test_a_reward_between_two_trades_matches_in_every_order(
    when: str, bought: str, rewarded: str, step: int
) -> None:
    """Credit a reward beside a purchase and a sale of the same asset.

    Given: A reward after the purchase, or at the same time with a balance before or after it.
    When: certify_cash_cut gets the ledger from oldest to newest or the other way round.
    Then: The interval matches, and the account keeps the reward without its fee.
    """
    reward = replace(
        _posting("reward", "reward-ref", when, _BASE, ("0.05", "0.01", rewarded)),
        ledger_type="staking",
        subtype="",
    )
    rows = (
        replace(_BUY_BASE, balance_text=bought),
        _BUY_QUOTE,
        reward,
        replace(_SELL_BASE, balance_text="0.04"),
        _SELL_QUOTE,
    )
    current = replace(_CURRENT, balances=(CashBalance(_BASE, "0.04"), *_CURRENT.balances[1:]))
    result = certify_cash_cut(replace(_REQUEST, current=current, ledger_rows=rows[::step]))
    assert (result.status, result.reason) == ("matched", None)
