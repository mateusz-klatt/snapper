"""Unit tests for the pure Walutomat opening history and active-order scan evaluator."""

from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Context
from decimal import Decimal
from decimal import localcontext

from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_CLEAN_VERDICT
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_REFUSED_VERDICT
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_SCAN_SCHEMA
from snapper.application.portfolio.walutomat_venue_scan import WALUTOMAT_SCAN_SINCE
from snapper.application.portfolio.walutomat_venue_scan import WalutomatActiveOrderEntry
from snapper.application.portfolio.walutomat_venue_scan import WalutomatHistoryWindowRead
from snapper.application.portfolio.walutomat_venue_scan import WalutomatTimestampedHistoryItem
from snapper.application.portfolio.walutomat_venue_scan import WalutomatVenueScanInput
from snapper.application.portfolio.walutomat_venue_scan import _step_balances_backwards
from snapper.application.portfolio.walutomat_venue_scan import evaluate_walutomat_venue_scan
from snapper.application.portfolio.walutomat_venue_scan import verify_two_walutomat_venue_scans
from snapper.data.repository_types import SpotNeverSubmittedCandidate
from snapper.data.repository_types import SpotOwnedOrderPopulation
from snapper.data.repository_types import SpotOwnedOrderRow
from snapper.data.repository_types import SpotOwnedSubmitCommandRow
from snapper.infrastructure.exchanges.contracts import VenueAccountHistoryItem


def _candidate(
    row_id: int,
    status: str,
    event_type: str,
    created_at: datetime,
    include_optional_audit_times: bool = False,
) -> SpotNeverSubmittedCandidate:
    """Build a valid never-submitted candidate payload for tests."""
    dispatched_at = created_at + timedelta(seconds=1) if include_optional_audit_times else None
    terminal_at = created_at + timedelta(seconds=2) if include_optional_audit_times else None
    return {
        "versions": (
            {
                "row_id": row_id - 1,
                "status": "created",
                "exchange_order_id": None,
                "acked_at": None,
                "open_ended": False,
            },
            {
                "row_id": row_id,
                "status": status,
                "exchange_order_id": None,
                "acked_at": None,
                "open_ended": True,
            },
        ),
        "venue_events": (
            {
                "id": row_id * 10,
                "event_type": event_type,
                "command_public_id": None,
                "client_order_id": f"cid-{row_id}",
                "exchange_order_id": None,
                "status": None,
                "error": event_type,
                "received_at": created_at,
            },
        ),
        "order_row_count": 0,
        "audit": {
            "created_at": created_at,
            "dispatched_at": dispatched_at,
            "terminal_at": terminal_at,
            "attempt_count": 1,
            "last_error": event_type,
            "instrument": "EUR-PLN",
            "side": "buy",
            "order_type": "limit",
            "quantity": 10.0,
            "price": 4.30,
        },
    }


def _settled_command(
    index: int, *, client_order_id: str | None = None
) -> SpotOwnedSubmitCommandRow:
    """Build one settled command linked to owned order ``ord-{index}``."""
    cid = f"sub-filled-{index}" if client_order_id is None else client_order_id
    return {
        "public_id": f"cmd-settled-{index}",
        "status": "filled",
        "exchange_order_id": f"ord-{index}",
        "row_id": index,
        "command_type": "create",
        "client_order_id": cid,
        "venue_client_id": cid,
        "wallet_public_id": "wallet-test-1",
        "mode": "live",
        "exchange": "walutomat",
        "acked_at": datetime(2026, 9, index, 10, 0, tzinfo=UTC),
        "candidate": None,
    }


def _refused_command(
    row_id: int,
    status: str,
    event_type: str,
    created_at: datetime,
    include_optional_audit_times: bool = False,
) -> SpotOwnedSubmitCommandRow:
    """Build one pre-venue failed or venue-refused command."""
    cid = f"sub-refused-{row_id}"
    return {
        "public_id": f"cmd-refused-{row_id}",
        "status": status,
        "exchange_order_id": None,
        "row_id": row_id,
        "command_type": "create",
        "client_order_id": cid,
        "venue_client_id": cid,
        "wallet_public_id": "wallet-test-1",
        "mode": "live",
        "exchange": "walutomat",
        "acked_at": None,
        "candidate": _candidate(
            row_id,
            status,
            event_type,
            created_at,
            include_optional_audit_times,
        ),
    }


def _fx_entry(
    item_id: int,
    occurred_at: datetime,
    amount_and_balance: tuple[str, str],
    order_id: str | None,
    submit_id: str | None,
) -> WalutomatTimestampedHistoryItem:
    """Build one timestamped ``MARKET_FX`` Walutomat history item."""
    operation_amount, balance_after = amount_and_balance
    return WalutomatTimestampedHistoryItem(
        item=VenueAccountHistoryItem(
            item_id=item_id,
            operation_type="MARKET_FX",
            operation_amount=Decimal(operation_amount),
            balance_after=Decimal(balance_after),
            currency="EUR",
            transaction_id=f"tx-{item_id}",
            ordered_by="API/key" if submit_id is not None else "",
            order_id=order_id,
            submit_id=submit_id,
            correcting_entry=False,
        ),
        occurred_at=occurred_at,
    )


def _with_item(
    entry: WalutomatTimestampedHistoryItem,
    *,
    operation_type: str | None = None,
    ordered_by: str | None = None,
    correcting_entry: bool | None = None,
    currency: str | None = None,
) -> WalutomatTimestampedHistoryItem:
    """Return a copy of ``entry`` with selected ``VenueAccountHistoryItem`` overrides."""
    item = entry.item
    updated = VenueAccountHistoryItem(
        item_id=item.item_id,
        operation_type=item.operation_type if operation_type is None else operation_type,
        operation_amount=item.operation_amount,
        balance_after=item.balance_after,
        currency=item.currency if currency is None else currency,
        transaction_id=item.transaction_id,
        ordered_by=item.ordered_by if ordered_by is None else ordered_by,
        order_id=item.order_id,
        submit_id=item.submit_id,
        correcting_entry=item.correcting_entry if correcting_entry is None else correcting_entry,
    )
    return replace(entry, item=updated)


def _clean_four_order_scan_input() -> WalutomatVenueScanInput:
    """Build a realistic clean scan input with 4 filled orders, 1 pre-venue fail, and 2 refusals."""
    resolved_orders: tuple[SpotOwnedOrderRow, ...] = tuple(
        {"order_public_id": f"order-pub-{idx}", "exchange_order_id": f"ord-{idx}"}
        for idx in (1, 2, 3, 4)
    )
    pre_venue = _refused_command(
        20,
        "failed",
        "order_interlock_blocked",
        datetime(2026, 7, 19, 15, 24, tzinfo=UTC),
    )
    refused_one = _refused_command(
        30,
        "rejected",
        "order_rejected",
        datetime(2026, 7, 26, 15, 1, tzinfo=UTC),
        include_optional_audit_times=True,
    )
    refused_two = _refused_command(
        40,
        "rejected",
        "order_rejected",
        datetime(2026, 8, 4, 22, 13, tzinfo=UTC),
    )
    population: SpotOwnedOrderPopulation = {
        "owned_order_ids": frozenset({"ord-1", "ord-2", "ord-3", "ord-4"}),
        "resolved_orders": resolved_orders,
        "unresolved_lineage": (),
        "blocked_order_ids": frozenset(),
        "other_exchange_unidentified_orders": (),
        "commands": (
            _settled_command(1),
            _settled_command(2),
            _settled_command(3),
            _settled_command(4),
            pre_venue,
            refused_one,
            refused_two,
        ),
        "excluded_command_public_ids": frozenset(),
        "excluded_client_order_ids": frozenset(),
        "retired_command_public_ids": (),
    }
    rows = (
        _with_item(
            _fx_entry(
                500, datetime(2026, 11, 9, 9, 15, tzinfo=UTC), ("-0.10", "139.80"), "ord-4", None
            ),
            operation_type="COMMISSION",
        ),
        _fx_entry(
            490,
            datetime(2026, 11, 9, 9, 15, tzinfo=UTC),
            ("10.00", "139.90"),
            "ord-4",
            "sub-filled-4",
        ),
        _with_item(
            _fx_entry(
                480,
                datetime(2026, 10, 20, 12, 0, tzinfo=UTC),
                ("-0.10", "129.90"),
                "ext-web-1",
                None,
            ),
            operation_type="COMMISSION",
        ),
        _fx_entry(
            470, datetime(2026, 10, 20, 12, 0, tzinfo=UTC), ("10.00", "130.00"), "ext-web-1", None
        ),
        _fx_entry(
            460,
            datetime(2026, 10, 1, 10, 0, tzinfo=UTC),
            ("10.00", "120.00"),
            "ord-3",
            "sub-filled-3",
        ),
        _fx_entry(
            450,
            datetime(2026, 9, 15, 10, 0, tzinfo=UTC),
            ("10.00", "110.00"),
            "ord-2",
            "sub-filled-2",
        ),
        _fx_entry(
            440,
            datetime(2026, 9, 1, 10, 0, tzinfo=UTC),
            ("10.00", "100.00"),
            "ord-1",
            "sub-filled-1",
        ),
        _with_item(
            _fx_entry(430, datetime(2026, 7, 20, 8, 0, tzinfo=UTC), ("40.00", "90.00"), None, None),
            operation_type="PAYIN",
        ),
    )
    pre_since = (
        _with_item(
            _fx_entry(
                420, datetime(2026, 7, 18, 23, 0, tzinfo=UTC), ("50.00", "50.00"), None, None
            ),
            operation_type="PAYIN",
        ),
    )
    history = WalutomatHistoryWindowRead(
        rows=rows,
        newer_rows=(),
        pre_since_rows=pre_since,
        end_item_id=500,
        end_item_found=True,
        reached_before_since=True,
        reached_genesis=False,
        pages_read=2,
        date_from_complete=True,
    )
    return WalutomatVenueScanInput(
        wallet_public_id="wallet-test-1",
        credential_public_id="cred-test-1",
        credential_revision_timestamp=datetime(2026, 7, 19, 0, 0, tzinfo=UTC),
        credential_type="rsa_pem",
        mode="live",
        population=population,
        tip_before_item_id=500,
        tip_after_item_id=500,
        venue_balances={"EUR": Decimal("139.80"), "PLN": Decimal("0.00")},
        active_orders=(),
        history=history,
    )


def test_clean_scan_calibrates_all_four_filled_orders_and_matches_repeat_digest() -> None:
    """Verify two clean runs at the same end item produce identical digests and clean verdict.

    Given: A bracketed Walutomat scan covering 4 filled API orders, 1 pre-venue
        interlock-failed command, 2 venue-refused commands, and 1 website trade
        without a submitId,
    When: ``evaluate_walutomat_venue_scan`` runs twice and ``verify_two_walutomat_venue_scans``
        compares them,
    Then: All 4 owned orders calibrate, website trades report no submitId, the
        verdict states ``these_orders_had_no_effect_on_the_balance`` scoped to
        ``valid_through_item_id=500``, and both digests match without leaking IDs.
    """
    scan_input = _clean_four_order_scan_input()
    first = evaluate_walutomat_venue_scan(scan_input)
    second = evaluate_walutomat_venue_scan(scan_input)
    verified = verify_two_walutomat_venue_scans(first, second)

    assert first.verdict == WALUTOMAT_CLEAN_VERDICT
    assert first.refusals == ()
    assert first.reads_complete is True
    assert first.is_current_tip is True
    assert first.valid_through_item_id == 500
    assert first.owned_order_count == 4
    assert first.calibrated_owned_order_count == 4
    assert first.pre_venue_failed_command_count == 1
    assert first.scanned_refused_command_count == 2
    assert first.external_market_fx_row_count == 1
    assert first.external_rows_with_submit_id_count == 0
    assert first.website_or_external_trades_carry_submit_id is False
    assert first.boundary_before_since_item_id == 420
    assert verified.repeat_digest_matched is True
    assert verified.both_passes_complete is True
    assert verified.verified_clean is True
    summary = verified.to_public_log_summary()
    assert summary["verified_clean"] is True
    assert summary["first_scan"] == first.to_public_log_summary()
    assert first.to_public_log_summary()["schema"] == WALUTOMAT_SCAN_SCHEMA
    assert "wallet-test-1" not in str(summary)
    assert "sub-refused-30" not in str(summary)


def test_foreign_order_reusing_known_settled_submit_id_is_refused() -> None:
    """Verify Point 1: a foreign order carrying one of our settled submitIds refuses.

    Given: The clean 4-order fixture modified so ``ext-web-1`` echoes
        ``sub-filled-1`` (which belongs exclusively to ``ord-1``),
    When: ``evaluate_walutomat_venue_scan`` evaluates the scan,
    Then: It refuses ``foreign_or_unknown_submit_id_on_venue`` and flags
        ``website_or_external_trades_carry_submit_id=True``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    hijacked_rows = tuple(
        (
            replace(row, item=replace(row.item, submit_id="sub-filled-1"))
            if row.item.item_id == 470
            else row
        )
        for row in base_input.history.rows
    )
    hijacked = replace(
        base_input,
        history=replace(base_input.history, rows=hijacked_rows),
    )
    report = evaluate_walutomat_venue_scan(hijacked)

    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "foreign_or_unknown_submit_id_on_venue" in report.refusals
    assert report.website_or_external_trades_carry_submit_id is True


def test_untouched_currency_balance_and_credential_revision_bind_into_digest() -> None:
    """Verify Points 2 & 4: untouched CHF 10 vs 20, key revision, or order list changes digest.

    Given: Two clean scans at the same ``end_item_id=500`` differing only in an
        untouched ``CHF`` balance (``10`` vs ``20``), credential revision
        timestamp, or missing credential revision,
    When: Both scans are evaluated and compared,
    Then: Untouched balance or key-revision differences produce distinct
        ``scan_digest`` values (``repeat_digest_matched=False``), and missing
        credential revision refuses ``credential_revision_unavailable``.
    """
    base_input = _clean_four_order_scan_input()
    chf_ten = evaluate_walutomat_venue_scan(
        replace(base_input, venue_balances={"EUR": Decimal("139.80"), "CHF": Decimal("10.00")})
    )
    chf_twenty = evaluate_walutomat_venue_scan(
        replace(base_input, venue_balances={"EUR": Decimal("139.80"), "CHF": Decimal("20.00")})
    )
    verified = verify_two_walutomat_venue_scans(chf_ten, chf_twenty)

    assert chf_ten.verdict == WALUTOMAT_CLEAN_VERDICT
    assert chf_twenty.verdict == WALUTOMAT_CLEAN_VERDICT
    assert chf_ten.scan_digest != chf_twenty.scan_digest
    assert verified.repeat_digest_matched is False
    assert verified.verified_clean is False

    rotated_key = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            credential_revision_timestamp=datetime(2026, 8, 1, 0, 0, tzinfo=UTC),
        )
    )
    assert rotated_key.scan_digest != chf_ten.scan_digest

    missing_key = evaluate_walutomat_venue_scan(
        replace(base_input, credential_public_id=None, credential_revision_timestamp=None)
    )
    assert "credential_revision_unavailable" in missing_key.refusals
    assert missing_key.reads_complete is False


def test_nan_in_oldest_row_and_malformed_payloads_fail_closed() -> None:
    """Verify Point 3: NaN in the oldest boundary row and malformed fields refuse.

    Given: Scans with ``Decimal('NaN')`` on the oldest ``pre_since_rows`` entry,
        invalid balance currencies, blank wallet IDs, naive ``since``, and
        duplicate active order IDs,
    When: ``evaluate_walutomat_venue_scan`` and ``_step_balances_backwards`` run,
    Then: Every malformed input refuses ``malformed_venue_payload`` and
        ``_step_balances_backwards`` returns ``False``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    nan_oldest = replace(
        base_input.history.pre_since_rows[0],
        item=replace(
            base_input.history.pre_since_rows[0].item,
            operation_amount=Decimal("NaN"),
        ),
    )
    nan_input = replace(
        base_input,
        history=replace(base_input.history, pre_since_rows=(nan_oldest,)),
    )
    nan_report = evaluate_walutomat_venue_scan(nan_input)
    assert nan_report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "malformed_venue_payload" in nan_report.refusals
    assert nan_report.reads_complete is False

    _, step_ok = _step_balances_backwards((nan_oldest,), {"EUR": Decimal("50.00")})
    assert step_ok is False

    overflow_item = replace(
        base_input.history.pre_since_rows[0],
        item=replace(
            base_input.history.pre_since_rows[0].item,
            balance_after=Decimal("1E+1000000"),
            operation_amount=Decimal("-9E+999999"),
        ),
    )
    with localcontext(Context(prec=5, Emax=10, Emin=-10, traps=[])):
        _, prior_ok = _step_balances_backwards((overflow_item,), {"EUR": Decimal("1E+1000000")})
    assert prior_ok is False

    bad_wallet = evaluate_walutomat_venue_scan(replace(base_input, wallet_public_id=" "))
    assert "malformed_venue_payload" in bad_wallet.refusals

    bad_balance_ccy = evaluate_walutomat_venue_scan(
        replace(base_input, venue_balances={"eur": Decimal("139.80")})
    )
    assert "malformed_venue_payload" in bad_balance_ccy.refusals

    ts = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    dup_active = evaluate_walutomat_venue_scan(
        replace(
            base_input,
            active_orders=(
                WalutomatActiveOrderEntry(order_id="dup-1", submit_id=None, submit_ts=ts),
                WalutomatActiveOrderEntry(order_id="dup-1", submit_id=None, submit_ts=ts),
            ),
        )
    )
    assert "malformed_venue_payload" in dup_active.refusals

    naive_since = evaluate_walutomat_venue_scan(
        replace(base_input, since=datetime(2026, 7, 19, 0, 0))
    )
    assert "malformed_venue_payload" in naive_since.refusals


def test_pinned_end_behind_tip_refuses_clean_and_detects_refused_submit_id_in_newer_rows() -> None:
    """Verify Point 7: historical cutoffs behind tip refuse clean and inspect newer rows.

    Given: A scan pinned to ``end_item_id=500`` after item ``510`` arrived, first
        as an external PAYIN and second echoing ``sub-refused-30``, plus a broken
        ``newer_rows`` balance link,
    When: ``evaluate_walutomat_venue_scan`` evaluates each case,
    Then: Pinned cutoffs refuse ``pinned_end_behind_history_tip`` with
        ``is_current_tip=False``, refused submitIds in ``newer_rows`` refuse
        ``refused_or_unsettled_submit_id_on_venue``, and broken newer balances
        refuse ``history_balance_chain_mismatch``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    newer_payin = _with_item(
        _fx_entry(510, datetime(2026, 11, 10, 10, 0, tzinfo=UTC), ("5.00", "144.80"), None, None),
        operation_type="PAYIN",
    )
    behind_tip = replace(
        base_input,
        tip_before_item_id=510,
        tip_after_item_id=510,
        venue_balances={"EUR": Decimal("144.80")},
        history=replace(base_input.history, newer_rows=(newer_payin,)),
    )
    report = evaluate_walutomat_venue_scan(behind_tip)
    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert report.is_current_tip is False
    assert report.valid_through_item_id == 500
    assert "pinned_end_behind_history_tip" in report.refusals
    assert verify_two_walutomat_venue_scans(report, report).verified_clean is False

    newer_refused = _fx_entry(
        510,
        datetime(2026, 11, 10, 10, 0, tzinfo=UTC),
        ("5.00", "144.80"),
        "ext-late-order",
        "sub-refused-30",
    )
    late_refused_report = evaluate_walutomat_venue_scan(
        replace(
            behind_tip,
            history=replace(base_input.history, newer_rows=(newer_refused,)),
        )
    )
    assert "refused_or_unsettled_submit_id_on_venue" in late_refused_report.refusals

    broken_newer = evaluate_walutomat_venue_scan(
        replace(behind_tip, venue_balances={"EUR": Decimal("999.00")})
    )
    assert "history_balance_chain_mismatch" in broken_newer.refusals


def test_genesis_window_including_short_page_with_pre_since_rows_enforces_zero_seed() -> None:
    """Verify Point 6: genesis-reaching scans (with or without pre-since rows) fold to zero.

    Given: A scan with ``reached_genesis=True`` and ``pre_since_rows`` present,
    When: Evaluated once with exact zero-seed balances and once where the oldest
        pre-since row leaves a non-zero prior balance,
    Then: Zero-seed genesis passes while a non-zero prior balance refuses
        ``history_balance_chain_mismatch``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    genesis_history = replace(base_input.history, reached_genesis=True)
    genesis_with_pre_since = replace(
        base_input,
        history=genesis_history,
    )
    assert evaluate_walutomat_venue_scan(genesis_with_pre_since).verdict == WALUTOMAT_CLEAN_VERDICT

    nonzero_prior_pre_since = _with_item(
        _fx_entry(420, datetime(2026, 7, 18, 23, 0, tzinfo=UTC), ("30.00", "50.00"), None, None),
        operation_type="PAYIN",
    )
    bad_short_genesis = replace(
        genesis_with_pre_since,
        history=replace(
            genesis_history,
            pre_since_rows=(nonzero_prior_pre_since,),
        ),
    )
    bad_report = evaluate_walutomat_venue_scan(bad_short_genesis)
    assert bad_report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert "history_balance_chain_mismatch" in bad_report.refusals


def test_control_calibration_refuses_missing_duplicate_or_mismatched_submit_id() -> None:
    """Verify Point 2 control refuses missing, duplicate, blank, or mismatched submitId echoes.

    Given: Variants breaking owned-order calibration (empty owned set, two
        commands on one order, two orders sharing one submitId, blank settled
        client_order_id, wrong submitId echo, and missing order rows),
    When: ``evaluate_walutomat_venue_scan`` runs on each variant,
    Then: Every variant refuses ``control_submit_id_echo_unproven``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None

    empty_owned = replace(
        base_input,
        population={
            **base_input.population,
            "owned_order_ids": frozenset(),
            "resolved_orders": (),
            "commands": (),
        },
    )
    assert "control_submit_id_echo_unproven" in evaluate_walutomat_venue_scan(empty_owned).refusals

    duplicate_cmd_for_ord1: SpotOwnedSubmitCommandRow = {
        **_settled_command(1),
        "public_id": "cmd-settled-1-dup",
        "row_id": 99,
    }
    dup_cmd_input = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (*base_input.population["commands"], duplicate_cmd_for_ord1),
        },
    )
    assert (
        "control_submit_id_echo_unproven" in evaluate_walutomat_venue_scan(dup_cmd_input).refusals
    )

    shared_submit_cmd2 = _settled_command(2, client_order_id="sub-filled-1")
    shared_submit_cmd3 = _settled_command(3, client_order_id="sub-filled-1")
    shared_submit_input = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (
                base_input.population["commands"][0],
                shared_submit_cmd2,
                shared_submit_cmd3,
                *base_input.population["commands"][3:],
            ),
        },
    )
    assert (
        "control_submit_id_echo_unproven"
        in evaluate_walutomat_venue_scan(shared_submit_input).refusals
    )

    blank_settled_cid_cmd = _settled_command(1, client_order_id="")
    blank_cid_input = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (blank_settled_cid_cmd, *base_input.population["commands"][1:]),
        },
    )
    assert (
        "control_submit_id_echo_unproven" in evaluate_walutomat_venue_scan(blank_cid_input).refusals
    )
    uncalibrated_ord1 = evaluate_walutomat_venue_scan(
        replace(
            blank_cid_input,
            history=replace(
                base_input.history,
                rows=tuple(
                    (
                        replace(row, item=replace(row.item, submit_id=None))
                        if row.item.order_id == "ord-1"
                        else row
                    )
                    for row in base_input.history.rows
                ),
            ),
        )
    )
    assert "control_submit_id_echo_unproven" in uncalibrated_ord1.refusals

    wrong_echo_rows = (
        replace(
            base_input.history.rows[0],
            item=replace(base_input.history.rows[0].item, submit_id="sub-filled-1"),
        ),
        *base_input.history.rows[1:],
    )
    wrong_echo_input = replace(
        base_input,
        history=replace(base_input.history, rows=wrong_echo_rows),
    )
    assert (
        "control_submit_id_echo_unproven"
        in evaluate_walutomat_venue_scan(wrong_echo_input).refusals
    )

    missing_order_rows = tuple(
        row for row in base_input.history.rows if row.item.order_id != "ord-3"
    )
    missing_order_input = replace(
        base_input,
        history=replace(base_input.history, rows=missing_order_rows),
    )
    assert (
        "control_submit_id_echo_unproven"
        in evaluate_walutomat_venue_scan(missing_order_input).refusals
    )


def test_submit_id_and_order_id_refusals_on_history_rows_and_active_orders() -> None:
    """Verify refused/foreign submitIds, missing/unknown orderIds, and active orders refuse.

    Given: A scan containing a website trade with an unexpected submitId, a row
        echoing a refused submitId, missing orderIds on MARKET_FX and COMMISSION,
        an orphan COMMISSION orderId, an API-attributed unknown orderId, a
        blocked orderId, a correcting entry, PAYIN rows with orderIds, an OTHER
        operation, and active orders,
    When: ``evaluate_walutomat_venue_scan`` runs,
    Then: Every corresponding named refusal is reported and
        ``website_or_external_trades_carry_submit_id`` is True.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None
    ts = datetime(2026, 11, 1, 12, 0, tzinfo=UTC)
    extra_rows = (
        _with_item(
            _fx_entry(600, ts, ("0.00", "139.80"), "ext-web-submit", "web-generated-submit-id"),
            ordered_by="",
        ),
        _with_item(
            _fx_entry(599, ts, ("0.00", "139.80"), "ext-refused-hit", "sub-refused-30"),
            ordered_by="API/key",
            correcting_entry=True,
        ),
        _fx_entry(598, ts, ("0.00", "139.80"), None, None),
        _with_item(
            _fx_entry(597, ts, ("0.00", "139.80"), "", None),
            operation_type="COMMISSION",
        ),
        _with_item(
            _fx_entry(596, ts, ("0.00", "139.80"), "orphan-fee-order", None),
            operation_type="COMMISSION",
        ),
        _with_item(
            _fx_entry(595, ts, ("0.00", "139.80"), "blocked-ord-1", None),
            operation_type="PAYIN",
        ),
        _with_item(
            _fx_entry(594, ts, ("0.00", "139.80"), "ord-1", None),
            operation_type="PAYIN",
        ),
        _with_item(
            _fx_entry(593, ts, ("0.00", "139.80"), None, None),
            operation_type="OTHER",
        ),
    )
    active_orders = (
        WalutomatActiveOrderEntry(
            order_id="blocked-ord-1",
            submit_id="sub-refused-40",
            submit_ts=ts,
        ),
        WalutomatActiveOrderEntry(
            order_id="ord-1",
            submit_id="sub-filled-1",
            submit_ts=ts,
        ),
        WalutomatActiveOrderEntry(
            order_id="ext-open-no-submit",
            submit_id=None,
            submit_ts=ts,
        ),
    )
    noisy_input = replace(
        base_input,
        tip_before_item_id=600,
        tip_after_item_id=600,
        population={
            **base_input.population,
            "blocked_order_ids": frozenset({"blocked-ord-1"}),
            "unresolved_lineage": (
                {
                    "order_public_id": "ord-bad",
                    "instrument_public_id": "inst-bad",
                    "exchange_order_id": "blocked-ord-1",
                    "fact": "instrument_absent",
                },
            ),
        },
        active_orders=active_orders,
        history=replace(
            base_input.history,
            end_item_id=600,
            rows=(*extra_rows, *base_input.history.rows),
        ),
    )
    report = evaluate_walutomat_venue_scan(noisy_input)

    assert report.verdict == WALUTOMAT_REFUSED_VERDICT
    assert report.website_or_external_trades_carry_submit_id is True
    assert report.external_rows_with_submit_id_count == 3
    expected = {
        "api_attributed_unknown_order_id",
        "blocked_order_id_on_venue",
        "commission_missing_order_id",
        "commission_unknown_order_id",
        "correcting_entry_present",
        "foreign_or_unknown_submit_id_on_venue",
        "market_fx_missing_order_id",
        "non_trade_row_carries_order_id",
        "open_orders_present",
        "order_lineage_incomplete",
        "refused_or_unsettled_submit_id_on_venue",
        "unknown_active_order_id",
        "unsupported_operation_type",
    }
    assert expected.issubset(set(report.refusals))


def test_refused_command_age_and_missing_evidence_refusals() -> None:
    """Verify refused-command age checks, unexplained commands, and degraded reads refuse.

    Given: Scans with unavailable history/balances/active-orders, an unexplained
        command lacking a candidate or submitId, a refused command older than
        ``since``, a refused command newer than the history tip, and empty history,
    When: ``evaluate_walutomat_venue_scan`` runs on each case,
    Then: Each expected refusal is emitted deterministically.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None

    degraded = replace(
        base_input,
        tip_before_item_id=500,
        tip_after_item_id=501,
        venue_balances=None,
        active_orders=None,
        history=None,
    )
    degraded_report = evaluate_walutomat_venue_scan(degraded)
    assert {
        "active_orders_incomplete",
        "history_gap_or_incomplete",
        "refused_command_newer_than_history_tip",
        "venue_balances_unavailable",
        "venue_history_advanced",
    }.issubset(set(degraded_report.refusals))

    no_refused_degraded = replace(
        degraded,
        population={
            **base_input.population,
            "commands": base_input.population["commands"][:4],
        },
    )
    no_refused_report = evaluate_walutomat_venue_scan(no_refused_degraded)
    assert "refused_command_newer_than_history_tip" not in no_refused_report.refusals

    unexplained: SpotOwnedSubmitCommandRow = {
        **_refused_command(
            90,
            "dispatched",
            "order_rejected",
            datetime(2026, 8, 10, 12, 0, tzinfo=UTC),
        ),
        "client_order_id": "   ",
        "venue_client_id": "   ",
        "candidate": None,
    }
    too_old = _refused_command(
        91,
        "rejected",
        "order_rejected",
        datetime(2026, 7, 1, 12, 0, tzinfo=UTC),
    )
    too_new = _refused_command(
        92,
        "rejected",
        "order_rejected",
        datetime(2026, 12, 1, 12, 0, tzinfo=UTC),
    )
    aged_input = replace(
        base_input,
        population={
            **base_input.population,
            "commands": (*base_input.population["commands"], unexplained, too_old, too_new),
        },
    )
    aged_report = evaluate_walutomat_venue_scan(aged_input)
    assert {
        "history_gap_or_incomplete",
        "refused_command_newer_than_history_tip",
        "unexplained_command_present",
        "unsettled_command_missing_submit_id",
    }.issubset(set(aged_report.refusals))

    empty_rows_input = replace(
        base_input,
        tip_before_item_id=None,
        tip_after_item_id=None,
        history=WalutomatHistoryWindowRead(
            rows=(),
            newer_rows=(),
            pre_since_rows=(),
            end_item_id=None,
            end_item_found=True,
            reached_before_since=False,
            reached_genesis=True,
            pages_read=1,
            date_from_complete=True,
        ),
    )
    empty_rows_report = evaluate_walutomat_venue_scan(empty_rows_input)
    assert "refused_command_newer_than_history_tip" in empty_rows_report.refusals


def test_history_structure_and_balance_chain_edge_cases() -> None:
    """Verify malformed history segments, incomplete dateFrom, and broken balance chains refuse.

    Given: History windows with incomplete dateFrom, unreached bounds, non-empty
        rows when tip_after is None, tip mismatch, non-decreasing item IDs, None
        end_item_id, misplaced segment timestamps, and mid-chain balance mismatch,
    When: ``evaluate_walutomat_venue_scan`` runs on each case,
    Then: Malformed structures refuse ``history_gap_or_incomplete`` and broken
        balances refuse ``history_balance_chain_mismatch``.
    """
    base_input = _clean_four_order_scan_input()
    assert base_input.history is not None

    df_incomplete = replace(
        base_input,
        history=replace(base_input.history, date_from_complete=False),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(df_incomplete).refusals

    unreached = replace(
        base_input,
        history=replace(base_input.history, reached_before_since=False, reached_genesis=False),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(unreached).refusals

    tip_none_with_rows = replace(base_input, tip_before_item_id=None, tip_after_item_id=None)
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(tip_none_with_rows).refusals

    tip_mismatch = replace(base_input, tip_before_item_id=999, tip_after_item_id=999)
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(tip_mismatch).refusals

    regressed_rows = (
        base_input.history.rows[1],
        base_input.history.rows[0],
        *base_input.history.rows[2:],
    )
    regressed = replace(
        base_input,
        tip_before_item_id=490,
        tip_after_item_id=490,
        history=replace(base_input.history, end_item_id=490, rows=regressed_rows),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(regressed).refusals

    end_none = replace(
        base_input,
        history=replace(base_input.history, end_item_id=None),
    )
    assert "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(end_none).refusals

    misplaced_pre_since = replace(
        base_input,
        history=replace(
            base_input.history,
            pre_since_rows=(
                replace(base_input.history.pre_since_rows[0], occurred_at=WALUTOMAT_SCAN_SINCE),
            ),
        ),
    )
    assert (
        "history_gap_or_incomplete" in evaluate_walutomat_venue_scan(misplaced_pre_since).refusals
    )

    tip_advanced_but_structure_ok = replace(base_input, tip_before_item_id=499)
    assert (
        "venue_history_advanced"
        in evaluate_walutomat_venue_scan(tip_advanced_but_structure_ok).refusals
    )

    broken_balance = replace(base_input, venue_balances={"EUR": Decimal("999.99")})
    broken_report = evaluate_walutomat_venue_scan(broken_balance)
    assert "history_balance_chain_mismatch" in broken_report.refusals
    verified_refused = verify_two_walutomat_venue_scans(broken_report, broken_report)
    assert verified_refused.repeat_digest_matched is True
    assert verified_refused.both_passes_complete is True
    assert verified_refused.verified_clean is False
