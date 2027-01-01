"""Verify native receipt proof, chain stitching, and quiet-band timing."""

import json
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from decimal import Decimal
from decimal import localcontext
from typing import cast

import pytest

from snapper.application.portfolio.margin_native_window import CutTimingInput
from snapper.application.portfolio.margin_native_window import NativeLedgerScope
from snapper.application.portfolio.margin_native_window import NativeWindowChain
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.application.portfolio.margin_native_window import NativeWindowReceipt
from snapper.application.portfolio.margin_native_window import certify_native_window
from snapper.application.portfolio.margin_native_window import check_cut_timing
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_WALLET = "aabbccdd-1234-5678-abcd-0123456789ab"
_OTHER_WALLET = "11111111-1234-5678-abcd-0123456789ab"
_SCOPE = NativeLedgerScope("account-1", "key revision", "2026-12-28T15:00:00Z")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_STARTED = _EPOCH + timedelta(seconds=201)
_COMPLETED = _STARTED + timedelta(microseconds=100)


def _entry(ledger_id: str = "posting", **fields: JsonValue) -> JsonObject:
    """Build a supported wire posting with optional field replacements."""
    return {
        "venue_ledger_id": ledger_id,
        "refid": "ref",
        "ledger_time_text": "150.2500",
        "ledger_type": "trade",
        "subtype": "tradespot",
        "aclass": "currency",
        "asset": "USD",
        "amount_text": "1.00",
        "fee_text": "0.001",
        "balance_text": "3.010",
        **fields,
    }


def _page(
    *entries: JsonValue,
    requested: JsonValue = None,
    next_cursor: JsonValue = None,
    requested_at: JsonValue = "1970-01-01T00:03:21+00:00",
    completed_at: JsonValue = "1970-01-01T00:03:21.000050+00:00",
) -> JsonObject:
    """Build an ordered raw page with explicit cursor boundaries and UTC clocks."""
    return {
        "requested_cursor": requested,
        "next_cursor": next_cursor,
        "requested_at": requested_at,
        "completed_at": completed_at,
        "entries": list(entries),
    }


def _second_page(
    *entries: JsonValue, requested: JsonValue = None, next_cursor: JsonValue = None
) -> JsonObject:
    """Build a follow-on page inside the default receipt envelope."""
    return _page(
        *entries,
        requested=requested,
        next_cursor=next_cursor,
        requested_at="1970-01-01T00:03:21.000060+00:00",
        completed_at="1970-01-01T00:03:21.000100+00:00",
    )


def _scope(**fields: JsonValue) -> JsonObject:
    """Build the persisted credential scope with optional field replacements."""
    return {
        "account_id": _SCOPE.account_id,
        "credential_public_id": _SCOPE.credential_public_id,
        "credential_timestamp": _SCOPE.credential_timestamp,
        **fields,
    }


def _receipt(observation_id: str = "terminal", **fields: JsonValue) -> NativeWindowReceipt:
    """Build an independent observation with a complete default native window."""
    payload: JsonObject = {
        "format": "kraken_native_cursor_v1",
        "scope": _scope(),
        "logical_start_second": 100,
        "resume_token": None,
        "next_token": None,
        "pages": [_page()],
        **fields,
    }
    return NativeWindowReceipt(
        observation_id=observation_id,
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        window_start=99,
        window_end=200,
        previous_observation_id=None,
        evidence_status=None,
        started_at=_STARTED,
        completed_at=_COMPLETED,
        pages_json=json.dumps(payload),
    )


def _chain(receipt: NativeWindowReceipt) -> NativeWindowChain:
    """Wrap one receipt as an independent chain."""
    return NativeWindowChain((receipt,), receipt.observation_id)


@pytest.mark.parametrize(
    ("witness", "reason"),
    [
        (_EPOCH.replace(tzinfo=None), "invalid_witness_clock"),
        (_EPOCH + timedelta(seconds=99, microseconds=999999), "witness_history_gap"),
        (_EPOCH + timedelta(seconds=200, microseconds=1), "witness_history_gap"),
    ],
)
def test_witness_requires_an_exact_in_window_instant(witness: datetime, reason: str) -> None:
    """Prevent a loose witness boundary from suppressing unsupported postings.

    Given a valid full native window,
    When the witness lacks a UTC offset or lies outside the logical interval,
    Then a direct proof request cannot use that witness.
    """
    proof = certify_native_window(
        (_chain(_receipt()),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal(1),
        witness_since=witness,
    )
    assert not proof.certified and proof.reason == reason


@pytest.mark.parametrize(("witness", "unsupported"), [(149, ("prior",)), (150, ())])
def test_witness_certifies_a_later_staking_reward(
    witness: int, unsupported: tuple[str, ...]
) -> None:
    """Certify a reward after the witness and classify other rows only from the witness on.

    Given: An unsupported deposit at 149.5 seconds and a staking reward at 150.25 seconds.
    When: The witness is before both rows or between them.
    Then: Only a deposit after the witness is refused, and the proof keeps both rows.
    """
    prior = _entry("prior", ledger_time_text="149.5", ledger_type="deposit", subtype="")
    reward = _entry("reward", ledger_type="staking", subtype="")
    proof = certify_native_window(
        (_chain(_receipt(pages=[_page(prior, reward)])),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal(1),
        witness_since=_EPOCH + timedelta(seconds=witness),
    )
    assert proof.certified is (unsupported == ())
    assert proof.unsupported_ids == unsupported
    assert [row.venue_ledger_id for row in proof.postings] == ["prior", "reward"]


def _resume(root: NativeWindowReceipt, terminal: NativeWindowReceipt) -> NativeWindowChain:
    """Supply receipts out of order with an explicit predecessor link."""
    return NativeWindowChain(
        (replace(terminal, previous_observation_id=root.observation_id), root),
        terminal.observation_id,
    )


def _prove(
    receipt: NativeWindowReceipt, settle_margin_seconds: Decimal = Decimal("1")
) -> NativeWindowProof:
    """Certify one receipt under the default wallet options."""
    return certify_native_window(
        (_chain(receipt),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=settle_margin_seconds,
    )


def _stored() -> VenueLedgerEntryRecord:
    """Build the stored version of the default posting for the same wallet."""
    return VenueLedgerEntryRecord(
        wallet_public_id=_WALLET,
        exchange="kraken",
        mode="live",
        venue_ledger_id="posting",
        refid="ref",
        ledger_time_text="150.2500",
        ledger_type="trade",
        subtype="tradespot",
        aclass="currency",
        asset="USD",
        amount_text="1.00",
        fee_text="0.001",
        balance_text="3.010",
        observed_at=_EPOCH,
        observation_id="stored",
    )


def _timing() -> CutTimingInput:
    """Build a safe cut at exact fractional account-read and settle boundaries."""
    settled = _EPOCH + timedelta(seconds=201, microseconds=250_000)
    return CutTimingInput(
        wire_start_second=99,
        wire_end_second=200,
        last_account_read_completed_at=_EPOCH + timedelta(seconds=200),
        balance_started_at=_EPOCH + timedelta(seconds=199, microseconds=250_000),
        first_requested_at=settled,
        terminal_requested_at=settled,
        settle_margin_seconds=Decimal("1.250000"),
        watermark_before=32,
        watermark_after=32,
        posting_times_text=(),
    )


def test_stitches_caller_order_and_keeps_source_provenance() -> None:
    """Use linked page order and report the closing chain's page request clocks.

    Given: Out-of-order resumed receipts plus an overlapping settled closing chain.
    When: certify_native_window validates and stitches the chains.
    Then: It certifies coverage in page order with closing clocks and provenance.
    """
    root = replace(
        _receipt(
            "root",
            next_token="resume",
            pages=[
                _page(
                    _entry("b"),
                    next_cursor="next",
                    requested_at="1970-01-01T00:03:22Z",
                    completed_at="1970-01-01T00:03:22.100000Z",
                ),
                _page(
                    _entry("a"),
                    requested="next",
                    next_cursor="resume",
                    requested_at="1970-01-01T00:03:23+00:00",
                    completed_at="1970-01-01T00:03:23.100000+00:00",
                ),
            ],
        ),
        evidence_status="ledger_backlog",
        started_at=_EPOCH + timedelta(seconds=202),
        completed_at=_EPOCH + timedelta(seconds=204),
    )
    terminal = replace(
        _receipt(
            "drained",
            resume_token="resume",
            pages=[
                _page(
                    _entry("c"),
                    requested="resume",
                    requested_at="1970-01-01T00:03:24+00:00",
                    completed_at="1970-01-01T00:03:24.100000+00:00",
                )
            ],
        ),
        started_at=_EPOCH + timedelta(seconds=204),
        completed_at=_EPOCH + timedelta(seconds=205),
    )
    overlap_first = _EPOCH + timedelta(seconds=251)
    overlap_last = _EPOCH + timedelta(seconds=252)
    overlap = replace(
        _receipt(
            "overlap",
            logical_start_second=200,
            pages=[
                _page(
                    next_cursor="p2",
                    requested_at=overlap_first.isoformat(),
                    completed_at=(overlap_first + timedelta(microseconds=50)).isoformat(),
                ),
                _page(
                    _entry("final", ledger_time_text="220"),
                    requested="p2",
                    requested_at=overlap_last.isoformat(),
                    completed_at=(overlap_last + timedelta(microseconds=50)).isoformat(),
                ),
            ],
        ),
        window_start=199,
        window_end=220,
        started_at=overlap_first,
        completed_at=overlap_last + timedelta(microseconds=100),
    )

    proof = certify_native_window(
        (_resume(root, terminal), _chain(overlap)),
        wallet_public_id=_WALLET.upper().replace("-", ""),
        settle_margin_seconds=Decimal("2"),
        expected_scope=_SCOPE,
    )

    assert proof.certified is True
    assert proof.reason is None
    assert (proof.wallet_public_id, proof.exchange, proof.mode) == (_WALLET, "kraken", "live")
    assert proof.scope == _SCOPE
    assert (
        proof.wire_start_second,
        proof.logical_start_second,
        proof.wire_end_second,
    ) == (99, 100, 220)
    assert proof.chain_terminal_ids == ("drained", "overlap")
    assert proof.terminal_observation_id == "overlap"
    assert proof.first_requested_at == overlap_first
    assert proof.terminal_requested_at == overlap_last
    assert [row.venue_ledger_id for row in proof.postings] == ["b", "a", "c", "final"]
    assert [row.observation_id for row in proof.postings] == ["root", "root", "drained", "overlap"]
    assert proof.postings[0] == replace(
        _stored(), venue_ledger_id="b", observed_at=root.started_at, observation_id="root"
    )


def test_accepts_equal_wire_ends_and_independent_cursor_tokens() -> None:
    """Reset cursor history for complete chains with valid overlap.

    Given: Two complete overlapping chains that reuse the same opaque cursor token.
    When: certify_native_window certifies both chains together.
    Then: Both certify cleanly with independent cursor tracking and empty postings.
    """
    pages = [_page(next_cursor="same"), _second_page(requested="same")]
    chains = (_chain(_receipt("first", pages=pages)), _chain(_receipt("second", pages=pages)))

    proof = certify_native_window(
        chains, wallet_public_id=_WALLET, settle_margin_seconds=Decimal("1")
    )

    assert proof.certified is True
    assert proof.wire_end_second == 200
    assert proof.chain_terminal_ids == ("first", "second")
    assert proof.postings == ()


@pytest.mark.parametrize(
    ("chains", "wallet_id", "reason"),
    [
        ((), "invalid", "missing_native_chains"),
        ((_chain(_receipt()),), "invalid", "invalid_observation_chain"),
        ((NativeWindowChain((_receipt(),), ""),), _WALLET, "missing_terminal_observation"),
        ((NativeWindowChain((), "missing"),), _WALLET, "missing_terminal_observation"),
        (
            (NativeWindowChain((_receipt(), _receipt()), "terminal"),),
            _WALLET,
            "invalid_observation_chain",
        ),
        (
            (_chain(replace(_receipt(), previous_observation_id="none")),),
            _WALLET,
            "missing_previous_observation",
        ),
        (
            (_resume(replace(_receipt("root"), previous_observation_id="terminal"), _receipt()),),
            _WALLET,
            "observation_chain_cycle",
        ),
    ],
)
def test_refuses_unprovable_receipt_links(
    chains: tuple[NativeWindowChain, ...], wallet_id: str, reason: str
) -> None:
    """Report each linking failure without supplying partial coverage.

    Given: Empty chains, invalid wallet UUID, duplicate IDs, missing predecessor, or cycles.
    When: certify_native_window attempts to walk the chains.
    Then: It returns certified False with the named reason and cleared output fields.
    """
    proof = certify_native_window(
        chains, wallet_public_id=wallet_id, settle_margin_seconds=Decimal("1")
    )

    assert proof.certified is False
    assert proof.reason == reason
    assert proof.scope is None
    assert proof.wire_start_second is None
    assert proof.logical_start_second is None
    assert proof.wire_end_second is None
    assert proof.terminal_observation_id is None
    assert proof.first_requested_at is None
    assert proof.terminal_requested_at is None
    assert proof.chain_terminal_ids == proof.postings == proof.overfetch_postings == ()
    assert proof.overlap_mismatch_ids == proof.missing_stored_ids == ()


@pytest.mark.parametrize(
    "margin",
    [cast(Decimal, "1"), Decimal("NaN"), Decimal("Infinity"), Decimal("-0.01")],
)
def test_refuses_invalid_settle_margin_on_certify(margin: Decimal) -> None:
    """Fail closed before reading chains when the caller passes an invalid margin.

    Given: Non-Decimal, NaN, infinite, or negative settle_margin_seconds values.
    When: certify_native_window validates its arguments.
    Then: It returns certified False with reason invalid_cut_timing.
    """
    proof = _prove(_receipt(), settle_margin_seconds=margin)

    assert proof.certified is False
    assert proof.reason == "invalid_cut_timing"


@pytest.mark.parametrize(
    ("receipt", "reason"),
    [
        (replace(_receipt(), wallet_public_id=_OTHER_WALLET), "observation_scope_mismatch"),
        (replace(_receipt(), mode="paper"), "observation_scope_mismatch"),
        (replace(_receipt(), exchange="other"), "observation_scope_mismatch"),
        (replace(_receipt(), window_start=-1), "window_bounds_mismatch"),
        (replace(_receipt(), window_end=98), "window_bounds_mismatch"),
        (replace(_receipt(), window_start=True), "window_bounds_mismatch"),
        (replace(_receipt(), window_end=True), "window_bounds_mismatch"),
        (
            replace(_receipt(), started_at=_COMPLETED, completed_at=_STARTED),
            "window_bounds_mismatch",
        ),
        (
            replace(_receipt(), completed_at=_COMPLETED.replace(tzinfo=None)),
            "window_bounds_mismatch",
        ),
        (replace(_receipt(), evidence_status="paused"), "terminal_evidence_unreconciled"),
    ],
)
def test_validates_observation_scope_bounds_and_status(
    receipt: NativeWindowReceipt, reason: str
) -> None:
    """Reject inconsistent wallet, metadata, or terminal reconciliation.

    Given: Receipts with mismatched scope, bad bounds, naive clocks, or non-null status.
    When: certify_native_window validates the observation envelope.
    Then: It returns certified False with the matching refusal reason.
    """
    assert _prove(receipt).reason == reason


def test_exchange_and_mode_options_bind_the_observation() -> None:
    """Permit the requested mode and require Kraken even for matching exchange strings.

    Given: Paper-mode Kraken receipts and non-Kraken receipts matching the exchange option.
    When: certify_native_window validates both with explicit exchange and mode options.
    Then: Kraken paper certifies while non-Kraken fails with observation_scope_mismatch.
    """
    simulated = certify_native_window(
        (_chain(replace(_receipt(), mode="paper")),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        exchange="kraken",
        mode="paper",
    )
    non_kraken = certify_native_window(
        (_chain(replace(_receipt(), exchange="other")),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        exchange="other",
    )

    assert simulated.certified is True
    assert simulated.mode == "paper"
    assert non_kraken.reason == "observation_scope_mismatch"


@pytest.mark.parametrize(
    ("root", "reason"),
    [
        (replace(_receipt("root"), window_end=201), "window_bounds_mismatch"),
        (_receipt("root", logical_start_second=101), "window_bounds_mismatch"),
        (
            _receipt("root", scope=_scope(credential_timestamp="updated")),
            "credential_scope_mismatch",
        ),
        (replace(_receipt("root"), mode="different"), "observation_scope_mismatch"),
    ],
)
def test_checks_metadata_on_linked_predecessors(root: NativeWindowReceipt, reason: str) -> None:
    """Apply the frozen bounds and credential scope to every linked receipt.

    Given: A resumed chain whose root disagrees in bounds, logical start, scope, or mode.
    When: certify_native_window walks the predecessor links.
    Then: It refuses with the specific mismatch reason.
    """
    proof = certify_native_window(
        (_resume(replace(root, evidence_status="ledger_backlog"), _receipt()),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
    )

    assert proof.reason == reason


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        ("[]", "legacy_offset_receipt_not_native"),
        ("null", "malformed_pages_json"),
        ("{}", "malformed_pages_json"),
        ("{", "malformed_pages_json"),
        (
            _receipt().pages_json.replace(
                '"account_id": "account-1"', '"account_id": "account-1", "account_id": "other"'
            ),
            "malformed_pages_json",
        ),
        (
            _receipt(pages=[_page(_entry())]).pages_json.replace(
                '"asset": "USD"', '"asset": "USD", "asset": "USD"'
            ),
            "malformed_pages_json",
        ),
        (
            _receipt(pages=[_page(_entry())]).pages_json.replace(
                '"amount_text": "1.00"', '"amount_text": NaN'
            ),
            "malformed_pages_json",
        ),
    ],
)
def test_decodes_only_unique_valid_json_envelopes(value: str, reason: str) -> None:
    """Distinguish legacy lists and reject ambiguous or invalid JSON.

    Given: Legacy arrays, non-objects, malformed JSON, duplicate keys, or NaN tokens.
    When: certify_native_window decodes pages_json.
    Then: It rejects legacy lists as non-native and all other cases as malformed.
    """
    assert _prove(replace(_receipt(), pages_json=value)).reason == reason


@pytest.mark.parametrize(
    ("fields", "reason"),
    [
        ({"format": "future"}, "unsupported_receipt_format"),
        ({"format": 1}, "malformed_pages_json"),
        ({"first_offset": 0}, "malformed_pages_json"),
        ({"reported_count": 1}, "malformed_pages_json"),
        ({"logical_start_second": True}, "window_bounds_mismatch"),
        ({"logical_start_second": 100.0}, "window_bounds_mismatch"),
        ({"logical_start_second": -1}, "window_bounds_mismatch"),
        ({"logical_start_second": 98}, "window_bounds_mismatch"),
        ({"logical_start_second": 99}, "window_bounds_mismatch"),
        ({"logical_start_second": 201}, "window_bounds_mismatch"),
        ({"scope": []}, "credential_scope_mismatch"),
        ({"scope": {"account_id": "account-1"}}, "credential_scope_mismatch"),
        ({"scope": _scope(other="field")}, "credential_scope_mismatch"),
        ({"scope": _scope(account_id="")}, "credential_scope_mismatch"),
        ({"scope": _scope(credential_public_id=" id")}, "credential_scope_mismatch"),
        ({"scope": _scope(credential_timestamp=1)}, "credential_scope_mismatch"),
        ({"pages": {}}, "malformed_pages_json"),
        ({"pages": []}, "malformed_pages_json"),
        ({"pages": [None]}, "malformed_pages_json"),
        ({"pages": [{"requested_cursor": None, "entries": []}]}, "malformed_pages_json"),
        ({"pages": [dict(_page(), reported_count=0)]}, "malformed_pages_json"),
        ({"pages": [dict(_page(), entries={})]}, "malformed_pages_json"),
        ({"seen_tokens": "c1"}, "malformed_pages_json"),
        ({"seen_tokens": [1]}, "malformed_pages_json"),
        ({"seen_tokens": [None]}, "malformed_pages_json"),
        ({"seen_tokens": [""]}, "malformed_pages_json"),
        ({"seen_tokens": ["   "]}, "malformed_pages_json"),
        ({"pages": [_page(requested_at="not-a-timestamp")]}, "malformed_pages_json"),
        ({"pages": [_page(requested_at="1970-01-01T00:03:21")]}, "malformed_pages_json"),
        ({"pages": [_page(requested_at="1970-01-01T01:03:21+01:00")]}, "malformed_pages_json"),
        ({"pages": [_page(completed_at="1970-01-01T00:03:21")]}, "malformed_pages_json"),
        (
            {
                "pages": [
                    _page(
                        requested_at="1970-01-01T00:03:21.000080+00:00",
                        completed_at="1970-01-01T00:03:21.000020+00:00",
                    )
                ]
            },
            "page_clock_order",
        ),
        (
            {
                "pages": [
                    _page(
                        requested_at="1970-01-01T00:03:20.999999+00:00",
                        completed_at="1970-01-01T00:03:21.000050+00:00",
                    )
                ]
            },
            "page_clock_order",
        ),
        (
            {
                "pages": [
                    _page(
                        requested_at="1970-01-01T00:03:21+00:00",
                        completed_at="1970-01-01T00:03:21.000101+00:00",
                    )
                ]
            },
            "page_clock_order",
        ),
        (
            {
                "pages": [
                    _page(
                        next_cursor="p2",
                        requested_at="1970-01-01T00:03:21+00:00",
                        completed_at="1970-01-01T00:03:21.000060+00:00",
                    ),
                    _page(
                        requested="p2",
                        requested_at="1970-01-01T00:03:21.000059+00:00",
                        completed_at="1970-01-01T00:03:21.000090+00:00",
                    ),
                ]
            },
            "page_clock_order",
        ),
    ],
)
def test_refuses_invalid_schema(fields: JsonObject, reason: str) -> None:
    """Require the exact native field shapes and integer logical bounds.

    Given: Payloads with wrong format, extra keys, bad bounds, bad scope, or invalid clocks.
    When: certify_native_window parses the receipt payload.
    Then: It returns certified False with the expected schema refusal reason.
    """
    assert _prove(_receipt(**fields)).reason == reason


@pytest.mark.parametrize(
    ("fields", "reason"),
    [
        ({"resume_token": "unlinked"}, "incomplete_window_start"),
        ({"resume_token": ""}, "cursor_chain_break"),
        ({"resume_token": "   "}, "cursor_chain_break"),
        ({"next_token": 10}, "cursor_chain_break"),
        ({"next_token": "right "}, "cursor_chain_break"),
        ({"pages": [_page(requested="unlinked")]}, "cursor_chain_break"),
        ({"pages": [_page(), _second_page()]}, "cursor_chain_break"),
        (
            {"pages": [_page(next_cursor="next"), _second_page(requested="wrong")]},
            "cursor_chain_break",
        ),
        ({"pages": [_page(next_cursor="next")]}, "cursor_chain_break"),
        ({"pages": [_page(next_cursor=True)]}, "cursor_chain_break"),
        ({"next_token": "next", "pages": [_page(next_cursor="next")]}, "incomplete_terminal_page"),
        (
            {
                "pages": [
                    _page(next_cursor="same"),
                    _second_page(requested="same", next_cursor="same"),
                ]
            },
            "cursor_cycle_detected",
        ),
    ],
)
def test_requires_native_page_continuity(fields: JsonObject, reason: str) -> None:
    """Reject broken, opaque, or unfinished pagination evidence.

    Given: Unlinked resume tokens, blank cursors, broken page links, or cursor cycles.
    When: certify_native_window checks page continuity inside a receipt.
    Then: It fails closed with the expected continuity refusal reason.
    """
    assert _prove(_receipt(**fields)).reason == reason


@pytest.mark.parametrize(
    ("root", "terminal", "reason"),
    [
        (
            replace(_receipt("root"), evidence_status="paused"),
            _receipt(),
            "nonterminal_evidence_invalid",
        ),
        (
            replace(_receipt("root"), evidence_status="ledger_backlog"),
            _receipt(),
            "cursor_chain_break",
        ),
        (
            replace(
                _receipt("root", next_token="resume", pages=[_page(next_cursor="resume")]),
                evidence_status="ledger_backlog",
            ),
            _receipt(resume_token="wrong", pages=[_page(requested="wrong")]),
            "cursor_chain_break",
        ),
        (
            replace(
                _receipt(
                    "root",
                    next_token="resume",
                    pages=[
                        _page(next_cursor="old"),
                        _second_page(requested="old", next_cursor="resume"),
                    ],
                ),
                evidence_status="ledger_backlog",
            ),
            replace(
                _receipt(
                    resume_token="resume",
                    next_token="old",
                    pages=[
                        _page(
                            requested="resume",
                            next_cursor="old",
                            requested_at="1970-01-01T00:03:21.000100+00:00",
                            completed_at="1970-01-01T00:03:21.000150+00:00",
                        )
                    ],
                ),
                completed_at=_EPOCH + timedelta(seconds=201, microseconds=200),
            ),
            "cursor_cycle_detected",
        ),
        (
            replace(
                _receipt("root", next_token="resume", pages=[_page(next_cursor="resume")]),
                evidence_status="ledger_backlog",
            ),
            _receipt(
                resume_token="resume",
                pages=[
                    _page(
                        requested="resume",
                        requested_at="1970-01-01T00:03:21.000049+00:00",
                        completed_at="1970-01-01T00:03:21.000080+00:00",
                    )
                ],
            ),
            "page_clock_order",
        ),
    ],
)
def test_requires_native_resume_continuity(
    root: NativeWindowReceipt, terminal: NativeWindowReceipt, reason: str
) -> None:
    """Reject broken resume tokens, cross-receipt cycles, and regressed page clocks.

    Given: Resumed receipt pairs with bad status, wrong tokens, cycles, or regressed clocks.
    When: certify_native_window stitches the resumed receipt sequence.
    Then: It returns certified False with the corresponding refusal reason.
    """
    assert (
        certify_native_window(
            (_resume(root, terminal),),
            wallet_public_id=_WALLET,
            settle_margin_seconds=Decimal("1"),
        ).reason
        == reason
    )


@pytest.mark.parametrize(
    ("start", "end", "reason"),
    [(201, 202, "window_chain_gap"), (150, 199, "window_chain_order_invalid")],
)
def test_rejects_bad_stitching(start: int, end: int, reason: str) -> None:
    """Check the supplied chain order and every adjacent overlap.

    Given: A pair of chains leaving a logical gap or regressing wire_end_second.
    When: certify_native_window stitches the chains in caller order.
    Then: It refuses with window_chain_gap or window_chain_order_invalid.
    """
    previous = _chain(_receipt("previous"))
    settled_at = _EPOCH + timedelta(seconds=end + 1)
    current = _chain(
        replace(
            _receipt(
                logical_start_second=start,
                pages=[
                    _page(
                        requested_at=settled_at.isoformat(),
                        completed_at=(settled_at + timedelta(microseconds=50)).isoformat(),
                    )
                ],
            ),
            window_end=end,
            started_at=settled_at,
            completed_at=settled_at + timedelta(microseconds=100),
        )
    )

    proof = certify_native_window(
        (previous, current), wallet_public_id=_WALLET, settle_margin_seconds=Decimal("1")
    )

    assert proof.reason == reason
    assert proof.chain_terminal_ids == ()


def test_refuses_unsettled_earlier_stitched_chain() -> None:
    """Check settlement against each stitched chain's own wire end.

    Given: Two stitched chains where the earlier chain was requested before its end plus margin.
    When: certify_native_window verifies settlement per chain.
    Then: It refuses with window_chain_not_settled even though the later chain settled.
    """
    early_at = _EPOCH + timedelta(seconds=120)
    earlier = _chain(
        replace(
            _receipt(
                "earlier",
                pages=[
                    _page(
                        requested_at=early_at.isoformat(),
                        completed_at=(early_at + timedelta(microseconds=50)).isoformat(),
                    )
                ],
            ),
            started_at=early_at,
            completed_at=early_at + timedelta(microseconds=100),
        )
    )
    late_at = _EPOCH + timedelta(seconds=250)
    later = _chain(
        replace(
            _receipt(
                "later",
                logical_start_second=200,
                pages=[
                    _page(
                        requested_at=late_at.isoformat(),
                        completed_at=(late_at + timedelta(microseconds=50)).isoformat(),
                    )
                ],
            ),
            window_start=199,
            window_end=220,
            started_at=late_at,
            completed_at=late_at + timedelta(microseconds=100),
        )
    )

    proof = certify_native_window(
        (earlier, later), wallet_public_id=_WALLET, settle_margin_seconds=Decimal("1")
    )

    assert proof.certified is False
    assert proof.reason == "window_chain_not_settled"


def test_accepts_writer_seen_tokens_and_linked_empty_backlog_noop() -> None:
    """Certify initial -> empty ledger_backlog no-op -> terminal with opaque cursor spaces.

    Given: An initial receipt, an empty ledger_backlog no-op, and a terminal receipt carrying trailing-space cursors and seen_tokens.
    When: certify_native_window runs with both exact and trimmed terminal cursors.
    Then: Exact opaque cursors certify using initial and terminal clocks; trimmed tokens refuse.
    """
    cursor = "cursor: next "
    initial_at = _EPOCH + timedelta(seconds=202)
    noop_at = _EPOCH + timedelta(seconds=205)
    terminal_at = _EPOCH + timedelta(seconds=208)
    initial = replace(
        _receipt(
            "initial",
            next_token=cursor,
            seen_tokens=[],
            pages=[
                _page(
                    _entry("first"),
                    next_cursor=cursor,
                    requested_at=initial_at.isoformat(),
                    completed_at=(initial_at + timedelta(microseconds=50)).isoformat(),
                )
            ],
        ),
        evidence_status="ledger_backlog",
        started_at=initial_at,
        completed_at=initial_at + timedelta(microseconds=100),
    )
    noop = replace(
        _receipt(
            "noop",
            resume_token=cursor,
            next_token=cursor,
            seen_tokens=[cursor],
            pages=[],
        ),
        previous_observation_id="initial",
        evidence_status="ledger_backlog",
        started_at=noop_at,
        completed_at=noop_at + timedelta(microseconds=100),
    )
    terminal = replace(
        _receipt(
            "terminal",
            resume_token=cursor,
            next_token=None,
            seen_tokens=[cursor],
            pages=[
                _page(
                    _entry("second"),
                    requested=cursor,
                    requested_at=terminal_at.isoformat(),
                    completed_at=(terminal_at + timedelta(microseconds=50)).isoformat(),
                )
            ],
        ),
        previous_observation_id="noop",
        evidence_status=None,
        started_at=terminal_at,
        completed_at=terminal_at + timedelta(microseconds=100),
    )
    trimmed = replace(
        _receipt(
            "terminal",
            resume_token=cursor.strip(),
            next_token=None,
            seen_tokens=[cursor.strip()],
            pages=[
                _page(
                    _entry("second"),
                    requested=cursor.strip(),
                    requested_at=terminal_at.isoformat(),
                    completed_at=(terminal_at + timedelta(microseconds=50)).isoformat(),
                )
            ],
        ),
        previous_observation_id="noop",
        evidence_status=None,
        started_at=terminal_at,
        completed_at=terminal_at + timedelta(microseconds=100),
    )

    proof = certify_native_window(
        (NativeWindowChain((terminal, noop, initial), "terminal"),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
    )
    mismatched = certify_native_window(
        (NativeWindowChain((trimmed, noop, initial), "terminal"),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
    )

    assert proof.certified is True
    assert proof.reason is None
    assert proof.first_requested_at == initial_at
    assert proof.terminal_requested_at == terminal_at
    assert [row.venue_ledger_id for row in proof.postings] == ["first", "second"]
    assert mismatched.certified is False
    assert mismatched.reason == "cursor_chain_break"


@pytest.mark.parametrize(
    ("noop_status", "noop_next", "reason"),
    [
        ("paused", "c1", "nonterminal_evidence_invalid"),
        ("ledger_backlog", "c2", "malformed_pages_json"),
    ],
)
def test_refuses_invalid_empty_resumed_receipt(
    noop_status: str, noop_next: str, reason: str
) -> None:
    """Require ``ledger_backlog`` status and matching non-null tokens for an empty receipt.

    Given: A resumed empty receipt with non-backlog status or differing next_token.
    When: certify_native_window walks the receipt chain.
    Then: It fails closed with the expected refusal reason.
    """
    initial = replace(
        _receipt("initial", next_token="c1", pages=[_page(next_cursor="c1")]),
        evidence_status="ledger_backlog",
    )
    noop = replace(
        _receipt("noop", resume_token="c1", next_token=noop_next, pages=[]),
        previous_observation_id="initial",
        evidence_status=noop_status,
    )
    terminal = replace(
        _receipt("terminal", resume_token=noop_next, pages=[_second_page(requested=noop_next)]),
        previous_observation_id="noop",
    )

    proof = certify_native_window(
        (NativeWindowChain((terminal, noop, initial), "terminal"),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
    )

    assert proof.certified is False
    assert proof.reason == reason


def test_refuses_empty_terminal_receipt_after_valid_initial_page() -> None:
    """Reject a terminal receipt with no pages even when resume tokens match.

    Given: A valid initial ledger_backlog receipt followed by an empty terminal receipt.
    When: certify_native_window validates the resumed chain.
    Then: It refuses with malformed_pages_json.
    """
    initial = replace(
        _receipt("initial", next_token="c1", pages=[_page(next_cursor="c1")]),
        evidence_status="ledger_backlog",
    )
    terminal = replace(
        _receipt("terminal", resume_token="c1", next_token="c1", pages=[]),
        previous_observation_id="initial",
        evidence_status=None,
    )

    proof = certify_native_window(
        (NativeWindowChain((terminal, initial), "terminal"),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
    )

    assert proof.certified is False
    assert proof.reason == "malformed_pages_json"


def test_refuses_equal_wire_start_and_logical_start_empty_window() -> None:
    """Reject ``window_start == logical_start_second`` and empty ``start == end`` windows.

    Given: Receipts where logical_start_second equals window_start or window_start equals window_end.
    When: certify_native_window validates the logical bounds.
    Then: Both cases fail with window_bounds_mismatch.
    """
    equal_start = replace(_receipt(logical_start_second=200), window_start=200, window_end=220)
    empty_window = replace(_receipt(logical_start_second=200), window_start=200, window_end=200)

    assert _prove(equal_start).reason == "window_bounds_mismatch"
    assert _prove(empty_window).reason == "window_bounds_mismatch"


def test_refuses_resumed_chain_with_early_root_and_just_below_margin() -> None:
    """Reject a resumed chain whose root predates ``window_end + margin``.

    Given: A resumed chain with root requested 1 microsecond before window_end plus margin and a settled terminal.
    When: certify_native_window checks settlement on the chain.
    Then: It returns certified False with window_chain_not_settled.
    """
    margin = Decimal("5")
    early_at = _EPOCH + timedelta(seconds=204, microseconds=999_999)
    late_at = _EPOCH + timedelta(seconds=210)
    root = replace(
        _receipt(
            "root",
            next_token="c1",
            pages=[
                _page(
                    next_cursor="c1",
                    requested_at=early_at.isoformat(),
                    completed_at=(early_at + timedelta(microseconds=50)).isoformat(),
                )
            ],
        ),
        evidence_status="ledger_backlog",
        started_at=early_at,
        completed_at=early_at + timedelta(microseconds=100),
    )
    terminal = replace(
        _receipt(
            "terminal",
            resume_token="c1",
            pages=[
                _page(
                    requested="c1",
                    requested_at=late_at.isoformat(),
                    completed_at=(late_at + timedelta(microseconds=50)).isoformat(),
                )
            ],
        ),
        started_at=late_at,
        completed_at=late_at + timedelta(microseconds=100),
    )

    proof = certify_native_window(
        (_resume(root, terminal),), wallet_public_id=_WALLET, settle_margin_seconds=margin
    )

    assert proof.certified is False
    assert proof.reason == "window_chain_not_settled"


@pytest.mark.parametrize(
    ("in_a", "in_b", "expected_ids"),
    [
        ([_entry("x", ledger_time_text="170")], [], ("x",)),
        ([], [_entry("x", ledger_time_text="170")], ("x",)),
    ],
)
def test_refuses_disagreeing_overlapping_chains(
    in_a: list[JsonValue], in_b: list[JsonValue], expected_ids: tuple[str, ...]
) -> None:
    """Reject any pair of chains whose posting IDs differ inside their overlap.

    Given: Two overlapping settled chains where only one chain contains posting x inside the intersection.
    When: certify_native_window compares overlap membership in both directions.
    Then: Both fail with window_chain_overlap_mismatch naming x.
    """
    read_a = _EPOCH + timedelta(seconds=300)
    read_b = _EPOCH + timedelta(seconds=400)
    chain_a = _chain(
        replace(
            _receipt(
                "chain-a",
                pages=[
                    _page(
                        *in_a,
                        requested_at=read_a.isoformat(),
                        completed_at=(read_a + timedelta(seconds=1)).isoformat(),
                    )
                ],
            ),
            window_start=99,
            window_end=200,
            started_at=read_a,
            completed_at=read_a + timedelta(seconds=1),
        )
    )
    chain_b = _chain(
        replace(
            _receipt(
                "chain-b",
                logical_start_second=150,
                pages=[
                    _page(
                        *in_b,
                        requested_at=read_b.isoformat(),
                        completed_at=(read_b + timedelta(seconds=1)).isoformat(),
                    )
                ],
            ),
            window_start=149,
            window_end=260,
            started_at=read_b,
            completed_at=read_b + timedelta(seconds=1),
        )
    )

    proof = certify_native_window(
        (chain_a, chain_b), wallet_public_id=_WALLET, settle_margin_seconds=Decimal("5")
    )

    assert proof.certified is False
    assert proof.reason == "window_chain_overlap_mismatch"
    assert proof.overlap_mismatch_ids == expected_ids


def test_checks_nonadjacent_overlap_and_disjoint_pairs_across_three_chains() -> None:
    """Compare every overlapping pair across three chains while skipping disjoint pairs.

    Given: Three settled chains forming both disjoint and non-adjacent overlapping wire pairs.
    When: certify_native_window certifies matching and disagreeing third-chain variants.
    Then: Disjoint chains certify while a non-adjacent disagreement refuses with shared-ac.
    """
    read_at = _EPOCH + timedelta(seconds=400)

    def _window(name: str, start: int, end: int, *entries: JsonValue) -> NativeWindowChain:
        return _chain(
            replace(
                _receipt(
                    name,
                    logical_start_second=start + 1,
                    pages=[
                        _page(
                            *entries,
                            requested_at=read_at.isoformat(),
                            completed_at=(read_at + timedelta(seconds=1)).isoformat(),
                        )
                    ],
                ),
                window_start=start,
                window_end=end,
                started_at=read_at,
                completed_at=read_at + timedelta(seconds=1),
            )
        )

    chain_a = _window("A", 99, 180, _entry("shared-ac", ledger_time_text="170"))
    chain_b = _window("B", 149, 220, _entry("shared-ac", ledger_time_text="170"))
    chain_c_ok = _window("C", 180, 260, _entry("late", ledger_time_text="250"))
    chain_c_bad = _window("C", 160, 260)

    ok_proof = certify_native_window(
        (chain_a, chain_b, chain_c_ok),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("5"),
    )
    bad_proof = certify_native_window(
        (chain_a, chain_b, chain_c_bad),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("5"),
    )

    assert ok_proof.certified is True
    assert ok_proof.overlap_mismatch_ids == ()
    assert bad_proof.certified is False
    assert bad_proof.reason == "window_chain_overlap_mismatch"
    assert bad_proof.overlap_mismatch_ids == ("shared-ac",)


def test_checks_expected_credential_and_cross_chain_credential() -> None:
    """Refuse otherwise complete coverage under a different credential identity.

    Given: A chain conflicting with expected_scope and two chains with differing credentials.
    When: certify_native_window checks credential binding.
    Then: Both fail with credential_scope_mismatch.
    """
    first = _chain(_receipt("first"))
    second = _chain(_receipt("second", scope=_scope(credential_public_id="new revision")))

    from_wrong_credential = certify_native_window(
        (first,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        expected_scope=replace(_SCOPE, account_id="another"),
    )
    across_credentials = certify_native_window(
        (first, second), wallet_public_id=_WALLET, settle_margin_seconds=Decimal("1")
    )

    assert from_wrong_credential.reason == across_credentials.reason == "credential_scope_mismatch"


@pytest.mark.parametrize(
    "entry",
    [
        None,
        _entry(extra="field"),
        {key: value for key, value in _entry().items() if key != "aclass"},
        _entry(asset=None),
        _entry(venue_ledger_id=""),
        _entry(venue_ledger_id=" posting"),
        _entry(ledger_time_text="1e2"),
        _entry(ledger_time_text=" 150"),
        _entry(ledger_time_text="150."),
        _entry(ledger_time_text="١٥٠"),
        _entry(ledger_time_text="150." + "0" * 61),
    ],
)
def test_rejects_malformed_posting_fields(entry: JsonValue) -> None:
    """Reject extra, missing, non-string, padded, and malformed wire fields.

    Given: Posting objects with extra or missing keys, bad types, padding, or bad timestamps.
    When: certify_native_window parses each posting entry.
    Then: It rejects them with malformed_pages_json.
    """
    assert _prove(_receipt(pages=[_page(entry)])).reason == "malformed_pages_json"


@pytest.mark.parametrize(
    ("stamp", "reason"),
    [
        ("-1.0", "entry_outside_window"),
        ("98.99999999999999999999999999999999999999", "entry_outside_window"),
        ("99", "entry_outside_window"),
        ("99.0000", "entry_outside_window"),
        ("99.00000000000000000000000000000000000001", None),
        ("200", None),
        ("200.0000", None),
        ("200.001", "entry_outside_window"),
        ("201", "entry_outside_window"),
    ],
)
def test_uses_native_exclusive_start_and_inclusive_end_window(
    stamp: str, reason: str | None
) -> None:
    """Match Kraken's native ``(start, end]`` decimal window at both edges.

    Given: Postings at exact window_start, inside the window, at window_end, and past window_end.
    When: certify_native_window checks wire interval membership.
    Then: Only stamps strictly above window_start and at or below window_end are accepted.
    """
    proof = _prove(_receipt(pages=[_page(_entry(ledger_time_text=stamp))]))

    assert proof.reason == reason


def test_separates_lower_overfetch_from_coverage_and_still_detects_conflict() -> None:
    """Retain lower-overfetch rows without counting them as replay coverage.

    Given: A deposit in (window_start, logical_start_second) and a covered trade at logical_start_second.
    When: certify_native_window runs against matching and mutated stored_entries.
    Then: Clean runs expose the deposit only in overfetch_postings; mutations flag conflict.
    """
    overfetch_deposit = _entry(
        "prior-deposit", ledger_time_text="99.5", ledger_type="deposit", subtype=""
    )
    covered_trade = _entry("posting", ledger_time_text="100")
    chain = _chain(_receipt(pages=[_page(overfetch_deposit, covered_trade)]))
    outside_stored = replace(_stored(), venue_ledger_id="old", ledger_time_text="99.5")
    mutated_overfetch = replace(
        _stored(),
        venue_ledger_id="prior-deposit",
        ledger_time_text="99.5",
        ledger_type="deposit",
        subtype="",
        amount_text="2.00",
    )

    clean = certify_native_window(
        (chain,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(outside_stored,),
    )
    conflict = certify_native_window(
        (chain,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(mutated_overfetch,),
    )

    assert clean.certified is True
    assert [row.venue_ledger_id for row in clean.postings] == ["posting"]
    assert [row.venue_ledger_id for row in clean.overfetch_postings] == ["prior-deposit"]
    assert clean.unsupported_ids == ()
    assert conflict.certified is False
    assert conflict.reason == "source_version_conflict"
    assert conflict.conflicting_ids == ("prior-deposit",)


def test_refuses_missing_stored_posting_in_covered_interval() -> None:
    """Fail closed when a stored posting in ``[logical_start, wire_end]`` is absent.

    Given: Same-scope stored rows missing from receipts or carrying unparseable times.
    When: certify_native_window runs over clean and Flexline chains.
    Then: It returns stored_posting_missing with priority over flexline_posting_unsupported.
    """
    chain = _chain(_receipt(pages=[_page(_entry("posting"))]))
    missing = replace(_stored(), venue_ledger_id="missing-row", ledger_time_text="150")
    bad_time = replace(_stored(), venue_ledger_id="bad-time", ledger_time_text="not-a-decimal")
    flexline = _chain(
        _receipt(pages=[_page(_entry("flex", ledger_type="flexlineinterest", subtype=""))])
    )

    absent = certify_native_window(
        (chain,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(_stored(), missing, bad_time),
    )
    over_flex = certify_native_window(
        (flexline,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(missing,),
    )

    assert absent.certified is False
    assert absent.reason == "stored_posting_missing"
    assert absent.missing_stored_ids == ("missing-row", "bad-time")
    assert over_flex.reason == "stored_posting_missing"
    assert over_flex.flexline_ids == ("flex",)


def test_deduplicates_across_chains_in_first_seen_order() -> None:
    """Preserve the first posting provenance independently of replay order.

    Given: Two overlapping chains carrying identical postings in repeated orders.
    When: certify_native_window deduplicates the combined rows.
    Then: First-seen order and originating observation IDs are preserved with duplicate_ids.
    """
    first = _chain(_receipt("first", pages=[_page(_entry("later-repeat"), _entry("posting"))]))
    second = _chain(
        _receipt(
            "second", pages=[_page(_entry("posting"), _entry("later-repeat"), _entry("posting"))]
        )
    )
    proof = certify_native_window(
        (first, second),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(_stored(),),
    )

    assert proof.certified is True
    assert proof.duplicate_ids == ("later-repeat", "posting")
    assert tuple(row.venue_ledger_id for row in proof.postings) == ("later-repeat", "posting")
    assert tuple(row.observation_id for row in proof.postings) == ("first", "first")
    assert proof.conflicting_ids == ()


@pytest.mark.parametrize(
    "changed_field",
    [
        {"refid": "different"},
        {"ledger_time_text": "150.25"},
        {"ledger_type": "margin"},
        {"subtype": ""},
        {"aclass": "token"},
        {"asset": "CAD"},
        {"amount_text": "1.0"},
        {"fee_text": "0.0010"},
        {"balance_text": "3.01"},
    ],
)
def test_compares_all_nine_source_strings_verbatim(changed_field: JsonObject) -> None:
    """Flag even numerically equivalent time and amount text as conflicting versions.

    Given: Stored and observed postings differing in any one of the nine immutable string fields.
    When: certify_native_window compares verbatim signatures.
    Then: It refuses with source_version_conflict and names the posting ID.
    """
    chain = _chain(_receipt(pages=[_page(_entry(**changed_field))]))

    proof = certify_native_window(
        (chain,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(_stored(),),
    )

    assert proof.certified is False
    assert proof.reason == "source_version_conflict"
    assert proof.conflicting_ids == ("posting",)
    assert proof.duplicate_ids == ()


def test_ignores_out_of_scope_stored_rows_and_retains_all_same_scope_versions() -> None:
    """Compare every stored version for the requested wallet, exchange and mode.

    Given: Out-of-scope altered stored rows alongside an in-scope conflicting stored row.
    When: certify_native_window filters stored_entries by wallet, exchange, and mode.
    Then: Out-of-scope rows are ignored while in-scope conflicts refuse.
    """
    chain = _chain(_receipt(pages=[_page(_entry())]))
    changed = replace(_stored(), amount_text="2")
    other_scope = (
        replace(changed, wallet_public_id=_OTHER_WALLET),
        replace(changed, exchange="other"),
        replace(changed, mode="paper"),
    )

    ignored = certify_native_window(
        (chain,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=other_scope,
    )
    detected = certify_native_window(
        (chain,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(changed, *other_scope, _stored()),
    )

    assert ignored.certified is True
    assert detected.reason == "source_version_conflict"
    assert detected.conflicting_ids == ("posting",)


def test_prioritizes_conflict_and_classifies_discarded_versions() -> None:
    """Report all diagnostics even when one posting has multiple versions.

    Given: Overlapping chains where one posting ID appears as both trade and repeated Flexline.
    When: certify_native_window diagnoses conflicts and posting types.
    Then: It prioritizes source_version_conflict while populating all diagnostic ID tuples.
    """
    flexline = _entry("posting", ledger_type="flexlineinterest", subtype="")
    original = _entry()
    first = _chain(_receipt("first", pages=[_page(original)]))
    second = _chain(_receipt("second", pages=[_page(flexline, flexline, original)]))

    proof = certify_native_window(
        (first, second), wallet_public_id=_WALLET, settle_margin_seconds=Decimal("1")
    )

    assert proof.reason == "source_version_conflict"
    assert proof.certified is False
    assert proof.conflicting_ids == proof.duplicate_ids == ("posting",)
    assert proof.flexline_ids == proof.unsupported_ids == ("posting",)
    assert proof.postings == (replace(_stored(), observed_at=_STARTED, observation_id="first"),)


def test_reports_duplicates_of_a_conflicting_version() -> None:
    """Track a repeat even when the repeated version was absent from the first-seen copy.

    Given: One original posting followed by two identical mutated copies sharing its ID.
    When: certify_native_window checks versions and duplicates.
    Then: Both duplicate_ids and conflicting_ids report the posting ID.
    """
    changed = _entry(amount_text="2")
    proof = _prove(_receipt(pages=[_page(_entry(), changed, changed)]))

    assert proof.reason == "source_version_conflict"
    assert proof.duplicate_ids == proof.conflicting_ids == ("posting",)


@pytest.mark.parametrize("kind", ["flexlinetransfer", "flexlineinterest"])
def test_prioritizes_flexline_over_other_unsupported_postings(kind: str) -> None:
    """Keep both diagnostic lists even when the flexline reason takes priority.

    Given: Both a deposit posting and a flexlinetransfer or flexlineinterest posting.
    When: certify_native_window classifies posting types.
    Then: It reports flexline_posting_unsupported while listing both IDs in unsupported_ids.
    """
    deposit = _entry("deposit", ledger_type="deposit", subtype="")
    flexline = _entry("flexline", ledger_type=kind, subtype="")
    proof = _prove(_receipt(pages=[_page(deposit, flexline)]))

    assert proof.reason == "flexline_posting_unsupported"
    assert proof.flexline_ids == ("flexline",)
    assert proof.unsupported_ids == ("deposit", "flexline")


@pytest.mark.parametrize(
    ("ledger_type", "subtype", "aclass", "reason"),
    [
        ("trade", "tradespot", "currency", None),
        ("margin", "", "currency", None),
        ("collateralconversion", "", "currency", None),
        ("rollover", "", "currency", None),
        ("settled", "", "currency", None),
        ("derivativesfuturestrade", "", "currency", None),
        ("derivativesfundingratechange", "", "currency", None),
        ("derivativesflexconversion", "", "currency", None),
        ("derivativesfuturestrade", "spotfromfutures", "currency", "unsupported_posting"),
        ("derivativesfuturestrade", "", "tokenized_asset", "unsupported_posting"),
        ("derivativesfundingratechange", "transfer", "currency", "unsupported_posting"),
        ("derivativesflexconversion", "", "token", "unsupported_posting"),
        ("derivativescrossexchangetransfer", "", "currency", "unsupported_posting"),
        ("transfer", "", "currency", "unsupported_posting"),
        ("transfer", "spotfromfutures", "currency", "unsupported_posting"),
        ("trade", "", "currency", "unsupported_posting"),
        ("margin", "tradespot", "currency", "unsupported_posting"),
        ("deposit", "", "currency", "unsupported_posting"),
        ("earn", "", "currency", "unsupported_posting"),
        ("staking", "", "currency", None),
        ("staking", "stakingfromspot", "currency", "unsupported_posting"),
        ("staking", "bonding", "currency", "unsupported_posting"),
        ("staking", "", "tokenized_asset", "unsupported_posting"),
    ],
)
def test_applies_the_posting_type_subtype_allowlist(
    ledger_type: str, subtype: str, aclass: str, reason: str | None
) -> None:
    """Apply the supported pairs and exact futures result and reward shapes without normalization.

    Given: Postings covering supported and unsupported (ledger_type, subtype, aclass) shapes.
    When: certify_native_window checks the allowlist and the futures-result and reward classifiers.
    Then: Only exact allowlisted pairs and currency futures results or rewards without a subtype
        certify, and every other posting is listed as unsupported.

    Args:
        ledger_type: Native Kraken ledger type string.
        subtype: Native Kraken ledger subtype string.
        aclass: Native Kraken asset class string.
        reason: Expected refusal reason, or None when the posting certifies.
    """
    proof = _prove(
        _receipt(pages=[_page(_entry(ledger_type=ledger_type, subtype=subtype, aclass=aclass))])
    )

    assert proof.reason == reason
    assert proof.certified is (reason is None)
    assert proof.unsupported_ids == (() if reason is None else ("posting",))


@pytest.mark.parametrize(
    ("amount", "fee", "certified"),
    [
        ("1.00", "0.00", True),
        ("1.00", "0.99", True),
        ("1.00", "1.0", False),
        ("1.00", "-0.01", False),
        ("0.00", "0.00", False),
        ("-1.00", "0.00", False),
        ("NaN", "0.00", False),
        ("1e3", "0.00", False),
        ("1.00", "", False),
    ],
)
def test_staking_entry_needs_a_credit_after_its_fee(amount: str, fee: str, certified: bool) -> None:
    """Certify a reward with or without a fee and refuse an entry that only looks like one.

    Given: A currency staking entry without a subtype, with one amount and one fee.
    When: certify_native_window classifies it.
    Then: It certifies only if both are plain numbers and the fee leaves a part of the amount.
    """
    entry = _entry(ledger_type="staking", subtype="", amount_text=amount, fee_text=fee)
    proof = _prove(_receipt(pages=[_page(entry)]))

    assert proof.certified is certified
    assert proof.reason == (None if certified else "unsupported_posting")
    assert proof.unsupported_ids == (() if certified else ("posting",))


def test_retains_futures_results_in_completeness_proofs() -> None:
    """Keep futures-wallet result postings inside version, overlap, and stored-row proofs.

    Given: Native chains containing futures-wallet result rows in overfetch and covered spans.
    When: certify_native_window checks clean, mutated-version, missing-stored, and overlap cases.
    Then: Clean chains certify while retaining the rows, and every completeness defect refuses.
    """
    overfetch_fut = _entry(
        "fut-overfetch",
        ledger_time_text="99.5000",
        ledger_type="derivativesflexconversion",
        subtype="",
        asset="ZUSD",
        balance_text="40.0000",
    )
    covered_fut = _entry(
        "fut-trade",
        ledger_time_text="170.0000",
        ledger_type="derivativesfuturestrade",
        subtype="",
        asset="ZUSD",
        balance_text="39.8500",
    )
    funding_fut = _entry(
        "fut-funding",
        ledger_time_text="180.0000",
        ledger_type="derivativesfundingratechange",
        subtype="",
        asset="ZUSD",
        balance_text="39.8400",
    )
    stored_fut = replace(
        _stored(),
        venue_ledger_id="fut-trade",
        ledger_time_text="170.0000",
        ledger_type="derivativesfuturestrade",
        subtype="",
        asset="ZUSD",
        balance_text="39.8500",
    )
    chain = _chain(_receipt(pages=[_page(overfetch_fut, covered_fut, funding_fut)]))

    clean = certify_native_window(
        (chain,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(stored_fut,),
    )
    mutated = certify_native_window(
        (chain,),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(replace(stored_fut, balance_text="39.9999"),),
    )
    missing = certify_native_window(
        (_chain(_receipt(pages=[_page(funding_fut)])),),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
        stored_entries=(stored_fut,),
    )
    read_b = _EPOCH + timedelta(seconds=400)
    overlapping_without_fut = _chain(
        replace(
            _receipt(
                "second",
                logical_start_second=150,
                pages=[
                    _page(
                        funding_fut,
                        requested_at=read_b.isoformat(),
                        completed_at=(read_b + timedelta(seconds=1)).isoformat(),
                    )
                ],
            ),
            window_start=149,
            window_end=260,
            started_at=read_b,
            completed_at=read_b + timedelta(seconds=1),
        )
    )
    overlap_bad = certify_native_window(
        (chain, overlapping_without_fut),
        wallet_public_id=_WALLET,
        settle_margin_seconds=Decimal("1"),
    )

    assert clean.certified is True
    assert clean.unsupported_ids == ()
    assert [row.venue_ledger_id for row in clean.overfetch_postings] == ["fut-overfetch"]
    assert [row.venue_ledger_id for row in clean.postings] == ["fut-trade", "fut-funding"]
    assert mutated.certified is False
    assert mutated.reason == "source_version_conflict"
    assert mutated.conflicting_ids == ("fut-trade",)
    assert missing.certified is False
    assert missing.reason == "stored_posting_missing"
    assert missing.missing_stored_ids == ("fut-trade",)
    assert overlap_bad.certified is False
    assert overlap_bad.reason == "window_chain_overlap_mismatch"
    assert overlap_bad.overlap_mismatch_ids == ("fut-trade",)


@pytest.mark.parametrize(
    "timing",
    [
        replace(_timing(), last_account_read_completed_at=_STARTED.replace(tzinfo=None)),
        replace(_timing(), balance_started_at=_STARTED.replace(tzinfo=None)),
        replace(_timing(), first_requested_at=_STARTED.replace(tzinfo=None)),
        replace(_timing(), terminal_requested_at=_STARTED.replace(tzinfo=None)),
        replace(
            _timing(),
            balance_started_at=_EPOCH + timedelta(seconds=201),
            last_account_read_completed_at=_EPOCH + timedelta(seconds=200),
        ),
        replace(
            _timing(),
            first_requested_at=_EPOCH + timedelta(seconds=202),
            terminal_requested_at=_EPOCH + timedelta(seconds=201),
        ),
        replace(_timing(), balance_started_at=cast(datetime, None)),
        replace(_timing(), settle_margin_seconds=cast(Decimal, "0.5")),
        replace(_timing(), settle_margin_seconds=Decimal("NaN")),
        replace(_timing(), settle_margin_seconds=Decimal("sNaN")),
        replace(_timing(), settle_margin_seconds=Decimal("Infinity")),
        replace(_timing(), settle_margin_seconds=Decimal("-0.0001")),
        replace(_timing(), wire_start_second=-1),
        replace(_timing(), wire_start_second=200),
        replace(_timing(), wire_start_second=True),
        replace(_timing(), wire_end_second=-1),
        replace(_timing(), wire_end_second=True),
        replace(_timing(), watermark_before=True),
        replace(_timing(), watermark_after=False),
    ],
)
def test_rejects_invalid_timing_inputs_first(timing: CutTimingInput) -> None:
    """Require timezone-aware reads and finite, nonnegative timing inputs.

    Given: CutTimingInput values with naive clocks, reversed pairs, bad margins, or invalid ints.
    When: check_cut_timing validates the inputs before arithmetic.
    Then: Every invalid input returns invalid_cut_timing.
    """
    assert check_cut_timing(timing) == "invalid_cut_timing"


@pytest.mark.parametrize(
    ("timing", "reason"),
    [
        (
            replace(
                _timing(), watermark_after=33, wire_end_second=199, posting_times_text=("NaN",)
            ),
            "cut_local_prefix_moved",
        ),
        (
            replace(
                _timing(),
                last_account_read_completed_at=_EPOCH
                + timedelta(seconds=200, microseconds=800_000),
            ),
            "cut_window_before_balance",
        ),
        (
            replace(
                _timing(),
                last_account_read_completed_at=_EPOCH + timedelta(seconds=200, microseconds=1),
            ),
            "cut_window_before_balance",
        ),
        (
            replace(
                _timing(),
                first_requested_at=_timing().first_requested_at - timedelta(microseconds=1),
            ),
            "cut_window_not_settled",
        ),
        (
            replace(
                _timing(),
                first_requested_at=_timing().first_requested_at - timedelta(microseconds=1),
                terminal_requested_at=_timing().terminal_requested_at + timedelta(seconds=10),
            ),
            "cut_window_not_settled",
        ),
        (
            replace(_timing(), settle_margin_seconds=Decimal("1.25000000000000000000000000001")),
            "cut_window_not_settled",
        ),
        (
            replace(
                _timing(),
                wire_start_second=199,
                wire_end_second=260,
                last_account_read_completed_at=_EPOCH + timedelta(seconds=252),
                balance_started_at=_EPOCH + timedelta(seconds=251),
                first_requested_at=_EPOCH + timedelta(seconds=400),
                terminal_requested_at=_EPOCH + timedelta(seconds=400),
                settle_margin_seconds=Decimal("60"),
            ),
            "cut_band_outside_window",
        ),
        (
            replace(
                _timing(),
                wire_start_second=199,
                wire_end_second=260,
                last_account_read_completed_at=_EPOCH + timedelta(seconds=259),
                balance_started_at=_EPOCH + timedelta(seconds=259),
                first_requested_at=_EPOCH + timedelta(seconds=400),
                terminal_requested_at=_EPOCH + timedelta(seconds=400),
                settle_margin_seconds=Decimal("60"),
            ),
            "cut_band_outside_window",
        ),
        (_timing(), None),
    ],
)
def test_closing_cut_gate_order_and_exact_settle_boundary(
    timing: CutTimingInput, reason: str | None
) -> None:
    """Evaluate the watermark before coverage and require the exact settling margin.

    Given: CutTimingInput cases exercising watermark, read completion, settle margin, and lower bound.
    When: check_cut_timing evaluates the cut gates in order.
    Then: Each unsafe case returns its exact refusal reason and safe cuts return None.
    """
    assert check_cut_timing(timing) == reason


@pytest.mark.parametrize(
    ("stamps", "reason"),
    [
        (("197.99999999999999999999999999999999999999999", "200.000001", "202.25"), None),
        (("198",), "cut_not_quiescent"),
        (("200.000001", "200"), "cut_not_quiescent"),
        (("199.99999999999999999999999999999999999999999",), "cut_not_quiescent"),
        (("NaN", "198"), "invalid_decimal"),
        (("198", "NaN"), "cut_not_quiescent"),
        (("1e2",), "invalid_decimal"),
        ((cast(str, 198),), "invalid_decimal"),
    ],
)
def test_quiet_band_includes_start_and_exact_wire_end(
    stamps: tuple[str, ...], reason: str | None
) -> None:
    """Use exact closed upper bound ``wire_end_second`` and return first refusal.

    Given: Posting timestamps around the quiet band edges and invalid strings under Decimal prec 3.
    When: check_cut_timing evaluates the quiet band.
    Then: Postings at or inside the closed upper bound refuse and out-of-band stamps pass.
    """
    with localcontext() as context:
        context.prec = 3
        assert check_cut_timing(replace(_timing(), posting_times_text=stamps)) == reason


def test_epoch_arithmetic_handles_remote_dates_and_timezone_offsets() -> None:
    """Compare remote dates and pre-epoch reads at exact microsecond precision.

    Given: Far-future timezone-offset reads and pre-epoch/near-epoch timing inputs.
    When: check_cut_timing compares timestamps at microsecond precision.
    Then: Far-future boundaries and pre-epoch quiet-band edges return exact outcomes.
    """
    far_end = datetime(9999, 12, 31, 23, 59, 57, tzinfo=UTC)
    offset = timezone(timedelta(hours=-2))
    delta = far_end - _EPOCH
    far_second = delta.days * 86_400 + delta.seconds
    far_read = far_end.astimezone(offset)
    far_timing = replace(
        _timing(),
        wire_end_second=far_second,
        last_account_read_completed_at=far_read,
        first_requested_at=far_end + timedelta(microseconds=1),
        terminal_requested_at=far_end + timedelta(microseconds=1),
        settle_margin_seconds=Decimal("0.000001"),
        balance_started_at=far_end,
        posting_times_text=(f"{far_second - 1}.999999",),
    )
    pre_epoch = replace(
        _timing(),
        wire_start_second=0,
        wire_end_second=1,
        last_account_read_completed_at=_EPOCH - timedelta(microseconds=1),
        balance_started_at=_EPOCH - timedelta(microseconds=1),
        first_requested_at=_EPOCH + timedelta(seconds=1),
        terminal_requested_at=_EPOCH + timedelta(seconds=1),
        settle_margin_seconds=Decimal("0"),
        posting_times_text=("-0.000002", "0.000001"),
    )
    just_inside_epoch = replace(
        pre_epoch,
        last_account_read_completed_at=_EPOCH + timedelta(microseconds=1),
        balance_started_at=_EPOCH + timedelta(microseconds=1),
        posting_times_text=("-0.000002", "0.000000"),
    )

    assert check_cut_timing(far_timing) == "cut_not_quiescent"
    assert (
        check_cut_timing(
            replace(far_timing, last_account_read_completed_at=far_end + timedelta(microseconds=1))
        )
        == "cut_window_before_balance"
    )
    assert check_cut_timing(pre_epoch) == "cut_band_outside_window"
    assert check_cut_timing(just_inside_epoch) is None
