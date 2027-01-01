"""Check a Spot cash opening against its latest witnessed ledger balances."""

import json
import re
from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal

from snapper.application.portfolio.margin_cash_assets import read_cash_balances
from snapper.application.portfolio.margin_cut_capture import MarginCutCapture
from snapper.application.portfolio.margin_native_window import NativeWindowProof
from snapper.core.json_types import JsonValue
from snapper.core.live_loss_risk import is_derivatives_ledger_result
from snapper.data.venue_ledger_store import VenueLedgerEntryRecord

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MICROSECOND = timedelta(microseconds=1)
_DECIMAL = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
_LIVE_SPOT = ("kraken", "live")
_SCOPE_UNPROVEN = "cash_opening_ledger_scope_unproven"
_BALANCE_INVALID = "cash_opening_ledger_balance_invalid"


class _OpeningLedgerRefusalError(ValueError):
    """A bounded refusal without raw account identifiers or amounts."""


def _decimal(value: object, reason: str) -> Decimal:
    """Parse bounded plain decimal text without floats or context rounding."""
    if not isinstance(value, str) or len(value) > 64 or _DECIMAL.fullmatch(value) is None:
        raise _OpeningLedgerRefusalError(reason)
    return Decimal(value)


def _epoch_seconds(value: datetime) -> Decimal:
    """Convert an aware nonnegative epoch clock to exact fractional seconds."""
    micros = (value - _EPOCH) // _MICROSECOND
    return Decimal(f"{micros // 1_000_000}.{micros % 1_000_000:06d}")


def _witness_bounds(
    capture: MarginCutCapture, history: NativeWindowProof
) -> tuple[Decimal, int, int]:
    """Require a certified same-account history from the witness through the capture."""
    witness, start, end = (
        history.witness_since,
        history.logical_start_second,
        history.wire_end_second,
    )
    if (
        history.certified is not True
        or history.reason is not None
        or (history.wallet_public_id, history.exchange, history.mode)
        != (capture.wallet_public_id, *_LIVE_SPOT)
        or history.scope != capture.scope
        or not history.terminal_observation_id
        or history.chain_terminal_ids[-1:] != (history.terminal_observation_id,)
        or witness is None
        or witness.utcoffset() is None
        or capture.started_at.utcoffset() is None
        or capture.completed_at.utcoffset() is None
        or not _EPOCH <= witness <= capture.started_at <= capture.completed_at
        or type(start) is not int
        or type(end) is not int
    ):
        raise _OpeningLedgerRefusalError(_SCOPE_UNPROVEN)
    instant = _epoch_seconds(witness)
    if not 0 <= start <= instant <= _epoch_seconds(capture.completed_at) <= end:
        raise _OpeningLedgerRefusalError(_SCOPE_UNPROVEN)
    return instant, start, end


def _latest_postings(
    capture: MarginCutCapture, history: NativeWindowProof
) -> dict[str, tuple[Decimal, list[VenueLedgerEntryRecord]]]:
    """Keep every posting at each raw asset's final exact witnessed instant."""
    witness, start, end = _witness_bounds(capture, history)
    latest: dict[str, tuple[Decimal, list[VenueLedgerEntryRecord]]] = {}
    for row in history.postings:
        if (row.wallet_public_id, row.exchange, row.mode) != (
            capture.wallet_public_id,
            *_LIVE_SPOT,
        ):
            raise _OpeningLedgerRefusalError(_SCOPE_UNPROVEN)
        stamp = _decimal(row.ledger_time_text, "cash_opening_ledger_posting_invalid")
        if not start <= stamp <= end:
            raise _OpeningLedgerRefusalError("cash_opening_ledger_posting_invalid")
        if stamp < witness:
            continue
        if not row.asset or row.asset != row.asset.strip():
            raise _OpeningLedgerRefusalError("cash_opening_ledger_posting_invalid")
        if is_derivatives_ledger_result(row.ledger_type, row.subtype, row.aclass):
            continue
        previous = latest.get(row.asset)
        if previous is None or stamp > previous[0]:
            latest[row.asset] = (stamp, [row])
        elif stamp == previous[0]:
            previous[1].append(row)
    return latest


def _final_total(rows: list[VenueLedgerEntryRecord]) -> Decimal:
    """Check that all tied final rows are Spot trades or rewards and name one balance."""
    totals: set[Decimal] = set()
    for row in rows:
        traded = (row.ledger_type, row.subtype, row.aclass) == ("trade", "tradespot", "currency")
        if not (traded or row.is_staking_reward):
            raise _OpeningLedgerRefusalError("cash_opening_ledger_posting_unsupported")
        totals.add(_decimal(row.balance_text, _BALANCE_INVALID))
    if len(totals) != 1:
        raise _OpeningLedgerRefusalError("cash_opening_ledger_balance_conflict")
    return next(iter(totals))


def _require_listed_asset(asset: str, native_assets: Mapping[str, JsonValue] | None) -> None:
    """Refuse witnessed Spot postings in assets not in the asset catalogue."""
    if native_assets is None:
        return
    listed = read_cash_balances({asset: {"balance": "1", "hold_trade": "0"}}, native_assets)
    if listed.reason is not None:
        raise _OpeningLedgerRefusalError(listed.reason)


def check_margin_cash_opening_ledger_balances(
    capture: MarginCutCapture,
    history: NativeWindowProof,
    *,
    native_assets: Mapping[str, JsonValue] | None = None,
) -> str | None:
    """Compare each final witnessed Spot ledger total with BalanceEx for the same raw asset.

    A missing raw asset is compatible with a final zero. An asset with no
    witnessed Spot postings relies on the separate account snapshot checks.
    Futures-wallet result postings do not move Spot cash and are excluded.

    Args:
        capture: Original Kraken BalanceEx capture for the proposed opening.
        history: Certified dated native history through that capture.
        native_assets: Optional asset catalogue to reject postings in assets not in it.

    Returns:
        A stable refusal reason when the opening is inconsistent, otherwise None.
    """
    try:
        latest = _latest_postings(capture, history)
        if not latest:
            return None
        balances = capture.balances()
        if not isinstance(balances, dict):
            return _BALANCE_INVALID
        for asset, (_, rows) in latest.items():
            total = _final_total(rows)
            _require_listed_asset(asset, native_assets)
            if asset not in balances:
                if total != 0:
                    return "cash_opening_ledger_asset_missing"
                continue
            raw = balances[asset]
            if not isinstance(raw, dict):
                return _BALANCE_INVALID
            if total != _decimal(raw.get("balance"), _BALANCE_INVALID):
                return "cash_opening_ledger_balance_mismatch"
    except _OpeningLedgerRefusalError as exc:
        return str(exc)
    except json.JSONDecodeError:
        return _BALANCE_INVALID
    return None
