"""Read-surface mapping for venue account truth (PnL Phase 3).

Maps a stored ``venue_account_states`` row into its fail-closed API response:
it derives the EFFECTIVE status (staleness/clock over the raw stored value),
STRICTLY revalidates the stored JSON payloads at read time (rejecting non-finite
numbers, wrong types, empty/absent currency codes and unknown position sides —
not just malformed JSON), independently re-checks the observed-row coherence
invariants the DB CHECKs enforce, and honors loader-detected active-row
multiplicity. A validation failure or ambiguous active identity marks the whole
state ``corrupt`` and clears the balances/positions; stale and future-clock rows
also remain non-authoritative. Shared by the REST and MCP read surfaces so both
label truth identically.
"""

import json
import math
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import cast

from snapper.api.schemas.portfolio import PortfolioReconciliationView
from snapper.application.portfolio.account_status import derive_effective_account_status
from snapper.application.portfolio.reconciliation_view import no_portfolio_reconciliation_view
from snapper.core.types import OrderExchange
from snapper.data.repository_types import VenueAccountStateRow
from snapper.interface.websocket.schemas import ExecutionMode
from snapper.messaging.schemas.data import AccountBalanceEntry
from snapper.messaging.schemas.data import AccountPositionEntry
from snapper.messaging.schemas.data import PortfolioAccountState

EFFECTIVE_CORRUPT = "corrupt"
"""A row failed validation or belongs to an ambiguous active identity.

The resulting account presentation is never authoritative.
"""

_PAYLOAD_NOT_A_LIST_MSG = "account payload is not a JSON list"
_PAYLOAD_ENTRY_NOT_OBJECT_MSG = "account payload entry is not a JSON object"
_NOT_FINITE_NUMBER_MSG = "account payload number is missing or not finite"
_BAD_CURRENCY_MSG = "account balance currency is not a non-empty string"
_BAD_SYMBOL_MSG = "account position symbol is not a non-empty string"
_BAD_SIDE_MSG = "account position side is not buy/sell"
_BAD_TIMESTAMP_MSG = "account position timestamp is not an ISO string"
_VALID_SIDES = ("buy", "sell")


def _finite_number(value: object) -> float:
    """Coerce a JSON number to a finite float, rejecting anything else.

    Strict on purpose: a ``bool`` (which ``float()`` would silently turn into
    1.0/0.0), a numeric STRING, or a non-finite value (``inf``/``nan``, e.g.
    ``1e400``) is a corrupt payload, never an authoritative balance/price.

    Args:
        value: The raw JSON value.

    Returns:
        The finite float.

    Raises:
        ValueError: When the value is not a finite int/float.
    """
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError(_NOT_FINITE_NUMBER_MSG)
    number = float(value)
    if not math.isfinite(number):
        raise ValueError(_NOT_FINITE_NUMBER_MSG)
    return number


def _parse_balance_entry(item: object) -> AccountBalanceEntry:
    """Validate and project one stored native balance entry."""
    if not isinstance(item, dict):
        raise ValueError(_PAYLOAD_ENTRY_NOT_OBJECT_MSG)
    currency = item.get("currency")
    if not isinstance(currency, str) or not currency:
        raise ValueError(_BAD_CURRENCY_MSG)
    free = item.get("free")
    used = item.get("used")
    total = _finite_number(item.get("total"))
    total_decimal = _balance_decimal(item.get("total_decimal"), total)
    free_number = None if free is None else _finite_number(free)
    used_number = None if used is None else _finite_number(used)
    free_decimal = _balance_decimal(item.get("free_decimal"), free_number)
    used_decimal = _balance_decimal(item.get("used_decimal"), used_number)
    provenance = item.get("numeric_provenance", "legacy_float")
    if provenance not in ("venue_raw", "legacy_float"):
        raise ValueError("balance numeric provenance is invalid")
    decimals = (total_decimal, free_decimal, used_decimal)
    if any(value is not None for value in decimals) and provenance != "venue_raw":
        raise ValueError("raw balance decimal requires venue provenance")
    return AccountBalanceEntry(
        currency=currency,
        total=total,
        free=free_number,
        used=used_number,
        total_decimal=total_decimal,
        free_decimal=free_decimal,
        used_decimal=used_decimal,
        numeric_provenance=provenance,
    )


def _parse_balances(raw: str) -> list[AccountBalanceEntry]:
    """Strictly parse the stored balances JSON into typed entries.

    Args:
        raw: The stored ``balances_json`` string.

    Returns:
        The parsed native balance entries.

    Raises:
        ValueError: When the payload is not a list of well-formed objects, a
            currency is not a non-empty string, or a number is non-finite.
        json.JSONDecodeError: When the payload is not valid JSON.
    """
    data = json.loads(raw)
    if not isinstance(data, list):
        raise ValueError(_PAYLOAD_NOT_A_LIST_MSG)
    return [_parse_balance_entry(item) for item in data]


def _balance_decimal(value: object, companion: float | None) -> str | None:
    """Validate one optional raw balance decimal against its float companion."""
    if value is None:
        return None
    if not isinstance(value, str) or not value or companion is None:
        raise ValueError("raw balance decimal is invalid")
    try:
        parsed = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("raw balance decimal is malformed") from exc
    if not parsed.is_finite() or float(parsed) != companion:
        raise ValueError("raw balance decimal conflicts with its float companion")
    return value


def _optional_finite_number(item: dict[str, object], key: str) -> float | None:
    """Require explicit key presence while permitting explicit JSON ``null``."""
    if key not in item:
        raise ValueError(_NOT_FINITE_NUMBER_MSG)
    value = item[key]
    if value is None:
        return None
    return _finite_number(value)


def _position_mark(item: dict[str, object]) -> tuple[float | None, str | None, datetime | None]:
    """Keep legacy untimed marks and suppress a mark whose stated time is unusable."""
    price = _optional_finite_number(item, "mark_price")
    source = item.get("mark_source")
    if source is not None and (not isinstance(source, str) or not source):
        raise ValueError("account position mark_source must be a non-empty string or null")
    raw = item.get("mark_as_of")
    if raw is None:
        return price, source, None
    if not isinstance(raw, str):
        raise ValueError("account position mark_as_of must be a string or null")
    try:
        instant = datetime.fromisoformat(raw)
        if instant.tzinfo is None:
            return None, None, None
        return price, source, instant.astimezone(UTC)
    except (ValueError, OverflowError):
        return None, None, None


def _parse_positions(raw: str) -> list[AccountPositionEntry]:
    """Strictly parse the stored positions JSON into typed entries.

    Args:
        raw: The stored ``open_positions_json`` string.

    Returns:
        The parsed native position entries.

    Raises:
        ValueError: When the payload is not a list of well-formed objects, a
            symbol is not a non-empty string, a side is not buy/sell, a
            timestamp is not an ISO string, or a number is non-finite.
        json.JSONDecodeError: When the payload is not valid JSON.
    """
    data = json.loads(raw)
    if not isinstance(data, list):
        raise ValueError(_PAYLOAD_NOT_A_LIST_MSG)
    entries: list[AccountPositionEntry] = []
    for item in data:
        if not isinstance(item, dict):
            raise ValueError(_PAYLOAD_ENTRY_NOT_OBJECT_MSG)
        symbol = item.get("symbol")
        if not isinstance(symbol, str) or not symbol:
            raise ValueError(_BAD_SYMBOL_MSG)
        side = item.get("side")
        if side not in _VALID_SIDES:
            raise ValueError(_BAD_SIDE_MSG)
        timestamp = item.get("timestamp")
        if not isinstance(timestamp, str):
            raise ValueError(_BAD_TIMESTAMP_MSG)
        mark_price, mark_source, mark_as_of = _position_mark(item)
        entries.append(
            AccountPositionEntry(
                symbol=symbol,
                side=side,
                size=_finite_number(item.get("size")),
                entry_price=_finite_number(item.get("entry_price")),
                mark_price=mark_price,
                mark_source=mark_source,
                mark_as_of=mark_as_of,
                unrealized_pnl=_finite_number(item.get("unrealized_pnl")),
                unrealized_funding=_optional_finite_number(item, "unrealized_funding"),
                timestamp=datetime.fromisoformat(timestamp),
            )
        )
    return entries


def _structural_components_are_coherent(row: VenueAccountStateRow) -> bool:
    """Return whether structurally absent components carry no retained data."""
    if row["valuation_status"] != "native_only":
        return False
    if row["balance_status"] == "unsupported" and (
        row["balances_json"] is not None or row["balance_observed_at"] is not None
    ):
        return False
    return not (
        row["position_status"] in ("not_applicable", "unsupported")
        and (row["open_positions_json"] is not None or row["position_observed_at"] is not None)
    )


def _status_components_are_coherent(row: VenueAccountStateRow) -> bool:
    """Return whether roll-up and component statuses agree with their evidence."""
    if row["sync_status"] == "observed" and row["balance_status"] != "observed":
        return False
    if row["sync_status"] == "observed" and row["position_status"] not in (
        "observed",
        "not_applicable",
    ):
        return False
    if (row["sync_status"] == "simulated" or row["balance_status"] == "simulated") and row[
        "mode"
    ] != "paper":
        return False
    if row["balance_status"] == "observed" and (
        row["balances_json"] is None or row["balance_observed_at"] is None
    ):
        return False
    if row["position_status"] == "observed" and (
        row["open_positions_json"] is None or row["position_observed_at"] is None
    ):
        return False
    return not (row["sync_status"] == "observed" and row["authoritative_until"] is None)


def _payload_sources_are_coherent(row: VenueAccountStateRow) -> bool:
    """Return whether payload presence and current-attempt lineage agree."""
    if (row["balances_json"] is None) != (row["balance_payload_source_observation_id"] is None):
        return False
    if (row["open_positions_json"] is None) != (
        row["position_payload_source_observation_id"] is None
    ):
        return False
    if row["balance_status"] in ("observed", "simulated") and (
        row["balance_payload_source_observation_id"] != row["current_attempt_observation_id"]
    ):
        return False
    return not (
        row["position_status"] == "observed"
        and row["position_payload_source_observation_id"] != row["current_attempt_observation_id"]
    )


def _row_is_coherent(row: VenueAccountStateRow) -> bool:
    """Re-check the observed-row coherence invariants at read time.

    Independent of the DB CHECK constraints (defence in depth against a
    tampered/migrated/bypassed row): an ``observed`` roll-up REQUIRES an
    observed balance and observed/absent positions (so an incoherent roll-up
    can never read authoritative); a ``simulated`` status only rides a paper
    row; an ``observed`` balance/positions component MUST carry its JSON
    payload and observation timestamp; an ``observed`` roll-up MUST carry an
    authority window; a payload and its source observation id are inseparable
    (both-null or both-non-null); and a FRESH (observed/simulated) component's
    payload source MUST be THIS attempt (``current_attempt_observation_id``) —
    a mismatched non-null source is a forged/retained payload masquerading as
    fresh. ``valuation_status`` must be ``native_only`` (Phase 3), and a
    structurally-absent component (``not_applicable``/``unsupported``) must
    carry neither a payload NOR an observation timestamp (the DAL clears both
    on structural absence; a lingering value there is forged/retained). A
    violation is treated as ``corrupt``.

    Args:
        row: The stored account-state row.

    Returns:
        True when the row satisfies every invariant, False otherwise.
    """
    return (
        _structural_components_are_coherent(row)
        and _status_components_are_coherent(row)
        and _payload_sources_are_coherent(row)
    )


def build_portfolio_account_state(
    row: VenueAccountStateRow,
    now: datetime,
    reconciliation: PortfolioReconciliationView | None = None,
    *,
    duplicate_active_rows: bool = False,
) -> PortfolioAccountState:
    """Map a stored account-state row to its fail-closed read response.

    Derives the EFFECTIVE status (stale/clock_error over the stored value),
    strictly revalidates the stored JSON payloads, and re-checks the
    observed-row coherence invariants; a payload that fails to parse, a row
    that violates coherence, OR loader-detected active-row multiplicity marks
    the whole state ``corrupt`` and clears the balances/positions.
    ``is_authoritative`` is True only when the effective status is exactly
    ``observed``.

    Args:
        row: The active ``venue_account_states`` row.
        now: The read instant (for staleness/clock derivation).
        reconciliation: Revalidated reconciliation truth, or None when no
            reconciliation state is available to the caller.
        duplicate_active_rows: Whether the loader found ambiguous active
            account or reconciliation rows for this account identity.

    Returns:
        The mapped account-state response item.
    """
    corrupt = duplicate_active_rows or not _row_is_coherent(row)
    balances: list[AccountBalanceEntry] | None = None
    positions: list[AccountPositionEntry] | None = None
    if row["balances_json"] is not None:
        try:
            balances = _parse_balances(row["balances_json"])
        except ValueError:
            corrupt = True
    if row["open_positions_json"] is not None:
        try:
            positions = _parse_positions(row["open_positions_json"])
        except ValueError:
            corrupt = True
    if corrupt:
        effective_status = EFFECTIVE_CORRUPT
        balances = None
        positions = None
    else:
        effective_status = derive_effective_account_status(
            sync_status=row["sync_status"],
            balance_observed_at=row["balance_observed_at"],
            position_observed_at=row["position_observed_at"],
            authoritative_until=row["authoritative_until"],
            now=now,
        )
    return PortfolioAccountState(
        session_id=row["session_id"],
        sequence_id=row["sequence_id"],
        public_id=row["public_id"],
        timestamp=row["timestamp"],
        wallet_public_id=row["wallet_public_id"],
        exchange=cast(OrderExchange, row["exchange"]),
        mode=cast(ExecutionMode, row["mode"]),
        sync_status=row["sync_status"],
        effective_status=effective_status,
        is_authoritative=effective_status == "observed",
        balance_status=row["balance_status"],
        position_status=row["position_status"],
        valuation_status=row["valuation_status"],
        balances=balances,
        open_positions=positions,
        balance_observed_at=row["balance_observed_at"],
        position_observed_at=row["position_observed_at"],
        authoritative_until=row["authoritative_until"],
        current_attempt_observation_id=row["current_attempt_observation_id"],
        balance_payload_source_observation_id=row["balance_payload_source_observation_id"],
        position_payload_source_observation_id=row["position_payload_source_observation_id"],
        error=row["error"],
        reconciliation=(
            reconciliation if reconciliation is not None else no_portfolio_reconciliation_view()
        ),
    )
