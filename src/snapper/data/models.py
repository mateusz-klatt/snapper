"""SQLAlchemy ORM models for Snapper persistence."""

from collections.abc import Callable
from datetime import UTC
from datetime import date
from datetime import datetime
from decimal import Decimal
from decimal import InvalidOperation
from typing import Any
from typing import Literal
from uuid import UUID
from uuid import uuid7

from sqlalchemy import JSON
from sqlalchemy import BigInteger
from sqlalchemy import Boolean
from sqlalchemy import CheckConstraint
from sqlalchemy import ColumnElement
from sqlalchemy import Date
from sqlalchemy import DateTime
from sqlalchemy import Double
from sqlalchemy import Float
from sqlalchemy import ForeignKeyConstraint
from sqlalchemy import Index
from sqlalchemy import Integer
from sqlalchemy import Numeric
from sqlalchemy import String
from sqlalchemy import Text
from sqlalchemy import UniqueConstraint
from sqlalchemy import event
from sqlalchemy import text
from sqlalchemy import types
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.engine import Connection
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.orm import InstrumentedAttribute
from sqlalchemy.orm import Mapped
from sqlalchemy.orm import mapped_column
from sqlalchemy.types import TypeDecorator

from snapper.core.futures_keeper_funding import CK_FUTURES_KEEPER_FUNDING_AMOUNT
from snapper.core.futures_keeper_funding import CK_FUTURES_KEEPER_FUNDING_STATUS
from snapper.core.futures_keeper_requests import MAX_AMOUNT_TEXT_LENGTH
from snapper.core.futures_keeper_requests import MAX_REFUSAL_CODE_LENGTH
from snapper.core.futures_keeper_requests import MAX_REQUEST_KEY_LENGTH
from snapper.core.futures_target_keeper import CK_FUTURES_KEEPER_ATTEMPT
from snapper.core.futures_target_keeper import CK_FUTURES_KEEPER_END
from snapper.core.futures_target_keeper import CK_FUTURES_KEEPER_EVENT
from snapper.core.futures_target_keeper import CK_FUTURES_KEEPER_MODE
from snapper.core.futures_target_keeper import CK_FUTURES_KEEPER_PURPOSE
from snapper.core.futures_target_keeper import CK_FUTURES_KEEPER_ROUND
from snapper.core.futures_target_keeper import CK_FUTURES_KEEPER_SIDE
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.live_halt_risk import CK_LIVE_HALT_ACTOR_KIND
from snapper.core.live_halt_risk import CK_LIVE_HALT_EPISODE
from snapper.core.live_halt_risk import CK_LIVE_HALT_SCOPE
from snapper.core.live_halt_risk import CK_LIVE_HALT_STATE
from snapper.core.live_loss_risk import CK_LIVE_LOSS_ANCHOR_KIND
from snapper.core.live_loss_risk import CK_LIVE_LOSS_FUNDING_STATE
from snapper.core.live_loss_risk import CK_LIVE_LOSS_OUTAGE_STEP
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_AMOUNTS
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_CLAIMED
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_DECIDED
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_EXPIRY
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_MODE
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_PLAN
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_QUANTITY
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_REFUSAL
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_SIDE
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_STATUS
from snapper.core.order_proposal import CK_ORDER_PROPOSAL_TYPE
from snapper.core.order_proposal import MAX_KEY_LENGTH
from snapper.core.order_proposal import MAX_REASON_LENGTH
from snapper.core.types import AliasChannelEnum
from snapper.core.types import AssetTypeEnum
from snapper.core.types import RelationshipTypeEnum
from snapper.data.accounting_native_source_schema import accounting_native_source_constraints
from snapper.data.accounting_native_source_triggers import install_accounting_native_source_triggers
from snapper.data.ai_research_triggers import install_ai_research_immutability_triggers
from snapper.data.contract_accounting_schema import accounting_evidence_constraints
from snapper.data.contract_accounting_triggers import install_contract_accounting_table_triggers
from snapper.data.execution_admission_triggers import install_execution_admission_table_triggers
from snapper.data.execution_unit_snapshot_triggers import install_execution_unit_snapshot_triggers
from snapper.data.financial_publication_schema import financial_delivery_constraints
from snapper.data.financial_publication_schema import financial_intent_constraints
from snapper.data.financial_publication_triggers import install_financial_publication_triggers
from snapper.data.futures_inventory_read_schema import futures_inventory_read_attempt_constraints
from snapper.data.futures_inventory_read_schema import futures_inventory_read_outcome_constraints
from snapper.data.futures_inventory_read_triggers import install_futures_inventory_read_triggers
from snapper.data.futures_keeper_request_schema import FUTURES_KEEPER_REQUESTS_TABLE
from snapper.data.futures_keeper_request_schema import futures_keeper_request_checks
from snapper.data.futures_keeper_request_schema import futures_keeper_request_indexes
from snapper.data.futures_product_read_schema import futures_product_read_attempt_constraints
from snapper.data.futures_product_read_schema import futures_product_read_outcome_constraints
from snapper.data.futures_product_read_triggers import install_futures_product_read_triggers
from snapper.data.fx_conversion_carry import MAX_CARRIED_MINUTES
from snapper.data.fx_conversion_triggers import install_fx_conversion_immutability_triggers
from snapper.data.kraken_spot_trade_group_triggers import KRAKEN_SPOT_TRADE_GROUP_EVIDENCE_TABLE
from snapper.data.kraken_spot_trade_group_triggers import install_kraken_spot_trade_group_triggers
from snapper.data.ledger_triggers import install_execution_annulment_immutability_triggers
from snapper.data.ledger_triggers import (
    install_execution_annulment_visibility_immutability_triggers,
)
from snapper.data.ledger_triggers import install_execution_immutability_triggers
from snapper.data.margin_cash_evidence_schema import margin_cash_certificate_constraints
from snapper.data.margin_cash_evidence_schema import margin_cash_cut_constraints
from snapper.data.margin_cash_evidence_triggers import install_margin_cash_evidence_triggers
from snapper.data.margin_cash_verdict_schema import MARGIN_CASH_CERTIFICATE_COLUMN
from snapper.data.margin_cash_verdict_schema import MARGIN_CASH_CERTIFICATE_TABLE
from snapper.data.margin_cash_verdict_schema import MARGIN_CASH_OBSERVATION_CERTIFICATE_FK
from snapper.data.margin_cash_verdict_schema import MARGIN_CASH_OBSERVATION_CHECKS
from snapper.data.margin_cash_verdict_schema import MARGIN_CASH_STATE_CHECKS
from snapper.data.native_account_authority_schema import native_account_authority_constraints
from snapper.data.native_account_authority_triggers import install_native_account_authority_triggers
from snapper.data.native_account_identity_schema import native_account_identity_constraints
from snapper.data.native_account_identity_schema import native_account_identity_root_indexes
from snapper.data.native_account_identity_triggers import install_native_account_identity_triggers
from snapper.data.native_account_read_schema import native_account_read_attempt_constraints
from snapper.data.native_account_read_schema import native_account_read_outcome_constraints
from snapper.data.native_account_read_triggers import install_native_account_read_triggers
from snapper.data.private_source_ownership_schema import private_source_ownership_constraints
from snapper.data.private_source_ownership_triggers import install_private_source_ownership_triggers

KNOWN_TO_MAX = datetime(9999, 12, 31, 23, 59, 59, tzinfo=UTC)


def is_open_ended_version(known_to: datetime) -> bool:
    """Prove that a loaded temporal row's knowledge interval was never closed.

    This is the single sanctioned exact comparison with ``KNOWN_TO_MAX`` outside
    ``repository.py``. Proofs over append-only originals, current owners and
    retained authorities must reject every finite ``known_to``, including one
    later than the reader's clock: ``timestamp < witness < now < known_to``
    satisfies a ``known_to > now`` range but is still a closed version.
    Active-row SELECT/WHERE predicates keep the ``timestamp <= t`` and
    ``known_to > t`` range; the ``datetime`` parameter keeps a SQL column out
    of this scalar check, so it cannot stand in for that range in a query.

    Args:
        known_to: Knowledge end of a row already loaded from the database.

    Returns:
        True only when the version is still open-ended.
    """
    return known_to == KNOWN_TO_MAX


def where_current_revision(known_to: InstrumentedAttribute[datetime]) -> ColumnElement[bool]:
    """Select the latest committed version regardless of wall-clock skew.

    Args:
        known_to: Temporal model column holding the exclusive version end.

    Returns:
        The sentinel predicate for the current version of a temporal row.
    """
    return known_to == KNOWN_TO_MAX


def _public_id() -> str:
    """Generate a new UUID7 string for use as a public identifier."""
    return str(uuid7())


class TZDateTime(TypeDecorator[datetime]):
    """Timezone-aware datetime column, dialect-native at rest.

    Postgres (production): the column is ``TIMESTAMP WITH TIME ZONE``
    (``TIMESTAMPTZ``) — PG stores the instant natively and asyncpg
    accepts/returns tz-aware ``datetime`` values directly. No
    application-level workaround.

    SQLite (tests + dev): the column is ``DateTime`` (no timezone).
    SQLite has no native tz type, so the decorator strips ``tzinfo``
    on write (after converting to UTC) and re-attaches UTC on read.
    Storage contract: every SQLite row is logically UTC by
    construction.

    Either way the application sees a tz-aware ``datetime`` on both
    sides of the roundtrip. The dialect split keeps Postgres on its
    native fast path instead of forcing the SQLite-style strip on
    production — earlier revisions did the strip everywhere, which
    landed a ``TIMESTAMP WITHOUT TIME ZONE`` schema in PG and lost
    the timezone information the production backend was designed to
    preserve (operator decision 2026-05-16: Postgres is production,
    native types where possible, SQLite converts).
    """

    impl = DateTime(timezone=True)
    cache_ok = True

    def load_dialect_impl(self, dialect: Dialect) -> types.TypeEngine[Any]:
        if dialect.name == "postgresql":
            return dialect.type_descriptor(DateTime(timezone=True))
        return dialect.type_descriptor(DateTime(timezone=False))

    def process_bind_param(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            raise ValueError(
                f"Cannot save naive datetime {value} to database. "
                "All datetime values must have timezone info."
            )
        utc_value = value.astimezone(UTC)
        if dialect.name == "postgresql":
            return utc_value
        return utc_value.replace(tzinfo=None)

    def process_result_value(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        if value is not None and value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value


class UUIDColumn(TypeDecorator[str]):
    """UUID storage: native ``UUID`` on PostgreSQL, ``String(36)`` on SQLite.

    Production runs on Postgres where the native ``UUID`` type is
    8 bytes vs the 36 bytes a ``VARCHAR`` representation costs, plus
    PG indexes UUIDs more efficiently. SQLite has no native UUID
    type, so the decorator falls back to ``String(36)``; values
    round-trip as ``str`` on both backends so application code is
    dialect-agnostic.

    The migration file 0001_init.py declares UUID columns with the
    same ``with_variant(postgresql.UUID, "postgresql")`` mapping so
    the schema agrees with the decorator on both backends — earlier
    revisions had the columns as plain ``String(36)`` which produced
    ``operator does not exist: character varying = uuid`` at query
    compile time.
    """

    impl = String(36)
    cache_ok = True

    def load_dialect_impl(self, dialect: Dialect) -> types.TypeEngine[Any]:
        if dialect.name == "postgresql":
            return dialect.type_descriptor(PG_UUID(as_uuid=False))
        return dialect.type_descriptor(String(36))

    def process_bind_param(self, value: str | UUID | None, dialect: Dialect) -> str | None:
        if value is None:
            return None
        return str(value)

    def process_result_value(self, value: str | None, dialect: Dialect) -> str | None:
        return value


class ExactDecimalNumeric(Numeric[Decimal]):
    """Native Numeric on PostgreSQL with exact Decimal text storage on SQLite.

    SQLite applies NUMERIC affinity by converting ordinary decimal text to an
    IEEE-754 value, which loses precision before SQLAlchemy can reconstruct a
    Decimal. A non-numeric suffix keeps the storage class as text while the
    declared column type remains NUMERIC(38,18). Result processing removes the
    suffix. PostgreSQL uses SQLAlchemy's native Numeric processors unchanged.
    """

    def bind_processor(self, dialect: Dialect) -> Callable[[Any], Any] | None:
        """Return the dialect-specific exact Decimal bind processor."""
        if dialect.name == "sqlite":
            return lambda value: None if value is None else f"{value}d"
        return self._native_bind

    def result_processor(
        self,
        dialect: Dialect,
        coltype: object,
    ) -> Callable[[Any], Any] | None:
        """Return the dialect-specific exact Decimal result processor."""
        if dialect.name == "sqlite":
            return self._sqlite_result
        return self._native_result

    @staticmethod
    def _native_bind(value: object) -> object:
        """Pass a Decimal directly to a native Numeric database driver."""
        return value

    @staticmethod
    def _native_result(value: object) -> Decimal | None:
        """Normalize a native Numeric result to Decimal."""
        if value is None:
            return None
        if isinstance(value, Decimal):
            return value
        return Decimal(str(value))

    @staticmethod
    def _sqlite_result(value: object) -> Decimal | None:
        """Decode one SQLite exact-text value or a legacy numeric value."""
        if value is None:
            return None
        raw = str(value)
        if raw.endswith("d"):
            raw = raw[:-1]
        return Decimal(raw)


__all__ = [
    "KNOWN_TO_MAX",
    "Base",
    "TemporalMixin",
    "AccountingRawReceipt",
    "AccountingScopeHold",
    "AccountingHoldResolution",
    "ContractAccountingAnchor",
    "ContractAccountingEvent",
    "Instrument",
    "Candle",
    "Tick",
    "Trade",
    "TradeIntegrityWorkItem",
    "TradeIntegrityMonitorCursor",
    "Order",
    "Execution",
    "Position",
    "Signal",
    "OneshotRoundtripJournal",
    "User",
    "UserLoginEvent",
    "Setting",
    "Symbol",
    "SymbolAlias",
    "SymbolExchangeCapability",
    "SymbolMarketDataChannelCapability",
    "ProcessRun",
    "InstrumentSpec",
    "InstrumentSpecObservationSpan",
    "SpotAssetPrecisionEvidence",
    "UnderlyingAsset",
    "InstrumentUnderlyingMapping",
    "MarketSnapshot",
    "AiResearchRound",
    "MarketView",
    "MarketViewSource",
    "Control",
    "Telemetry",
    "TradeCommand",
    "VenueEvent",
    "PairedExecutionGroup",
    "PairedExecutionLeg",
    "PairedExecutionHalt",
    "TradeProjectionCheckpoint",
    "FundingRate",
    "AccrualLedger",
    "Wallet",
    "WalletCredential",
    "Operator",
    "UserOperatorMembership",
    "WalletOperatorScopeGrant",
    "WalletUserReadGrant",
    "InstrumentOrderCapability",
    "VenueFeeSchedule",
    "ExecutionRouteAuthority",
    "SubmissionUnitAdmission",
    "ExecutionPlan",
    "ExecutionPlanCheckpoint",
    "ExecutionPlanDecision",
    "ExecutionPlanDecisionOutbox",
    "PositionCycle",
    "UserTradingCaps",
    "UserActiveToken",
    "NotificationDevice",
    "DeviceAlertPref",
    "UserAlertDefault",
    "AlertEvent",
    "AlertDelivery",
    "InstrumentFeedHealth",
    "PortfolioSpotReconciliationAnchor",
    "PortfolioReconciliationMethodConfig",
    "FxConversionElection",
    "FxConversionProof",
]


_CK_EXCHANGE_LOWER = "exchange = LOWER(exchange)"
_CK_EXCHANGE_LOWER_NON_EMPTY = "exchange = LOWER(exchange) AND LENGTH(TRIM(exchange)) > 0"
_CK_MODE_LIVE_PAPER = "mode IN ('live', 'paper')"
_CK_MODE_LIVE = "mode = 'live'"
_CK_SIDE_BUY_SELL = "side IN ('buy', 'sell')"
_CK_ORDER_TYPE_VALUES = (
    "order_type IN ('market', 'limit', 'stop', 'stop_limit', 'stop-loss', "
    "'stop-loss-limit', 'take-profit', 'trailing-stop', 'iceberg', 'settle-position')"
)
"""order_type vocabulary CHECK shared by orders + trade_commands.

Dual-era and varchar(16)-bounded: post-#156 writers emit CORE values
(market/limit/stop/stop_limit), pre-#156 persisted raw wire
ExchangeOrderTypeEnum spellings. The two over-length wire members
(``take-profit-limit``/``trailing-stop-limit``) cannot fit the
``String(16)`` column on PostgreSQL, so column width — not this CHECK —
excludes them; the CHECK lists only the ten that fit.
"""
_CK_ORDERS_STATUS_WIRE = (
    "status IN ('pending', 'open', 'closed', 'canceled', 'expired', "
    "'pending_new', 'new', 'partially_filled', 'filled')"
)
"""orders.status carries WIRE values (ExchangeOrderStatusEnum, American
spelling — ``canceled`` not ``cancelled``), persisted from
``order.status.value`` where order is an ExchangeOrderSnapshot."""
_CK_EXECUTIONS_STATUS = "status IN ('filled', 'partial')"
"""executions.status carries DOMAIN FillStatusEnum values."""
_CK_TRADE_COMMAND_TYPE = "command_type IN ('create', 'submit', 'cancel', 'replace')"
"""Intentional dual vocabulary: REST/MCP/plan write 'create', engine/guard
write 'submit', cancel paths 'cancel', OrderCommandEnum 'replace'."""
_CK_TRADE_COMMAND_STATUS = (
    "status IN ('created', 'awaiting_target', 'dispatched', 'direct_dispatched', 'accepted', "
    "'filled', 'partially_filled', 'rejected', 'cancelled', 'expired', 'failed')"
)
"""trade_commands.status carries TradeCommandStatusEnum (DOMAIN spelling —
``cancelled``, distinct from the wire ``canceled`` in orders.status)."""
_CK_PAIRING_MODE = "pairing_mode IN ('auto', 'manual')"
_KNOWN_TO_ACTIVE_PG = text("known_to = '9999-12-31T23:59:59+00:00'")
_KNOWN_TO_ACTIVE_SQLITE = text("known_to = '9999-12-31 23:59:59.000000'")
_PAIRED_GROUP_ID_NOT_NULL = text("paired_group_id IS NOT NULL")
_VENUE_FILL_OBSERVED = text("event_type = 'fill_observed'")
_PNL_POINT_ANCHOR = text("point_kind = 'anchor'")
_PNL_POINT_ACTIVE_PEAK_PG = text(
    "known_to = '9999-12-31T23:59:59+00:00' "
    "AND point_kind = 'sample' "
    "AND valuation_status = 'complete' "
    "AND cash_usd IS NOT NULL "
    "AND position_value_usd IS NOT NULL"
)
_NOTIFICATION_DEVICE_ACTIVE_PG = text(
    "known_to = '9999-12-31T23:59:59+00:00' AND token_status = 'active'"
)
_NOTIFICATION_DEVICE_ACTIVE_SQLITE = text(
    "known_to = '9999-12-31 23:59:59.000000' AND token_status = 'active'"
)
_CK_NOTIFICATION_DEVICE_TOKEN_STATUS = (
    "token_status IN ('active', 'unregistered', 'user_unregistered')"
)
_CK_CHANNEL_LOWER_NON_EMPTY = "channel = LOWER(channel) AND LENGTH(channel) > 0"
_CK_VENUE_ACCOUNT_ATTEMPT_STATUS = (
    "attempt_status IN ('observed', 'simulated', 'unsupported', 'error')"
)
"""Overall outcome of one venue account-observation attempt (PnL Phase 3).

``observed`` = a real venue read succeeded; ``simulated`` = paper (fiction,
never reconciled); ``unsupported`` = the venue is market-data-only and cannot
be account-tracked (structural NotImplementedError); ``error`` = the attempt
failed (auth/permission/timeout/transport/parse). The forbidden outcome is
labeling a simulated/unsupported/errored attempt ``observed``."""
_CK_VENUE_ACCOUNT_SYNC_STATUS = "sync_status IN ('observed', 'simulated', 'unsupported', 'error')"
"""Stored roll-up status of the current venue_account_states row.

Distinct from the EFFECTIVE read status, which additionally derives
``stale``/``unobserved``/``corrupt``/``clock_error`` at read time — a stored
``observed`` row past its ``authoritative_until`` is served as stale, never as
live truth."""
_CK_VENUE_ACCOUNT_BALANCE_STATUS = (
    "balance_status IN ('observed', 'simulated', 'unsupported', 'error')"
)
"""Per-component status for the balance read (independent of positions)."""
_CK_VENUE_ACCOUNT_POSITION_STATUS = (
    "position_status IN ('observed', 'unsupported', 'not_applicable', 'error')"
)
"""Per-component status for the open-positions read.

``not_applicable`` = the venue structurally has no positions concept
(spot/FX/paper) — a KNOWN, benign state, never conflated with ``unsupported``
(cannot determine) or ``error`` (read failed)."""
_CK_VENUE_ACCOUNT_VALUATION_STATUS = "valuation_status IN ('native_only')"
"""Phase 3 stores NATIVE balances/positions only — zero USD math (operator
directive: fail-closed on futures USD valuation until the Kraken
contract-multiplier/balanceValue semantics are verified). USD is Phase 5."""
_CK_VENUE_ACCOUNT_SIMULATED_PAPER = (
    "(sync_status != 'simulated' AND balance_status != 'simulated') OR mode = 'paper'"
)
"""A ``simulated`` status can only ride a paper row — a live account is never
fiction."""
_CK_VENUE_ACCOUNT_BALANCE_OBSERVED_AT = (
    "balance_status != 'observed' OR balance_observed_at IS NOT NULL"
)
"""An ``observed`` balance MUST carry the venue observation timestamp — a
timestamp-less ``observed`` would be indistinguishable from a fabrication."""
_CK_VENUE_ACCOUNT_OBSERVED_BALANCE = "sync_status != 'observed' OR balance_status = 'observed'"
"""An ``observed`` roll-up requires the balance component to be genuinely
observed — the roll-up can never claim truth a simulated/errored/unsupported
balance did not provide."""
_CK_VENUE_ACCOUNT_OBSERVED_POSITION = (
    "sync_status != 'observed' OR position_status IN ('observed', 'not_applicable')"
)
"""An ``observed`` roll-up requires positions to be observed or structurally
absent (``not_applicable``) — an errored/unsupported position read can never
ride an ``observed`` account."""
_CK_VENUE_ACCOUNT_OBSERVED_AUTHORITY = (
    "sync_status != 'observed' OR authoritative_until IS NOT NULL"
)
"""An ``observed`` row MUST carry an authority window — without one the read
layer cannot expire it and would serve it as live truth forever."""
_CK_VENUE_ACCOUNT_OBS_SIMULATED_PAPER = (
    "(attempt_status != 'simulated' AND balance_status != 'simulated') OR mode = 'paper'"
)
"""A ``simulated`` observation attempt can only ride a paper row — a live
account attempt is never fiction."""
_CK_VENUE_ACCOUNT_OBS_OBSERVED_BALANCE = (
    "attempt_status != 'observed' OR balance_status = 'observed'"
)
"""An ``observed`` attempt roll-up requires the balance component observed."""
_CK_VENUE_ACCOUNT_OBS_OBSERVED_POSITION = (
    "attempt_status != 'observed' OR position_status IN ('observed', 'not_applicable')"
)
"""An ``observed`` attempt roll-up requires positions observed or n/a."""
_CK_VENUE_ACCOUNT_BALANCE_JSON_PRESENT = (
    "balance_status NOT IN ('observed', 'simulated') OR balances_json IS NOT NULL"
)
"""An ``observed`` or ``simulated`` balance MUST carry its JSON payload — a
genuinely empty account is an empty array, never NULL. Without this a
materially empty snapshot could stand as authoritative ``observed`` truth."""
_CK_VENUE_ACCOUNT_POSITION_OBSERVED_PRESENT = (
    "position_status != 'observed' OR "
    "(open_positions_json IS NOT NULL AND position_observed_at IS NOT NULL)"
)
"""An ``observed`` positions component MUST carry both its JSON payload and its
observation timestamp — an empty derivatives book is an empty array with a
timestamp, never NULLs served as observed."""
_CK_VENUE_ACCOUNT_BALANCE_PAYLOAD_SOURCE = (
    "(balances_json IS NULL AND balance_payload_source_observation_id IS NULL) OR "
    "(balances_json IS NOT NULL AND balance_payload_source_observation_id IS NOT NULL)"
)
"""A displayed balance payload and its provenance are inseparable — a balance
JSON without a source observation id (or a source id pointing at no payload) is
forged provenance, so the two are both-null or both-non-null."""
_CK_VENUE_ACCOUNT_POSITION_PAYLOAD_SOURCE = (
    "(open_positions_json IS NULL AND position_payload_source_observation_id IS NULL) OR "
    "(open_positions_json IS NOT NULL AND position_payload_source_observation_id IS NOT NULL)"
)
"""A displayed positions payload and its provenance are inseparable (see the
balance rule)."""
_CK_VENUE_ACCOUNT_BALANCE_FRESH_SOURCE = (
    "balance_status NOT IN ('observed', 'simulated') OR "
    "balance_payload_source_observation_id = current_attempt_observation_id"
)
"""A freshly observed/simulated balance's payload source MUST be this very
attempt — a fresh read can never be attributed to an earlier observation."""
_CK_VENUE_ACCOUNT_POSITION_FRESH_SOURCE = (
    "position_status != 'observed' OR "
    "position_payload_source_observation_id = current_attempt_observation_id"
)
"""A freshly observed positions component's payload source MUST be this very
attempt."""
_CK_RECONCILIATION_METHOD = (
    "method IS NOT NULL AND method IN "
    "('futures_position', 'spot_execution_replay', 'margin_ledger_replay', 'unclassified')"
)
_CK_RECONCILIATION_EVALUATION_STATUS = (
    "evaluation_status IN ('matched', 'mismatched', 'incomplete', 'unsupported', 'error')"
)
_CK_RECONCILIATION_CURRENT_STATUS = (
    "current_evaluation_status IN ('matched', 'mismatched', 'incomplete', 'unsupported', 'error')"
)
_CK_RECONCILIATION_LAST_OUTCOME = (
    "last_full_outcome IS NULL OR last_full_outcome IN ('matched', 'mismatched')"
)
_CK_RECONCILIATION_WATERMARK_PAIR = (
    "(source_watermark IS NULL AND source_watermark_kind IS NULL) OR "
    "(source_watermark IS NOT NULL AND source_watermark_kind IS NOT NULL)"
)
_CK_RECONCILIATION_OBSERVATION_FULL_EVIDENCE = (
    "evaluation_status NOT IN ('matched', 'mismatched') OR "
    "(venue_account_state_public_id IS NOT NULL AND "
    "venue_account_observation_id IS NOT NULL AND "
    "account_authoritative_until IS NOT NULL AND source_watermark IS NOT NULL AND "
    "source_watermark_kind IS NOT NULL AND expected_json IS NOT NULL AND "
    "actual_json IS NOT NULL AND difference_json IS NOT NULL AND tolerance_json IS NOT NULL)"
)
_CK_RECONCILIATION_OBSERVATION_MATCHED = (
    "evaluation_status != 'matched' OR "
    "(resulting_full_mismatch_count = 0 AND drift_episode_public_id IS NULL AND error IS NULL)"
)
_CK_RECONCILIATION_OBSERVATION_MISMATCHED = (
    "evaluation_status != 'mismatched' OR resulting_full_mismatch_count >= 1"
)
_CK_RECONCILIATION_EPISODE_THRESHOLD = (
    "(resulting_full_mismatch_count < 3 AND drift_episode_public_id IS NULL) OR "
    "(resulting_full_mismatch_count >= 3 AND drift_episode_public_id IS NOT NULL)"
)
_CK_RECONCILIATION_SPOT_ANCHOR = (
    "method IS NOT NULL AND evaluation_status IS NOT NULL AND ("
    "method IN ('futures_position', 'margin_ledger_replay', 'unclassified') OR "
    "(method = 'spot_execution_replay' AND ("
    "evaluation_status IN ('incomplete', 'unsupported', 'error') OR "
    "(evaluation_status IN ('matched', 'mismatched') AND anchor_public_id IS NOT NULL))))"
)
_CK_RECONCILIATION_CHAIN_TIP = (
    "source_chain_tip IS NULL OR ("
    "LENGTH(source_chain_tip) = 64 AND "
    "source_chain_tip = LOWER(source_chain_tip) AND "
    "source_chain_tip = TRIM(source_chain_tip))"
)
_CK_RECONCILIATION_ERROR_TEXT = (
    "evaluation_status != 'error' OR (error IS NOT NULL AND LENGTH(TRIM(error)) > 0)"
)
_CK_RECONCILIATION_STATE_ERROR_TEXT = (
    "current_evaluation_status != 'error' OR (error IS NOT NULL AND LENGTH(TRIM(error)) > 0)"
)
_CK_RECONCILIATION_ERROR_LENGTH = "error IS NULL OR LENGTH(error) <= 512"
_CK_RECONCILIATION_STATE_DETAIL = (
    "(detail_source_observation_id IS NULL AND last_full_observation_id IS NULL AND "
    "last_full_outcome IS NULL AND venue_account_state_public_id IS NULL AND "
    "venue_account_observation_id IS NULL AND anchor_public_id IS NULL AND "
    "source_watermark_kind IS NULL AND "
    "source_watermark IS NULL AND expected_json IS NULL AND actual_json IS NULL AND "
    "difference_json IS NULL AND tolerance_json IS NULL AND reconciled_at IS NULL AND "
    "authoritative_until IS NULL) OR "
    "(detail_source_observation_id IS NOT NULL AND "
    "last_full_observation_id IS NOT NULL AND "
    "detail_source_observation_id = last_full_observation_id AND "
    "last_full_outcome IS NOT NULL AND venue_account_state_public_id IS NOT NULL AND "
    "venue_account_observation_id IS NOT NULL AND source_watermark_kind IS NOT NULL AND "
    "source_watermark IS NOT NULL AND expected_json IS NOT NULL AND actual_json IS NOT NULL AND "
    "difference_json IS NOT NULL AND tolerance_json IS NOT NULL AND reconciled_at IS NOT NULL AND "
    "authoritative_until IS NOT NULL)"
)
_CK_RECONCILIATION_STATE_CURRENT_FULL = (
    "current_evaluation_status NOT IN ('matched', 'mismatched') OR "
    "(last_full_observation_id IS NOT NULL AND "
    "detail_source_observation_id IS NOT NULL AND "
    "current_observation_id = last_full_observation_id AND "
    "current_observation_id = detail_source_observation_id AND "
    "last_full_outcome IS NOT NULL AND current_evaluation_status = last_full_outcome AND "
    "venue_account_state_public_id IS NOT NULL AND "
    "venue_account_observation_id IS NOT NULL AND "
    "source_watermark_kind IS NOT NULL AND source_watermark IS NOT NULL AND "
    "expected_json IS NOT NULL AND actual_json IS NOT NULL AND "
    "difference_json IS NOT NULL AND tolerance_json IS NOT NULL)"
)
_CK_RECONCILIATION_STATE_MATCHED = (
    "(last_full_outcome IS NULL OR last_full_outcome != 'matched' OR "
    "(consecutive_full_mismatches = 0 AND open_drift_episode_public_id IS NULL)) AND "
    "(current_evaluation_status != 'matched' OR error IS NULL)"
)
_CK_RECONCILIATION_STATE_MISMATCHED = (
    "last_full_outcome IS NULL OR last_full_outcome != 'mismatched' OR "
    "consecutive_full_mismatches >= 1"
)
_CK_RECONCILIATION_STATE_NO_FULL = (
    "last_full_outcome IS NOT NULL OR "
    "(consecutive_full_mismatches = 0 AND open_drift_episode_public_id IS NULL)"
)
_CK_RECONCILIATION_STATE_EPISODE = (
    "(open_drift_episode_public_id IS NULL AND "
    "(last_full_outcome IS NULL OR last_full_outcome = 'matched' OR "
    "(last_full_outcome = 'mismatched' AND consecutive_full_mismatches < 3))) OR "
    "(open_drift_episode_public_id IS NOT NULL AND last_full_outcome IS NOT NULL AND "
    "last_full_outcome = 'mismatched' AND "
    "consecutive_full_mismatches >= 3)"
)
_CK_RECONCILIATION_STATE_SPOT_ANCHOR = (
    "method IS NOT NULL AND current_evaluation_status IS NOT NULL AND ("
    "method IN ('futures_position', 'margin_ledger_replay', 'unclassified') OR "
    "(method = 'spot_execution_replay' AND ("
    "current_evaluation_status IN ('incomplete', 'unsupported', 'error') OR "
    "(current_evaluation_status IN ('matched', 'mismatched') AND "
    "anchor_public_id IS NOT NULL))))"
)
_CK_DRIFT_EPISODE_STATUS = "status IN ('open', 'resolved', 'rebased')"
_CK_DRIFT_EPISODE_OBSERVATION_ORDER = "last_observation_id >= trigger_observation_id"
_CK_DRIFT_EPISODE_DETAIL_ORDER = (
    "details_source_observation_id >= trigger_observation_id AND "
    "details_source_observation_id <= last_observation_id"
)
_CK_DRIFT_EPISODE_CLOSED_ORDER = "closed_at IS NULL OR closed_at >= opened_at"
_CK_DRIFT_EPISODE_MISMATCH_COUNT = "latest_full_mismatch_count >= 3"
_CK_DRIFT_EPISODE_OPEN = (
    "status != 'open' OR (closed_at IS NULL AND resolution_reason IS NULL AND "
    "closed_by_user_public_id IS NULL AND closed_by_operator_public_id IS NULL AND "
    "rebase_anchor_public_id IS NULL)"
)
_CK_DRIFT_EPISODE_RESOLVED = (
    "status != 'resolved' OR (closed_at IS NOT NULL AND resolution_reason IS NOT NULL AND "
    "resolution_reason = 'matched' AND "
    "closed_by_user_public_id IS NULL AND closed_by_operator_public_id IS NULL AND "
    "rebase_anchor_public_id IS NULL)"
)
_CK_DRIFT_EPISODE_REBASED = (
    "status != 'rebased' OR (closed_at IS NOT NULL AND "
    "resolution_reason IS NOT NULL AND resolution_reason = 'operator_rebase' AND "
    "((closed_by_user_public_id IS NOT NULL AND closed_by_operator_public_id IS NULL) OR "
    "(closed_by_user_public_id IS NULL AND closed_by_operator_public_id IS NOT NULL)) AND "
    "rebase_anchor_public_id IS NOT NULL)"
)


EXECUTION_ANNULMENT_REASONS: tuple[str, ...] = (
    "unwitnessed_phantom",
    "unwitnessed_legacy_lineage",
)
"""Closed vocabulary of ``execution_annulments.reason`` values.

Exported so migration 0037 and the repository's typed ``Literal`` can be pinned
against the SAME source rather than three hand-copied spellings drifting apart.
Each value is documented on ``ExecutionAnnulment.reason``."""

_CK_EXECUTION_ANNULMENT_REASON = "reason IN ('unwitnessed_phantom', 'unwitnessed_legacy_lineage')"
_CK_EXECUTION_ANNULMENT_KNOWN_TO_OPEN = "known_to >= '9999-12-31 00:00:00+00'"


class Base(DeclarativeBase):
    """Base class for all SQLAlchemy ORM models."""


class TemporalMixin:
    """Mixin providing standard temporal columns for all entity tables.

    Every entity table inherits: autoincrement integer id, UUID7 public_id,
    provenance fields (session_id, sequence_id), bus-time timestamp,
    and SCD2 known_to with KNOWN_TO_MAX default.
    """

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), default=_public_id)
    session_id: Mapped[str] = mapped_column(UUIDColumn())
    sequence_id: Mapped[int] = mapped_column(Integer)
    timestamp: Mapped[datetime] = mapped_column(TZDateTime())
    known_to: Mapped[datetime] = mapped_column(TZDateTime(), default=KNOWN_TO_MAX)


class Instrument(TemporalMixin, Base):
    """SQLAlchemy model for tradeable financial instruments.

    Logical identity key is (symbol_public_id, exchange) -- stable across
    symbol renames.  Symbol name, base, and quote are derived from the
    Symbol table via symbol_public_id temporal join.
    """

    __tablename__ = "instruments"
    __table_args__ = (
        Index(
            "uq_instrument_spid_exchange",
            "symbol_public_id",
            "exchange",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_instruments_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_instrument_exchange_lower"),
        CheckConstraint(
            "source_exchange IS NULL OR "
            "(source_exchange = LOWER(source_exchange) AND exchange = 'paper')",
            name="ck_instrument_source_exchange",
        ),
        Index("ix_instruments_exchange", "exchange"),
    )
    symbol_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    exchange: Mapped[str] = mapped_column(String(32))
    source_exchange: Mapped[str | None] = mapped_column(String(32), nullable=True)
    """Source-venue identity a PAPER instrument replays/prices from.

    Authored by the source-bound paper publisher (it knows which real
    venue its frames come from — the trader's settings view may
    differ). NULL for every non-paper instrument (CHECK-enforced) and
    for paper instruments minted before the mapping existed. The
    canonical source→paper identity map for cap keys and USD valuation
    resolves through this column (PnL Phase 1)."""
    requires_ai_review: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default=text("false")
    )
    """Instrument-level default for AI review opt-in.

    Strategies with ``ai_review_policy="instrument_default"`` consult
    AI delegate before submitting trades on instruments where this
    flag is TRUE. Set via curation for less-liquid instruments (low
    volume, wide spread) where AI judgment justifies +5-30s latency.
    Default FALSE — opt-in only.
    """


class Candle(TemporalMixin, Base):
    """SQLAlchemy model for OHLCV candlestick data.

    PK ``id`` is overridden to ``BigInteger`` on PostgreSQL and kept as
    ``Integer`` on SQLite (where INTEGER PRIMARY KEY is already 64-bit
    rowid). High-write tables would otherwise overflow the INT4
    sequence at production write rates.

    ``source`` names the MECHANISM that produced the bar; ``price_basis``
    names WHICH PRICE it was marked on
    (:data:`snapper.core.types.PriceBasis`). ``price_basis`` deliberately
    carries no CHECK constraint - the ``source`` CHECK is exactly what makes
    ``source`` unable to absorb a new provenance value without a migration -
    and is NULL on every row written before the convention was labelled.
    """

    __tablename__ = "candles"
    __table_args__ = (
        Index(
            "uq_candle_itf_open",
            "instrument_public_id",
            "timeframe",
            "open_at",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_candle_instrument_open", "instrument_public_id", "open_at"),
        Index(
            "ix_candle_closed_window",
            "instrument_public_id",
            "timeframe",
            "known_to",
            sqlite_where=text("known_to <> '9999-12-31 23:59:59.000000'"),
            postgresql_where=text("known_to <> TIMESTAMPTZ '9999-12-31 23:59:59+00:00'"),
        ),
        Index(
            "ix_candles_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "source IN ('native', 'calculated', 'synthesized')", name="ck_candle_source"
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    open_at: Mapped[datetime] = mapped_column(TZDateTime())
    timeframe: Mapped[str] = mapped_column(String(8))
    open: Mapped[float] = mapped_column(Float)
    high: Mapped[float] = mapped_column(Float)
    low: Mapped[float] = mapped_column(Float)
    close: Mapped[float] = mapped_column(Float)
    volume: Mapped[float] = mapped_column(Float)
    vwap: Mapped[float | None] = mapped_column(Float)
    trades: Mapped[int | None] = mapped_column(Integer)
    source: Mapped[str] = mapped_column(String(16), server_default="native")
    complete: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"))
    price_basis: Mapped[str | None] = mapped_column(String(16), nullable=True)


class ShadowCandle(TemporalMixin, Base):
    """SQLAlchemy model for shadow OHLCV candlestick A/B rows."""

    __tablename__ = "shadow_candles"
    __table_args__ = (
        Index(
            "uq_shadow_candle_itf_open_source",
            "instrument_public_id",
            "timeframe",
            "open_at",
            "source",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_shadow_candle_instrument_open_source", "instrument_public_id", "open_at", "source"
        ),
        Index(
            "ix_shadow_candles_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "source IN ('native', 'calculated', 'synthesized')",
            name="ck_shadow_candle_source",
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    open_at: Mapped[datetime] = mapped_column(TZDateTime())
    timeframe: Mapped[str] = mapped_column(String(8))
    open: Mapped[float] = mapped_column(Float)
    high: Mapped[float] = mapped_column(Float)
    low: Mapped[float] = mapped_column(Float)
    close: Mapped[float] = mapped_column(Float)
    volume: Mapped[float] = mapped_column(Float)
    vwap: Mapped[float | None] = mapped_column(Float)
    trades: Mapped[int | None] = mapped_column(Integer)
    source: Mapped[str] = mapped_column(String(16), server_default="native")
    complete: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"))


class Tick(TemporalMixin, Base):
    """SQLAlchemy model for real-time price tick snapshots.

    PK ``id`` is overridden to ``BigInteger`` on PostgreSQL. This is the
    most volume-exposed table — production write rate is observed at
    sustained 1500/s burst, with the INT4 sequence at 18% headroom
    (2026-05-19). Without this override the sequence overflows in ~13 days.
    """

    __tablename__ = "ticks"
    __table_args__ = (Index("ix_tick_instrument_ts", "instrument_public_id", "timestamp"),)
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    bid: Mapped[float | None] = mapped_column(Float)
    ask: Mapped[float | None] = mapped_column(Float)
    last: Mapped[float | None] = mapped_column(Float)
    volume: Mapped[float] = mapped_column(Float)


class MarketQuoteFundingSample(Base):
    """Align the latest recorded Kraken spot and perpetual books on a UTC minute.

    Each feed owns one nullable leg, including its own clocks. A partial row
    records coverage on one feed without carrying a quote across minutes.
    The funding prediction is a fraction of notional from the perpetual feed
    and has its own clocks when the venue sends it separately from the book.
    """

    __tablename__ = "market_quote_funding_samples"
    __table_args__ = (
        CheckConstraint("asset IN ('BTC', 'ETH')", name="ck_market_quote_funding_asset"),
        CheckConstraint(
            "spot_received_at IS NOT NULL OR perp_received_at IS NOT NULL "
            "OR funding_received_at IS NOT NULL",
            name="ck_market_quote_funding_has_observation",
        ),
    )
    minute_at: Mapped[datetime] = mapped_column(TZDateTime(), primary_key=True)
    asset: Mapped[str] = mapped_column(String(3), primary_key=True)
    spot_received_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    spot_venue_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    spot_bid: Mapped[float | None] = mapped_column(Float)
    spot_bid_size: Mapped[float | None] = mapped_column(Float)
    spot_ask: Mapped[float | None] = mapped_column(Float)
    spot_ask_size: Mapped[float | None] = mapped_column(Float)
    perp_received_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    perp_venue_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    perp_bid: Mapped[float | None] = mapped_column(Float)
    perp_bid_size: Mapped[float | None] = mapped_column(Float)
    perp_ask: Mapped[float | None] = mapped_column(Float)
    perp_ask_size: Mapped[float | None] = mapped_column(Float)
    funding_received_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    funding_venue_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    predicted_relative_funding: Mapped[float | None] = mapped_column(Float)
    next_funding_at: Mapped[datetime | None] = mapped_column(TZDateTime())


class Trade(TemporalMixin, Base):
    """SQLAlchemy model for individual market trades.

    timestamp (from TemporalMixin) is bus-time when the trade was received.
    executed_at is required domain-time normalized by every adapter. Together
    with instrument and venue trade ID it forms the partition-safe U3 identity.
    """

    __tablename__ = "trades"
    __table_args__ = (
        Index(
            "uq_trade_instr_tid_exec",
            "instrument_public_id",
            "trade_id",
            "executed_at",
            unique=True,
        ),
        Index("ix_trade_instrument_ts", "instrument_public_id", "timestamp"),
        Index("ix_trades_timestamp", "timestamp"),
        Index("ix_trades_executed_at", "executed_at"),
        Index(
            "ix_trades_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    price: Mapped[float] = mapped_column(Float)
    size: Mapped[float] = mapped_column(Float)
    side: Mapped[str] = mapped_column(String(4))
    trade_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    executed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class TradeIntegrityWorkItem(Base):
    """Durable integrity checks requested by out-of-order trade writers."""

    __tablename__ = "trade_integrity_worklog"
    __table_args__ = (
        Index(
            "ix_trade_integrity_worklog_m1_pending",
            "id",
            sqlite_where=text("m1_pending = 1"),
            postgresql_where=text("m1_pending IS TRUE"),
        ),
        Index(
            "ix_trade_integrity_worklog_m2_pending",
            "id",
            sqlite_where=text("m2_pending = 1"),
            postgresql_where=text("m2_pending IS TRUE"),
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    trade_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    executed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    enqueued_at: Mapped[datetime] = mapped_column(
        TZDateTime(),
        nullable=False,
        server_default=text("CURRENT_TIMESTAMP"),
    )
    m1_pending: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text("true"),
    )
    m2_pending: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text("true"),
    )


class TradeIntegrityMonitorCursor(Base):
    """Durable bounded-sweep progress for one trade integrity monitor.

    PostgreSQL continues after (scanned_id, scanned_executed_at), with a
    fixed allocation bound and observation time (ceiling_id, ceiling_at).
    The next snapshot supplies ceiling_xid. While recheck_xid is set, all
    progress since recheck_id is speculative. A null recheck_id means that
    the bounded time scan through id_start must run again. During that
    scan scanned_timestamp precedes the id and execution time in the key.
    ceiling_writers captures virtual transactions holding sequence locks.
    id_covered_through preserves certified progress across a rollback to
    the older time sweep. SQLite uses only the original time cursor.
    """

    __tablename__ = "trade_integrity_monitor_cursors"
    __table_args__ = (
        CheckConstraint(
            "monitor IN ('m1', 'm2')",
            name="ck_trade_integrity_monitor_cursors_monitor",
        ),
        CheckConstraint(
            "scan_cursor_id >= 0",
            name="ck_trade_integrity_monitor_cursors_scan_cursor_id",
        ),
    )
    monitor: Mapped[str] = mapped_column(String(2), primary_key=True)
    covered_through: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    scan_cursor_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    scan_cursor_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    scan_end: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    scanned_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    ceiling_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    ceiling_xid: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    recheck_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    recheck_xid: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    last_allocated_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    scanned_executed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    ceiling_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    id_covered_through: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    id_start: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    scanned_timestamp: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    ceiling_writers: Mapped[list[str] | None] = mapped_column(
        JSON(none_as_null=True), nullable=True
    )


class Order(TemporalMixin, Base):
    """SQLAlchemy model for trading order records.

    PK ``id`` is overridden to ``BigInteger`` on PostgreSQL for
    consistency with the other high-write tables.
    """

    __tablename__ = "orders"
    __table_args__ = (
        Index(
            "uq_orders_client_oid",
            "instrument_public_id",
            "mode",
            "client_order_id",
            unique=True,
            sqlite_where=text(
                "client_order_id IS NOT NULL AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "client_order_id IS NOT NULL AND known_to = '9999-12-31 23:59:59+00'"
            ),
        ),
        Index(
            "uq_orders_exchange_oid",
            "instrument_public_id",
            "mode",
            "exchange_order_id",
            unique=True,
            sqlite_where=text(
                "exchange_order_id IS NOT NULL AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "exchange_order_id IS NOT NULL AND known_to = '9999-12-31 23:59:59+00'"
            ),
        ),
        Index(
            "ix_orders_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_orders_wallet_public_id_created_at",
            "wallet_public_id",
            "created_at",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_orders_status_created_at",
            "status",
            "created_at",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_orders_mode"),
        CheckConstraint(_CK_SIDE_BUY_SELL, name="ck_orders_side"),
        CheckConstraint(_CK_ORDER_TYPE_VALUES, name="ck_orders_order_type"),
        CheckConstraint(_CK_ORDERS_STATUS_WIRE, name="ck_orders_status"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    client_order_id: Mapped[str | None] = mapped_column(String(64), index=True)
    exchange_order_id: Mapped[str | None] = mapped_column(String(64), index=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime())
    updated_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    side: Mapped[str] = mapped_column(String(4))
    order_type: Mapped[str] = mapped_column(String(16))
    price: Mapped[float | None] = mapped_column(Float)
    size: Mapped[float] = mapped_column(Float)
    status: Mapped[str] = mapped_column(String(16))
    time_in_force: Mapped[str | None] = mapped_column(String(16))
    filled_size: Mapped[float] = mapped_column(Float, default=0.0, server_default="0")
    average_price: Mapped[float | None] = mapped_column(Float)
    error: Mapped[str | None] = mapped_column(String(512))
    leverage: Mapped[int | None] = mapped_column(Integer, nullable=True)
    reduce_only: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    post_only: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    plan_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True, index=True)


class Execution(TemporalMixin, Base):
    """SQLAlchemy model for order execution fills.

    PK ``id`` is overridden to ``BigInteger`` on PostgreSQL for
    consistency with the other high-write tables.

    Scope + counter (S4c-2): ``exchange``/``mode`` are the immutable
    certification scope, resolved ONCE at ingest from the active
    Order -> Instrument lineage, and ``scope_sequence`` is a per-
    ``(wallet_public_id, exchange, mode)`` contiguous commit-ordered
    counter ``1..N`` assigned by ``insert_execution`` under the
    per-wallet execution fence. ``scope_sequence`` is unrelated to
    ``TemporalMixin.sequence_id`` (bus provenance) — the former orders
    committed fills inside one account scope, the latter orders
    messages inside one session. The columns carry NO server defaults:
    a scope must never be fabricated (migration 0029 backfills, the
    writer always supplies).

    Append-only doctrine, schema-enforced: executions are ledger
    events — no code path may close (``known_to``) or revise a row.
    The TOTAL unique index ``uq_executions_scope_sequence`` (no
    ``known_to`` predicate) turns any future SCD2 close+supersede of an
    execution row into a write-time ``IntegrityError``, because the
    successor would collide on ``(wallet, exchange, mode,
    scope_sequence)``. Corrections must enter as NEW events with fresh
    counters, never as revisions of committed ones.
    """

    __tablename__ = "executions"
    __table_args__ = (
        Index(
            "uq_executions_order_exec",
            "order_public_id",
            "exec_id",
            unique=True,
            sqlite_where=text("exec_id IS NOT NULL"),
            postgresql_where=text("exec_id IS NOT NULL"),
        ),
        Index(
            "uq_executions_order_trade",
            "order_public_id",
            "trade_id",
            unique=True,
            sqlite_where=text("trade_id IS NOT NULL"),
            postgresql_where=text("trade_id IS NOT NULL"),
        ),
        Index(
            "ix_executions_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_executions_wallet_ts",
            "wallet_public_id",
            "timestamp",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_executions_scope_sequence",
            "wallet_public_id",
            "exchange",
            "mode",
            "scope_sequence",
            unique=True,
        ),
        CheckConstraint(
            _CK_EXCHANGE_LOWER_NON_EMPTY,
            name="ck_executions_exchange_lower",
        ),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_executions_mode"),
        CheckConstraint("scope_sequence >= 1", name="ck_executions_scope_sequence"),
        CheckConstraint(_CK_SIDE_BUY_SELL, name="ck_executions_side"),
        CheckConstraint(_CK_EXECUTIONS_STATUS, name="ck_executions_status"),
        CheckConstraint(
            "numeric_provenance IS NULL OR numeric_provenance IN ('venue_raw', 'legacy_float')",
            name="ck_executions_numeric_provenance",
        ),
        CheckConstraint(
            "(price_decimal IS NULL OR LENGTH(TRIM(price_decimal)) > 0) AND "
            "(size_decimal IS NULL OR LENGTH(TRIM(size_decimal)) > 0) AND "
            "(fee_decimal IS NULL OR LENGTH(TRIM(fee_decimal)) > 0) AND "
            "((price_decimal IS NULL AND size_decimal IS NULL AND fee_decimal IS NULL) OR "
            "numeric_provenance IS NOT NULL)",
            name="ck_executions_raw_decimals",
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    order_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    scope_sequence: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), nullable=False
    )
    exec_id: Mapped[str | None] = mapped_column(String(64))
    trade_id: Mapped[str | None] = mapped_column(String(64))
    side: Mapped[str] = mapped_column(String(4))
    status: Mapped[str] = mapped_column(String(16))
    price: Mapped[float] = mapped_column(Float)
    size: Mapped[float] = mapped_column(Float)
    fee: Mapped[float] = mapped_column(Float)
    fee_asset: Mapped[str] = mapped_column(String(16))
    price_decimal: Mapped[str | None] = mapped_column(Text, nullable=True)
    size_decimal: Mapped[str | None] = mapped_column(Text, nullable=True)
    fee_decimal: Mapped[str | None] = mapped_column(Text, nullable=True)
    counter_amount_decimal: Mapped[str | None] = mapped_column(Text, nullable=True)
    numeric_provenance: Mapped[str | None] = mapped_column(String(16), nullable=True)
    executed_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    liquidity_role: Mapped[str] = mapped_column(String(16), default="unknown")


@event.listens_for(Execution.__table__, "after_create")
def _install_executions_immutability_triggers(
    target: object, connection: Connection, **kw: object
) -> None:
    """Install the append-only immutability triggers when ``executions`` is created.

    Fires on ``Base.metadata.create_all`` and any other fresh creation of
    the table (with the connection's true dialect), so every
    ``create_all``-built database — the test and in-memory fixtures Alembic
    never touches — physically rejects UPDATE/DELETE just like the
    migration-built production table. ``create_all`` uses
    ``checkfirst=True`` by default, so this fires only when the table is
    actually created; migrations use ``op.*`` and never call
    ``create_all``, so this never fires during a migration run.
    """
    install_execution_immutability_triggers(connection)


class ExecutionAnnulment(TemporalMixin, Base):
    """Append-only manifest of uniquely targeted execution repudiations.

    Doctrine. ``executions`` is an event ledger, not an SCD2 entity: no code
    path may close (``known_to``) or revise a committed row, the TOTAL
    ``uq_executions_scope_sequence`` index turns any close+supersede into a
    write-time ``IntegrityError``, and dual-dialect triggers reject UPDATE and
    DELETE physically. That is deliberate, and it is also why a fill booked by a
    DEFECT — a phantom the venue never executed — can never be taken back in
    place. The ledger's own answer is the one it states in its refusal message:
    corrections enter as NEW appended events. This table is that appended
    correction, kept in a plane of its own so the sealed prefix, its contiguity
    proof, and its hash chain are all untouched.

    New theorem: *effective accounting history is the deterministic fold of a
    physically immutable contiguous execution prefix and a uniquely targeted,
    physically immutable annulment manifest whose knowledge instant is PROVEN
    by an append-only visibility observation rather than assumed from a
    pre-commit stamp.* The observation plane is
    :class:`ExecutionAnnulmentVisibility`; without its row a correction is
    durable but not yet historically knowable, and history refuses rather than
    folding it.

    Binding. One row targets exactly ONE execution by
    ``target_execution_public_id`` (its immutable public identity) AND
    ``target_execution_digest`` (the canonical row digest from
    :func:`snapper.application.portfolio.execution_chain.execution_row_digest`,
    over the identical bytes the tamper-evidence chain folds). The id says WHICH
    row; the digest says which row CONTENT. An operator supplies the digest they
    inspected and the writer refuses when the stored row disagrees, so a
    manifest row can never silently acquire a different meaning than the one
    authorized. The denormalized ``wallet_public_id`` / ``exchange`` / ``mode``
    / ``scope_sequence`` restate the target's certification coordinates so a
    scope's manifest is readable without joining the ledger, and the writer
    proves they equal the target's own.

    Uniqueness is TOTAL, exactly like the executions doctrine it mirrors: both
    ``uq_execution_annulments_target`` and ``uq_execution_annulments_scope``
    carry NO ``known_to`` predicate. A second annulment of one execution — or of
    one scope slot — is a write-time ``IntegrityError`` rather than a silently
    tolerated second opinion, and no SCD2 successor can ever be inserted.

    Rows always keep ``known_to`` open. ``ck_execution_annulments_known_to_open``
    enforces it at insert time (the only time it can be set, since the table's
    own ``execution_annulments_reject_update`` trigger makes a later close
    physically impossible). One CHECK text holds on BOTH dialects because the
    bound is the explicitly UTC-qualified start of the sentinel day: SQLite
    compares the stored ``'9999-12-31 23:59:59.000000'`` against it as text
    (NUMERIC affinity cannot reduce either side to a number, so the comparison
    stays lexicographic and orders correctly), while PostgreSQL folds it to an
    unambiguous ``timestamptz`` constant with no session-timezone dependence.
    Any real close instant is centuries below the bound.

    Not an SCD2 entity and not CRUD. The only writer is
    ``SQLAlchemyRepository.record_execution_annulment``; the physical table name
    is registered in ``IMMUTABLE_LEDGER_TABLE_NAMES`` so every generic mutation
    primitive refuses it by name, and no API or public CRUD surface exposes it.
    """

    __tablename__ = "execution_annulments"
    __table_args__ = (
        Index(
            "uq_execution_annulments_target",
            "target_execution_public_id",
            unique=True,
        ),
        Index(
            "uq_execution_annulments_scope",
            "wallet_public_id",
            "exchange",
            "mode",
            "scope_sequence",
            unique=True,
        ),
        Index(
            "ix_execution_annulments_public_id",
            "public_id",
            unique=True,
        ),
        Index(
            "ix_execution_annulments_manifest",
            "wallet_public_id",
            "mode",
            "correction_time",
        ),
        CheckConstraint(
            _CK_EXCHANGE_LOWER_NON_EMPTY,
            name="ck_execution_annulments_exchange_lower",
        ),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_execution_annulments_mode"),
        CheckConstraint("scope_sequence >= 1", name="ck_execution_annulments_scope_sequence"),
        CheckConstraint(_CK_EXECUTION_ANNULMENT_REASON, name="ck_execution_annulments_reason"),
        CheckConstraint(
            "LENGTH(target_execution_digest) = 64 AND "
            "target_execution_digest = LOWER(target_execution_digest)",
            name="ck_execution_annulments_digest",
        ),
        CheckConstraint(
            "LENGTH(TRIM(evidence_json)) > 0",
            name="ck_execution_annulments_evidence",
        ),
        CheckConstraint(
            _CK_EXECUTION_ANNULMENT_KNOWN_TO_OPEN,
            name="ck_execution_annulments_known_to_open",
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    target_execution_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    target_execution_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    scope_sequence: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), nullable=False
    )
    annulled_by_user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    """The OPERATOR-ASSERTED acting user, proven to exist and be active.

    Stamped as the acting USER, mirroring
    ``WalletOperatorScopeGrant.granted_by_user_public_id``: an administrative
    act over someone else's money truth is attributed to the person who took it,
    while an ``operator_public_id`` names the SUBJECT of an act, not its author.
    NOT NULL by design — there is no automation that may annul an execution, so
    an unattributed correction is not a thing this table can hold.

    What this column is NOT is an authentication result, and the difference
    matters enough to state here rather than leave to a reader's assumption. The
    only writer is a maintenance command run on the database host: it has no
    session, no token and no principal, so nothing in that path can authenticate
    anyone. What the writer DOES prove, inside the same fenced transaction that
    appends the correction, is that the asserted id resolves to a ``users`` row
    that is present and ``is_active`` — which catches a typo and a fabricated
    identity, and catches nothing else. Whoever can reach the writer can name
    any active user, so this attribution is exactly as strong as the control
    over that host; the reviewable weight of the act lives in the request
    document and ``evidence_json``, never in this field alone."""
    correction_time: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    """The instant the OPERATOR declares the booking repudiated from.

    Audit metadata, disclosed to humans and never load-bearing. The instant a
    correction counts as KNOWN is ``TemporalMixin.timestamp``, which the writer
    stamps from the server clock: every knowledge-horizon fold filters on that,
    so a read whose horizon predates the correction keeps failing exactly as it
    did before the operator acted and historical answers stay reproducible.
    Keying the fold on this column instead would make the guarantee a claim —
    a caller could set it into the past and silently rewrite an answer the
    system has already given."""
    reason: Mapped[str] = mapped_column(String(32), nullable=False)
    """Why the target may be repudiated, from a CHECK-constrained closed set.

    ``unwitnessed_phantom`` — a booking defect recorded a fill the venue never
    executed (the resting-order open/closed mismap that booked a size-0 price-0
    row, and the paper pricing bug). ``unwitnessed_legacy_lineage`` — the
    booking predates durable ``fill_observed`` lineage, so no witness can ever
    be produced for it and economic replay can never prove it either way.

    The set is closed to UNWITNESSED causes on purpose: the writer refuses any
    target that a ``fill_observed`` witness matches, so a reason implying a real
    venue fill (a duplicate booking, a mispriced but genuine trade) could never
    be recorded here honestly. Such cases are corrected by appending new
    execution events, not by annulment."""
    evidence_json: Mapped[str] = mapped_column(Text, nullable=False)
    """Canonical JSON envelope recording HOW the target was diagnosed.

    Free-form object validated at the writer boundary (a non-empty JSON object,
    no duplicate keys, finite numbers only) and stored with sorted keys and
    compact separators so two operators recording the same facts store the same
    bytes. Deliberately not a fixed schema: the diagnosis of the next booking
    defect is not knowable now, and an under-specified envelope that gets filled
    with the truth beats a rigid one that gets filled with a placeholder."""


@event.listens_for(ExecutionAnnulment.__table__, "after_create")
def _install_execution_annulment_immutability_triggers(
    target: object, connection: Connection, **kw: object
) -> None:
    """Install the append-only triggers when ``execution_annulments`` is created.

    Fires on ``Base.metadata.create_all`` and any other fresh creation of the
    table with the connection's true dialect, so every ``create_all``-built
    database physically rejects UPDATE/DELETE on the correction manifest just
    like the migration-built production table. ``create_all`` defaults to
    ``checkfirst=True`` so this fires only on actual creation, and migrations
    use ``op.*`` rather than ``create_all`` so it never fires during a migration
    run (migration 0037 calls the same installer explicitly).
    """
    install_execution_annulment_immutability_triggers(connection)


class ExecutionAnnulmentVisibility(TemporalMixin, Base):
    """Append-only observations proving when each correction became DURABLE.

    Doctrine. A correction's knowledge instant decides which historical answers
    may fold it, so it has to be a fact rather than a claim. The manifest row
    cannot supply one: its ``timestamp`` is stamped by the writer just BEFORE
    the insert, and no supported dialect will assign a commit-time value to an
    ordinary column, so a stalled writer could commit a row carrying an instant
    from before it existed — and a historical read landing in that gap would
    fold a correction the database could not have shown it.

    This table closes that class outright. After the manifest transaction
    COMMITS, a SECOND transaction re-reads the annulment by its immutable public
    id; SEEING a committed row is proof of durability, and only then is
    ``observed_at`` stamped and this row appended. The proof is therefore:

        ``annulment_durable_at <= observed_at``

    because the observation cannot be taken before the read that witnessed the
    row. Folding a correction into a historical horizon only when
    ``observed_at <= as_of`` can consequently never claim knowledge earlier than
    durability, for any stall of any length. There is no margin, no clock
    heuristic, and nothing to monitor.

    A correction whose observation is missing — the second transaction failed,
    or has not run yet — is simply not folded by historical reads. That is the
    conservative direction: the scope's certification refuses rather than
    fabricating economics, and
    ``SQLAlchemyRepository.observe_execution_annulment_visibility`` completes
    the record afterwards. Current-truth reads need no observation at all: a
    read that asked for NO horizon and can SEE the manifest row has performed
    the durability proof itself.

    Append-only for the same reason the manifest is, only more sharply. A
    mutable ``observed_at`` would let the proven instant be moved earlier, which
    is exactly the forgery this ledger exists to prevent; a deletable
    observation would retract a correction from history that has already been
    reported with it. ``uq_execution_annulment_visibility_annulment`` and
    ``uq_execution_annulment_visibility_annulment_id`` are both TOTAL, so one
    correction has exactly one observation under either spelling of its
    identity, and the completion path is idempotent by collision rather than by
    a check-then-write race.
    """

    __tablename__ = "execution_annulment_visibility"
    __table_args__ = (
        Index(
            "uq_execution_annulment_visibility_annulment",
            "annulment_public_id",
            unique=True,
        ),
        Index(
            "uq_execution_annulment_visibility_annulment_id",
            "annulment_id",
            unique=True,
        ),
        Index(
            "ix_execution_annulment_visibility_public_id",
            "public_id",
            unique=True,
        ),
        Index(
            "ix_execution_annulment_visibility_scope",
            "wallet_public_id",
            "mode",
            "observed_at",
        ),
        CheckConstraint(
            _CK_EXCHANGE_LOWER_NON_EMPTY,
            name="ck_execution_annulment_visibility_exchange_lower",
        ),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_execution_annulment_visibility_mode"),
        CheckConstraint(
            "annulment_id >= 1",
            name="ck_execution_annulment_visibility_annulment_id",
        ),
        CheckConstraint(
            _CK_EXECUTION_ANNULMENT_KNOWN_TO_OPEN,
            name="ck_execution_annulment_visibility_known_to_open",
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    annulment_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    """Public identity of the correction this observation proves durable."""
    annulment_id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), nullable=False
    )
    """The correction's immutable surrogate id, recorded alongside its public id.

    Both are stored for the same reason the manifest binds its target by id AND
    digest: an observation must name one exact row and be checkable against it
    from either direction, so a public id re-pointed at different storage cannot
    quietly inherit an older proof."""
    observed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    """The instant a reader SAW the committed correction — its proven knowledge time.

    Stamped after a successful re-read in a transaction later than the one that
    appended the correction, so it provably postdates durability. This is the
    only value any historical fold compares against a read horizon."""
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)


@event.listens_for(ExecutionAnnulmentVisibility.__table__, "after_create")
def _install_execution_annulment_visibility_immutability_triggers(
    target: object, connection: Connection, **kw: object
) -> None:
    """Install the append-only triggers when the visibility ledger is created.

    Fires on ``Base.metadata.create_all`` and any other fresh creation of the
    table with the connection's true dialect, so every ``create_all``-built
    database physically rejects UPDATE/DELETE on the observations just like the
    migration-built production table. ``create_all`` defaults to
    ``checkfirst=True`` so this fires only on actual creation, and migrations
    use ``op.*`` rather than ``create_all`` so it never fires during a migration
    run (migration 0039 calls the same installer explicitly).
    """
    install_execution_annulment_visibility_immutability_triggers(connection)


class Position(TemporalMixin, Base):
    """Truthful position projection per (instrument, mode, wallet) identity.

    PnL Phase 2: written by the trader after every committed checkpoint
    (fill and funding paths) and rebuilt on recovery — before Phase 2 the
    table had NO production writer and the read surface served an empty
    projection. One SCD2 active row per identity; paper strategy-tag
    shards aggregate into the identity (quantity is the fsum of shard
    quantities, ``average_price`` is the absolute-quantity-weighted VWAP
    of same-direction shards and NULL when directions oppose or any
    non-flat shard lacks an entry).

    The mark price and its evidence time retain the last valid 1m candle close,
    including aged closes. Both are NULL with unrealized PnL when no usable
    candle exists. Read payloads derive staleness from evidence time.
    The source venue event ID is the maximum durable
    venue-event WATERMARK consumed into this state, not the exact causal
    fill: recovery may advance it over non-fill lifecycle events and
    funding changes ``realized_pnl`` without advancing it (funding
    provenance lives in the accrual ledger). ``realized_pnl`` is net of
    quote- and base-denominated execution fees and funding accruals,
    mirroring TradeService semantics. Unpriced third-currency fees are
    excluded from quote cash and ``realized_pnl`` and handled in the
    P&L timeline via FX conversion.
    """

    __tablename__ = "positions"
    __table_args__ = (
        Index(
            "uq_positions_instrument_public_id",
            "instrument_public_id",
            "mode",
            "wallet_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_positions_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    quantity: Mapped[float] = mapped_column(Float)
    average_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    unrealized_pnl: Mapped[float | None] = mapped_column(Float, nullable=True)
    realized_pnl: Mapped[float] = mapped_column(Float)
    mark_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    marked_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    source_venue_event_id: Mapped[int | None] = mapped_column(Integer, nullable=True)


_CK_PNL_POINT_KIND = "point_kind IN ('anchor', 'sample')"
_CK_PNL_VALUATION_STATUS = "valuation_status IN ('complete', 'incomplete')"
_CK_PNL_ANCHOR_ZERO = (
    "point_kind != 'anchor' OR "
    "(realized_pnl = 0 AND fee_pnl = 0 AND accrual_pnl = 0 AND "
    "external_flow_adjustment = 0 AND opening_basket_json IS NOT NULL)"
)
_CK_PNL_VALUATION_COMPLETE = (
    "(valuation_status = 'complete' AND unrealized_pnl IS NOT NULL AND "
    "mark_source IS NOT NULL AND mark_time IS NOT NULL) OR "
    "(valuation_status = 'incomplete' AND unrealized_pnl IS NULL)"
)


class PortfolioPnlPoint(TemporalMixin, Base):
    """Canonical P&L series point per (wallet, mode, valuation_ccy, point_time).

    PnL Phase 5. One SCD2 active row per identity; late fills / corrected
    candles supersede the affected minute via close-and-reinsert. The series is
    epoch-relative: ``realized_pnl`` / ``fee_pnl`` / ``accrual_pnl`` are the
    cumulative price-realized, fee, and funding-accrual components since the
    epoch's t0 anchor (all exactly zero on the ``anchor`` row itself), kept as
    SEPARATE components so funding never double-counts against the funding-
    inclusive ``Position.realized_pnl``. On an ``anchor`` row,
    ``unrealized_pnl`` is raw historical opening audit metadata only. Runtime
    reconstruction rebases every surviving shard's entry to its frozen t0 mark,
    so the public t0 realized, fee, accrual, unrealized, and net components are
    all exactly zero. No hidden baseline is subtracted from later public points.

    ``point_kind`` is ``anchor`` (the durable activation seed carrying the frozen
    opening basket, each shard's historical-basis audit and rebased t0 mark,
    legacy unattributed weights, and per-exchange scope watermark map in
    ``opening_basket_json`` / ``contributions_json`` / ``watermarks_json``) or
    ``sample`` (a Phase-5B continuous 1m point). v1 writes only the anchor; the
    on-demand timeline reconstructs samples from the anchor plus the immutable
    execution ledger.

    Valuation is honest: a minute with a missing mark is ``valuation_status =
    incomplete`` with ``unrealized_pnl`` NULL — never a carried-forward mark. USD
    cash / position-value / equity and ``drawdown`` are Phase-5B fields that stay
    NULL until the persisted forward-only snapshotter and complete-basket
    valuation exist; the net P&L delta and equity aggregates are derived, not
    stored, so no cross-column consistency invariant can drift.
    """

    __tablename__ = "portfolio_pnl_points"
    __table_args__ = (
        Index(
            "uq_portfolio_pnl_points_identity",
            "wallet_public_id",
            "mode",
            "valuation_ccy",
            "point_time",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_portfolio_pnl_points_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_portfolio_pnl_points_series",
            "wallet_public_id",
            "mode",
            "epoch_public_id",
            "point_time",
        ),
        Index(
            "ix_portfolio_pnl_points_anchor",
            "wallet_public_id",
            "mode",
            "valuation_ccy",
            sqlite_where=_PNL_POINT_ANCHOR,
            postgresql_where=_PNL_POINT_ANCHOR,
        ),
        Index(
            "ix_portfolio_pnl_points_active_peak",
            "wallet_public_id",
            "mode",
            "valuation_ccy",
            "epoch_public_id",
            "calc_version",
            text("(cash_usd + position_value_usd) DESC NULLS LAST"),
            text("point_time DESC"),
            postgresql_where=_PNL_POINT_ACTIVE_PEAK_PG,
        ).ddl_if(dialect="postgresql"),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_portfolio_pnl_points_mode"),
        CheckConstraint(_CK_PNL_POINT_KIND, name="ck_portfolio_pnl_points_kind"),
        CheckConstraint(_CK_PNL_VALUATION_STATUS, name="ck_portfolio_pnl_points_valuation_status"),
        CheckConstraint(_CK_PNL_ANCHOR_ZERO, name="ck_portfolio_pnl_points_anchor_zero"),
        CheckConstraint(
            _CK_PNL_VALUATION_COMPLETE, name="ck_portfolio_pnl_points_valuation_complete"
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    valuation_ccy: Mapped[str] = mapped_column(String(16))
    point_time: Mapped[datetime] = mapped_column(TZDateTime())
    point_kind: Mapped[str] = mapped_column(String(16))
    epoch_public_id: Mapped[str] = mapped_column(UUIDColumn())
    calc_version: Mapped[str] = mapped_column(String(16))
    valuation_status: Mapped[str] = mapped_column(String(16))
    realized_pnl: Mapped[float] = mapped_column(Float, default=0.0)
    fee_pnl: Mapped[float] = mapped_column(Float, default=0.0)
    accrual_pnl: Mapped[float] = mapped_column(Float, default=0.0)
    unrealized_pnl: Mapped[float | None] = mapped_column(Float, nullable=True)
    external_flow_adjustment: Mapped[float] = mapped_column(Float, default=0.0)
    cash_usd: Mapped[float | None] = mapped_column(Float, nullable=True)
    position_value_usd: Mapped[float | None] = mapped_column(Float, nullable=True)
    drawdown: Mapped[float | None] = mapped_column(Float, nullable=True)
    mark_source: Mapped[str | None] = mapped_column(String(32), nullable=True)
    mark_time: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    watermarks_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    opening_basket_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    contributions_json: Mapped[str | None] = mapped_column(Text, nullable=True)


class PortfolioPnlCorrectionFrontier(Base):
    """Mutable continuation control, separate from immutable financial evidence.

    Sample writes and this row's revision advance share one fenced transaction.
    Completed rows remain present so an invalidation racing the last chunk cannot
    be mistaken for an initial creation. Each epoch and calculation version has
    its own identity; no sample row is repurposed as a control cursor.
    """

    __tablename__ = "portfolio_pnl_correction_frontiers"
    __table_args__ = (
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_pnl_correction_mode"),
        CheckConstraint("generation >= 1 AND revision >= 1", name="ck_pnl_correction_revision"),
        CheckConstraint("window_start <= tip AND tip <= as_of", name="ck_pnl_correction_window"),
        CheckConstraint(
            "next_minute IS NULL OR (window_start <= next_minute AND next_minute <= tip)",
            name="ck_pnl_correction_next",
        ),
        CheckConstraint(
            "repair_from IS NULL OR (window_start <= repair_from AND repair_from <= tip)",
            name="ck_pnl_correction_repair",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    mode: Mapped[str] = mapped_column(String(8), primary_key=True)
    valuation_ccy: Mapped[str] = mapped_column(String(16), primary_key=True)
    epoch_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    calc_version: Mapped[str] = mapped_column(String(16), primary_key=True)
    generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    window_start: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    next_minute: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    tip: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    as_of: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    baseline_watermarks_json: Mapped[str] = mapped_column(Text, nullable=False)
    pending_watermarks_json: Mapped[str] = mapped_column(Text, nullable=False)
    raw_execution_watermarks_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    execution_manifest_digest: Mapped[str | None] = mapped_column(String(64), nullable=True)
    has_fill_gap: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    expected_venues_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    venue_event_watermarks_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    fill_witness_digest: Mapped[str | None] = mapped_column(String(64), nullable=True)
    prior_peak: Mapped[float | None] = mapped_column(Float, nullable=True)
    repair_from: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class PortfolioPnlOpeningCheckpoint(Base):
    """Durable certified opening-checkpoint snapshot for settled P&L scopes.

    Stores the carried engine boundary state at ``checkpoint_minute`` alongside
    every version, watermark, canonical digest, and aggregate fingerprint needed
    to verify prefix immutability at resume time before reading only suffix data.
    """

    __tablename__ = "portfolio_pnl_opening_checkpoints"
    __table_args__ = (
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_pnl_opening_checkpoints_mode"),
        CheckConstraint(
            "schema_version >= 1",
            name="ck_pnl_opening_checkpoints_schema_version",
        ),
        CheckConstraint(
            "source_generation >= 1",
            name="ck_pnl_opening_checkpoints_source_generation",
        ),
        CheckConstraint(
            "checkpoint_minute <= as_of",
            name="ck_pnl_opening_checkpoints_as_of",
        ),
        CheckConstraint(
            "event_fx_candle_count >= 0",
            name="ck_pnl_opening_checkpoints_fx_candle_count",
        ),
        CheckConstraint(
            "event_fx_candle_max_id >= 0",
            name="ck_pnl_opening_checkpoints_fx_candle_max_id",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    mode: Mapped[str] = mapped_column(String(8), primary_key=True)
    valuation_ccy: Mapped[str] = mapped_column(String(16), primary_key=True)
    epoch_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    calc_version: Mapped[str] = mapped_column(String(16), primary_key=True)
    timeline_calc_version: Mapped[str] = mapped_column(String(16), nullable=False)
    fx_policy_version: Mapped[str] = mapped_column(String(64), nullable=False)
    schema_version: Mapped[int] = mapped_column(Integer, nullable=False)
    source_generation: Mapped[int] = mapped_column(BigInteger, nullable=False)
    checkpoint_minute: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    as_of: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    anchor_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    anchor_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    cutoff_execution_watermarks_json: Mapped[str] = mapped_column(Text, nullable=False)
    execution_chain_digests_json: Mapped[str] = mapped_column(Text, nullable=False)
    cutoff_execution_counts_json: Mapped[str] = mapped_column(Text, nullable=False)
    applied_watermarks_json: Mapped[str] = mapped_column(Text, nullable=False)
    deferred_execution_sequences_json: Mapped[str] = mapped_column(Text, nullable=False)
    prefix_has_idless_executions: Mapped[bool] = mapped_column(Boolean, nullable=False)
    execution_manifest_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    prefix_annulment_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    accrual_prefix_fingerprint_json: Mapped[str] = mapped_column(Text, nullable=False)
    prefix_lineage_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    prefix_fill_witness_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    prefix_venue_event_watermarks_json: Mapped[str] = mapped_column(Text, nullable=False)
    source_expected_venues_json: Mapped[str] = mapped_column(Text, nullable=False)
    source_venue_event_watermarks_json: Mapped[str] = mapped_column(Text, nullable=False)
    source_fill_witness_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    symbol_ref_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    consumed_fx_pairs_json: Mapped[str] = mapped_column(Text, nullable=False)
    consumed_fx_open_ats_json: Mapped[str] = mapped_column(Text, nullable=False)
    event_fx_exchanges_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    event_fx_candle_count: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_fx_candle_id_sum: Mapped[str] = mapped_column(Text, nullable=False)
    event_fx_candle_max_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    event_fx_candle_max_ts: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    state_json: Mapped[str] = mapped_column(Text, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class FxConversionElection(TemporalMixin, Base):
    """Bitemporal decision selecting one exact-coverage conversion plane.

    The requirement manifest digest includes the general-consumer event subset
    as well as combined minutes, keeping each event classification distinct in
    the existing identity indexes without additional schema columns.
    """

    __tablename__ = "fx_conversion_elections"
    __table_args__ = (
        Index(
            "uq_fx_elections_shared_identity",
            "requirement_manifest_digest",
            "election_policy_version",
            "calculation_version",
            "scope_kind",
            "source_currency",
            "target_currency",
            "unordered_pair",
            "resolved_knowledge_at",
            unique=True,
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' AND scope_kind = 'shared_pair' "
                "AND completeness_state IN ('complete', 'carried', 'partial')"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31T23:59:59+00:00' AND scope_kind = 'shared_pair' "
                "AND completeness_state IN ('complete', 'carried', 'partial')"
            ),
        ),
        Index(
            "uq_fx_elections_instrument_identity",
            "requirement_manifest_digest",
            "election_policy_version",
            "calculation_version",
            "scope_kind",
            "consumer_instrument_public_id",
            "source_currency",
            "target_currency",
            "unordered_pair",
            "resolved_knowledge_at",
            unique=True,
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' AND scope_kind = 'instrument_owned' "
                "AND completeness_state IN ('complete', 'carried', 'partial')"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31T23:59:59+00:00' AND scope_kind = 'instrument_owned' "
                "AND completeness_state IN ('complete', 'carried', 'partial')"
            ),
        ),
        Index(
            "uq_fx_elections_shared_refusal",
            "requirement_manifest_digest",
            "election_policy_version",
            "calculation_version",
            "scope_kind",
            "source_currency",
            "target_currency",
            "unordered_pair",
            "refusal_reason_digest",
            unique=True,
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' AND scope_kind = 'shared_pair' "
                "AND completeness_state = 'refused'"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31T23:59:59+00:00' AND scope_kind = 'shared_pair' "
                "AND completeness_state = 'refused'"
            ),
        ),
        Index(
            "uq_fx_elections_instrument_refusal",
            "requirement_manifest_digest",
            "election_policy_version",
            "calculation_version",
            "scope_kind",
            "consumer_instrument_public_id",
            "source_currency",
            "target_currency",
            "unordered_pair",
            "refusal_reason_digest",
            unique=True,
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' "
                "AND scope_kind = 'instrument_owned' AND completeness_state = 'refused'"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31T23:59:59+00:00' "
                "AND scope_kind = 'instrument_owned' AND completeness_state = 'refused'"
            ),
        ),
        Index(
            "ix_fx_elections_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "scope_kind IN ('shared_pair', 'instrument_owned')",
            name="ck_fx_elections_scope_kind",
        ),
        CheckConstraint(
            "(scope_kind = 'shared_pair' AND consumer_instrument_public_id IS NULL) OR "
            "(scope_kind = 'instrument_owned' AND consumer_instrument_public_id IS NOT NULL)",
            name="ck_fx_elections_scope_owner",
        ),
        CheckConstraint(
            "completeness_state IN ('complete', 'carried', 'partial', 'refused')",
            name="ck_fx_elections_completeness",
        ),
        CheckConstraint(
            "(completeness_state IN ('complete', 'carried') AND refusal_reason_json IS NULL AND "
            "refusal_reason_digest IS NULL AND "
            "selected_source_exchange IS NOT NULL AND selected_source_instrument_public_id IS NOT NULL "
            "AND selected_native_symbol IS NOT NULL AND selected_base IS NOT NULL "
            "AND selected_quote IS NOT NULL AND selected_orientation IS NOT NULL) OR "
            "(completeness_state = 'partial' AND refusal_reason_json IS NOT NULL AND "
            "refusal_reason_digest IS NOT NULL AND "
            "selected_source_exchange IS NOT NULL AND selected_source_instrument_public_id IS NOT NULL "
            "AND selected_native_symbol IS NOT NULL AND selected_base IS NOT NULL "
            "AND selected_quote IS NOT NULL AND selected_orientation IS NOT NULL) OR "
            "(completeness_state = 'refused' AND refusal_reason_json IS NOT NULL AND "
            "refusal_reason_digest IS NOT NULL AND "
            "selected_source_exchange IS NULL AND selected_source_instrument_public_id IS NULL "
            "AND selected_native_symbol IS NULL AND selected_base IS NULL "
            "AND selected_quote IS NULL AND selected_orientation IS NULL)",
            name="ck_fx_elections_outcome",
        ),
        CheckConstraint(
            "selected_orientation IS NULL OR selected_orientation IN ('direct', 'inverse')",
            name="ck_fx_elections_orientation",
        ),
    )
    scope_kind: Mapped[str] = mapped_column(String(24), nullable=False)
    consumer_instrument_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    source_currency: Mapped[str] = mapped_column(String(16), nullable=False)
    target_currency: Mapped[str] = mapped_column(String(16), nullable=False)
    unordered_pair: Mapped[str] = mapped_column(String(33), nullable=False)
    requirement_manifest_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    requested_knowledge_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    resolved_knowledge_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    election_policy_version: Mapped[str] = mapped_column(String(32), nullable=False)
    calculation_version: Mapped[str] = mapped_column(String(32), nullable=False)
    selected_source_exchange: Mapped[str | None] = mapped_column(String(32), nullable=True)
    selected_source_instrument_public_id: Mapped[str | None] = mapped_column(
        UUIDColumn(), nullable=True
    )
    selected_native_symbol: Mapped[str | None] = mapped_column(String(128), nullable=True)
    selected_base: Mapped[str | None] = mapped_column(String(16), nullable=True)
    selected_quote: Mapped[str | None] = mapped_column(String(16), nullable=True)
    selected_orientation: Mapped[str | None] = mapped_column(String(8), nullable=True)
    decision_inputs_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    completeness_state: Mapped[str] = mapped_column(String(16), nullable=False)
    refusal_reason_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    refusal_reason_digest: Mapped[str | None] = mapped_column(String(64), nullable=True)


class FxConversionProof(TemporalMixin, Base):
    """Exact-minute child proof carrying canonical decimal text.

    ``raw_close_decimal`` and a direct ``conversion_rate_decimal`` are text rather
    than floating or fixed-scale numeric columns. Inverse proofs leave the latter
    null because production divides the amount by ``raw_close`` and never
    multiplies by a precomputed reciprocal. F4 replay uses raw close plus operation.
    ``candle_known_to`` records knowledge-at-pin-time provenance and is never a
    candle-version join key. The fiat candle loader supplies the non-null candle
    session, sequence, and known-to provenance fields at shadow-pin time.
    """

    __tablename__ = "fx_conversion_proofs"
    __table_args__ = (
        Index(
            "uq_fx_proofs_election_minute",
            "election_public_id",
            "conversion_minute",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_fx_proofs_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint("operation IN ('direct', 'inverse')", name="ck_fx_proofs_operation"),
        CheckConstraint(
            "(operation = 'direct' AND conversion_rate_decimal IS NOT NULL) "
            "OR (operation = 'inverse' AND conversion_rate_decimal IS NULL)",
            name="ck_fx_proofs_operation_rate",
        ),
        CheckConstraint(
            "datetime(conversion_minute) = "
            "datetime(candle_open_minute, '+' || (carried_minutes + 1) || ' minutes')",
            name="ck_fx_proofs_carried_minute",
        ).ddl_if(dialect="sqlite"),
        CheckConstraint(
            "conversion_minute = candle_open_minute + INTERVAL '1 minute' "
            "+ carried_minutes * INTERVAL '1 minute'",
            name="ck_fx_proofs_carried_minute",
        ).ddl_if(dialect="postgresql"),
        CheckConstraint(
            f"carried_minutes BETWEEN 0 AND {MAX_CARRIED_MINUTES}",
            name="ck_fx_proofs_carried_bound",
        ),
    )
    election_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    conversion_minute: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    candle_open_minute: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    carried_minutes: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    candle_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    candle_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    candle_session_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    candle_sequence_id: Mapped[int] = mapped_column(Integer, nullable=False)
    candle_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    candle_known_to: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    raw_close_decimal: Mapped[str] = mapped_column(Text, nullable=False)
    operation: Mapped[str] = mapped_column(String(8), nullable=False)
    conversion_rate_decimal: Mapped[str | None] = mapped_column(Text, nullable=True)
    source_instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    proof_digest: Mapped[str] = mapped_column(String(64), nullable=False)


@event.listens_for(FxConversionProof.__table__, "after_create")
def _install_fx_conversion_immutability_triggers(
    target: object, connection: Connection, **kw: object
) -> None:
    """Install both append-only FX artifact trigger families after creation."""
    install_fx_conversion_immutability_triggers(connection)


class VenueAccountObservation(TemporalMixin, Base):
    """Append-only log of every venue account-observation ATTEMPT (Phase 3).

    A dedicated truth plane, DISJOINT from the order-lifecycle
    ``venue_events`` table and the fill-derived ``positions`` projection:
    account snapshots are never folded into a shard, never touch
    TradeService, and never seed recovery. Each row records one poll
    attempt by the per-wallet account observer — including failures and
    unsupported venues — so authority can never be silently invented.
    Balance and open-position reads are SEPARATE venue calls (not an
    atomic snapshot), so their statuses and observation timestamps are
    tracked independently. ``balances_json``/``open_positions_json`` are
    NULL unless the corresponding component was actually ``observed`` or
    ``simulated``. Identity is the FULL ``wallet_public_id`` (UUID), never
    the 12-hex suffix.
    """

    __tablename__ = "venue_account_observations"
    __table_args__ = (
        Index(
            "ix_venue_account_observations_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_venue_account_observations_identity",
            "wallet_public_id",
            "exchange",
            "mode",
        ),
        Index(
            "ix_venue_account_observations_attempt_stream",
            "wallet_public_id",
            "exchange",
            "mode",
            "timestamp",
            "id",
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_venue_account_obs_exchange_lower"),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_venue_account_obs_mode"),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_ATTEMPT_STATUS, name="ck_venue_account_obs_attempt_status"
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_BALANCE_STATUS, name="ck_venue_account_obs_balance_status"
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_POSITION_STATUS, name="ck_venue_account_obs_position_status"
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_BALANCE_OBSERVED_AT,
            name="ck_venue_account_obs_balance_observed_at",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_OBS_SIMULATED_PAPER,
            name="ck_venue_account_obs_simulated_paper",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_OBS_OBSERVED_BALANCE,
            name="ck_venue_account_obs_observed_balance",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_OBS_OBSERVED_POSITION,
            name="ck_venue_account_obs_observed_position",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_BALANCE_JSON_PRESENT,
            name="ck_venue_account_obs_balance_json_present",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_POSITION_OBSERVED_PRESENT,
            name="ck_venue_account_obs_position_observed_present",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    attempt_status: Mapped[str] = mapped_column(String(16))
    balance_status: Mapped[str] = mapped_column(String(16))
    position_status: Mapped[str] = mapped_column(String(16))
    balances_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    open_positions_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    balance_observed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    position_observed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    error: Mapped[str | None] = mapped_column(String(512), nullable=True)


class VenueAccountState(TemporalMixin, Base):
    """Current venue account truth per (wallet, exchange, mode) — SCD2 (Phase 3).

    One active SCD2 row per identity, materialized ATOMICALLY with the
    ``VenueAccountObservation`` that produced it. Authority-driving fields
    are first-class CHECK-constrained columns (never buried in JSON): a
    ``simulated`` status can only ride a paper row, an ``observed`` balance
    must carry its observation timestamp, and ``valuation_status`` is
    ``native_only`` in Phase 3 (zero USD math). The stored ``sync_status``
    is the raw attempt outcome; the read layer derives the EFFECTIVE status
    (``stale`` past ``authoritative_until``, ``clock_error`` on future-dated
    clocks) so a stale row is never served as live truth.

    ``current_attempt_observation_id`` is the latest attempt (never NULL — every
    state comes from an attempt). Balance and positions are INDEPENDENT reads, so
    each carries its own retained-payload provenance:
    ``balance_payload_source_observation_id`` and
    ``position_payload_source_observation_id`` each point at the observation
    whose balance / positions JSON is currently displayed — the attempt's own on
    a fresh read, an earlier successful observation when that component was
    retained. Separate per-component provenance keeps a retained payload from
    masquerading as fresh and never conflates a fresh balance with stale
    positions. This plane NEVER overwrites the fill-derived ``positions``
    projection; reconciling the two is Phase 4.
    """

    __tablename__ = "venue_account_states"
    __table_args__ = (
        Index(
            "uq_venue_account_states_identity",
            "wallet_public_id",
            "exchange",
            "mode",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_venue_account_states_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_venue_account_states_public_id_attempt",
            "public_id",
            "current_attempt_observation_id",
        ),
        Index("ix_venue_account_states_wallet", "wallet_public_id"),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_venue_account_states_exchange_lower"),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_venue_account_states_mode"),
        CheckConstraint(_CK_VENUE_ACCOUNT_SYNC_STATUS, name="ck_venue_account_states_sync_status"),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_BALANCE_STATUS, name="ck_venue_account_states_balance_status"
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_POSITION_STATUS,
            name="ck_venue_account_states_position_status",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_VALUATION_STATUS,
            name="ck_venue_account_states_valuation_status",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_SIMULATED_PAPER,
            name="ck_venue_account_states_simulated_paper",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_BALANCE_OBSERVED_AT,
            name="ck_venue_account_states_balance_observed_at",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_OBSERVED_BALANCE,
            name="ck_venue_account_states_observed_balance",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_OBSERVED_POSITION,
            name="ck_venue_account_states_observed_position",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_OBSERVED_AUTHORITY,
            name="ck_venue_account_states_observed_authority",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_BALANCE_JSON_PRESENT,
            name="ck_venue_account_states_balance_json_present",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_POSITION_OBSERVED_PRESENT,
            name="ck_venue_account_states_position_observed_present",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_BALANCE_PAYLOAD_SOURCE,
            name="ck_venue_account_states_balance_payload_source",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_POSITION_PAYLOAD_SOURCE,
            name="ck_venue_account_states_position_payload_source",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_BALANCE_FRESH_SOURCE,
            name="ck_venue_account_states_balance_fresh_source",
        ),
        CheckConstraint(
            _CK_VENUE_ACCOUNT_POSITION_FRESH_SOURCE,
            name="ck_venue_account_states_position_fresh_source",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    sync_status: Mapped[str] = mapped_column(String(16))
    balance_status: Mapped[str] = mapped_column(String(16))
    position_status: Mapped[str] = mapped_column(String(16))
    valuation_status: Mapped[str] = mapped_column(
        String(16), default="native_only", server_default="native_only"
    )
    balances_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    open_positions_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    balance_observed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    position_observed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    current_attempt_observation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    balance_payload_source_observation_id: Mapped[int | None] = mapped_column(
        Integer, nullable=True
    )
    position_payload_source_observation_id: Mapped[int | None] = mapped_column(
        Integer, nullable=True
    )
    authoritative_until: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    error: Mapped[str | None] = mapped_column(String(512), nullable=True)


class PortfolioSpotReconciliationAnchor(TemporalMixin, Base):
    """Immutable exact bootstrap inventory for live spot reconciliation."""

    __tablename__ = "portfolio_spot_reconciliation_anchors"
    __table_args__ = (
        Index(
            "uq_portfolio_spot_reconciliation_anchors_identity",
            "wallet_public_id",
            "exchange",
            "mode",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_portfolio_spot_reconciliation_anchors_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_portfolio_spot_anchor_exchange_lower"),
        CheckConstraint(_CK_MODE_LIVE, name="ck_portfolio_spot_anchor_mode"),
        CheckConstraint(
            "source_watermark_kind = 'scope_sequence' AND source_watermark >= 1",
            name="ck_portfolio_spot_anchor_watermark",
        ),
        CheckConstraint(
            "LENGTH(TRIM(balances_json)) > 0 AND LENGTH(TRIM(provenance)) > 0",
            name="ck_portfolio_spot_anchor_evidence_text",
        ),
        CheckConstraint("balance_observation_id > 0", name="ck_portfolio_spot_anchor_observation"),
        CheckConstraint(
            "venue_cursor_requested_at <= venue_cursor_observed_at AND "
            "venue_cursor_observed_at <= source_watermark_requested_at AND "
            "source_watermark_requested_at <= source_watermark_captured_at AND "
            "source_watermark_captured_at <= first_request_started_at AND "
            "first_request_completed_at >= first_request_started_at AND "
            "second_request_started_at >= first_request_completed_at AND "
            "second_request_completed_at >= second_request_started_at AND "
            "venue_cursor_confirmed_at >= second_request_completed_at AND "
            "timestamp >= venue_cursor_confirmed_at",
            name="ck_portfolio_spot_anchor_timestamp_order",
        ),
        CheckConstraint(
            "boundary_status = 'cursor_certified'",
            name="ck_portfolio_spot_anchor_boundary_status",
        ),
        CheckConstraint(
            "inventory_status = 'venue_reported_full'",
            name="ck_portfolio_spot_anchor_inventory_status",
        ),
        CheckConstraint(
            "margin_status IN ('cash', 'unsupported_margin', 'unknown')",
            name="ck_portfolio_spot_anchor_margin_status",
        ),
        CheckConstraint(
            "venue_cursor_kind IN ('account_history_item_id') AND "
            "LENGTH(TRIM(venue_cursor_scheme)) > 0 AND "
            "venue_cursor_scheme = LOWER(venue_cursor_scheme) AND "
            "venue_cursor_scheme = TRIM(venue_cursor_scheme) AND "
            "LENGTH(TRIM(venue_cursor_value)) > 0 AND "
            "venue_cursor_value = TRIM(venue_cursor_value)",
            name="ck_portfolio_spot_anchor_venue_cursor",
        ),
        CheckConstraint(
            "SUBSTR(venue_cursor_scheme, 1, LENGTH(exchange) + 1) = exchange || ':'",
            name="ck_portfolio_spot_anchor_cursor_venue_binding",
        ),
        CheckConstraint(
            "LENGTH(source_chain_tip) = 64 AND "
            "source_chain_tip = LOWER(source_chain_tip) AND "
            "source_chain_tip = TRIM(source_chain_tip)",
            name="ck_portfolio_spot_anchor_chain_tip",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    venue_account_state_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    balance_observation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    source_watermark_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    source_watermark: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), nullable=False
    )
    balances_json: Mapped[str] = mapped_column(Text, nullable=False)
    first_request_started_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    first_request_completed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    second_request_started_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    second_request_completed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    boundary_status: Mapped[str] = mapped_column(String(24), nullable=False)
    inventory_status: Mapped[str] = mapped_column(String(24), nullable=False)
    margin_status: Mapped[str] = mapped_column(String(24), nullable=False)
    provenance: Mapped[str] = mapped_column(String(128), nullable=False)
    source_chain_tip: Mapped[str] = mapped_column(String(64), nullable=False)
    venue_cursor_kind: Mapped[str] = mapped_column(String(32), nullable=False)
    venue_cursor_scheme: Mapped[str] = mapped_column(String(64), nullable=False)
    venue_cursor_value: Mapped[str] = mapped_column(String(128), nullable=False)
    venue_cursor_requested_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    venue_cursor_observed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    venue_cursor_confirmed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    source_watermark_requested_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    source_watermark_captured_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class PortfolioMarginCashCut(Base):
    """One recorded cash cut tied to its opening generation and source revisions."""

    __tablename__ = "portfolio_margin_cash_cuts"
    __table_args__ = (
        ForeignKeyConstraint(
            ["terminal_receipt_id", "wallet_public_id", "exchange", "mode"],
            [
                "venue_ledger_window_observations.observation_id",
                "venue_ledger_window_observations.wallet_public_id",
                "venue_ledger_window_observations.exchange",
                "venue_ledger_window_observations.mode",
            ],
            name="fk_margin_cash_cut_terminal_receipt",
        ),
        ForeignKeyConstraint(
            [
                "method_config_revision_id",
                "method_config_public_id",
                "wallet_public_id",
                "exchange",
                "mode",
            ],
            [
                "portfolio_reconciliation_method_configs.id",
                "portfolio_reconciliation_method_configs.public_id",
                "portfolio_reconciliation_method_configs.wallet_public_id",
                "portfolio_reconciliation_method_configs.exchange",
                "portfolio_reconciliation_method_configs.mode",
            ],
            name="fk_margin_cash_cut_config_revision",
            deferrable=False,
        ),
        Index(
            "uq_margin_cash_opening_generation",
            "opening_generation_public_id",
            unique=True,
            postgresql_where=text("is_opening = true"),
            sqlite_where=text("is_opening = true"),
        ),
        *margin_cash_cut_constraints(),
        {"sqlite_with_rowid": False},
    )

    public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    method_config_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    method_config_revision_id: Mapped[int] = mapped_column(Integer(), nullable=False)
    opening_generation_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    account_scope: Mapped[str] = mapped_column(String(160), nullable=False)
    credential_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    credential_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    venue_account_state_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    venue_account_observation_id: Mapped[int] = mapped_column(BigInteger(), nullable=False)
    terminal_receipt_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    cutoff_text: Mapped[str] = mapped_column(String(64), nullable=False)
    source_watermark: Mapped[int] = mapped_column(BigInteger(), nullable=False)
    source_chain_tip: Mapped[str] = mapped_column(String(64), nullable=False)
    balances_json: Mapped[str] = mapped_column(Text(), nullable=False)
    is_opening: Mapped[bool] = mapped_column(Boolean(), nullable=False)


class PortfolioMarginCashCertificate(Base):
    """Recorded authority for comparing two cuts with one native ledger manifest."""

    __tablename__ = "portfolio_margin_cash_certificates"
    __table_args__ = (
        ForeignKeyConstraint(
            ["opening_cut_public_id"],
            ["portfolio_margin_cash_cuts.public_id"],
            name="fk_margin_cash_opening_cut",
        ),
        ForeignKeyConstraint(
            ["closing_cut_public_id"],
            ["portfolio_margin_cash_cuts.public_id"],
            name="fk_margin_cash_closing_cut",
        ),
        *margin_cash_certificate_constraints(),
        {"sqlite_with_rowid": False},
    )

    public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    opening_cut_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    closing_cut_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    method_config_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    native_manifest_ref: Mapped[str] = mapped_column(String(160), nullable=False)
    evaluation_status: Mapped[str] = mapped_column(String(10), nullable=False)
    authoritative_until: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


@event.listens_for(PortfolioMarginCashCut.__table__, "after_create")
@event.listens_for(PortfolioMarginCashCertificate.__table__, "after_create")
def _install_margin_cash_evidence_guards(target: Any, connection: Connection, **_: Any) -> None:
    """Keep fixture-created and migrated cash evidence equally immutable."""
    install_margin_cash_evidence_triggers(connection, target.name)


class PortfolioReconciliationMethodConfig(TemporalMixin, Base):
    """Operator-authored SCD2 reconciliation method for one live venue account."""

    __tablename__ = "portfolio_reconciliation_method_configs"
    __table_args__ = (
        Index(
            "uq_portfolio_recon_config_margin_scope",
            "id",
            "public_id",
            "wallet_public_id",
            "exchange",
            "mode",
            unique=True,
        ),
        Index(
            "uq_portfolio_reconciliation_method_configs_identity",
            "wallet_public_id",
            "exchange",
            "mode",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_portfolio_reconciliation_method_configs_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_portfolio_reconciliation_method_configs_wallet", "wallet_public_id"),
        CheckConstraint(
            "exchange IS NOT NULL AND LENGTH(TRIM(exchange)) > 0 AND exchange = LOWER(exchange)",
            name="ck_portfolio_recon_method_configs_exchange_lower",
        ),
        CheckConstraint(
            "mode IS NOT NULL AND mode = 'live'",
            name="ck_portfolio_recon_method_configs_mode",
        ),
        CheckConstraint(
            "method IS NOT NULL AND method IN "
            "('futures_position', 'spot_execution_replay', 'margin_ledger_replay')",
            name="ck_portfolio_recon_method_configs_method",
        ),
        CheckConstraint(
            "timestamp IS NOT NULL AND known_to IS NOT NULL AND known_to >= timestamp",
            name="ck_portfolio_recon_method_configs_temporal",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(
        String(8), nullable=False, default="live", server_default="live"
    )
    method: Mapped[str] = mapped_column(String(32), nullable=False)
    classified_after_observation_id: Mapped[int | None] = mapped_column(Integer, nullable=True)


class PortfolioReconciliationObservation(TemporalMixin, Base):
    """Append-only reconciliation evaluation evidence (PnL Phase 4)."""

    __tablename__ = "portfolio_reconciliation_observations"
    __table_args__ = (
        Index(
            "ix_portfolio_reconciliation_observations_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_portfolio_reconciliation_observations_identity",
            "wallet_public_id",
            "exchange",
            "mode",
        ),
        Index(
            "uq_portfolio_reconciliation_observations_evaluation",
            "wallet_public_id",
            "exchange",
            "mode",
            "session_id",
            "sequence_id",
            unique=True,
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_portfolio_recon_obs_exchange_lower"),
        CheckConstraint(_CK_MODE_LIVE, name="ck_portfolio_recon_obs_mode"),
        CheckConstraint(_CK_RECONCILIATION_METHOD, name="ck_portfolio_recon_obs_method"),
        CheckConstraint(
            _CK_RECONCILIATION_EVALUATION_STATUS,
            name="ck_portfolio_recon_obs_evaluation_status",
        ),
        ForeignKeyConstraint(
            [MARGIN_CASH_CERTIFICATE_COLUMN],
            [f"{MARGIN_CASH_CERTIFICATE_TABLE}.public_id"],
            name=MARGIN_CASH_OBSERVATION_CERTIFICATE_FK,
        ),
        *(
            CheckConstraint(condition, name=name)
            for name, condition in MARGIN_CASH_OBSERVATION_CHECKS
        ),
        CheckConstraint(
            "resulting_full_mismatch_count >= 0",
            name="ck_portfolio_recon_obs_mismatch_count",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_OBSERVATION_FULL_EVIDENCE,
            name="ck_portfolio_recon_obs_full_evidence",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_OBSERVATION_MATCHED,
            name="ck_portfolio_recon_obs_matched",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_OBSERVATION_MISMATCHED,
            name="ck_portfolio_recon_obs_mismatched",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_EPISODE_THRESHOLD,
            name="ck_portfolio_recon_obs_episode_threshold",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_SPOT_ANCHOR,
            name="ck_portfolio_recon_obs_spot_anchor",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_CHAIN_TIP,
            name="ck_portfolio_recon_obs_chain_tip",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_WATERMARK_PAIR,
            name="ck_portfolio_recon_obs_watermark_pair",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_ERROR_TEXT,
            name="ck_portfolio_recon_obs_error_text",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_ERROR_LENGTH,
            name="ck_portfolio_recon_obs_error_length",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    method: Mapped[str] = mapped_column(String(32), nullable=False)
    evaluation_status: Mapped[str] = mapped_column(String(16), nullable=False)
    venue_account_state_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    venue_account_observation_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    account_authoritative_until: Mapped[datetime | None] = mapped_column(
        TZDateTime(), nullable=True
    )
    source_watermark_kind: Mapped[str | None] = mapped_column(String(32), nullable=True)
    source_watermark: Mapped[int | None] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), nullable=True
    )
    source_chain_tip: Mapped[str | None] = mapped_column(String(64), nullable=True)
    margin_certificate_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    anchor_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    expected_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    actual_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    difference_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    tolerance_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    resulting_full_mismatch_count: Mapped[int] = mapped_column(Integer, nullable=False)
    drift_episode_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    error: Mapped[str | None] = mapped_column(String(512), nullable=True)


class PortfolioMarginCashCaptureRefusal(Base):
    """Latest deferred capture reason for a wallet's still-authoritative verdict.

    The physical observation and configuration IDs bind the diagnostic to
    the verdict it accompanied. A diagnostic has no reconciliation authority
    and can be superseded without changing the observation history.
    """

    __tablename__ = "portfolio_margin_cash_capture_refusals"
    __table_args__ = (
        CheckConstraint(
            "length(reason) BETWEEN 1 AND 64", name="ck_margin_cash_capture_refusal_reason"
        ),
    )

    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    verdict_observation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    method_config_revision_id: Mapped[int] = mapped_column(Integer, nullable=False)
    account_state_id: Mapped[int] = mapped_column(Integer, nullable=False)
    evaluated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    reason: Mapped[str] = mapped_column(String(64), nullable=False)


class PortfolioReconciliationState(TemporalMixin, Base):
    """Current reconciliation truth per live venue account as SCD2 state."""

    __tablename__ = "portfolio_reconciliation_states"
    __table_args__ = (
        Index(
            "uq_portfolio_reconciliation_states_identity",
            "wallet_public_id",
            "exchange",
            "mode",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_portfolio_reconciliation_states_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_portfolio_reconciliation_states_wallet", "wallet_public_id"),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_portfolio_recon_states_exchange_lower"),
        CheckConstraint(_CK_MODE_LIVE, name="ck_portfolio_recon_states_mode"),
        CheckConstraint(_CK_RECONCILIATION_METHOD, name="ck_portfolio_recon_states_method"),
        CheckConstraint(
            _CK_RECONCILIATION_CURRENT_STATUS,
            name="ck_portfolio_recon_states_current_status",
        ),
        *(CheckConstraint(condition, name=name) for name, condition in MARGIN_CASH_STATE_CHECKS),
        CheckConstraint(
            _CK_RECONCILIATION_LAST_OUTCOME,
            name="ck_portfolio_recon_states_last_outcome",
        ),
        CheckConstraint(
            "consecutive_full_mismatches >= 0",
            name="ck_portfolio_recon_states_mismatch_count",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_STATE_DETAIL,
            name="ck_portfolio_recon_states_detail",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_STATE_CURRENT_FULL,
            name="ck_portfolio_recon_states_current_full",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_STATE_MATCHED,
            name="ck_portfolio_recon_states_matched",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_STATE_MISMATCHED,
            name="ck_portfolio_recon_states_mismatched",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_STATE_NO_FULL,
            name="ck_portfolio_recon_states_no_full",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_STATE_EPISODE,
            name="ck_portfolio_recon_states_episode",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_STATE_SPOT_ANCHOR,
            name="ck_portfolio_recon_states_spot_anchor",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_STATE_ERROR_TEXT,
            name="ck_portfolio_recon_states_error_text",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_ERROR_LENGTH,
            name="ck_portfolio_recon_states_error_length",
        ),
        CheckConstraint(
            _CK_RECONCILIATION_CHAIN_TIP,
            name="ck_portfolio_recon_states_chain_tip",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    method: Mapped[str] = mapped_column(String(32), nullable=False)
    current_evaluation_status: Mapped[str] = mapped_column(String(16), nullable=False)
    current_observation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    last_full_observation_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    last_full_outcome: Mapped[str | None] = mapped_column(String(16), nullable=True)
    detail_source_observation_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    consecutive_full_mismatches: Mapped[int] = mapped_column(Integer, nullable=False)
    open_drift_episode_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    anchor_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    venue_account_state_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    venue_account_observation_id: Mapped[int | None] = mapped_column(Integer, nullable=True)
    source_watermark_kind: Mapped[str | None] = mapped_column(String(32), nullable=True)
    source_watermark: Mapped[int | None] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), nullable=True
    )
    source_chain_tip: Mapped[str | None] = mapped_column(String(64), nullable=True)
    expected_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    actual_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    difference_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    tolerance_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    reconciled_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    authoritative_until: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    error: Mapped[str | None] = mapped_column(String(512), nullable=True)


class PortfolioDriftEpisode(TemporalMixin, Base):
    """SCD2 lifecycle evidence for a sustained reconciliation mismatch."""

    __tablename__ = "portfolio_drift_episodes"
    __table_args__ = (
        Index(
            "uq_portfolio_drift_episodes_open_identity",
            "wallet_public_id",
            "exchange",
            "mode",
            unique=True,
            sqlite_where=text("status = 'open' AND known_to = '9999-12-31 23:59:59.000000'"),
            postgresql_where=text("status = 'open' AND known_to = '9999-12-31T23:59:59+00:00'"),
        ),
        Index(
            "ix_portfolio_drift_episodes_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_portfolio_drift_episodes_status_opened", "status", "opened_at"),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_portfolio_drift_exchange_lower"),
        CheckConstraint(_CK_MODE_LIVE, name="ck_portfolio_drift_mode"),
        CheckConstraint(_CK_DRIFT_EPISODE_STATUS, name="ck_portfolio_drift_status"),
        CheckConstraint(
            _CK_DRIFT_EPISODE_OBSERVATION_ORDER,
            name="ck_portfolio_drift_observation_order",
        ),
        CheckConstraint(
            _CK_DRIFT_EPISODE_DETAIL_ORDER,
            name="ck_portfolio_drift_detail_order",
        ),
        CheckConstraint(
            _CK_DRIFT_EPISODE_CLOSED_ORDER,
            name="ck_portfolio_drift_closed_order",
        ),
        CheckConstraint(
            _CK_DRIFT_EPISODE_MISMATCH_COUNT,
            name="ck_portfolio_drift_mismatch_count",
        ),
        CheckConstraint(_CK_DRIFT_EPISODE_OPEN, name="ck_portfolio_drift_open"),
        CheckConstraint(_CK_DRIFT_EPISODE_RESOLVED, name="ck_portfolio_drift_resolved"),
        CheckConstraint(_CK_DRIFT_EPISODE_REBASED, name="ck_portfolio_drift_rebased"),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), default="live", server_default="live")
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    opened_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    closed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    trigger_observation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    last_observation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    details_source_observation_id: Mapped[int] = mapped_column(Integer, nullable=False)
    latest_full_mismatch_count: Mapped[int] = mapped_column(Integer, nullable=False)
    resolution_reason: Mapped[str | None] = mapped_column(String(32), nullable=True)
    closed_by_user_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    closed_by_operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    rebase_anchor_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)


class Signal(TemporalMixin, Base):
    """SQLAlchemy model for trading signal events."""

    __tablename__ = "signals"
    __table_args__ = (
        Index(
            "ix_signals_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_signals_paired_group_id",
            "paired_group_id",
            sqlite_where=_PAIRED_GROUP_ID_NOT_NULL,
            postgresql_where=_PAIRED_GROUP_ID_NOT_NULL,
        ),
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    fired_at: Mapped[datetime] = mapped_column(TZDateTime(), index=True)
    side: Mapped[str] = mapped_column(String(4))
    strength: Mapped[float] = mapped_column(Float)
    reason: Mapped[str] = mapped_column(String(256))
    strategy_name: Mapped[str | None] = mapped_column(String(64))
    price: Mapped[float | None] = mapped_column(Float)
    paired_group_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)


class User(TemporalMixin, Base):
    """SQLAlchemy model for user accounts and authentication."""

    __tablename__ = "users"
    __table_args__ = (
        Index(
            "ix_users_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_users_username",
            "username",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    username: Mapped[str] = mapped_column(String(64))
    email: Mapped[str | None] = mapped_column(String(255))
    password_hash: Mapped[str] = mapped_column(String(255))
    role: Mapped[str] = mapped_column(String(32))
    is_active: Mapped[bool] = mapped_column(default=True)
    default_language: Mapped[str | None] = mapped_column(String(20), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime())
    created_by_user_public_id: Mapped[str | None] = mapped_column(
        UUIDColumn(), nullable=True, index=True
    )


class UserLoginEvent(TemporalMixin, Base):
    """Temporal log of user login events.

    Each login creates a new event. Events can be closed (known_to < MAX)
    to hide them from current queries while preserving audit history.
    Point-in-time queries via as_of show the login state at any moment.
    """

    __tablename__ = "user_login_events"
    __table_args__ = (
        Index(
            "ix_user_login_events_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    logged_at: Mapped[datetime] = mapped_column(TZDateTime())


class Setting(TemporalMixin, Base):
    """SQLAlchemy model for application configuration settings."""

    __tablename__ = "settings"
    __table_args__ = (
        Index(
            "ix_settings_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_settings_key",
            "key",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    key: Mapped[str] = mapped_column(String(64))
    value: Mapped[str] = mapped_column(Text)
    category: Mapped[str] = mapped_column(String(32))
    description: Mapped[str | None] = mapped_column(String(1024))
    is_encrypted: Mapped[bool] = mapped_column(Boolean, default=False)
    updated_by: Mapped[str | None] = mapped_column(String(64))


class Symbol(TemporalMixin, Base):
    """Temporal symbol table with versioned attributes (SCD Type 2).

    Merges the former Symbol identity table and SymbolVersion versioned
    attributes into a single temporal table.  Each row carries the full
    payload (native_symbol, base, quote, asset_type) and participates in
    the standard close-and-insert lifecycle via TemporalMixin.

    The partial unique index on native_symbol ensures only one active row
    per native symbol at any point in time.
    """

    __tablename__ = "symbols"
    __table_args__ = (
        Index(
            "uq_symbols_active_native",
            "native_symbol",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_symbols_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            f"asset_type IN ({', '.join(repr(v.value) for v in AssetTypeEnum)})",
            name="ck_symbol_asset_type",
        ),
        CheckConstraint(
            f"asset_type IN ({', '.join(repr(v.value) for v in AssetTypeEnum if v in (AssetTypeEnum.EQUITY, AssetTypeEnum.INDEX, AssetTypeEnum.COMMODITY, AssetTypeEnum.YIELD))}) OR quote IS NOT NULL",
            name="ck_symbol_quote_required",
        ),
    )
    native_symbol: Mapped[str] = mapped_column(String(32))
    base: Mapped[str] = mapped_column(String(16))
    quote: Mapped[str | None] = mapped_column(String(16))
    asset_type: Mapped[str] = mapped_column(String(16), server_default=AssetTypeEnum.CRYPTO)
    created_at: Mapped[datetime] = mapped_column(TZDateTime())


class SymbolAlias(TemporalMixin, Base):
    """SQLAlchemy model for exchange-specific symbol aliases.

    Normalized: one row per (symbol_public_id, exchange, channel) instead
    of one column per exchange.  References Symbol via logical public_id
    (no hard FK because Symbol is temporal with multiple rows per public_id).
    """

    __tablename__ = "symbol_aliases"
    __table_args__ = (
        CheckConstraint(
            _CK_EXCHANGE_LOWER,
            name="ck_symbol_alias_exchange_lower",
        ),
        CheckConstraint(
            f"channel IN ({', '.join(repr(v.value) for v in AliasChannelEnum)})",
            name="ck_symbol_alias_channel",
        ),
        Index(
            "uq_alias_spid_exchange_channel",
            "symbol_public_id",
            "exchange",
            "channel",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_alias_exchange_channel_symbol",
            "exchange",
            "channel",
            "exchange_symbol",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_symbol_aliases_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    symbol_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    exchange: Mapped[str] = mapped_column(String(32))
    channel: Mapped[str] = mapped_column(String(10))
    exchange_symbol: Mapped[str] = mapped_column(String(40))
    created_at: Mapped[datetime] = mapped_column(TZDateTime())


class SymbolExchangeCapability(TemporalMixin, Base):
    """Exchange-specific symbol capabilities.

    Separates symbol translation (what format?) from capabilities (what can I
    do?). Each row declares whether a given symbol is tradeable and/or has
    market data on a specific exchange.  References Symbol via logical
    public_id (no hard FK because Symbol is temporal).

    Attributes:
        symbol_public_id: Logical key referencing Symbol.public_id.
        exchange: Exchange identifier (lowercase).
        can_market_data: Whether exchange provides market data for this symbol.
        can_trade: Whether exchange supports trading this symbol.
        source: Origin of the capability information (e.g., updater name).
        reason: Human-readable explanation for the capability values.
        created_at: Row creation timestamp (UTC).
    """

    __tablename__ = "symbol_exchange_capabilities"
    __table_args__ = (
        Index(
            "uq_sec_symbol_exchange",
            "symbol_public_id",
            "exchange",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            _CK_EXCHANGE_LOWER,
            name="ck_sec_exchange_lower",
        ),
        Index("ix_sec_exchange", "exchange"),
        Index(
            "ix_sec_exchange_trade",
            "exchange",
            "can_trade",
            sqlite_where=text("can_trade = 1"),
            postgresql_where=text("can_trade = true"),
        ),
        Index(
            "ix_sec_exchange_md",
            "exchange",
            "can_market_data",
            sqlite_where=text("can_market_data = 1"),
            postgresql_where=text("can_market_data = true"),
        ),
        Index(
            "ix_symbol_exchange_capabilities_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    symbol_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    exchange: Mapped[str] = mapped_column(String(32))
    can_market_data: Mapped[bool] = mapped_column(Boolean, default=False)
    can_trade: Mapped[bool] = mapped_column(Boolean, default=False)
    source: Mapped[str | None] = mapped_column(String(50))
    reason: Mapped[str | None] = mapped_column(String(1024))
    created_at: Mapped[datetime] = mapped_column(TZDateTime())


class SymbolMarketDataChannelCapability(TemporalMixin, Base):
    """Channel-specific market-data capability overlay.

    The symbol-level ``SymbolExchangeCapability.can_market_data`` row remains
    the coarse gate. Rows in this table only override individual market-data
    channels for symbols that are otherwise market-data capable. Absence of a
    current channel row means the channel inherits the symbol-level allowance.
    """

    __tablename__ = "symbol_market_data_channel_capabilities"
    __table_args__ = (
        Index(
            "uq_smdcc_symbol_exchange_channel",
            "symbol_public_id",
            "exchange",
            "channel",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_smdcc_exchange_lower"),
        CheckConstraint(_CK_CHANNEL_LOWER_NON_EMPTY, name="ck_smdcc_channel_lower_non_empty"),
        Index("ix_smdcc_exchange_channel", "exchange", "channel"),
        Index(
            "ix_symbol_market_data_channel_capabilities_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    symbol_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    exchange: Mapped[str] = mapped_column(String(32))
    channel: Mapped[str] = mapped_column(String(64))
    can_market_data: Mapped[bool] = mapped_column(Boolean, default=False)
    source: Mapped[str | None] = mapped_column(String(64))
    reason: Mapped[str | None] = mapped_column(String(1024))
    created_at: Mapped[datetime] = mapped_column(TZDateTime())


class ProcessRun(TemporalMixin, Base):
    """SQLAlchemy model for background process execution records.

    ``parameters`` / ``result`` / ``tags`` use ``JSON`` (text-with-
    validation on PostgreSQL), NOT ``JSONB``. They are written and read
    as whole documents; no query path uses key-indexed access. If a
    future query needs containment / key operators (e.g. PostgreSQL
    ``tags @> '[...]'``), migrate the affected column to ``JSONB`` in a
    dedicated migration — a blanket JSONB switch is deferred.
    """

    __tablename__ = "process_runs"
    __table_args__ = (
        Index(
            "ix_process_runs_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    process_name: Mapped[str] = mapped_column(String(64), index=True)
    wallet_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    role: Mapped[str] = mapped_column(String(16))
    lifecycle: Mapped[str] = mapped_column(String(16))
    status: Mapped[str] = mapped_column(String(16), index=True)
    parameters: Mapped[JsonObject | None] = mapped_column(JSON)
    result: Mapped[JsonObject | None] = mapped_column(JSON)
    error: Mapped[str | None] = mapped_column(String(1024))
    tags: Mapped[list[str] | None] = mapped_column(JSON)
    started_at: Mapped[datetime] = mapped_column(TZDateTime(), index=True)
    completed_at: Mapped[datetime | None] = mapped_column(TZDateTime())


class InstrumentSpec(TemporalMixin, Base):
    """SQLAlchemy model for instrument trading specifications."""

    __tablename__ = "instrument_specs"
    __table_args__ = (
        Index(
            "uq_instrument_spec_instrument",
            "instrument_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_instrument_specs_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_instrument_specs_expiry",
            "expiry_at",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "instrument_kind IN ('spot', 'perpetual', 'future', 'etf', 'option') "
            "OR instrument_kind IS NULL",
            name="ck_instrument_specs_kind",
        ),
        CheckConstraint(
            "funding_type IS NULL OR funding_type IN ('spot_margin_rollover', 'perpetual_funding')",
            name="ck_instrument_specs_funding_type",
        ),
        CheckConstraint(
            "contract_size IS NULL OR CAST(contract_size AS NUMERIC) > 0",
            name="ck_instrument_specs_contract_size_positive",
        ),
        CheckConstraint(
            "quantity_unit IS NULL OR quantity_unit IN ('base_asset', 'contract_count')",
            name="ck_instrument_specs_quantity_unit",
        ),
        CheckConstraint(
            "native_order_quantity_unit IS NULL OR "
            "native_order_quantity_unit IN ('base_asset', 'contract_count')",
            name="ck_instrument_specs_native_order_quantity_unit",
        ),
        CheckConstraint(
            "contract_payoff_model IS NULL OR contract_payoff_model IN ('linear', 'inverse')",
            name="ck_instrument_specs_payoff_model",
        ),
        CheckConstraint(
            "(contract_payoff_model IS NULL AND contract_value_currency IS NULL "
            "AND settlement_currency IS NULL) OR "
            "(contract_payoff_model IS NOT NULL AND contract_value_currency IS NOT NULL "
            "AND settlement_currency IS NOT NULL "
            "AND length(trim(contract_value_currency)) > 0 "
            "AND length(trim(settlement_currency)) > 0)",
            name="ck_instrument_specs_payoff_evidence",
        ),
        CheckConstraint(
            "(spec_source IS NULL AND spec_version IS NULL AND spec_observed_at IS NULL) OR "
            "(spec_source IS NOT NULL AND spec_version IS NOT NULL AND "
            "spec_observed_at IS NOT NULL)",
            name="ck_instrument_specs_provenance",
        ),
        CheckConstraint(
            "unit_certified = false OR (contract_size IS NOT NULL AND "
            "CAST(contract_size AS NUMERIC) > 0 AND "
            "quantity_unit IS NOT NULL AND quantity_unit = 'contract_count' AND "
            "spec_source IS NOT NULL AND "
            "spec_version IS NOT NULL AND spec_observed_at IS NOT NULL)",
            name="ck_instrument_specs_unit_certified",
        ),
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    tick_size: Mapped[float | None] = mapped_column(Float, comment="Minimum price increment")
    lot_size: Mapped[float | None] = mapped_column(Float, comment="Minimum order size increment")
    min_order_size: Mapped[float | None] = mapped_column(Float, comment="Minimum order size")
    max_order_size: Mapped[float | None] = mapped_column(Float, comment="Maximum order size")
    cost_decimals: Mapped[int | None] = mapped_column(Integer, comment="Decimal precision for cost")
    qty_decimals: Mapped[int | None] = mapped_column(
        Integer, comment="Decimal precision for quantity"
    )
    margin_initial: Mapped[float | None] = mapped_column(Float, comment="Initial margin percentage")
    position_limit_long: Mapped[int | None] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), comment="Long position limit"
    )
    position_limit_short: Mapped[int | None] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), comment="Short position limit"
    )
    status: Mapped[str | None] = mapped_column(
        String(20), comment="Trading status (e.g., online, offline)"
    )
    expiry_at: Mapped[datetime | None] = mapped_column(
        TZDateTime(), comment="Contract expiry timestamp (UTC); NULL for spots/perpetuals"
    )
    instrument_kind: Mapped[str | None] = mapped_column(
        String(16), comment="Product type: spot, perpetual, future, etf, option"
    )
    funding_type: Mapped[str | None] = mapped_column(
        String(32),
        comment="Funding model: spot_margin_rollover, perpetual_funding, or NULL",
    )
    funding_frequency_hours: Mapped[int | None] = mapped_column(
        Integer, comment="Hours between funding/rollover boundaries"
    )
    rollover_rate_long: Mapped[float | None] = mapped_column(
        Float, comment="Spot margin rollover fee per boundary for longs"
    )
    rollover_rate_short: Mapped[float | None] = mapped_column(
        Float, comment="Spot margin rollover fee per boundary for shorts"
    )
    max_funding_rate: Mapped[float | None] = mapped_column(
        Float, comment="Per-boundary cap on perpetual funding rate magnitude"
    )
    contract_size: Mapped[Decimal | None] = mapped_column(
        ExactDecimalNumeric(38, 18), comment="Venue contract multiplier"
    )
    quantity_unit: Mapped[str | None] = mapped_column(
        String(32), comment="Internal position and reconciliation quantity unit"
    )
    native_order_quantity_unit: Mapped[str | None] = mapped_column(
        String(32),
        comment="Explicit venue-native order quantity unit, independent of internal units",
    )
    contract_payoff_model: Mapped[str | None] = mapped_column(
        String(16), comment="Venue derivative payoff model: linear or inverse"
    )
    contract_value_currency: Mapped[str | None] = mapped_column(
        String(32), comment="Currency in which the venue contract multiplier is denominated"
    )
    settlement_currency: Mapped[str | None] = mapped_column(
        String(32), comment="Contract P&L denomination before optional account payout conversion"
    )
    spec_source: Mapped[str | None] = mapped_column(
        String(64), comment="Authoritative instrument metadata source"
    )
    spec_version: Mapped[str | None] = mapped_column(
        String(96), comment="Instrument metadata ETL and content version"
    )
    spec_observed_at: Mapped[datetime | None] = mapped_column(
        TZDateTime(), comment="UTC time when the venue definition was observed"
    )
    unit_certified: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )


class InstrumentSpecObservationSpan(Base):
    """Non-temporal maximal observation spans for one exact InstrumentSpec version row.

    Keyed by ``(instrument_public_id, spec_public_id, spec_timestamp)`` because
    SCD2 ``close_and_insert`` preserves ``public_id`` across versions. Extending
    an open span in place is the sole mutation on this table and is explicitly
    permitted outside SCD2 temporal rules.
    """

    __tablename__ = "instrument_spec_observation_spans"
    __table_args__ = (
        Index(
            "ix_inst_spec_obs_spans_lookup",
            "instrument_public_id",
            "spec_public_id",
            "spec_timestamp",
            text("last_observed_at DESC"),
        ),
        CheckConstraint(
            "first_observed_at <= last_observed_at",
            name="ck_inst_spec_obs_spans_bounds",
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    spec_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    spec_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    spec_version: Mapped[str | None] = mapped_column(String(96), nullable=True)
    first_observed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    last_observed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    session_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    sequence_id: Mapped[int] = mapped_column(Integer, nullable=False)


class SpotAssetPrecisionEvidence(TemporalMixin, Base):
    """Versioned independent venue evidence for balance and fee precision.

    Balance fields retain the latest chronological observation while the
    maximum and its provenance form one monotonic tuple for read projection.
    """

    __tablename__ = "spot_asset_precision_evidence"
    __table_args__ = (
        Index(
            "uq_spot_asset_precision_evidence_exchange_asset",
            "exchange",
            "asset",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_spot_asset_precision_evidence_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_spot_asset_precision_evidence_temporal",
            "exchange",
            "asset",
            "known_to",
            "timestamp",
        ),
        CheckConstraint(
            _CK_EXCHANGE_LOWER,
            name="ck_spot_asset_precision_evidence_exchange_lower",
        ),
        CheckConstraint(
            "LENGTH(TRIM(asset)) > 0 AND asset = TRIM(asset) AND "
            "(balance_source IS NULL OR (LENGTH(TRIM(balance_source)) > 0 AND "
            "balance_source = TRIM(balance_source))) AND "
            "(balance_version IS NULL OR (LENGTH(TRIM(balance_version)) > 0 AND "
            "balance_version = TRIM(balance_version))) AND "
            "(balance_max_source IS NULL OR (LENGTH(TRIM(balance_max_source)) > 0 AND "
            "balance_max_source = TRIM(balance_max_source))) AND "
            "(balance_max_version IS NULL OR (LENGTH(TRIM(balance_max_version)) > 0 AND "
            "balance_max_version = TRIM(balance_max_version))) AND "
            "(fee_source IS NULL OR (LENGTH(TRIM(fee_source)) > 0 AND "
            "fee_source = TRIM(fee_source))) AND "
            "(fee_version IS NULL OR (LENGTH(TRIM(fee_version)) > 0 AND "
            "fee_version = TRIM(fee_version)))",
            name="ck_spot_asset_precision_evidence_text",
        ),
        CheckConstraint(
            "(balance_source IS NULL AND balance_version IS NULL AND "
            "balance_observed_at IS NULL AND balance_decimals IS NULL) OR "
            "(balance_source IS NOT NULL AND balance_version IS NOT NULL AND "
            "balance_observed_at IS NOT NULL)",
            name="ck_spot_asset_precision_evidence_balance_provenance",
        ),
        CheckConstraint(
            "(balance_decimals_max IS NULL AND balance_max_source IS NULL AND "
            "balance_max_version IS NULL AND balance_max_observed_at IS NULL) OR "
            "(balance_decimals_max IS NOT NULL AND balance_max_source IS NOT NULL AND "
            "balance_max_version IS NOT NULL AND balance_max_observed_at IS NOT NULL)",
            name="ck_spot_asset_precision_evidence_balance_max_provenance",
        ),
        CheckConstraint(
            "(fee_source IS NULL AND fee_version IS NULL AND fee_observed_at IS NULL AND "
            "fee_decimals IS NULL) OR (fee_source IS NOT NULL AND fee_version IS NOT NULL "
            "AND fee_observed_at IS NOT NULL)",
            name="ck_spot_asset_precision_evidence_fee_provenance",
        ),
        CheckConstraint(
            "balance_observed_at IS NOT NULL OR fee_observed_at IS NOT NULL",
            name="ck_spot_asset_precision_evidence_observed_plane",
        ),
        CheckConstraint(
            "(balance_decimals IS NULL OR balance_decimals BETWEEN 0 AND 256) AND "
            "(balance_decimals_max IS NULL OR balance_decimals_max BETWEEN 0 AND 256) AND "
            "(fee_decimals IS NULL OR fee_decimals BETWEEN 0 AND 256)",
            name="ck_spot_asset_precision_evidence_decimals",
        ),
        CheckConstraint(
            "balance_decimals IS NULL OR (balance_decimals_max IS NOT NULL AND "
            "balance_decimals_max >= balance_decimals)",
            name="ck_spot_asset_precision_evidence_balance_ratchet",
        ),
    )
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    asset: Mapped[str] = mapped_column(String(16), nullable=False)
    balance_decimals: Mapped[int | None] = mapped_column(Integer, nullable=True)
    balance_decimals_max: Mapped[int | None] = mapped_column(Integer, nullable=True)
    balance_max_source: Mapped[str | None] = mapped_column(String(128), nullable=True)
    balance_max_version: Mapped[str | None] = mapped_column(String(96), nullable=True)
    balance_max_observed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    balance_source: Mapped[str | None] = mapped_column(String(128), nullable=True)
    balance_version: Mapped[str | None] = mapped_column(String(96), nullable=True)
    balance_observed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    fee_decimals: Mapped[int | None] = mapped_column(Integer, nullable=True)
    fee_source: Mapped[str | None] = mapped_column(String(128), nullable=True)
    fee_version: Mapped[str | None] = mapped_column(String(96), nullable=True)
    fee_observed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class MarketSnapshot(TemporalMixin, Base):
    """SQLAlchemy model for real-time market data snapshots.

    One active row per instrument (SCD2 close+insert on each update).
    Symbol and exchange are derived via instrument_public_id temporal
    join to Instrument and Symbol tables.
    """

    __tablename__ = "market_snapshots"
    __table_args__ = (
        Index(
            "uq_market_snapshot_instrument",
            "instrument_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_market_snapshots_instrument_ts", "instrument_public_id", "timestamp"),
        Index(
            "ix_market_snapshots_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    bid: Mapped[float | None] = mapped_column(Float, comment="Best bid price")
    bid_volume: Mapped[float | None] = mapped_column(Float, comment="Volume at best bid")
    ask: Mapped[float | None] = mapped_column(Float, comment="Best ask price")
    ask_volume: Mapped[float | None] = mapped_column(Float, comment="Volume at best ask")
    last_price: Mapped[float | None] = mapped_column(Float, comment="Last trade price")
    volume_24h: Mapped[float | None] = mapped_column(Float, comment="24-hour trading volume")
    vwap_24h: Mapped[float | None] = mapped_column(
        Float, comment="24-hour volume-weighted average price"
    )
    low_24h: Mapped[float | None] = mapped_column(Float, comment="24-hour low price")
    high_24h: Mapped[float | None] = mapped_column(Float, comment="24-hour high price")
    change_24h: Mapped[float | None] = mapped_column(
        Float, comment="24-hour price change percentage"
    )
    spread: Mapped[float | None] = mapped_column(Float, comment="Current spread (ask - bid)")
    spread_pct: Mapped[float | None] = mapped_column(
        Float, comment="Spread as percentage of mid price"
    )


class Control(TemporalMixin, Base):
    """Temporal log of control-plane messages (commands, responses, errors).

    Each row captures a single inbound or outbound control message with its
    transport, discriminator, outcome, and optional redacted payload.
    """

    __tablename__ = "control"
    __table_args__ = (
        Index(
            "ix_control_client_message",
            "client_public_id",
            "message_type",
            "id",
            sqlite_where=text("client_public_id IS NOT NULL"),
            postgresql_where=text("client_public_id IS NOT NULL"),
        ),
        Index(
            "ix_control_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    transport: Mapped[str] = mapped_column(String(10))
    direction: Mapped[str] = mapped_column(String(10))
    message_type: Mapped[str] = mapped_column(String(128))
    outcome: Mapped[str] = mapped_column(String(16))
    detail: Mapped[str | None] = mapped_column(Text)
    payload: Mapped[str | None] = mapped_column(Text)
    client_session_id: Mapped[str | None] = mapped_column(UUIDColumn())
    client_public_id: Mapped[str | None] = mapped_column(UUIDColumn())


class Telemetry(TemporalMixin, Base):
    """Temporal log of data-plane messages (market data, order updates).

    Each row captures a single inbound or outbound data message with its
    transport, discriminator, and optional payload snapshot.
    """

    __tablename__ = "telemetry"
    __table_args__ = (
        Index(
            "ix_telemetry_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_telemetry_timestamp", "timestamp"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    transport: Mapped[str] = mapped_column(String(10))
    direction: Mapped[str] = mapped_column(String(10))
    message_type: Mapped[str] = mapped_column(String(128))
    payload: Mapped[str | None] = mapped_column(Text)


class TradeCommand(TemporalMixin, Base):
    """Durable intent log for order commands.

    Written by TradingEngineService BEFORE ZMQ publish. Outbox dispatcher
    picks up rows with status='created' and publishes to ZMQ. TradeService
    updates status as venue events arrive. Status transitions use SCD2
    versioning (close old row, insert new version) like Order.
    """

    __tablename__ = "trade_commands"
    __table_args__ = (
        Index("ix_trade_commands_status", "status"),
        Index(
            "ix_trade_commands_outbox_pagination",
            "status",
            "created_at",
            "id",
        ),
        Index("ix_trade_commands_shard_key", "shard_key"),
        Index("ix_trade_commands_client_order_id", "client_order_id"),
        Index(
            "ix_trade_commands_wallet_market_side",
            "wallet_public_id",
            "exchange",
            "instrument",
            "side",
            "id",
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' AND mode = 'live' AND origin = 'live'"
                " AND command_type IN ('create', 'submit')"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31T23:59:59+00:00' AND mode = 'live' AND origin = 'live'"
                " AND command_type IN ('create', 'submit')"
            ),
        ),
        Index(
            "uq_trade_commands_idempotency",
            "idempotency_key",
            unique=True,
            sqlite_where=text(
                "idempotency_key IS NOT NULL AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "idempotency_key IS NOT NULL AND known_to = '9999-12-31T23:59:59+00:00'"
            ),
        ),
        Index(
            "ix_trade_commands_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(_CK_TRADE_COMMAND_TYPE, name="ck_trade_commands_command_type"),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_trade_commands_mode"),
        CheckConstraint(_CK_SIDE_BUY_SELL, name="ck_trade_commands_side"),
        CheckConstraint(_CK_ORDER_TYPE_VALUES, name="ck_trade_commands_order_type"),
        CheckConstraint(_CK_TRADE_COMMAND_STATUS, name="ck_trade_commands_status"),
        CheckConstraint(
            "origin IN ('live', 'replay')",
            name="ck_trade_commands_origin",
        ),
    )
    command_type: Mapped[str] = mapped_column(String(16))
    shard_key: Mapped[str] = mapped_column(String(256))
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    user_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    exchange: Mapped[str] = mapped_column(String(32))
    instrument: Mapped[str] = mapped_column(String(64))
    mode: Mapped[str] = mapped_column(String(8))
    strategy_id: Mapped[str] = mapped_column(String(64))
    client_order_id: Mapped[str] = mapped_column(String(64))
    venue_client_id: Mapped[str] = mapped_column(String(64))
    idempotency_key: Mapped[str | None] = mapped_column(String(128))
    side: Mapped[str] = mapped_column(String(4))
    order_type: Mapped[str] = mapped_column(String(16))
    quantity: Mapped[float] = mapped_column(Float)
    price: Mapped[float | None] = mapped_column(Float)
    stop_price: Mapped[float | None] = mapped_column(Float)
    leverage: Mapped[int | None] = mapped_column(Integer)
    reduce_only: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    post_only: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))
    status: Mapped[str] = mapped_column(String(32))
    attempt_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    last_error: Mapped[str | None] = mapped_column(String(512))
    created_at: Mapped[datetime] = mapped_column(TZDateTime())
    dispatched_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    acked_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    terminal_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    exchange_order_id: Mapped[str | None] = mapped_column(String(64))
    supersedes_command_id: Mapped[str | None] = mapped_column(UUIDColumn())
    correlation_id: Mapped[str] = mapped_column(UUIDColumn(), default=_public_id)
    plan_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True, index=True)
    source_surface: Mapped[str] = mapped_column(String(20), nullable=False, server_default="rest")
    signal_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True, index=True)
    ai_review_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True, index=True)
    submitted_notional_usd: Mapped[float | None] = mapped_column(Numeric(18, 2), nullable=True)
    origin: Mapped[str] = mapped_column(String(8), nullable=False, server_default="live")
    """Provenance of the triggering market frame (PnL Phase 1).

    ``live`` or ``replay`` — stamped at insert from the signal's
    frame provenance and carried immutably across SCD2 successors.
    Executors reject ``replay`` submits pre-venue; the outbox rebuild
    (``order_request_from_command``) projects it onto the dispatch
    payload so the guard re-fires deterministically on replay."""
    replay_window_start: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    replay_window_end: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class VenueEvent(TemporalMixin, Base):
    """Append-only log of raw venue observations.

    Created by ExchangeExecutorService when venue state changes are
    detected (WS stream for Kraken, HTTP polling for Walutomat,
    in-process for Paper). All exchanges produce the same schema.

    The TemporalMixin id (auto-increment PK) serves as the monotonic
    watermark for checkpoint recovery. Append-only rows use
    known_to=KNOWN_TO_MAX and are never closed.
    """

    __tablename__ = "venue_events"
    __table_args__ = (
        Index("ix_venue_events_shard_id", "shard_key", "id"),
        Index(
            "ix_venue_events_fill_shard_exec",
            "shard_key",
            "exec_id",
            sqlite_where=_VENUE_FILL_OBSERVED,
            postgresql_where=_VENUE_FILL_OBSERVED,
        ),
        Index(
            "ix_venue_events_fill_shard_trade",
            "shard_key",
            "trade_id",
            sqlite_where=_VENUE_FILL_OBSERVED,
            postgresql_where=_VENUE_FILL_OBSERVED,
        ),
        Index("ix_venue_events_command_public_id", "command_public_id"),
        Index(
            "ix_venue_events_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_venue_events_paired_group_id",
            "paired_group_id",
            sqlite_where=_PAIRED_GROUP_ID_NOT_NULL,
            postgresql_where=_PAIRED_GROUP_ID_NOT_NULL,
        ),
        Index("ix_venue_events_cid_event_type", "client_order_id", "event_type"),
    )
    event_type: Mapped[str] = mapped_column(String(32))
    shard_key: Mapped[str] = mapped_column(String(256))
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    command_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    instrument: Mapped[str] = mapped_column(String(64))
    mode: Mapped[str] = mapped_column(String(8))
    exchange_order_id: Mapped[str | None] = mapped_column(String(64))
    client_order_id: Mapped[str | None] = mapped_column(String(64))
    venue_client_id: Mapped[str | None] = mapped_column(String(64))
    side: Mapped[str | None] = mapped_column(String(4))
    status: Mapped[str | None] = mapped_column(String(32))
    fill_price: Mapped[float | None] = mapped_column(Float)
    fill_size: Mapped[float | None] = mapped_column(Float)
    cum_fill_size: Mapped[float | None] = mapped_column(Float)
    fee: Mapped[float | None] = mapped_column(Float)
    fee_asset: Mapped[str | None] = mapped_column(String(16))
    exec_id: Mapped[str | None] = mapped_column(String(64))
    trade_id: Mapped[str | None] = mapped_column(String(64))
    error: Mapped[str | None] = mapped_column(String(512))
    venue_timestamp: Mapped[datetime | None] = mapped_column(TZDateTime())
    received_at: Mapped[datetime] = mapped_column(TZDateTime())
    payload_json: Mapped[str | None] = mapped_column(Text)
    liquidity_role: Mapped[str] = mapped_column(String(16), default="unknown")
    paired_group_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)


class PairedExecutionGroup(TemporalMixin, Base):
    """SCD2 group record for the multi-leg paired-execution guard.

    One row per multi-leg signal group (``correlation_id`` of the
    legs' trade commands == this ``public_id``). Tracks the
    bounded-compensation FSM (see :class:`PairedExecutionGroupStatusEnum`)
    from ``assembling`` through arming, breakage, compensation and a
    terminal state. ``group_key`` is the canonical sorted set of
    per-leg ``exchange:instrument:mode`` tokens joined by ``|`` so a
    halt can recognise the same strategy pair. ``status`` is not
    constrained by a DB CHECK (the FSM can gain states without a
    schema migration); only the immutable ``policy`` is pinned.
    """

    __tablename__ = "paired_execution_groups"
    __table_args__ = (
        Index("ix_peg_public_id_history", "public_id"),
        Index(
            "ix_peg_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_peg_status", "status"),
        Index("ix_peg_status_timestamp", "status", "timestamp"),
        Index("ix_peg_group_key", "group_key"),
        CheckConstraint(
            "policy IN ('simultaneous', 'sequential_handoff')",
            name="ck_peg_policy",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    strategy_id: Mapped[str] = mapped_column(String(64))
    policy: Mapped[str] = mapped_column(String(24))
    expected_leg_count: Mapped[int] = mapped_column(Integer)
    group_key: Mapped[str] = mapped_column(String(512))
    status: Mapped[str] = mapped_column(String(32))
    assembly_deadline: Mapped[datetime] = mapped_column(TZDateTime())
    fill_deadline: Mapped[datetime] = mapped_column(TZDateTime())
    failure_reason: Mapped[str | None] = mapped_column(String(512))
    halted_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    created_at: Mapped[datetime] = mapped_column(TZDateTime())


class PairedExecutionLeg(TemporalMixin, Base):
    """SCD2 authoritative per-leg record for the paired-execution guard.

    One logical leg per ``(group_public_id, leg_index)``; SCD2 versions
    advance its status and fill/compensation accounting. Carries the
    durable ``exchange`` / ``mode`` (never reconstructed by parsing
    ``shard_key``) plus the venue identifiers and signed quantities the
    compensator needs: ``open_group_qty = filled_signed_qty -
    compensated_signed_qty``. ``status`` is not constrained by a DB
    CHECK (the FSM can gain states without a schema migration); only
    the immutable ``side`` and ``mode`` are pinned.
    """

    __tablename__ = "paired_execution_legs"
    __table_args__ = (
        Index(
            "ix_pel_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_pel_group_leg",
            "group_public_id",
            "leg_index",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_pel_command",
            "command_public_id",
            unique=True,
            sqlite_where=text(
                "command_public_id IS NOT NULL AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "command_public_id IS NOT NULL AND known_to = '9999-12-31T23:59:59+00:00'"
            ),
        ),
        Index("ix_pel_group", "group_public_id"),
        Index("ix_pel_client_order_id", "client_order_id"),
        Index("ix_pel_exchange_order_id", "exchange_order_id"),
        Index("ix_pel_shard_status", "shard_key", "status"),
        CheckConstraint(_CK_SIDE_BUY_SELL, name="ck_pel_side"),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_pel_mode"),
    )
    group_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    leg_index: Mapped[int] = mapped_column(Integer)
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    instrument: Mapped[str] = mapped_column(String(64))
    shard_key: Mapped[str] = mapped_column(String(256))
    side: Mapped[str] = mapped_column(String(4))
    target_qty: Mapped[float] = mapped_column(Float)
    signal_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    command_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    client_order_id: Mapped[str | None] = mapped_column(String(64))
    exchange_order_id: Mapped[str | None] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(32))
    filled_signed_qty: Mapped[float] = mapped_column(Float, default=0.0, server_default="0")
    compensated_signed_qty: Mapped[float] = mapped_column(Float, default=0.0, server_default="0")
    compensation_seq: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    last_venue_event_id: Mapped[int | None] = mapped_column(Integer)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime())


class PairedExecutionHalt(TemporalMixin, Base):
    """SCD2 halt projection for the paired-execution guard.

    Prevents a strategy pair from opening a NEW group while a prior
    group is broken / compensating. Active-unique on
    ``(wallet_public_id, strategy_id, group_key)`` so the ``_on_signal``
    fast-reject can match a pending halt cheaply. The guard scanner
    writes halts when a haltable group breaks
    (``ensure_paired_execution_halt``) and clears them via its
    quiet-halt sweep (``_sweep_halt_clears``).
    """

    __tablename__ = "paired_execution_halts"
    __table_args__ = (
        Index(
            "ix_peh_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_peh_scope",
            "wallet_public_id",
            "strategy_id",
            "group_key",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_peh_group_key", "group_key"),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_peh_mode"),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    strategy_id: Mapped[str] = mapped_column(String(64))
    mode: Mapped[str] = mapped_column(String(8))
    group_key: Mapped[str] = mapped_column(String(512))
    group_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    reason: Mapped[str] = mapped_column(String(512))
    created_at: Mapped[datetime] = mapped_column(TZDateTime())


class LiveHaltLatch(TemporalMixin, Base):
    """Durable wallet-wide live trading halt latch.

    One active row per ``scope`` (always ``live``) records whether live order
    admission is latched. A latch and an owner reset each close the active
    version and insert its successor. ``episode_id`` names one latch episode:
    every sweep cancel command carries it in its idempotency key, a reset must
    present it, and the released successor keeps it for the audit. The
    migration seeds one ``released`` row, so a missing row means the state is
    unavailable and live orders are refused. The latch never changes
    ``live_trading_mode``.
    """

    __tablename__ = "live_halt_latches"
    __table_args__ = (
        Index(
            "ix_live_halt_latches_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_live_halt_latches_scope",
            "scope",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(CK_LIVE_HALT_SCOPE, name="ck_live_halt_latches_scope"),
        CheckConstraint(CK_LIVE_HALT_STATE, name="ck_live_halt_latches_state"),
        CheckConstraint(CK_LIVE_HALT_ACTOR_KIND, name="ck_live_halt_latches_actor_kind"),
        CheckConstraint(CK_LIVE_HALT_EPISODE, name="ck_live_halt_latches_episode"),
    )
    scope: Mapped[str] = mapped_column(String(16))
    state: Mapped[str] = mapped_column(String(16))
    reason: Mapped[str] = mapped_column(String(256))
    actor_kind: Mapped[str] = mapped_column(String(16))
    actor: Mapped[str] = mapped_column(String(128))
    episode_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    latched_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class LiveLossAnchor(TemporalMixin, Base):
    """Sealed equity from which the automatic loss halt measures one Kraken account.

    One active row per wallet and account. ``public_id`` stays the same over all
    versions, while ``anchor_id`` names one version, so an admin confirms
    exactly the anchor that was reviewed. Confirmed funding inserts a successor
    that keeps ``budget_started_at``. Only a seal or a re-anchor starts a new
    loss budget. Amounts are exact decimal text.
    """

    __tablename__ = "live_loss_anchors"
    __table_args__ = (
        Index(
            "uq_live_loss_anchors_account",
            "wallet_id",
            "account_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(CK_LIVE_LOSS_ANCHOR_KIND, name="ck_live_loss_anchors_kind"),
    )
    anchor_id: Mapped[str] = mapped_column(UUIDColumn(), unique=True)
    wallet_id: Mapped[str] = mapped_column(String(36))
    account_id: Mapped[str] = mapped_column(String(32))
    kind: Mapped[str] = mapped_column(String(16))
    equity_eur: Mapped[str] = mapped_column(String(80))
    sample_id: Mapped[str] = mapped_column(UUIDColumn())
    """Public ID of the sample that was sealed."""
    budget_started_at: Mapped[datetime] = mapped_column(TZDateTime())
    ledger_through: Mapped[datetime] = mapped_column(TZDateTime())
    holdings: Mapped[JsonObject] = mapped_column(JSON)
    reason: Mapped[str] = mapped_column(String(256))
    actor_kind: Mapped[str] = mapped_column(String(16))
    actor: Mapped[str] = mapped_column(String(128))


class LiveLossSample(TemporalMixin, Base):
    """One attempt of the executor to measure the equity of a live Kraken account.

    Append-only. ``timestamp`` is when the row was stored and ``requested_at``
    when the first venue read began, which is the age that counts. An invalid
    sample keeps whatever was measured and the reason it proves nothing.
    """

    __tablename__ = "live_loss_samples"
    __table_args__ = (
        Index("ix_live_loss_samples_wallet_id", "wallet_id", "id"),
        Index("ix_live_loss_samples_valid", "wallet_id", "account_id", "valid", "id"),
        Index("ix_live_loss_samples_public_id", "public_id", unique=True),
        Index("ix_live_loss_samples_timestamp", "timestamp"),
    )
    wallet_id: Mapped[str] = mapped_column(String(36))
    account_id: Mapped[str | None] = mapped_column(String(32))
    requested_at: Mapped[datetime] = mapped_column(TZDateTime())
    valid: Mapped[bool] = mapped_column(Boolean)
    invalid_reason: Mapped[str | None] = mapped_column(String(64))
    kraken_eur: Mapped[str | None] = mapped_column(String(80))
    own_eur: Mapped[str | None] = mapped_column(String(80))
    equity_eur: Mapped[str | None] = mapped_column(String(80))
    loss_eur: Mapped[str | None] = mapped_column(String(80))
    breach: Mapped[bool] = mapped_column(Boolean)
    exposure: Mapped[bool] = mapped_column(Boolean)
    """Whether the account may hold a position or a working order."""
    anchor_id: Mapped[str | None] = mapped_column(UUIDColumn())
    ledger_through: Mapped[datetime | None] = mapped_column(TZDateTime())
    """End of the last ledger read that was complete when this sample was taken."""
    evidence: Mapped[JsonObject | None] = mapped_column(JSON(none_as_null=True))


class LiveLossFunding(TemporalMixin, Base):
    """One Kraken ledger entry that is not a trading result.

    ``baseline`` entries were seen before an anchor existed. ``pending`` ones
    block new exposure until an admin confirms their EUR value.
    """

    __tablename__ = "live_loss_funding"
    __table_args__ = (
        Index(
            "uq_live_loss_funding_entry",
            "account_id",
            "ledger_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(CK_LIVE_LOSS_FUNDING_STATE, name="ck_live_loss_funding_state"),
    )
    wallet_id: Mapped[str] = mapped_column(String(36))
    account_id: Mapped[str] = mapped_column(String(32))
    ledger_id: Mapped[str] = mapped_column(String(64))
    entry_type: Mapped[str] = mapped_column(String(64))
    subtype: Mapped[str] = mapped_column(String(64))
    asset: Mapped[str] = mapped_column(String(32))
    amount: Mapped[str] = mapped_column(String(80))
    fee: Mapped[str] = mapped_column(String(80))
    ledger_time: Mapped[datetime] = mapped_column(TZDateTime())
    detected_at: Mapped[datetime] = mapped_column(TZDateTime())
    detected_eur: Mapped[str | None] = mapped_column(String(80))
    state: Mapped[str] = mapped_column(String(16))
    confirmed_eur: Mapped[str | None] = mapped_column(String(80))
    actor: Mapped[str | None] = mapped_column(String(128))
    reference_sample_id: Mapped[str | None] = mapped_column(UUIDColumn())
    """Last valid sample before detection, the only reference that may pair an Earn credit."""


class LiveLossOutage(Base):
    """One step of an outage, which the last valid sample before it identifies.

    ``blind`` is recorded once the outage blocks new exposure and pages, and
    ``latched`` when it latched the halt. Each happens once per outage and
    budget, also after a restart or a reset. A new budget starts afresh even
    when it was sealed on the outage's sample.
    """

    __tablename__ = "live_loss_outages"
    __table_args__ = (CheckConstraint(CK_LIVE_LOSS_OUTAGE_STEP, name="ck_live_loss_outages_step"),)
    sample_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    budget_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    """Sample that started the budget, ``anchor.sample_id``. Empty for rows before 0085."""
    step: Mapped[str] = mapped_column(String(16), primary_key=True)
    wallet_id: Mapped[str] = mapped_column(String(36))
    recorded_at: Mapped[datetime] = mapped_column(TZDateTime())


class TradeProjectionCheckpoint(TemporalMixin, Base):
    """Materialized projection of trading state per shard.

    Written by TradeService after every confirmed fill. Recovery reads
    the checkpoint, then replays VenueEvents after the watermark to
    rebuild current state. One row per shard_key (upsert via SCD2:
    close old version, insert new).
    """

    __tablename__ = "trade_projection_checkpoints"
    __table_args__ = (
        Index(
            "uq_trade_checkpoints_shard_key",
            "shard_key",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_trade_checkpoints_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    shard_key: Mapped[str] = mapped_column(String(256))
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    projection_calc_version: Mapped[int | None] = mapped_column(Integer, nullable=True)
    position_qty: Mapped[float] = mapped_column(Float, default=0.0, server_default="0")
    entry_price: Mapped[float | None] = mapped_column(Float)
    position_opened_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    cash: Mapped[float] = mapped_column(Float)
    peak_equity: Mapped[float] = mapped_column(Float)
    realized_pnl: Mapped[float] = mapped_column(Float, default=0.0, server_default="0")
    turnover: Mapped[float] = mapped_column(Float, default=0.0, server_default="0")
    last_venue_event_id: Mapped[int | None] = mapped_column(Integer)
    last_venue_event_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    open_command_ids: Mapped[str | None] = mapped_column(Text)
    seen_exec_ids: Mapped[str] = mapped_column(Text, default="[]", server_default="[]")
    checkpoint_at: Mapped[datetime] = mapped_column(TZDateTime())


class UnderlyingAsset(TemporalMixin, Base):
    """Canonical underlying asset linking related instruments across exchanges.

    Examples: S&P 500 (SPX), Gold (GOLD), Bitcoin (BTC). Each underlying
    can have multiple instruments on different venues (ETFs, futures,
    perpetuals, tokenized stocks) linked via InstrumentUnderlyingMapping.
    """

    __tablename__ = "underlying_assets"
    __table_args__ = (
        Index(
            "uq_underlying_assets_active_ticker",
            "ticker",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_underlying_assets_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            f"asset_class IN ({', '.join(repr(v.value) for v in AssetTypeEnum)})",
            name="ck_underlying_asset_class",
        ),
    )
    name: Mapped[dict[str, JsonValue]] = mapped_column(JSON, nullable=False)
    ticker: Mapped[str] = mapped_column(String(16))
    asset_class: Mapped[str] = mapped_column(String(16))
    sector: Mapped[str | None] = mapped_column(String(32))
    description: Mapped[dict[str, JsonValue] | None] = mapped_column(JSON, nullable=True)


class InstrumentUnderlyingMapping(TemporalMixin, Base):
    """Temporal mapping between an instrument and its underlying asset.

    Separate table (not a column on Instrument) so lifespans are decoupled:
    Instrument can be SCD2-revised without affecting the mapping, because
    the mapping references instrument_public_id (stable across revisions).

    Relationship types:
        exact — direct price feed for the underlying
        derivative — futures, options (price derived from underlying)
        proxy — ETFs, tokenized stocks (tracks underlying with basis/fees)
    """

    __tablename__ = "instrument_underlying_mappings"
    __table_args__ = (
        Index(
            "uq_ium_active_instrument",
            "instrument_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_ium_underlying",
            "underlying_public_id",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_ium_family",
            "underlying_public_id",
            "contract_family",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            f"relationship_type IN ({', '.join(repr(v.value) for v in RelationshipTypeEnum)})",
            name="ck_ium_relationship_type",
        ),
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    underlying_public_id: Mapped[str] = mapped_column(UUIDColumn())
    relationship_type: Mapped[str] = mapped_column(String(16))
    contract_family: Mapped[str | None] = mapped_column(String(16))


class ContinuousContractConfig(TemporalMixin, Base):
    """Saved configuration preset for continuous contract series.

    Stores parameters for on-demand continuous contract computation.
    The series data itself is NOT persisted — it is computed per request
    by ContinuousContractBuilder. No CRUD endpoints exist for these
    presets; the continuous-series endpoint takes its parameters
    directly as query arguments.
    """

    __tablename__ = "continuous_contract_configs"
    __table_args__ = (
        Index(
            "uq_ccc_active_key",
            "underlying_public_id",
            "exchange",
            "contract_family",
            "method",
            "rollover_days_before",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_ccc_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "method IN ('unadjusted', 'ratio', 'panama')",
            name="ck_ccc_method",
        ),
    )
    underlying_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    contract_family: Mapped[str] = mapped_column(String(16))
    method: Mapped[str] = mapped_column(String(16))
    rollover_days_before: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    label: Mapped[str | None] = mapped_column(String(64))


class FundingRate(TemporalMixin, Base):
    """Exchange-published funding or rollover rate at a point in time.

    One active row per ``(instrument_public_id, exchange, rate_type,
    direction, effective_from)`` tuple. Bitemporal: ``timestamp`` is bus
    time when the row was inserted, ``effective_from`` is the
    exchange-side time at which the rate became active. Funding accrual
    queries use ``as_of`` to look up the rate locked at position-open
    time (spot margin) or at the boundary (perpetual funding).
    """

    __tablename__ = "funding_rates"
    __table_args__ = (
        Index(
            "ix_funding_rates_unique_active",
            "instrument_public_id",
            "exchange",
            "rate_type",
            "direction",
            "effective_from",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_funding_rates_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_funding_rates_exchange_lower"),
        CheckConstraint(
            "rate_type IN ('spot_margin_rollover', 'perpetual_funding')",
            name="ck_funding_rates_rate_type",
        ),
        CheckConstraint(
            "direction IN ('long', 'short', 'both')",
            name="ck_funding_rates_direction",
        ),
        CheckConstraint(
            "source IN ('exchange_api', 'exchange_docs', 'manual', 'derived')",
            name="ck_funding_rates_source",
        ),
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    exchange: Mapped[str] = mapped_column(String(32))
    rate_type: Mapped[str] = mapped_column(String(32))
    direction: Mapped[str] = mapped_column(String(8))
    rate: Mapped[float] = mapped_column(Float)
    notional_asset: Mapped[str] = mapped_column(String(16))
    effective_from: Mapped[datetime] = mapped_column(TZDateTime())
    source: Mapped[str] = mapped_column(String(32))


class AccrualLedger(TemporalMixin, Base):
    """Periodic funding/rollover/borrow charge applied to an open position.

    Append-only ledger of accruals materialized by the funding accrual
    coroutine. The unique key over
    ``(instrument_public_id, mode, accrual_type, accrued_at)`` provides
    idempotency on retry: a duplicate insert hits the partial unique
    index and is swallowed by the caller. Bitemporal so a corrected
    accrual can be issued without losing the prior history.
    """

    __tablename__ = "accrual_ledger"
    __table_args__ = (
        Index(
            "ix_accrual_ledger_unique_active",
            "wallet_public_id",
            "instrument_public_id",
            "mode",
            "accrual_type",
            "accrued_at",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_accrual_ledger_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_accrual_ledger_recovery",
            "wallet_public_id",
            "instrument_public_id",
            "mode",
            "accrued_at",
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_accrual_ledger_exchange_lower"),
        CheckConstraint(
            "mode IN ('live', 'paper', 'backtest')",
            name="ck_accrual_ledger_mode",
        ),
        CheckConstraint(
            "accrual_type IN ('funding', 'rollover', 'borrow')",
            name="ck_accrual_ledger_type",
        ),
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    mode: Mapped[str] = mapped_column(String(8))
    accrual_type: Mapped[str] = mapped_column(String(16))
    accrued_at: Mapped[datetime] = mapped_column(TZDateTime(), index=True)
    amount: Mapped[float] = mapped_column(Float)
    amount_asset: Mapped[str] = mapped_column(String(16))
    rate: Mapped[float] = mapped_column(Float)
    notional: Mapped[float] = mapped_column(Float)
    position_quantity_at_accrual: Mapped[float] = mapped_column(Float)
    exchange: Mapped[str] = mapped_column(String(32))


class Wallet(TemporalMixin, Base):
    """Logical container for credentials and positions on one or more exchanges.

    A wallet is a "bag of money" with its own set of API keys and its own position
    state. Examples: alice's personal Kraken wallet, the firm's shared futures
    wallet, a paper-mode sandbox. One wallet may have credentials on multiple
    exchanges (e.g., the same Kraken login covers both Kraken Spot and Kraken
    Futures via two WalletCredential rows).

    Multiple operators may share one wallet via WalletOperatorScopeGrant rows
    (trading desk pattern). One operator may hold grants on multiple wallets
    (own personal + delegated firm wallet). The Wallet entity is distinct from
    the Operator entity (multi-tenant foundation).
    """

    __tablename__ = "wallets"
    __table_args__ = (
        Index(
            "ix_wallets_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_wallets_label_is_paper_active",
            "label",
            "is_paper",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    label: Mapped[str] = mapped_column(String(128))
    description: Mapped[str | None] = mapped_column(String(512), nullable=True)
    is_paper: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))


class LiveWalletReservation(Base):
    """Immutable reservation for one wallet-scoped Kraken client order identity."""

    __tablename__ = "live_wallet_reservations"

    wallet_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    client_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    intent: Mapped[JsonObject] = mapped_column(JSON())
    upper_eur: Mapped[str] = mapped_column(String(128))


class LiveWalletReservationFact(Base):
    """One append-only fact: started, accepted, unusable_report, terminal, settled or closed."""

    __tablename__ = "live_wallet_reservation_facts"
    __table_args__ = (
        ForeignKeyConstraint(
            ["wallet_id", "client_id"],
            ["live_wallet_reservations.wallet_id", "live_wallet_reservations.client_id"],
        ),
    )

    wallet_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    client_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    fact: Mapped[str] = mapped_column(String(16), primary_key=True)
    recorded_at: Mapped[datetime] = mapped_column(TZDateTime())
    detail: Mapped[JsonObject | None] = mapped_column(JSON(none_as_null=True))


class LiveWalletObservation(Base):
    """One attempt to read a whole Kraken account. A failed attempt has no account or evidence."""

    __tablename__ = "live_wallet_observations"
    __table_args__ = (
        Index("ix_live_wallet_observations_wallet_id", "wallet_id", "id"),
        Index("ix_live_wallet_observations_account_id", "account_id", "wallet_id"),
    )

    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_id: Mapped[str] = mapped_column(String(36))
    observed_at: Mapped[datetime] = mapped_column(TZDateTime())
    account_id: Mapped[str | None] = mapped_column(String(32))
    evidence: Mapped[JsonObject | None] = mapped_column(JSON(none_as_null=True))
    spent: Mapped[bool] = mapped_column(Boolean)
    """Whether earlier versions of Snapper have to leave this snapshot out of a pair.

    True for every snapshot whose evidence has ``answered_at``. There
    ``closed_fill`` says whether the snapshot closed a filled reservation. In a
    snapshot without ``answered_at``, this column says it.
    """


class OrderResolutionGuard(Base):
    """Immutable guard for one live order that may still change its wallet's position.

    The engine refuses new exposure on the guard's wallet and instrument while
    any guard there has no ``released`` fact. Facts are append-only, so the
    release and its audit can never be rewritten.
    """

    __tablename__ = "order_resolution_guards"
    __table_args__ = (
        Index("ix_order_resolution_guards_scope", "wallet_public_id", "exchange", "instrument"),
    )

    wallet_public_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    exchange: Mapped[str] = mapped_column(String(32), primary_key=True)
    client_order_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    generation: Mapped[int] = mapped_column(Integer, primary_key=True, default=0)
    """Zero when the command commits; a contradiction after a release opens the next one."""
    instrument: Mapped[str] = mapped_column(String(64))
    side: Mapped[str] = mapped_column(String(4))
    quantity: Mapped[float] = mapped_column(Float)
    opened_at: Mapped[datetime] = mapped_column(TZDateTime())


class OrderResolutionFact(Base):
    """One append-only fact about a guard: ``hold`` or ``released``.

    The primary key admits one fact of each kind per guard, so a release is
    recorded once. A ``released`` fact names its kind (``proof`` or
    ``owner_reset``), who released it and why.
    """

    __tablename__ = "order_resolution_facts"
    __table_args__ = (
        ForeignKeyConstraint(
            ["wallet_public_id", "exchange", "client_order_id", "generation"],
            [
                "order_resolution_guards.wallet_public_id",
                "order_resolution_guards.exchange",
                "order_resolution_guards.client_order_id",
                "order_resolution_guards.generation",
            ],
        ),
    )

    wallet_public_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    exchange: Mapped[str] = mapped_column(String(32), primary_key=True)
    client_order_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    generation: Mapped[int] = mapped_column(Integer, primary_key=True)
    fact: Mapped[str] = mapped_column(String(16), primary_key=True)
    recorded_at: Mapped[datetime] = mapped_column(TZDateTime())
    kind: Mapped[str] = mapped_column(String(32))
    actor: Mapped[str] = mapped_column(String(128))
    reason: Mapped[str] = mapped_column(String(512))
    detail: Mapped[JsonObject | None] = mapped_column(JSON(none_as_null=True))


class OrderBookedFill(Base):
    """One execution the consumer booked into a position, written with its checkpoint.

    The unique key makes a second booking of the same execution of the same
    order fail inside the booking transaction, so the projection and this
    record can never disagree.
    """

    __tablename__ = "order_booked_fills"
    __table_args__ = (
        UniqueConstraint(
            "wallet_public_id",
            "exchange",
            "client_order_id",
            "exec_key",
            name="uq_order_booked_fills_order_exec",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(String(36))
    exchange: Mapped[str] = mapped_column(String(32))
    client_order_id: Mapped[str] = mapped_column(String(64))
    exec_key: Mapped[str] = mapped_column(String(192))
    quantity: Mapped[float] = mapped_column(Float)
    shard_key: Mapped[str] = mapped_column(String(256))
    booked_at: Mapped[datetime] = mapped_column(TZDateTime())


class FuturesKeeperRecord(Base):
    """One thing that happened to one order of the futures target keeper.

    Append-only. ``snapper.core.futures_target_keeper`` explains the events and derives
    ``client_order_id`` from the other columns that name the order. So the primary key lets
    only one process send an order. ``happened_at`` is the keeper's clock and ``recorded_at``
    the time of storing, which is later when the database was away.
    """

    __tablename__ = "futures_keeper_records"
    __table_args__ = (
        CheckConstraint(CK_FUTURES_KEEPER_MODE, name="ck_futures_keeper_records_mode"),
        CheckConstraint(CK_FUTURES_KEEPER_PURPOSE, name="ck_futures_keeper_records_purpose"),
        CheckConstraint(CK_FUTURES_KEEPER_SIDE, name="ck_futures_keeper_records_side"),
        CheckConstraint(CK_FUTURES_KEEPER_EVENT, name="ck_futures_keeper_records_event"),
        CheckConstraint(CK_FUTURES_KEEPER_END, name="ck_futures_keeper_records_end"),
        CheckConstraint(CK_FUTURES_KEEPER_ROUND, name="ck_futures_keeper_records_round"),
        CheckConstraint(CK_FUTURES_KEEPER_ATTEMPT, name="ck_futures_keeper_records_attempt"),
    )

    client_order_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    event: Mapped[str] = mapped_column(String(80), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    mode: Mapped[str] = mapped_column(String(8))
    instrument: Mapped[str] = mapped_column(String(64))
    trading_day: Mapped[date] = mapped_column(Date)
    round_number: Mapped[int] = mapped_column(Integer)
    purpose: Mapped[str] = mapped_column(String(8))
    attempt: Mapped[int] = mapped_column(Integer)
    side: Mapped[str] = mapped_column(String(4))
    size: Mapped[str] = mapped_column(String(80))
    price: Mapped[str | None] = mapped_column(String(80))
    fee: Mapped[str | None] = mapped_column(String(80))
    reason: Mapped[str] = mapped_column(Text)
    ends_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    happened_at: Mapped[datetime] = mapped_column(TZDateTime())
    recorded_at: Mapped[datetime] = mapped_column(TZDateTime())


class FuturesKeeperLossTrip(Base):
    """One loss trip episode and its optional audited owner reset."""

    __tablename__ = "futures_keeper_loss_trips"
    __table_args__ = (
        CheckConstraint(CK_FUTURES_KEEPER_MODE, name="ck_futures_keeper_loss_trips_mode"),
        CheckConstraint(
            "(reset_at IS NULL AND reset_operator_public_id IS NULL AND reset_reason IS NULL "
            "AND baseline_usd IS NULL) OR (reset_at IS NOT NULL AND reset_at > tripped_at "
            "AND reset_operator_public_id IS NOT NULL AND reset_reason IS NOT NULL "
            "AND baseline_usd IS NOT NULL)",
            name="ck_futures_keeper_loss_trips_reset",
        ),
        Index(
            "uq_futures_keeper_loss_trips_current",
            "wallet_public_id",
            "mode",
            unique=True,
            sqlite_where=text("reset_at IS NULL"),
            postgresql_where=text("reset_at IS NULL"),
        ),
    )

    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    mode: Mapped[str] = mapped_column(String(8), primary_key=True)
    tripped_at: Mapped[datetime] = mapped_column(TZDateTime(), primary_key=True)
    account_digest: Mapped[str] = mapped_column(String(64))
    result_usd: Mapped[str] = mapped_column(Text)
    limit_usd: Mapped[str] = mapped_column(Text)
    reset_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    reset_operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    reset_reason: Mapped[str | None] = mapped_column(Text)
    baseline_usd: Mapped[str | None] = mapped_column(Text)


class FuturesKeeperLossUnknown(Base):
    """First timestamp of a still-unreadable keeper risk interval."""

    __tablename__ = "futures_keeper_loss_unknown"
    __table_args__ = (
        CheckConstraint(CK_FUTURES_KEEPER_MODE, name="ck_futures_keeper_loss_unknown_mode"),
    )

    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    mode: Mapped[str] = mapped_column(String(8), primary_key=True)
    since: Mapped[datetime] = mapped_column(TZDateTime())
    account_mismatch: Mapped[bool] = mapped_column(Boolean, default=False)


class FuturesKeeperForeignPosition(Base):
    """Retain an outside-position episode for paging after the live wallet recovers."""

    __tablename__ = "futures_keeper_foreign_positions"
    __table_args__ = (
        Index(
            "uq_futures_keeper_foreign_position_active",
            "wallet_public_id",
            unique=True,
            sqlite_where=text("cleared_at IS NULL"),
            postgresql_where=text("cleared_at IS NULL"),
        ),
    )

    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    since: Mapped[datetime] = mapped_column(TZDateTime(), primary_key=True)
    cleared_at: Mapped[datetime | None] = mapped_column(TZDateTime())


class FuturesKeeperLossRound(Base):
    """Last open loss and explicit acceptance of missing finished-round P&L."""

    __tablename__ = "futures_keeper_loss_rounds"
    __table_args__ = (
        CheckConstraint(CK_FUTURES_KEEPER_MODE, name="ck_futures_keeper_loss_rounds_mode"),
    )

    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    mode: Mapped[str] = mapped_column(String(8), primary_key=True)
    round_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    account_digest: Mapped[str] = mapped_column(String(64))
    marked_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    last_loss_usd: Mapped[str | None] = mapped_column(Text)
    unknown_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    accepted_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    accepted_by: Mapped[str | None] = mapped_column(UUIDColumn())
    acceptance_reason: Mapped[str | None] = mapped_column(Text)


class FuturesKeeperRoundFunding(Base):
    """Last proven reading of the funding that Kraken booked for one live round.

    ``postings`` holds every booking with Kraken's ID, Kraken's time and the exact amount,
    and ``funding_usd`` is their sum. Both are empty while the log doesn't prove which
    bookings belong to the round. ``executions`` holds every execution of the round's orders
    with its time, price and booked fee, or nothing while the log doesn't confirm them all.
    The keeper itself never reads this table.
    """

    __tablename__ = "futures_keeper_round_funding"
    __table_args__ = (
        CheckConstraint(
            CK_FUTURES_KEEPER_FUNDING_STATUS, name="ck_futures_keeper_round_funding_status"
        ),
        CheckConstraint(
            CK_FUTURES_KEEPER_FUNDING_AMOUNT, name="ck_futures_keeper_round_funding_amount"
        ),
    )

    round_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    instrument: Mapped[str] = mapped_column(String(64))
    account_digest: Mapped[str] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(16))
    reason: Mapped[str] = mapped_column(String(32))
    funding_usd: Mapped[str | None] = mapped_column(Text)
    postings: Mapped[list[JsonObject] | None] = mapped_column(JSON(none_as_null=True))
    executions: Mapped[list[JsonObject] | None] = mapped_column(JSON(none_as_null=True))
    covered_from: Mapped[datetime] = mapped_column(TZDateTime())
    covered_until: Mapped[datetime] = mapped_column(TZDateTime())
    observed_at: Mapped[datetime] = mapped_column(TZDateTime())


class FuturesKeeperRequest(Base):
    """One durable manual open or child close request for the futures target keeper.

    The bound account, credential, identity proof, actor, contract, and order
    terms are immutable once stored; only lifecycle progression, ``opened_at``,
    and the opening round binding update under transactional account and wallet
    advisory locks.
    """

    __tablename__ = FUTURES_KEEPER_REQUESTS_TABLE
    __table_args__ = (
        ForeignKeyConstraint(
            ["parent_open_public_id"],
            [f"{FUTURES_KEEPER_REQUESTS_TABLE}.public_id"],
            name=f"fk_{FUTURES_KEEPER_REQUESTS_TABLE}_parent_open",
        ),
        *futures_keeper_request_checks(),
        *futures_keeper_request_indexes(),
    )

    public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    browser_open: Mapped[bool] = mapped_column(
        Boolean, server_default=text("false"), nullable=False
    )
    close_blocked: Mapped[bool] = mapped_column(
        Boolean, server_default=text("false"), nullable=False
    )
    parent_open_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    native_account_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    environment: Mapped[str] = mapped_column(String(16), nullable=False)
    credential_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    credential_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    identity_proof_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    identity_proof_digest: Mapped[str] = mapped_column(String(64), nullable=False)
    requested_by_user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    instrument: Mapped[str] = mapped_column(String(64), nullable=False)
    action: Mapped[str] = mapped_column(String(8), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(MAX_REQUEST_KEY_LENGTH), nullable=False)
    side: Mapped[str | None] = mapped_column(String(4), nullable=True)
    size: Mapped[str | None] = mapped_column(String(MAX_AMOUNT_TEXT_LENGTH), nullable=True)
    reference_price: Mapped[str | None] = mapped_column(
        String(MAX_AMOUNT_TEXT_LENGTH), nullable=True
    )
    reference_price_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    trading_day: Mapped[date | None] = mapped_column(Date, nullable=True)
    round_number: Mapped[int | None] = mapped_column(Integer, nullable=True)
    first_sent_client_order_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    refusal_code: Mapped[str | None] = mapped_column(String(MAX_REFUSAL_CODE_LENGTH), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    expires_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    claimed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    opened_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    resolved_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class OrderProposal(Base):
    """An order that an assistant proposes. Only its owner can turn it into a real one.

    The order never changes after the insert, only the outcome does. ``public_id`` becomes the
    idempotency key of the plan, so one proposal can't lead to two orders.
    """

    __tablename__ = "order_proposals"
    __table_args__ = (
        CheckConstraint(CK_ORDER_PROPOSAL_AMOUNTS, name="ck_order_proposals_amounts"),
        CheckConstraint(CK_ORDER_PROPOSAL_TYPE, name="ck_order_proposals_type"),
        CheckConstraint(CK_ORDER_PROPOSAL_CLAIMED, name="ck_order_proposals_claimed"),
        CheckConstraint(CK_ORDER_PROPOSAL_DECIDED, name="ck_order_proposals_decided"),
        CheckConstraint(CK_ORDER_PROPOSAL_EXPIRY, name="ck_order_proposals_expiry"),
        CheckConstraint(CK_ORDER_PROPOSAL_MODE, name="ck_order_proposals_mode"),
        CheckConstraint(CK_ORDER_PROPOSAL_PLAN, name="ck_order_proposals_plan"),
        CheckConstraint(CK_ORDER_PROPOSAL_QUANTITY, name="ck_order_proposals_quantity"),
        CheckConstraint(CK_ORDER_PROPOSAL_REFUSAL, name="ck_order_proposals_refusal"),
        CheckConstraint(CK_ORDER_PROPOSAL_SIDE, name="ck_order_proposals_side"),
        CheckConstraint(CK_ORDER_PROPOSAL_STATUS, name="ck_order_proposals_status"),
        Index("ix_order_proposals_proposer", "proposed_by_user_public_id", "client_id", "status"),
        Index("ix_order_proposals_owner", "owner_user_public_id", "status"),
        Index(
            "ix_order_proposals_key",
            "proposed_by_user_public_id",
            "client_id",
            "idempotency_key",
            unique=True,
        ),
    )

    public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    proposed_by_user_public_id: Mapped[str] = mapped_column(UUIDColumn())
    client_id: Mapped[str] = mapped_column(String(255))
    idempotency_key: Mapped[str] = mapped_column(String(MAX_KEY_LENGTH))
    owner_user_public_id: Mapped[str] = mapped_column(UUIDColumn())
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    instrument: Mapped[str] = mapped_column(String(64))
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    mode: Mapped[str] = mapped_column(String(8))
    side: Mapped[str] = mapped_column(String(4))
    order_type: Mapped[str] = mapped_column(String(16))
    quantity: Mapped[float] = mapped_column(Double)
    price: Mapped[float | None] = mapped_column(Double)
    stop_price: Mapped[float | None] = mapped_column(Double)
    leverage: Mapped[int | None] = mapped_column(Integer)
    reduce_only: Mapped[bool] = mapped_column(Boolean)
    post_only: Mapped[bool] = mapped_column(Boolean)
    reason: Mapped[str] = mapped_column(String(MAX_REASON_LENGTH))
    reference_price: Mapped[float] = mapped_column(Double)
    reference_price_at: Mapped[datetime] = mapped_column(TZDateTime())
    replaces_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    status: Mapped[str] = mapped_column(String(16))
    created_at: Mapped[datetime] = mapped_column(TZDateTime())
    expires_at: Mapped[datetime] = mapped_column(TZDateTime())
    claimed_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    decided_at: Mapped[datetime | None] = mapped_column(TZDateTime())
    decided_by_user_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    refusal_code: Mapped[str | None] = mapped_column(String(64))
    plan_public_id: Mapped[str | None] = mapped_column(UUIDColumn())


class WalletCredential(TemporalMixin, Base):
    """Per-exchange encrypted credential for a wallet.

    The encrypted_payload stores a JSON envelope whose contents depend on
    credential_type:
        api_key_secret  -> {"api_key": "...", "api_secret": "..."}
        rsa_pem         -> {"api_key": "...", "private_key_pem": "..."}
        oauth           -> {"client_id": "...", "client_secret": "...", "refresh_token": "..."}
        paper           -> {"initial_balance": 10000.0}

    The payload is encrypted with the same master-password-derived
    Fernet key used by ``SettingsEncryptionService`` for sensitive
    settings. Rotation semantics: rotate the master password →
    re-encrypt every ``wallet_credentials`` row in lockstep →
    restart. There is no per-row ``encryption_key_id``: the master
    password is the single source of truth. A multi-key overlap
    window (envelope encryption with KMS-style data-encryption keys)
    is intentionally not implemented; rotation is always the
    all-rows lockstep described above.

    Encryption reuses the existing Setting encryption infrastructure (master
    key from env var, encrypted at rest). Credentials are pull-on-startup only
    and MUST NOT be broadcast on the system.settings ZMQ topic. Rotation
    requires a process restart of the affected executor instance.
    """

    __tablename__ = "wallet_credentials"
    __table_args__ = (
        Index(
            "ix_wallet_credentials_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_wallet_credentials_wallet_exchange_active",
            "wallet_public_id",
            "exchange",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_wallet_credentials_exchange", "exchange"),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_wallet_credentials_exchange_lower"),
        CheckConstraint(
            "credential_type IN ('api_key_secret', 'rsa_pem', 'oauth', 'paper')",
            name="ck_wallet_credentials_type",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    credential_type: Mapped[str] = mapped_column(String(32))
    encrypted_payload: Mapped[str] = mapped_column(Text)
    label: Mapped[str | None] = mapped_column(String(128), nullable=True)


class Operator(TemporalMixin, Base):
    """A trading identity, distinct from User (login identity).

    A User logs in; an Operator places trades. Many users may act as the same
    operator (delegate access during vacation cover) and one user may act as
    many operators (personal seat + firm seat). The user-to-operator mapping
    is M:N via UserOperatorMembership.

    The Operator is distinct from Wallet: an operator does not
    own a wallet, it is granted scope on one or more wallets via
    WalletOperatorScopeGrant. Multiple operators may share one wallet
    (trading desk pattern).
    """

    __tablename__ = "operators"
    __table_args__ = (
        Index(
            "ix_operators_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_operators_label_active",
            "label",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    label: Mapped[str] = mapped_column(String(128))
    description: Mapped[str | None] = mapped_column(String(512), nullable=True)


class UserOperatorMembership(TemporalMixin, Base):
    """Which users may act AS which operators.

    M:N relationship between User and Operator. The is_primary flag identifies
    the user's default operator (the one selected when the user logs in
    without explicitly choosing). At most one primary operator per user.
    """

    __tablename__ = "user_operator_memberships"
    __table_args__ = (
        Index(
            "ix_user_operator_memberships_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_user_operator_memberships_unique_active",
            "user_public_id",
            "operator_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_user_operator_memberships_primary_unique_active",
            "user_public_id",
            unique=True,
            sqlite_where=text("is_primary = 1 AND known_to = '9999-12-31 23:59:59.000000'"),
            postgresql_where=text("is_primary = TRUE AND known_to = '9999-12-31T23:59:59+00:00'"),
        ),
        Index("ix_user_operator_memberships_user", "user_public_id"),
        Index("ix_user_operator_memberships_operator", "operator_public_id"),
    )
    user_public_id: Mapped[str] = mapped_column(UUIDColumn())
    operator_public_id: Mapped[str] = mapped_column(UUIDColumn())
    is_primary: Mapped[bool] = mapped_column(Boolean, default=False, server_default=text("false"))


class WalletOperatorScopeGrant(TemporalMixin, Base):
    """Grant: operator X may trade scope Y on wallet Z.

    All grants are instrument-exclusive: at most ONE operator
    may hold an active grant on any (wallet, instrument) tuple at any time.
    There is no lock_mode column. Cooperative grants (multiple operators
    sharing the same instrument on the same wallet) are not supported.

    The CHECK constraint enforces scope_kind XOR: exactly one of
    underlying_public_id / instrument_public_id is non-NULL. The two partial
    unique indexes catch same-scope duplicates as defense in depth, while the
    repository layer uses an advisory lock + cross-scope overlap check
    (instrument_underlying_mappings expansion) to prevent cross-scope races
    that the partial indexes cannot detect.
    """

    __tablename__ = "wallet_operator_scope_grants"
    __table_args__ = (
        Index(
            "ix_scope_grants_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_scope_grants_instrument_exclusive_active",
            "wallet_public_id",
            "instrument_public_id",
            unique=True,
            sqlite_where=text(
                "instrument_public_id IS NOT NULL AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "instrument_public_id IS NOT NULL AND known_to = '9999-12-31T23:59:59+00:00'"
            ),
        ),
        Index(
            "ix_scope_grants_underlying_exclusive_active",
            "wallet_public_id",
            "underlying_public_id",
            unique=True,
            sqlite_where=text(
                "underlying_public_id IS NOT NULL AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "underlying_public_id IS NOT NULL AND known_to = '9999-12-31T23:59:59+00:00'"
            ),
        ),
        Index("ix_scope_grants_operator", "operator_public_id"),
        Index("ix_scope_grants_wallet", "wallet_public_id"),
        CheckConstraint(
            "scope_kind IN ('underlying', 'instrument')",
            name="ck_scope_grants_scope_kind",
        ),
        CheckConstraint(
            "(scope_kind = 'underlying' AND underlying_public_id IS NOT NULL "
            "AND instrument_public_id IS NULL) "
            "OR (scope_kind = 'instrument' AND instrument_public_id IS NOT NULL "
            "AND underlying_public_id IS NULL)",
            name="ck_scope_grants_scope_kind_xor",
        ),
    )
    operator_public_id: Mapped[str] = mapped_column(UUIDColumn())
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    granted_by_user_public_id: Mapped[str] = mapped_column(UUIDColumn())
    scope_kind: Mapped[str] = mapped_column(String(16))
    underlying_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    instrument_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    note: Mapped[str | None] = mapped_column(String(512), nullable=True)


class WalletUserReadGrant(TemporalMixin, Base):
    """Grant: user X may READ wallet Z. The READ plane, not the TRADE plane.

    WalletOperatorScopeGrant cannot express this. Every scope grant is
    instrument-exclusive on its wallet — both partial unique indexes
    (``ix_scope_grants_instrument_exclusive_active`` /
    ``ix_scope_grants_underlying_exclusive_active``) omit
    ``operator_public_id`` entirely, so an instrument or underlying on a
    wallet may be covered by exactly ONE operator's grant globally. Two
    people who must both see one wallet would therefore have to share a
    single operator, which makes them indistinguishable to every audit and
    authorization decision downstream.

    So read visibility gets its own plane, and the USER is in the key. The
    active-unique index is over ``(user_public_id, wallet_public_id)``, which
    lets any number of distinct users hold a read grant on the same wallet
    concurrently while still admitting at most one live grant per pair.

    ``granted_by_user_public_id`` is NULLABLE: NULL means the row was
    provisioned by the seed profile rather than granted by a human, so
    provenance stays honest instead of naming an arbitrary bootstrap admin.
    The grant conveys READ ONLY — it never widens what its holder may trade,
    which remains entirely a function of the operator scope-grant plane.
    """

    __tablename__ = "wallet_user_read_grants"
    __table_args__ = (
        Index(
            "ix_wallet_user_read_grants_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_wallet_user_read_grants_unique_active",
            "user_public_id",
            "wallet_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index("ix_wallet_user_read_grants_user", "user_public_id"),
        Index("ix_wallet_user_read_grants_wallet", "wallet_public_id"),
    )
    user_public_id: Mapped[str] = mapped_column(UUIDColumn())
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    granted_by_user_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    note: Mapped[str | None] = mapped_column(String(512), nullable=True)


class InstrumentOrderCapability(TemporalMixin, Base):
    """Per-instrument order capability matrix for execution plan evaluators.

    Describes which order types, features, and limits are available
    for a given instrument on a given exchange. Seeded by symbol
    updaters and reference data; consumed by PlanExecutorService to
    gate plan creation and evaluator behavior.
    """

    __tablename__ = "instrument_order_capabilities"
    __table_args__ = (
        Index(
            "ix_ioc_instrument_exchange_active",
            "instrument_public_id",
            "exchange",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_ioc_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_ioc_exchange_lower"),
        CheckConstraint(
            "top_of_book_quality IN ('realtime', 'polled', 'thin', 'unknown')",
            name="ck_ioc_tob_quality",
        ),
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    exchange: Mapped[str] = mapped_column(String(32), index=True)
    supported_order_types: Mapped[list[str]] = mapped_column(JSON)
    supports_post_only: Mapped[bool] = mapped_column(Boolean, default=False)
    supports_reduce_only: Mapped[bool] = mapped_column(Boolean, default=False)
    supports_amend_in_place: Mapped[bool] = mapped_column(Boolean, default=False)
    supports_native_stop_loss: Mapped[bool] = mapped_column(Boolean, default=False)
    supports_native_take_profit: Mapped[bool] = mapped_column(Boolean, default=False)
    supports_trailing_stop_client_side: Mapped[bool] = mapped_column(Boolean, default=True)
    supports_market_making: Mapped[bool] = mapped_column(Boolean, default=False)
    supports_short_selling: Mapped[bool] = mapped_column(Boolean, default=False)
    supports_leverage: Mapped[bool] = mapped_column(Boolean, default=False)
    max_leverage_long: Mapped[float] = mapped_column(Float, default=1.0)
    max_leverage_short: Mapped[float] = mapped_column(Float, default=0.0)
    min_notional: Mapped[float | None] = mapped_column(Float, nullable=True)
    max_order_size: Mapped[float | None] = mapped_column(Float, nullable=True)
    top_of_book_quality: Mapped[str] = mapped_column(String(16), default="unknown")


class VenueFeeSchedule(TemporalMixin, Base):
    """Exchange fee schedule for maker/taker cost estimation.

    Used by market-making and peg evaluators to estimate profitability
    before placing orders. Tiers are seeded from public exchange fee
    pages; user-specific tier overrides are applied via admin settings.
    """

    __tablename__ = "venue_fee_schedules"
    __table_args__ = (
        Index(
            "ix_vfs_exchange_tier_active",
            "exchange",
            "fee_tier",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_vfs_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_vfs_exchange_lower"),
    )
    exchange: Mapped[str] = mapped_column(String(32), index=True)
    instrument_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    fee_tier: Mapped[str] = mapped_column(String(32))
    maker_bps: Mapped[float] = mapped_column(Float)
    taker_bps: Mapped[float] = mapped_column(Float)
    min_volume_30d: Mapped[float | None] = mapped_column(Float, nullable=True)
    currency: Mapped[str] = mapped_column(String(8))


class ExecutionPlan(TemporalMixin, Base):
    """Unified execution plan controlling all manual and algorithmic orders.

    Every user trading action (manual orders, SL/TP brackets, trailing stops,
    market making, scheduled orders) becomes an ExecutionPlan instance
    evaluated by a pluggable PlanEvaluator. Child TradeCommand rows flow
    through the existing executor pipeline.
    """

    __tablename__ = "execution_plans"
    __table_args__ = (
        Index("ix_ep_status_exchange_mode", "status", "exchange", "mode"),
        Index("ix_ep_instrument_status", "instrument_public_id", "status"),
        Index("ix_ep_shard_status", "shard_key", "status"),
        Index(
            "uq_ep_idempotency_key",
            "idempotency_key",
            unique=True,
            sqlite_where=text(
                "idempotency_key IS NOT NULL AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "idempotency_key IS NOT NULL AND known_to = '9999-12-31T23:59:59+00:00'"
            ),
        ),
        Index(
            "uq_ep_active_cancel_idempotency_key",
            "operator_public_id",
            "cancel_idempotency_key",
            unique=True,
            sqlite_where=text(
                "cancel_idempotency_key IS NOT NULL AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "cancel_idempotency_key IS NOT NULL AND known_to = '9999-12-31T23:59:59+00:00'"
            ),
        ),
        Index(
            "ix_ep_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_ep_active_bracket_per_cycle",
            "position_cycle_public_id",
            unique=True,
            sqlite_where=text(
                "position_cycle_public_id IS NOT NULL "
                "AND plan_type = 'bracket' "
                "AND status NOT IN ('completed', 'cancelled', 'failed', 'expired') "
                "AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "position_cycle_public_id IS NOT NULL "
                "AND plan_type = 'bracket' "
                "AND status NOT IN ('completed', 'cancelled', 'failed', 'expired') "
                "AND known_to = '9999-12-31T23:59:59+00:00'"
            ),
        ),
        Index(
            "uq_ep_active_trailing_stop_per_cycle",
            "position_cycle_public_id",
            unique=True,
            sqlite_where=text(
                "position_cycle_public_id IS NOT NULL "
                "AND plan_type = 'trailing_stop' "
                "AND status NOT IN ('completed', 'cancelled', 'failed', 'expired') "
                "AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "position_cycle_public_id IS NOT NULL "
                "AND plan_type = 'trailing_stop' "
                "AND status NOT IN ('completed', 'cancelled', 'failed', 'expired') "
                "AND known_to = '9999-12-31T23:59:59+00:00'"
            ),
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_ep_exchange_lower"),
        CheckConstraint(
            "plan_type IN ('manual_once', 'bracket', 'trailing_stop', "
            "'passive_mm', 'peg', 'scheduler')",
            name="ck_ep_plan_type",
        ),
        CheckConstraint(
            "status IN ('pending', 'armed', 'active', 'paused', 'completed', "
            "'cancel_requested', 'cancelled', 'failed', 'expired')",
            name="ck_ep_status",
        ),
        CheckConstraint(
            _CK_SIDE_BUY_SELL,
            name="ck_ep_side",
        ),
        CheckConstraint(
            _CK_MODE_LIVE_PAPER,
            name="ck_ep_mode",
        ),
        CheckConstraint(
            "created_via IN ('ui', 'api', 'cli', 'strategy')",
            name="ck_ep_created_via",
        ),
    )
    plan_type: Mapped[str] = mapped_column(String(32), index=True)
    created_by_user_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True, index=True)
    created_by_strategy: Mapped[str | None] = mapped_column(String(128), nullable=True)
    created_via: Mapped[str] = mapped_column(String(16))
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    exchange: Mapped[str] = mapped_column(String(32), index=True)
    mode: Mapped[str] = mapped_column(String(8))
    shard_key: Mapped[str] = mapped_column(String(128), index=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    total_quantity: Mapped[float] = mapped_column(Float)
    filled_quantity: Mapped[float] = mapped_column(Float, default=0.0, server_default="0")
    side: Mapped[str] = mapped_column(String(8))
    parent_plan_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    position_cycle_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    params: Mapped[JsonObject] = mapped_column(JSON)
    status: Mapped[str] = mapped_column(String(20), index=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime())
    started_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    expires_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    cancel_requested_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    last_evaluated_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    last_error: Mapped[str | None] = mapped_column(String(1024), nullable=True)
    idempotency_key: Mapped[str | None] = mapped_column(String(64), nullable=True)
    cancel_idempotency_key: Mapped[str | None] = mapped_column(String(64), nullable=True)
    """Cancel idempotency.

    Caller-supplied dedup key for ``PlansCancelService.cancel_by_plan_public_id``
    (extracts existing ``_cancel_plan`` helper from
    ``order_routes.py:707`` for MCP-side reuse without HTTP/CSRF
    coupling). Same key on second call returns terminal state without
    re-executing the cancel — idempotent replay. Different key for
    same plan -> ``idempotency_key_conflict`` error_code via partial
    unique index ``uq_ep_active_cancel_idempotency_key`` on
    ``(operator_public_id, cancel_idempotency_key)`` WHERE
    ``cancel_idempotency_key IS NOT NULL AND known_to=KNOWN_TO_MAX``.
    """


class ExecutionPlanCheckpoint(TemporalMixin, Base):
    """High-churn evaluator state snapshot, separate from the plan row.

    Plan params change rarely, but evaluator state (trailing peak, current
    quote, next wake time) changes on every tick. Separating high-churn state
    avoids SCD2 row explosion on the main plan table.

    Every reader wants the version of one plan that is still open at a given
    instant. ``ix_epc_plan_known_to`` narrows that lookup to the open versions:
    closed versions sort below the instant and are never visited, however long
    the plan's history has grown.
    """

    __tablename__ = "execution_plan_checkpoints"
    __table_args__ = (
        Index(
            "ix_epc_plan_public_id",
            "plan_public_id",
        ),
        Index(
            "ix_epc_plan_known_to",
            "plan_public_id",
            "known_to",
        ),
        Index(
            "ix_epc_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    plan_public_id: Mapped[str] = mapped_column(UUIDColumn())
    state: Mapped[JsonObject] = mapped_column(JSON)
    last_venue_event_id: Mapped[int] = mapped_column(Integer)
    last_tick_timestamp: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    checkpoint_at: Mapped[datetime] = mapped_column(TZDateTime())


class ExecutionPlanDecision(TemporalMixin, Base):
    """Decision log for time-travel debugging of plan evaluator behavior.

    Records why a plan did or did not emit a command at a given moment.
    Uses tiered importance for volume control: action (always logged),
    transition (state changes), routine (sampled every 60th tick-skip).
    """

    __tablename__ = "execution_plan_decisions"
    __table_args__ = (
        Index("ix_epd_plan_public_id", "plan_public_id"),
        Index("ix_epd_decided_at", "decided_at"),
        Index(
            "ix_epd_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "decision_importance IN ('action', 'transition', 'routine')",
            name="ck_epd_importance",
        ),
    )
    plan_public_id: Mapped[str] = mapped_column(UUIDColumn())
    decision_type: Mapped[str] = mapped_column(String(32))
    decided_at: Mapped[datetime] = mapped_column(TZDateTime())
    trigger_type: Mapped[str] = mapped_column(String(16))
    evidence: Mapped[JsonObject] = mapped_column(JSON)
    emitted_command_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    new_status: Mapped[str | None] = mapped_column(String(20), nullable=True)
    reason: Mapped[str] = mapped_column(String(512))
    decision_importance: Mapped[str] = mapped_column(String(16))
    source_surface: Mapped[str] = mapped_column(
        String(20), nullable=False, server_default="strategy"
    )


class ExecutionPlanDecisionOutbox(TemporalMixin, Base):
    """Durable delivery state for ``plans.decisions.*`` event fanout.

    The decision audit row remains the source of truth, while this table
    tracks whether the corresponding ZMQ frame has reached the broker.
    Status transitions are SCD2-versioned so retry history stays
    inspectable and concurrent drainers can race on the active row
    without producing multiple active successors.
    """

    __tablename__ = "execution_plan_decision_outbox"
    __table_args__ = (
        Index(
            "ix_epd_outbox_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_epd_outbox_decision_public_id",
            "decision_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_epd_outbox_ready",
            "next_attempt_at",
            "created_at",
            sqlite_where=text("known_to = '9999-12-31 23:59:59.000000' AND status = 'pending'"),
            postgresql_where=text("known_to = '9999-12-31T23:59:59+00:00' AND status = 'pending'"),
        ),
        Index("ix_epd_outbox_plan_public_id", "plan_public_id"),
        CheckConstraint(
            "status IN ('pending', 'sent', 'failed')",
            name="ck_epd_outbox_status",
        ),
    )
    decision_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    plan_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    topic: Mapped[str] = mapped_column(String(256), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    last_attempt_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    next_attempt_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    sent_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    error_reason: Mapped[str | None] = mapped_column(String(512), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class PositionCycle(TemporalMixin, Base):
    """A single open->close lifetime of a position on one shard.

    Brackets (SL/TP) attach to a cycle, not to an order: if a position closes
    and the user reopens, the new trades belong to a new cycle even though
    instrument/wallet/mode are identical. Created when a shard's position
    goes flat -> non-flat, closed when it returns to zero, flipped (close +
    open) atomically when the sign reverses in a single fill.

    Attributes:
        instrument_public_id: Instrument UUID7 for the position shard.
        exchange: Exchange name for the shard.
        mode: Trading mode, either ``live`` or ``paper``.
        shard_key: Stable instrument/exchange/mode/wallet shard key.
        wallet_public_id: Wallet UUID7 that owns the cycle.
        operator_public_id: Owning operator UUID7 when available.
        direction: Cycle direction, either ``long`` or ``short``.
        max_qty: Per-cycle peak absolute quantity (NOT lifetime). Resets to
            abs(opening_qty) on each new cycle. See column docstring for the
            worked example + UI scope rule.
        status: Cycle lifecycle status.
        opened_at: UTC timestamp when the cycle opened.
        closed_at: UTC timestamp when the cycle closed, if closed.
        opening_command_public_id: Trade command that opened the cycle,
            when available.
        closing_command_public_id: Trade command that closed the cycle,
            when available.
    """

    __tablename__ = "position_cycles"
    __table_args__ = (
        Index("ix_pc_shard_status", "shard_key", "status"),
        Index("ix_pc_instrument_status", "instrument_public_id", "status"),
        Index("ix_pc_wallet_status", "wallet_public_id", "status"),
        Index(
            "ix_pc_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_pc_shard_open_active",
            "shard_key",
            unique=True,
            sqlite_where=text("status = 'open' AND known_to = '9999-12-31 23:59:59.000000'"),
            postgresql_where=text("status = 'open' AND known_to = '9999-12-31T23:59:59+00:00'"),
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_pc_exchange_lower"),
        CheckConstraint(_CK_MODE_LIVE_PAPER, name="ck_pc_mode"),
        CheckConstraint(
            "direction IN ('long', 'short')",
            name="ck_pc_direction",
        ),
        CheckConstraint(
            "status IN ('open', 'closed', 'liquidated')",
            name="ck_pc_status",
        ),
        CheckConstraint("max_qty >= 0", name="ck_pc_max_qty_nonneg"),
    )
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    exchange: Mapped[str] = mapped_column(String(32), index=True)
    mode: Mapped[str] = mapped_column(String(8))
    shard_key: Mapped[str] = mapped_column(String(128), index=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, index=True)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    direction: Mapped[str] = mapped_column(String(8))
    max_qty: Mapped[float] = mapped_column(
        Float,
        doc=(
            "Per-cycle peak absolute quantity (NOT lifetime). Accumulates "
            "max(abs(position_qty)) across the fills of a SINGLE open->close "
            "cycle. Resets to abs(opening_qty) on each new cycle on the same "
            "shard. Example: cycle C1 opens with 1 unit, scales to 3 units, "
            "closes -> max_qty=3. A subsequent cycle C2 on the same shard "
            "opening with 2 units starts a fresh max_qty=2, NOT max(3, 2). "
            "UI rendering MUST scope to the cycle's opened_at/closed_at "
            "window; never sum or max across cycles. Updated monotonically "
            "via update_position_cycle_max_qty - silent no-op if the new "
            "value is not strictly greater than the current."
        ),
    )
    status: Mapped[str] = mapped_column(String(16), index=True)
    opened_at: Mapped[datetime] = mapped_column(TZDateTime())
    closed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    opening_command_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    closing_command_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)


class BacktestRun(TemporalMixin, Base):
    """A single backtest run from creation to completion.

    Status transitions use SCD2 close-and-insert: pending -> running ->
    completed/failed/cancelled. Multi-tenant via wallet_public_id.
    """

    __tablename__ = "backtest_runs"
    __table_args__ = (
        Index("ix_backtest_runs_wallet_status", "wallet_public_id", "status"),
        Index(
            "ix_backtest_runs_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "status IN ('pending', 'running', 'completed', 'failed', "
            "'cancel_requested', 'cancelled')",
            name="ck_br_status",
        ),
        CheckConstraint(
            "execution_mode IN ('direct_db', 'zmq_replay')",
            name="ck_br_execution_mode",
        ),
        CheckConstraint("fill_model IN ('market')", name="ck_br_fill_model"),
        CheckConstraint(
            "slippage_bps >= 0 AND slippage_bps <= 500",
            name="ck_br_slippage_bounds",
        ),
        CheckConstraint(
            "commission_bps >= 0 AND commission_bps <= 500",
            name="ck_br_commission_bounds",
        ),
        CheckConstraint(
            "target_execution_exchange IS NULL OR target_execution_exchange IN "
            "('paper', 'kraken', 'kraken_futures', 'walutomat')",
            name="ck_br_target_execution_exchange",
        ),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    strategy_name: Mapped[str] = mapped_column(String(128))
    strategy_params: Mapped[JsonObject] = mapped_column(JSON, default=dict)
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8), default="paper")
    timeframe: Mapped[str] = mapped_column(String(16))
    start_date: Mapped[datetime] = mapped_column(TZDateTime())
    end_date: Mapped[datetime] = mapped_column(TZDateTime())
    initial_cash: Mapped[float] = mapped_column(Float, default=10000.0)
    status: Mapped[str] = mapped_column(String(24), default="pending")
    execution_mode: Mapped[str] = mapped_column(String(16), default="direct_db")
    fill_model: Mapped[str] = mapped_column(String(32), default="market")
    slippage_bps: Mapped[float] = mapped_column(Float, default=0.0)
    commission_bps: Mapped[float] = mapped_column(Float, default=0.0)
    config_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    target_execution_exchange: Mapped[str | None] = mapped_column(String(32), nullable=True)
    created_by_user_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    started_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    process_name: Mapped[str | None] = mapped_column(String(128), nullable=True)


class BacktestEvent(TemporalMixin, Base):
    """Append-only event log for a backtest run.

    Records lifecycle events (started, candle_processed, signal_generated,
    trade_executed, completed, failed, cancelled). known_to stays MAX.
    """

    __tablename__ = "backtest_events"
    __table_args__ = (
        Index("ix_be_run_ts", "run_public_id", "timestamp"),
        Index(
            "ix_be_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    run_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    event_type: Mapped[str] = mapped_column(String(64))
    detail: Mapped[JsonObject] = mapped_column(JSON, default=dict)


class BacktestResult(TemporalMixin, Base):
    """Aggregate metrics for a completed backtest run.

    One-to-one with completed run. On recalculation (bug fix), the old
    row is SCD2-closed and a new corrected version is inserted.
    """

    __tablename__ = "backtest_results"
    __table_args__ = (
        Index(
            "uq_br_run_active",
            "run_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_bres_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    run_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    total_trades: Mapped[int] = mapped_column(Integer, default=0)
    winning_trades: Mapped[int] = mapped_column(Integer, default=0)
    losing_trades: Mapped[int] = mapped_column(Integer, default=0)
    total_pnl: Mapped[float] = mapped_column(Float, default=0.0)
    max_drawdown: Mapped[float] = mapped_column(Float, default=0.0)
    sharpe_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    win_rate: Mapped[float | None] = mapped_column(Float, nullable=True)
    profit_factor: Mapped[float | None] = mapped_column(Float, nullable=True)
    final_equity: Mapped[float] = mapped_column(Float, default=0.0)
    max_equity: Mapped[float] = mapped_column(Float, default=0.0)
    sortino_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    cagr: Mapped[float | None] = mapped_column(Float, nullable=True)
    calmar_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    expectancy: Mapped[float | None] = mapped_column(Float, nullable=True)
    avg_trade_pnl: Mapped[float | None] = mapped_column(Float, nullable=True)
    max_drawdown_duration_seconds: Mapped[float | None] = mapped_column(Float, nullable=True)
    exposure_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    turnover_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    extra_metrics: Mapped[JsonObject] = mapped_column(JSON, default=dict)


class BacktestSignal(TemporalMixin, Base):
    """Immutable signal generated during a backtest.

    Records each strategy signal with its context (candle close price,
    indicator values). Append-only, known_to stays MAX.
    """

    __tablename__ = "backtest_signals"
    __table_args__ = (
        Index("ix_bs_run_ts", "run_public_id", "signal_time"),
        Index(
            "ix_bs_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    run_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    signal_time: Mapped[datetime] = mapped_column(TZDateTime())
    signal_type: Mapped[str] = mapped_column(String(32))
    instrument: Mapped[str] = mapped_column(String(64))
    price: Mapped[float] = mapped_column(Float)
    indicators: Mapped[JsonObject] = mapped_column(JSON, default=dict)


class BacktestTrade(TemporalMixin, Base):
    """Immutable simulated trade fill from a backtest.

    Records entry/exit fills with price, size, fees, and PnL.
    Append-only, known_to stays MAX.
    """

    __tablename__ = "backtest_trades"
    __table_args__ = (
        Index("ix_bt_run_ts", "run_public_id", "executed_at"),
        Index(
            "ix_bt_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    run_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    executed_at: Mapped[datetime] = mapped_column(TZDateTime())
    instrument: Mapped[str] = mapped_column(String(64))
    side: Mapped[str] = mapped_column(String(8))
    quantity: Mapped[float] = mapped_column(Float)
    price: Mapped[float] = mapped_column(Float)
    fee: Mapped[float] = mapped_column(Float, default=0.0)
    pnl: Mapped[float | None] = mapped_column(Float, nullable=True)
    position_after: Mapped[float] = mapped_column(Float, default=0.0)
    signal_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)


class BacktestEquityPoint(TemporalMixin, Base):
    """Immutable equity curve data point from a backtest.

    Records portfolio value at each candle close. Used for equity
    chart visualization and drawdown calculation.
    Append-only, known_to stays MAX.
    """

    __tablename__ = "backtest_equity_points"
    __table_args__ = (
        Index("ix_bep_run_ts", "run_public_id", "point_time"),
        Index(
            "ix_bep_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    run_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    point_time: Mapped[datetime] = mapped_column(TZDateTime())
    equity: Mapped[float] = mapped_column(Float)
    cash: Mapped[float] = mapped_column(Float)
    position_value: Mapped[float] = mapped_column(Float, default=0.0)
    drawdown: Mapped[float] = mapped_column(Float, default=0.0)


class BacktestComparison(TemporalMixin, Base):
    """Persisted comparison request pairing two terminal backtest runs.

    The diff payload is recomputed on GET from current artifact rows,
    so this row stores only the request metadata: normalised (A, B)
    pair + pairing_mode + optional anchor. Pair is normalised to
    (min, max) by lexical public_id so (A,B) and (B,A) collapse.
    """

    __tablename__ = "backtest_comparisons"
    __table_args__ = (
        Index(
            "ix_bc_wallet_hash_time",
            "wallet_public_id",
            "config_hash",
            "timestamp",
        ),
        Index(
            "ix_bc_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_bc_active_pair_per_wallet",
            "wallet_public_id",
            "run_a_public_id",
            "run_b_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "run_a_public_id <> run_b_public_id",
            name="ck_bc_runs_distinct",
        ),
        CheckConstraint(_CK_PAIRING_MODE, name="ck_bc_pairing_mode"),
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), index=True)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    created_by_user_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    run_a_public_id: Mapped[str] = mapped_column(UUIDColumn())
    run_b_public_id: Mapped[str] = mapped_column(UUIDColumn())
    config_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    pairing_mode: Mapped[str] = mapped_column(String(16))
    anchor_run_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)


class UserTradingCaps(TemporalMixin, Base):
    """Per-user trading safety caps enforced by ``TradingCapsEnforcer``.

    Temporal (SCD2) — the active row for a user is the one with
    ``known_to = KNOWN_TO_MAX``. Updates close + insert a new version
    per the standard TemporalMixin lifecycle so cap history is
    auditable.
    All cap columns are nullable; a NULL cap means "unbounded" for
    that axis. Default enforcement policy
        ``max_order_quantity_per_instrument``: JSON dict
          ``{instrument_public_id: Decimal}`` OR a scalar Decimal
          (applied to every instrument when scalar).
        ``max_open_orders``: all-time count of user's in-flight
          commands (status IN created/dispatched/acked/accepted/
          partially_filled). No time window — this is an in-flight
          exposure cap, not a rate cap.
        ``max_daily_notional_usd``: rolling 24h sum of
          ``submit_quantity * submit_price_usd`` over non-rejected
          LIVE commands (``mode='paper'`` history is excluded — paper
          commands carry a simulator reference price and simulated
          notional must not consume the live allowance; the current
          submission is evaluated regardless of mode). Submit-time
          commitment basis; partial fills do not change accounting.
        ``max_cancels_per_minute``: sliding 60-second count of
          the user's cancel commands.
    """

    __tablename__ = "user_trading_caps"
    __table_args__ = (
        Index(
            "ix_user_trading_caps_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_user_trading_caps_active",
            "user_public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    max_order_quantity_per_instrument: Mapped[JsonObject | None] = mapped_column(
        JSON, nullable=True
    )
    max_open_orders: Mapped[int | None] = mapped_column(Integer, nullable=True)
    max_daily_notional_usd: Mapped[float | None] = mapped_column(Numeric(18, 2), nullable=True)
    max_cancels_per_minute: Mapped[int | None] = mapped_column(Integer, nullable=True)


class UserActiveToken(Base):
    """Non-temporal token inventory for kill-switch + fast-path blacklist.

    Rows carry explicit lifecycle (``issued_at``, ``expires_at``
    ``revoked_at``) — NOT SCD2 versioned — so deactivation flips
    ``revoked_at`` in place rather than closing + inserting a new
    row. Cleaned by ``token_cleanup_loop``
    (``snapper.application.admin.token_cleanup``) on a daily cycle.
    The ``jti`` column enables ``TokenManager.revoke_user_sessions``
    to push every active token's JWT ID into the in-memory
    ``_blacklisted_tokens`` fast-path cache — since SHA-256 is not
    reversible to the JTI but the JWT payload carries the JTI for
    fast lookup in ``verify_token()``.
    ``token_hash`` is SHA-256 HEX of the full token so the DB-backed
    inventory can be checked per-request in ``verify_token()``
    without holding the raw JWT plaintext in storage.
    """

    __tablename__ = "user_active_tokens"
    __table_args__ = (Index("ix_user_active_tokens_user_revoked", "user_public_id", "revoked_at"),)
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, unique=True)
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, index=True)
    jti: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    token_type: Mapped[str] = mapped_column(String(10), nullable=False)
    issued_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class OAuthClient(Base):
    """Pre-registered OAuth client allowed to request MCP grants."""

    __tablename__ = "oauth_clients"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_oauth_clients_public_id"),
        UniqueConstraint("client_id", name="uq_oauth_clients_client_id"),
        CheckConstraint(
            "token_endpoint_auth_method IN ('client_secret_basic', 'client_secret_post')",
            name="ck_oauth_clients_token_auth_method",
        ),
        Index("ix_oauth_clients_active", "is_active"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    client_id: Mapped[str] = mapped_column(String(128), nullable=False)
    client_secret_hash: Mapped[str] = mapped_column(String(255), nullable=False)
    client_name: Mapped[str] = mapped_column(String(200), nullable=False)
    redirect_uris: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    token_endpoint_auth_method: Mapped[str] = mapped_column(String(32), nullable=False)
    allowed_scopes: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default="true")
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class OAuthGrant(Base):
    """Revocable resource-owner grant backing one MCP connector."""

    __tablename__ = "oauth_grants"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_oauth_grants_public_id"),
        CheckConstraint("length(trim(resource)) > 0", name="ck_oauth_grants_resource_nonempty"),
        Index(
            "uq_oauth_grants_active_binding",
            "owner_user_public_id",
            "operator_public_id",
            "client_id",
            unique=True,
            sqlite_where=text("revoked_at IS NULL"),
            postgresql_where=text("revoked_at IS NULL"),
        ),
        Index("ix_oauth_grants_delegate", "delegate_user_public_id"),
        Index("ix_oauth_grants_client", "client_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    owner_user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    delegate_user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    client_id: Mapped[str] = mapped_column(String(128), nullable=False)
    resource: Mapped[str] = mapped_column(String(2048), nullable=False)
    scopes: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    operator_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class OAuthAuthorizationRequest(Base):
    """Hashed pending browser authorization request awaiting consent."""

    __tablename__ = "oauth_authorization_requests"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_oauth_authorization_requests_public_id"),
        UniqueConstraint("request_hash", name="uq_oauth_authorization_requests_hash"),
        CheckConstraint(
            "length(request_hash) = 64",
            name="ck_oauth_authorization_requests_hash_length",
        ),
        CheckConstraint(
            "decision IS NULL OR decision IN ('approved', 'denied')",
            name="ck_oauth_authorization_requests_decision",
        ),
        CheckConstraint(
            "(decision IS NULL AND resolved_at IS NULL) OR "
            "(decision IS NOT NULL AND resolved_at IS NOT NULL)",
            name="ck_oauth_authorization_requests_resolution",
        ),
        Index("ix_oauth_authorization_requests_expires", "expires_at"),
        Index("ix_oauth_authorization_requests_client", "client_id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    client_id: Mapped[str] = mapped_column(String(128), nullable=False)
    redirect_uri: Mapped[str] = mapped_column(Text, nullable=False)
    redirect_uri_provided_explicitly: Mapped[bool] = mapped_column(Boolean, nullable=False)
    state: Mapped[str | None] = mapped_column(Text, nullable=True)
    scopes: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    code_challenge: Mapped[str] = mapped_column(String(128), nullable=False)
    resource: Mapped[str] = mapped_column(String(2048), nullable=False)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    decision: Mapped[str | None] = mapped_column(String(8), nullable=True)
    resolved_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class OAuthAuthorizationCode(Base):
    """One-time hashed authorization code bound to PKCE S256."""

    __tablename__ = "oauth_authorization_codes"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_oauth_authorization_codes_public_id"),
        UniqueConstraint("code_hash", name="uq_oauth_authorization_codes_code_hash"),
        CheckConstraint(
            "length(code_hash) = 64",
            name="ck_oauth_authorization_codes_hash_length",
        ),
        CheckConstraint(
            "code_challenge_method = 'S256'",
            name="ck_oauth_authorization_codes_pkce_method",
        ),
        Index("ix_oauth_authorization_codes_grant", "grant_public_id"),
        Index("ix_oauth_authorization_codes_expires", "expires_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    code_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    grant_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    redirect_uri: Mapped[str] = mapped_column(Text, nullable=False)
    code_challenge: Mapped[str] = mapped_column(String(128), nullable=False)
    code_challenge_method: Mapped[str] = mapped_column(String(8), nullable=False)
    redirect_uri_provided_explicitly: Mapped[bool] = mapped_column(Boolean, nullable=False)
    scopes: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    consumed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class OAuthRefreshToken(Base):
    """Opaque hashed refresh token participating in a rotation family."""

    __tablename__ = "oauth_refresh_tokens"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_oauth_refresh_tokens_public_id"),
        UniqueConstraint("token_hash", name="uq_oauth_refresh_tokens_token_hash"),
        CheckConstraint(
            "length(token_hash) = 64",
            name="ck_oauth_refresh_tokens_hash_length",
        ),
        CheckConstraint(
            "replaced_by_public_id IS NULL OR used_at IS NOT NULL",
            name="ck_oauth_refresh_tokens_replacement_used",
        ),
        Index("ix_oauth_refresh_tokens_family", "family_public_id"),
        Index("ix_oauth_refresh_tokens_grant", "grant_public_id"),
        Index("ix_oauth_refresh_tokens_expiry", "expires_at", "revoked_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    family_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    grant_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    scopes: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    used_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    revoked_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    replaced_by_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)


class NotificationDevice(TemporalMixin, Base):
    """Temporal (SCD2) inventory of iOS devices registered for APNs push.

    Per the bitemporal/SCD2 invariant, every
    table must carry ``TemporalMixin`` (``timestamp`` + ``known_to``).
    Device lifecycle is versioned via SCD2: an active row is
    ``known_to = KNOWN_TO_MAX AND token_status = 'active'``. Close +
    insert successor is used for every transition — token refresh
    (next active row), APNs 410 (successor with
    ``token_status = 'unregistered'``), and explicit user unregister
    from the app (successor with ``token_status = 'user_unregistered'``).
    The tombstone successor keeps ``known_to = KNOWN_TO_MAX`` so an
    ``as_of`` query returns a visible inactive row instead of a gap.
    Partial indexes add ``token_status = 'active'`` so multiple historical
    tombstones per token do not collide with the active-row uniqueness
    constraint, and re-registration of the same token after an
    unregister is permitted.

    ``device_token`` is the APNs binary token hex-encoded; ``env``
    tracks sandbox vs production APNs scope (one token is valid for
    exactly one env per Apple); ``previews_mode`` gates iOS
    lock-screen payload visibility (``private`` by default).
    """

    __tablename__ = "notification_devices"
    __table_args__ = (
        CheckConstraint(
            "(provider = 'apns' AND device_token IS NOT NULL AND env IS NOT NULL) OR "
            "(provider = 'fcm' AND device_token IS NULL AND env IS NULL AND "
            "configuration_id IS NOT NULL AND binding_id IS NOT NULL AND "
            "installation_id IS NOT NULL AND firebase_installation_id IS NOT NULL AND package_name IS NOT NULL)",
            name="ck_notification_devices_provider_identity",
        ),
        Index(
            "uq_android_binding_current",
            "binding_id",
            unique=True,
            sqlite_where=text("provider = 'fcm' AND known_to = '9999-12-31 23:59:59.000000'"),
            postgresql_where=text("provider = 'fcm' AND known_to = '9999-12-31 23:59:59+00'"),
        ),
        Index(
            "uq_android_installation_current",
            "configuration_id",
            "installation_id",
            unique=True,
            sqlite_where=text("provider = 'fcm' AND known_to = '9999-12-31 23:59:59.000000'"),
            postgresql_where=text("provider = 'fcm' AND known_to = '9999-12-31 23:59:59+00'"),
        ),
        Index(
            "uq_android_fid_active",
            "configuration_id",
            "firebase_installation_id",
            unique=True,
            sqlite_where=text(
                "provider = 'fcm' AND token_status = 'active' AND known_to = '9999-12-31 23:59:59.000000'"
            ),
            postgresql_where=text(
                "provider = 'fcm' AND token_status = 'active' AND known_to = '9999-12-31 23:59:59+00'"
            ),
        ),
        CheckConstraint(
            _CK_NOTIFICATION_DEVICE_TOKEN_STATUS,
            name="ck_notification_devices_token_status",
        ),
        Index(
            "ix_notification_devices_public_id",
            "public_id",
            unique=True,
            sqlite_where=_NOTIFICATION_DEVICE_ACTIVE_SQLITE,
            postgresql_where=_NOTIFICATION_DEVICE_ACTIVE_PG,
        ),
        Index(
            "uq_notification_devices_token_active",
            "device_token",
            unique=True,
            sqlite_where=_NOTIFICATION_DEVICE_ACTIVE_SQLITE,
            postgresql_where=_NOTIFICATION_DEVICE_ACTIVE_PG,
        ),
        Index(
            "ix_notification_devices_user_active",
            "user_public_id",
            sqlite_where=_NOTIFICATION_DEVICE_ACTIVE_SQLITE,
            postgresql_where=_NOTIFICATION_DEVICE_ACTIVE_PG,
        ),
    )
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    device_token: Mapped[str | None] = mapped_column(String(200), nullable=True)
    provider: Mapped[str] = mapped_column(String(10), nullable=False, server_default="apns")
    configuration_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    binding_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    installation_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    firebase_installation_id: Mapped[str | None] = mapped_column(String(256), nullable=True)
    android_preview_key_encrypted: Mapped[str | None] = mapped_column(Text, nullable=True)
    package_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    device_id: Mapped[str] = mapped_column(String(64), nullable=False)
    platform: Mapped[str] = mapped_column(String(10), nullable=False, server_default="ios")
    env: Mapped[str | None] = mapped_column(String(10), nullable=True)
    app_version: Mapped[str | None] = mapped_column(String(32), nullable=True)
    previews_mode: Mapped[str] = mapped_column(String(10), nullable=False, server_default="private")
    registered_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    last_seen_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    token_status: Mapped[str] = mapped_column(String(20), nullable=False, server_default="active")


class DeviceAlertPref(TemporalMixin, Base):
    """Temporal (SCD2) per-(device, alert_type, scope) preferences.

    Scope layers (narrowest first, routing precedence):
    wallet (operator NOT NULL + wallet NOT NULL) →
    operator (operator NOT NULL + wallet NULL) →
    device-global (operator NULL + wallet NULL). Three partial unique
    indexes gated on ``known_to = KNOWN_TO_MAX`` encode uniqueness per
    scope depth among ACTIVE rows only (historical closed rows do not
    block re-insertion of a changed preference at the same scope).
    The CHECK constraint ``ck_device_alert_valid_scope`` rejects the
    nonsensical (operator NULL + wallet NOT NULL) combination.
    Preference updates close the active row and insert a new version
    (SCD2) so audit replay can reconstruct historical routing verdicts.
    """

    __tablename__ = "device_alert_prefs"
    __table_args__ = (
        Index(
            "ix_device_alert_prefs_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_device_alert_wallet_scope",
            "device_public_id",
            "alert_type",
            "operator_public_id",
            "wallet_public_id",
            unique=True,
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' AND "
                "operator_public_id IS NOT NULL AND wallet_public_id IS NOT NULL"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31T23:59:59+00:00' AND "
                "operator_public_id IS NOT NULL AND wallet_public_id IS NOT NULL"
            ),
        ),
        Index(
            "uq_device_alert_operator_scope",
            "device_public_id",
            "alert_type",
            "operator_public_id",
            unique=True,
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' AND "
                "operator_public_id IS NOT NULL AND wallet_public_id IS NULL"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31T23:59:59+00:00' AND "
                "operator_public_id IS NOT NULL AND wallet_public_id IS NULL"
            ),
        ),
        Index(
            "uq_device_alert_device_scope",
            "device_public_id",
            "alert_type",
            unique=True,
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' AND "
                "operator_public_id IS NULL AND wallet_public_id IS NULL"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31T23:59:59+00:00' AND "
                "operator_public_id IS NULL AND wallet_public_id IS NULL"
            ),
        ),
        Index(
            "ix_device_alert_prefs_lookup",
            "device_public_id",
            "alert_type",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "NOT (wallet_public_id IS NOT NULL AND operator_public_id IS NULL)",
            name="ck_device_alert_valid_scope",
        ),
    )
    device_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    alert_type: Mapped[str] = mapped_column(String(50), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    wallet_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    min_priority: Mapped[str] = mapped_column(String(10), nullable=False, server_default="medium")
    quiet_hours_start_min: Mapped[int | None] = mapped_column(Integer, nullable=True)
    quiet_hours_end_min: Mapped[int | None] = mapped_column(Integer, nullable=True)
    mute_until: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    timezone: Mapped[str] = mapped_column(String(64), nullable=False, server_default="UTC")


class UserAlertDefault(TemporalMixin, Base):
    """Temporal (SCD2) user-level fallback preference per alert type.

    Last step in the routing precedence chain: when no
    device-scoped (wallet / operator / device-global) row matches
    for a given (device, alert_type) combo, routing falls back to
    the per-user default. Unique among ACTIVE rows per
    (user_public_id, alert_type) — enforced via a partial unique
    index gated on ``known_to = KNOWN_TO_MAX``.
    Updates close the active row and insert a new version.
    """

    __tablename__ = "user_alert_defaults"
    __table_args__ = (
        Index(
            "ix_user_alert_defaults_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_user_alert_default_active",
            "user_public_id",
            "alert_type",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    alert_type: Mapped[str] = mapped_column(String(50), nullable=False)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    min_priority: Mapped[str] = mapped_column(String(10), nullable=False, server_default="medium")


class AlertEvent(TemporalMixin, Base):
    """Temporal (SCD2) authoritative log of alerts generated for a user.

    SCD2 via ``TemporalMixin`` (``timestamp`` + ``known_to``): correction
    semantics allow a rule to update its policy verdict for an already-
    fired alert without rewriting history (rare, but preserves audit
    trail). Primary-path inserts set ``known_to = KNOWN_TO_MAX`` and are
    served to the iOS alert history view via partial active indexes.
    ``dedup_key`` enables the rule engine to suppress repeat fires (e.g.
    same ``client_order_id`` rejected twice within a minute). ``payload``
    carries alert-type-specific context (order_id, position_id,
    instrument symbol, price, etc.) as JSON — keep it small,
    privacy-safe (no PII beyond what the alert body shows).
    """

    __tablename__ = "alert_events"
    __table_args__ = (
        Index(
            "ix_alert_events_public_id_active",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_alert_events_user_type_time",
            "user_public_id",
            "alert_type",
            "timestamp",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_alert_events_dedup",
            "user_public_id",
            "dedup_key",
            "timestamp",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
    )
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    wallet_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    alert_type: Mapped[str] = mapped_column(String(50), nullable=False)
    priority: Mapped[str] = mapped_column(String(10), nullable=False)
    is_safety_critical: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    body: Mapped[str] = mapped_column(String(500), nullable=False)
    payload: Mapped[JsonObject | None] = mapped_column(JSON, nullable=True)
    dedup_key: Mapped[str | None] = mapped_column(String(200), nullable=True)
    thread_key: Mapped[str | None] = mapped_column(String(100), nullable=True)
    source_topic: Mapped[str | None] = mapped_column(String(200), nullable=True)


class AlertDelivery(TemporalMixin, Base):
    """Temporal (SCD2) audit of APNs delivery attempts.

    Per project invariant, even append-only audit tables carry
    ``TemporalMixin`` — status transitions are SCD2 versioned (close
    old row + insert new version with updated ``status`` /
    ``attempt_count`` / ``apns_id`` / etc.) so the full lifecycle
    of every delivery is queryable with ``as_of``. Active-row lookups
    (queue drain, retry) use ``known_to == KNOWN_TO_MAX`` via the
    partial active indexes below. Crash-safety invariant:
    ``attempt_count`` increments BEFORE the APNs HTTP call,
    so on sidecar restart mid-flight a row with ``attempt_count=N``
    and ``status='queued'`` is retriable at most once redundantly
    (bounded ≤1 duplicate send per crash). Scope columns
    (``user_public_id`` / ``operator_public_id`` / ``wallet_public_id``)
    are denormalised from the source ``alert_event`` at queue time so
    scope-based cancel passes do NOT depend on the current active
    SCD2 version of the event.
    """

    __tablename__ = "alert_deliveries"
    __table_args__ = (
        CheckConstraint(
            "provider = 'apns' OR (provider = 'fcm' AND configuration_id IS NOT NULL AND binding_id IS NOT NULL AND expires_at IS NOT NULL)",
            name="ck_alert_delivery_provider_identity",
        ),
        Index(
            "ix_alert_deliveries_public_id",
            "public_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_alert_deliveries_alert_event_public_id",
            "alert_event_public_id",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_alert_deliveries_device_public_id",
            "device_public_id",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "ix_alert_deliveries_status_queued",
            "created_at",
            sqlite_where=text("known_to = '9999-12-31 23:59:59.000000' AND status = 'queued'"),
            postgresql_where=text("known_to = '9999-12-31T23:59:59+00:00' AND status = 'queued'"),
        ),
        Index(
            "ix_alert_deliveries_next_attempt",
            "next_attempt_at",
            sqlite_where=text("known_to = '9999-12-31 23:59:59.000000' AND status = 'queued'"),
            postgresql_where=text("known_to = '9999-12-31T23:59:59+00:00' AND status = 'queued'"),
        ),
        Index(
            "ix_alert_deliveries_scope_status",
            "user_public_id",
            "operator_public_id",
            "wallet_public_id",
            "status",
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        CheckConstraint(
            "status IN ('queued', 'sent', 'failed', 'unregistered', 'cancelled_scope')",
            name="ck_alert_delivery_status",
        ),
    )
    alert_event_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    device_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    wallet_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    last_attempt_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    next_attempt_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    provider: Mapped[str] = mapped_column(String(10), nullable=False, server_default="apns")
    configuration_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    binding_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    expires_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    provider_receipt: Mapped[str | None] = mapped_column(String(512), nullable=True)
    apns_id: Mapped[str | None] = mapped_column(String(64), nullable=True)
    error_reason: Mapped[str | None] = mapped_column(String(200), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class AiAgentUsageReport(Base):
    """An append-only subscription and runtime reading from an authenticated agent.

    The agent ID is a logical user identifier rather than the review-only
    operational delegate ID. A client-generated report ID makes ingestion
    idempotent for that agent. An answer ID is set only after the application
    has verified the link to a review or a research round.
    """

    __tablename__ = "ai_agent_usage_reports"
    __table_args__ = (
        UniqueConstraint(
            "agent_public_id", "report_public_id", name="uq_ai_agent_usage_reports_agent_report"
        ),
        CheckConstraint("role IN ('review', 'research')", name="ck_ai_agent_usage_reports_role"),
        Index("ix_ai_agent_usage_reports_observed", "observed_at", "id"),
        Index("ix_ai_agent_usage_reports_answer", "role", "answer_public_id", "id"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    agent_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    report_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    role: Mapped[Literal["review", "research"]] = mapped_column(String(8), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    answer_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    report: Mapped[JsonObject] = mapped_column(JSON(), nullable=False)


class AiDelegate(Base):
    """Runtime state for AI review principals.

    Logical 1-to-1 with ``users`` rows whose role is AI_REVIEWER or
    AI_DELEGATE.
    Created by ``UserService.create_ai_delegate`` AFTER the user
    row is committed. Stores fields that change frequently (liveness
    timestamp, in-flight review counter) and are NOT bitemporal —
    keeping them off the SCD2 ``users`` table avoids spamming
    history rows for routine WS heartbeats.

    The ``ai_reviews.selected_delegate_public_id`` /
    ``responding_delegate_public_id`` FKs reference
    ``ai_delegates.public_id`` (NOT ``users.public_id``). Service
    layer translates between the two as needed.

    Attributes:
        public_id: UUID7 — used as ``selected_delegate_public_id``
            on :class:`AiReview`.
        user_public_id: Logical FK to ``users.public_id`` for an AI
            review-principal user row.
        last_seen_at: Most recent WS connection / heartbeat /
            authenticate frame. Updated by
            ``WebSocketAuthManager``. Used by the Layer 2 scanner +
            admission control.
        active_reviews_count: In-flight review counter — incremented
            exactly once per review at creation, decremented exactly
            once at terminal transition via
            ``ai_reviews.counter_decremented_at`` writable-CTE
            primitive.
        created_at: Row creation timestamp.
        updated_at: Last mutation timestamp.
    """

    __tablename__ = "ai_delegates"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_ai_delegates_public_id"),
        UniqueConstraint("user_public_id", name="uq_ai_delegates_user_public_id"),
        CheckConstraint(
            "active_reviews_count >= 0",
            name="ck_ai_delegates_active_reviews_nonneg",
        ),
        Index("ix_ai_delegates_last_seen_at", "last_seen_at"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    last_seen_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    active_reviews_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class AiReview(Base):
    """A CONSULT review request issued by a strategy to an AI delegate.

    Mutable status row (no SCD2 for ``ai_reviews``); audit trail
    via append-only :class:`AiReviewEvent` rows. Status transitions
    via atomic UPDATE (writable-CTE counter primitive).

    Lifecycle: created with ``status=pending`` -> optional
    ``fanout_dispatched`` -> terminal ``resolved_approved`` /
    ``resolved_rejected`` / ``timeout`` / ``superseded``. All
    terminal states are FINAL.

    The state machine + bus pub/sub + WS fanout + reaper + offline
    scanner + admission control are owned by ``AiReviewService``.

    Attributes:
        public_id: UUID7 review correlation ID — used as
            ``review_id`` in MCP ``submit_ai_review_decision``.
        user_public_id: Owner of the strategy. DISTINCT from
            delegate users.
        operator_public_id: Operator scope.
        wallet_public_id: Wallet for caps + scope grants.
        instrument_public_id: Instrument for scope grants
            (grants are wallet+instrument).
        strategy_public_id: Origin strategy.
        selected_delegate_public_id: AI delegate originally chosen
            at creation. IMMUTABLE.
        responding_delegate_public_id: Delegate that submitted the
            resolving decision. NULL until terminal.
        resolution_mode: How resolution happened (see
            :class:`AiReviewResolutionModeEnum`).
        status: Current state (see
            :class:`AiReviewStatusEnum`).
        signal_envelope: Full signal payload (JSON). Persisted for
            restart-time reconstruction of pending review lists.
        signal_snapshot_hash: SHA-256 hex of canonical-encoded
            signal_envelope. Audit/forensics — NOT used for replay
            protection.
        instrument_metadata: JSON — spread, recent volume, last
            price — context for AI decision.
        deadline: Wall-clock deadline (TZ-aware UTC). Reaper
            transitions to ``timeout`` when ``deadline < NOW()``
            on rows still in ``pending``/``fanout_dispatched``.
        fanout_after: When fanout fires if selected delegate stays
            offline. Default = ``created_at + 30s``.
        decision: ``approve`` / ``reject`` / NULL. Set at terminal.
        rationale: Free text. Bounded 4096 chars at insert.
        dispatch_version: Monotonically incremented on every
            fanout-related UPDATE. Bridge dedupes by
            ``(public_id, dispatch_version)``. Initial value 0.
        counter_decremented_at: Set NON-NULL when
            ``ai_delegates.active_reviews_count`` has been
            decremented for this review. Idempotency primitive:
            writable-CTE `WHERE counter_decremented_at IS NULL`
            ensures exactly-once decrement under concurrent
            reaper/decision/supersede races.
        created_at: Row creation timestamp.
        updated_at: Last status mutation timestamp.
        resolved_at: Wall-clock when review reached terminal
            state. NULL while ``pending``/``fanout_dispatched``.
        session_id: Strategy's bus session UUID at creation —
            strategy passes via ``StrategyContext.create_ai_review``.
        sequence_id: Strategy's monotonic sequence at creation.
    """

    __tablename__ = "ai_reviews"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_ai_reviews_public_id"),
        Index("ix_ai_reviews_public_id_lookup", "public_id"),
        Index(
            "ix_ai_reviews_pending_per_delegate",
            "selected_delegate_public_id",
            "status",
        ),
        Index("ix_ai_reviews_deadline_pending", "deadline", "status"),
        Index(
            "ix_ai_reviews_strategy_pending",
            "strategy_public_id",
            "status",
        ),
        Index("ix_ai_reviews_user_public_id", "user_public_id"),
        Index("ix_ai_reviews_operator_public_id", "operator_public_id"),
        Index("ix_ai_reviews_wallet_public_id", "wallet_public_id"),
        Index("ix_ai_reviews_instrument_public_id", "instrument_public_id"),
        CheckConstraint(
            "(status IN ('pending', 'fanout_dispatched') AND decision IS NULL "
            " AND responding_delegate_public_id IS NULL AND resolution_mode IS NULL "
            " AND resolved_at IS NULL)"
            " OR "
            "(status IN ('resolved_approved', 'resolved_rejected') AND decision IS NOT NULL "
            " AND responding_delegate_public_id IS NOT NULL AND resolution_mode IS NOT NULL "
            " AND resolved_at IS NOT NULL)"
            " OR "
            "(status = 'timeout' AND decision IS NULL "
            " AND resolution_mode = 'timeout_no_response' AND resolved_at IS NOT NULL)"
            " OR "
            "(status = 'superseded' AND decision IS NULL "
            " AND resolution_mode = 'superseded_by_strategy' AND resolved_at IS NOT NULL)",
            name="ck_ai_reviews_status_consistency",
        ),
        CheckConstraint("deadline > created_at", name="ck_ai_reviews_deadline_future"),
        CheckConstraint("dispatch_version >= 0", name="ck_ai_reviews_dispatch_version_nonneg"),
        CheckConstraint(
            "status IN ('pending', 'fanout_dispatched', 'resolved_approved', "
            "'resolved_rejected', 'timeout', 'superseded')",
            name="ck_ai_reviews_status_enum",
        ),
        CheckConstraint(
            "decision IS NULL OR decision IN ('approve', 'reject')",
            name="ck_ai_reviews_decision_enum",
        ),
        CheckConstraint(
            "resolution_mode IS NULL OR resolution_mode IN ("
            "'pick_one_primary', 'secondary_after_fanout', 'fanout_first_responder', "
            "'timeout_no_response', 'superseded_by_strategy')",
            name="ck_ai_reviews_resolution_mode_enum",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    session_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    sequence_id: Mapped[int] = mapped_column(Integer, nullable=False)
    user_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    strategy_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    selected_delegate_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    responding_delegate_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    resolution_mode: Mapped[str | None] = mapped_column(String(32), nullable=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False, server_default="pending")
    signal_envelope: Mapped[JsonObject] = mapped_column(JSON(), nullable=False)
    signal_snapshot_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    instrument_metadata: Mapped[JsonObject] = mapped_column(JSON(), nullable=False)
    deadline: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    fanout_after: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    decision: Mapped[str | None] = mapped_column(String(8), nullable=True)
    rationale: Mapped[str | None] = mapped_column(String(4096), nullable=True)
    dispatch_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    counter_decremented_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    resolved_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class AiReviewEvent(Base):
    """Append-only audit log for every :class:`AiReview` transition.

    Replaces SCD2 history that ``TemporalMixin`` would have
    provided. Each transition (created,
    fanout_dispatched, decision_recorded, timeout_marked,
    superseded, counter_decremented, counter_adjusted) appends ONE
    row. Rows are immutable — no UPDATE allowed.

    Read patterns:
    - Audit trail for review X: ``SELECT * FROM ai_review_events
      WHERE review_public_id = :pid ORDER BY occurred_at``.
    - Operator dashboard: ``SELECT event_type, COUNT(*) FROM
      ai_review_events WHERE occurred_at > :since GROUP BY``.

    Attributes:
        public_id: UUID7 event ID.
        review_public_id: Logical FK to :class:`AiReview` `.public_id`.
        event_type: Transition name (see
            :class:`AiReviewEventTypeEnum`).
        actor_delegate_public_id: Which delegate triggered the
            event. NULL for reaper / strategy-supersede events
            (``event_type`` fully discriminates).
        previous_status: ``ai_reviews.status`` before this event.
            NULL acceptable for reaper-driven transitions.
        new_status: ``ai_reviews.status`` after this event.
        payload: Event-specific JSON data.
        occurred_at: Wall-clock when event was appended.
    """

    __tablename__ = "ai_review_events"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_ai_review_events_public_id"),
        Index("ix_ai_review_events_review_chrono", "review_public_id", "occurred_at"),
        Index("ix_ai_review_events_type_chrono", "event_type", "occurred_at"),
        CheckConstraint(
            "event_type IN ('created', 'fanout_dispatched', 'decision_recorded', "
            "'timeout_marked', 'superseded', 'counter_decremented', 'counter_adjusted')",
            name="ck_ai_review_events_type_enum",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    review_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    event_type: Mapped[str] = mapped_column(String(32), nullable=False)
    actor_delegate_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    previous_status: Mapped[str | None] = mapped_column(String(24), nullable=True)
    new_status: Mapped[str] = mapped_column(String(24), nullable=False)
    payload: Mapped[JsonObject] = mapped_column(JSON(), nullable=False, server_default="{}")
    occurred_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class AiResearchRound(Base):
    """Current lifecycle state for one AI-research wake.

    Research rounds are operational state rows rather than bitemporal domain
    snapshots. A round moves once from ``pending`` to a terminal status, while
    every durable research artifact is retained separately in
    :class:`MarketView`. A partial unique index enforces the global latest-wins
    rule by permitting at most one pending round.
    """

    __tablename__ = "ai_research_rounds"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_ai_research_rounds_public_id"),
        Index(
            "uq_ai_research_rounds_one_pending",
            "status",
            unique=True,
            sqlite_where=text("status = 'pending'"),
            postgresql_where=text("status = 'pending'"),
        ),
        Index("ix_ai_research_rounds_created_at", "created_at"),
        CheckConstraint(
            "status IN ('pending', 'completed', 'superseded', 'expired')",
            name="ck_ai_research_rounds_status_enum",
        ),
        CheckConstraint(
            "(status = 'pending' AND resolved_at IS NULL) OR "
            "(status IN ('completed', 'superseded', 'expired') AND resolved_at IS NOT NULL)",
            name="ck_ai_research_rounds_status_consistency",
        ),
        CheckConstraint(
            "length(trim(trigger)) > 0",
            name="ck_ai_research_rounds_trigger_nonempty",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    trigger: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, server_default="pending")
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    resolved_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)


class MarketView(Base):
    """Immutable structured research artifact with two replay clocks.

    ``as_of`` is supplied by the author and ``submitted_at`` is assigned by
    the server. Replay eligibility must compare both with the replay instant,
    preventing a backdated artifact submitted later from leaking into an
    earlier decision. The row is insert-only and deliberately does not use
    SCD2: author time and server knowledge time already express the temporal
    facts, while ``known_to`` successors would incorrectly imply that an
    immutable submission may be revised in place.
    """

    __tablename__ = "market_views"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_market_views_public_id"),
        UniqueConstraint(
            "research_round_public_id",
            name="uq_market_views_research_round_public_id",
        ),
        Index(
            "ix_market_views_replay_eligibility",
            "submitted_at",
            "as_of",
            "valid_until",
        ),
        CheckConstraint(
            "regime IN ('risk_on', 'neutral', 'risk_off', 'event_window')",
            name="ck_market_views_regime_enum",
        ),
        CheckConstraint(
            "bias IN ('longs_ok', 'neutral', 'avoid_new_longs', 'avoid_all')",
            name="ck_market_views_bias_enum",
        ),
        CheckConstraint(
            "confidence >= 0 AND confidence <= 1",
            name="ck_market_views_confidence_range",
        ),
        CheckConstraint(
            "length(trim(trigger)) > 0",
            name="ck_market_views_trigger_nonempty",
        ),
        CheckConstraint(
            "length(trim(status)) > 0",
            name="ck_market_views_status_nonempty",
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    research_round_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    trigger: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    as_of: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    submitted_at: Mapped[datetime] = mapped_column(
        TZDateTime(), nullable=False, server_default=text("CURRENT_TIMESTAMP")
    )
    valid_until: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    regime: Mapped[str] = mapped_column(String(16), nullable=False)
    bias: Mapped[str] = mapped_column(String(20), nullable=False)
    confidence: Mapped[float] = mapped_column(Float, nullable=False)
    horizon_hours: Mapped[int] = mapped_column(Integer, nullable=False)
    key_risks: Mapped[list[str]] = mapped_column(JSON(), nullable=False)
    next_events: Mapped[list[JsonObject]] = mapped_column(JSON(), nullable=False)
    rationale: Mapped[str] = mapped_column(Text, nullable=False)


@event.listens_for(MarketView.__table__, "after_create")
def _install_market_view_immutability_triggers(
    target: object, connection: Connection, **kw: object
) -> None:
    """Install physical insert-only guards whenever ``market_views`` is created."""
    install_ai_research_immutability_triggers(connection, only="market_views")


class MarketViewSource(Base):
    """Immutable source citation belonging to one :class:`MarketView`.

    Each citation receives a server-generated public identifier for future
    ID-only references. Sources share their parent view's immutable lifetime,
    so SCD2 correction rows would add no valid state transition. ``ordinal``
    preserves the author's submitted ordering deterministically.
    """

    __tablename__ = "market_view_sources"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_market_view_sources_public_id"),
        UniqueConstraint(
            "market_view_public_id",
            "ordinal",
            name="uq_market_view_sources_view_ordinal",
        ),
        CheckConstraint("ordinal >= 0", name="ck_market_view_sources_ordinal_nonnegative"),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False, default=_public_id)
    market_view_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    retrieved_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


@event.listens_for(MarketViewSource.__table__, "after_create")
def _install_market_view_source_immutability_triggers(
    target: object, connection: Connection, **kw: object
) -> None:
    """Install physical insert-only guards whenever source rows are created."""
    install_ai_research_immutability_triggers(connection, only="market_view_sources")


class InstrumentFeedHealth(Base):
    """Current-state per-symbol subscription / feed-health snapshot.

    Persists the in-memory
    :class:`snapper.infrastructure.exchanges._subscription_health.SubscriptionHealthTracker`
    state so operators can answer, AFTER the fact, which symbols are
    dark, when each last received data, and why. The tracker lives in
    each publisher subprocess and is lost on restart; a periodic flush
    in :class:`snapper.messaging.publishers.base.MarketDataPublisherService`
    writes the current snapshot here.

    This is a CURRENT-STATE table (last-write-wins per key), NOT
    bitemporal / SCD2: the periodic flush upserts on the natural key
    ``(coordinator, exchange, channel, symbol)`` so each row reflects
    only the latest observed state, with no version history.

    PK ``id`` is ``BigInteger`` on PostgreSQL because every upserted row draws
    a sequence value even when it only updates; a 32-bit sequence ran out on
    production within months (#585).

    All monotonic-clock fields on the tracker
    (``requested_at`` / ``confirmed_at`` / ``last_seen_data_at``) are
    converted to wall-clock UTC by the publisher BEFORE upsert, so the
    timestamps stored here are real instants comparable across rows and
    restarts.

    Attributes:
        coordinator: ``coord-<id>`` slug of the coordinator instance
            that owns the publisher subprocess (the natural key's tenant
            dimension so two coordinators tracking the same symbol do
            not collide).
        exchange: Exchange identifier the publisher feeds (lowercase).
        channel: Tracker channel key, including parameters where needed
            (e.g. ``ohlc:1m``).
        symbol: Wire-format symbol or product id tracked.
        status: Subscription lifecycle state
            (``pending`` / ``confirmed`` / ``failed``).
        requested_at: Wall-clock when the current subscribe attempt was
            issued.
        confirmed_at: Wall-clock when ACK or data confirmed the
            subscription; NULL until confirmed.
        last_seen_data_at: Wall-clock when market data last arrived;
            NULL until the first datum.
        last_error: Last failure reason reported by the exchange or
            retry loop; NULL when healthy.
        retry_count: Retry attempts already consumed for this entry.
        snapshot_at: Wall-clock when this snapshot row was flushed.
    """

    __tablename__ = "instrument_feed_health"
    __table_args__ = (
        UniqueConstraint(
            "coordinator",
            "exchange",
            "channel",
            "symbol",
            name="uq_instrument_feed_health_key",
        ),
        CheckConstraint(
            "status IN ('pending', 'confirmed', 'failed')",
            name="ck_instrument_feed_health_status",
        ),
        CheckConstraint(
            "retry_count >= 0",
            name="ck_instrument_feed_health_retry_count_nonneg",
        ),
        CheckConstraint(_CK_EXCHANGE_LOWER, name="ck_instrument_feed_health_exchange_lower"),
        Index("ix_instrument_feed_health_exchange", "exchange"),
    )

    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    coordinator: Mapped[str] = mapped_column(String(32), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    channel: Mapped[str] = mapped_column(String(64), nullable=False)
    symbol: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    requested_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    confirmed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    last_seen_data_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    retry_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    snapshot_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


class AndroidPushConfigurationState(TemporalMixin, Base):
    """SCD2 active configuration head and irreversible retired UUID tombstones."""

    __tablename__ = "android_push_configurations"
    __table_args__ = (
        CheckConstraint(
            "(state = 'disabled' AND configuration_id IS NULL) OR (state IN ('active', 'retired') AND configuration_id IS NOT NULL)",
            name="ck_android_push_configuration_identity",
        ),
        CheckConstraint(
            "state IN ('active', 'retired', 'disabled')", name="ck_android_push_configuration_state"
        ),
        Index(
            "uq_android_push_configuration_current",
            "configuration_id",
            unique=True,
            sqlite_where=_KNOWN_TO_ACTIVE_SQLITE,
            postgresql_where=_KNOWN_TO_ACTIVE_PG,
        ),
        Index(
            "uq_android_push_configuration_active",
            "slot",
            unique=True,
            sqlite_where=text(
                "known_to = '9999-12-31 23:59:59.000000' AND state IN ('active', 'disabled')"
            ),
            postgresql_where=text(
                "known_to = '9999-12-31 23:59:59+00' AND state IN ('active', 'disabled')"
            ),
        ),
    )
    slot: Mapped[str] = mapped_column(String(16), nullable=False, server_default="android")
    configuration_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    public_options_json: Mapped[str] = mapped_column(Text, nullable=False)
    state: Mapped[str] = mapped_column(String(16), nullable=False)


class ExecutionUnitSnapshot(TemporalMixin, Base):
    """Immutable unit evidence bound to one proven submission or physical execution.

    The typed canonical payload owns economic dimensions. Indexed copies bind
    account, exact catalog observation and semantic target. Neither target
    uniqueness nor public identity depends on the digest or an active-row filter.
    No producer may SCD2-close a snapshot or backfill historical interpretations.
    """

    __tablename__ = "execution_unit_snapshots"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_unit_snapshot_public_id"),
        Index(
            "uq_unit_snapshot_command",
            "command_public_id",
            unique=True,
            sqlite_where=text("command_public_id IS NOT NULL"),
            postgresql_where=text("command_public_id IS NOT NULL"),
        ),
        Index(
            "uq_unit_snapshot_execution",
            "execution_public_id",
            unique=True,
            sqlite_where=text("execution_public_id IS NOT NULL"),
            postgresql_where=text("execution_public_id IS NOT NULL"),
        ),
        Index(
            "ix_unit_snapshot_scope", "wallet_public_id", "exchange", "mode", "instrument_public_id"
        ),
        CheckConstraint("phase IN ('submission', 'fill')", name="ck_unit_snapshot_phase"),
        CheckConstraint("mode IN ('live', 'paper')", name="ck_unit_snapshot_mode"),
        CheckConstraint(
            "exchange = LOWER(exchange) AND length(trim(exchange)) > 0",
            name="ck_unit_snapshot_exchange",
        ),
        CheckConstraint(
            "(phase = 'submission' AND command_public_id IS NOT NULL AND execution_public_id IS NULL) "
            "OR (phase = 'fill' AND command_public_id IS NULL AND execution_public_id IS NOT NULL)",
            name="ck_unit_snapshot_target",
        ),
        CheckConstraint("length(content_digest) = 64", name="ck_unit_snapshot_digest"),
        CheckConstraint("length(canonical_payload) > 0", name="ck_unit_snapshot_payload"),
        CheckConstraint(
            "known_to = '9999-12-31 23:59:59.000000'",
            name="ck_unit_snapshot_known_to_max",
        ).ddl_if(dialect="sqlite"),
        CheckConstraint(
            "known_to = TIMESTAMPTZ '9999-12-31 23:59:59+00:00'",
            name="ck_unit_snapshot_known_to_max",
        ).ddl_if(dialect="postgresql"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True
    )
    phase: Mapped[str] = mapped_column(String(16))
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    command_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    execution_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    spec_public_id: Mapped[str] = mapped_column(UUIDColumn())
    spec_timestamp: Mapped[datetime] = mapped_column(TZDateTime())
    spec_source: Mapped[str] = mapped_column(String(64))
    spec_version: Mapped[str] = mapped_column(String(96))
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


@event.listens_for(ExecutionUnitSnapshot.__table__, "after_create")
def _install_execution_unit_snapshot_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Give create_all stores the same physical snapshot guards as migration 0056."""
    install_execution_unit_snapshot_triggers(connection)


class ExecutionRouteAuthority(TemporalMixin, Base):
    """Immutable actual account route and bounded observed balance evidence.

    Shared cash identity excludes instruments and credential versions. Each
    credential rotation or new balance observation produces a separate authority
    in that same account namespace; it never creates another spendable balance.
    """

    __tablename__ = "execution_route_authorities"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_execution_route_authority_public_id"),
        UniqueConstraint("content_digest", name="uq_execution_route_authority_content"),
        Index("ix_execution_route_authority_scope", "account_scope_digest", "observed_at"),
        Index("ix_execution_route_authority_wallet", "wallet_public_id", "exchange", "mode"),
        CheckConstraint(
            "exchange = LOWER(exchange) AND length(trim(exchange)) > 0",
            name="ck_execution_route_authority_exchange",
        ),
        CheckConstraint("mode IN ('live', 'paper')", name="ck_execution_route_authority_mode"),
        CheckConstraint(
            "environment IN ('production', 'demo', 'paper')",
            name="ck_execution_route_authority_environment",
        ),
        CheckConstraint(
            "(exchange = 'paper' AND mode = 'paper' AND environment = 'paper') OR (exchange != 'paper' AND mode = 'live' AND environment IN ('production', 'demo'))",
            name="ck_execution_route_authority_scope",
        ),
        CheckConstraint(
            "length(trim(margin_account)) > 0", name="ck_execution_route_authority_margin_account"
        ),
        CheckConstraint(
            "(credential_public_id IS NULL AND credential_timestamp IS NULL) OR (credential_public_id IS NOT NULL AND credential_timestamp IS NOT NULL)",
            name="ck_execution_route_authority_credential_pair",
        ),
        CheckConstraint(
            "environment = 'paper' OR credential_public_id IS NOT NULL",
            name="ck_execution_route_authority_credential_required",
        ),
        CheckConstraint(
            "length(account_scope_digest) = 64 AND length(route_revision) = 64 AND length(content_digest) = 64",
            name="ck_execution_route_authority_digests",
        ),
        CheckConstraint(
            "length(canonical_payload) > 0", name="ck_execution_route_authority_payload"
        ),
        CheckConstraint("observed_at < valid_until", name="ck_execution_route_authority_validity"),
        CheckConstraint(
            "known_to = '9999-12-31 23:59:59.000000'",
            name="ck_execution_route_authority_known_to_max",
        ).ddl_if(dialect="sqlite"),
        CheckConstraint(
            "known_to = TIMESTAMPTZ '9999-12-31 23:59:59+00:00'",
            name="ck_execution_route_authority_known_to_max",
        ).ddl_if(dialect="postgresql"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str] = mapped_column(String(128))
    account_scope_digest: Mapped[str] = mapped_column(String(64))
    credential_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    credential_timestamp: Mapped[datetime | None] = mapped_column(TZDateTime())
    venue_account_id: Mapped[str | None] = mapped_column(String(256))
    account_observation_public_id: Mapped[str] = mapped_column(UUIDColumn())
    account_observation_timestamp: Mapped[datetime] = mapped_column(TZDateTime())
    observed_at: Mapped[datetime] = mapped_column(TZDateTime())
    valid_until: Mapped[datetime] = mapped_column(TZDateTime())
    route_revision: Mapped[str] = mapped_column(String(64))
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


class SubmissionUnitAdmission(TemporalMixin, Base):
    """One immutable v2 attempt linking original units to the current account and catalog."""

    __tablename__ = "submission_unit_admissions"
    __table_args__ = (
        UniqueConstraint("public_id", name="uq_submission_unit_admission_public_id"),
        UniqueConstraint("attempt_public_id", name="uq_submission_unit_admission_attempt"),
        Index("ix_submission_unit_admission_command", "command_public_id", "interpreted_at"),
        Index("ix_submission_unit_admission_account", "account_scope_digest", "interpreted_at"),
        Index(
            "ix_submission_unit_admission_source", "source_exchange", "source_instrument_public_id"
        ),
        CheckConstraint(
            "exchange = LOWER(exchange) AND length(trim(exchange)) > 0",
            name="ck_submission_unit_admission_exchange",
        ),
        CheckConstraint(
            "source_exchange = LOWER(source_exchange) AND length(trim(source_exchange)) > 0",
            name="ck_submission_unit_admission_source_exchange",
        ),
        CheckConstraint("mode IN ('live', 'paper')", name="ck_submission_unit_admission_mode"),
        CheckConstraint(
            "length(account_scope_digest) = 64 AND length(authority_content_digest) = 64 AND length(command_snapshot_content_digest) = 64 AND length(economic_context_digest) = 64 AND length(request_digest) = 64 AND length(content_digest) = 64",
            name="ck_submission_unit_admission_digests",
        ),
        CheckConstraint(
            "length(canonical_payload) > 0", name="ck_submission_unit_admission_payload"
        ),
        CheckConstraint(
            "known_to = '9999-12-31 23:59:59.000000'",
            name="ck_submission_unit_admission_known_to_max",
        ).ddl_if(dialect="sqlite"),
        CheckConstraint(
            "known_to = TIMESTAMPTZ '9999-12-31 23:59:59+00:00'",
            name="ck_submission_unit_admission_known_to_max",
        ).ddl_if(dialect="postgresql"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"), primary_key=True, autoincrement=True
    )
    attempt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    command_public_id: Mapped[str] = mapped_column(UUIDColumn())
    client_order_id: Mapped[str] = mapped_column(String(128))
    authority_public_id: Mapped[str] = mapped_column(UUIDColumn())
    authority_content_digest: Mapped[str] = mapped_column(String(64))
    account_scope_digest: Mapped[str] = mapped_column(String(64))
    command_snapshot_public_id: Mapped[str] = mapped_column(UUIDColumn())
    command_snapshot_content_digest: Mapped[str] = mapped_column(String(64))
    source_exchange: Mapped[str] = mapped_column(String(32))
    source_instrument_public_id: Mapped[str] = mapped_column(UUIDColumn())
    current_spec_public_id: Mapped[str] = mapped_column(UUIDColumn())
    current_spec_timestamp: Mapped[datetime] = mapped_column(TZDateTime())
    source_spec_public_id: Mapped[str] = mapped_column(UUIDColumn())
    source_spec_timestamp: Mapped[datetime] = mapped_column(TZDateTime())
    economic_context_digest: Mapped[str] = mapped_column(String(64))
    request_digest: Mapped[str] = mapped_column(String(64))
    interpreted_at: Mapped[datetime] = mapped_column(TZDateTime())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


@event.listens_for(ExecutionRouteAuthority.__table__, "after_create")
def _install_execution_route_authority_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Give create-all route authorities the same physical guards as migration0057."""
    install_execution_admission_table_triggers(connection, "execution_route_authorities")


@event.listens_for(SubmissionUnitAdmission.__table__, "after_create")
def _install_submission_unit_admission_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Give create-all admission witnesses the same physical guards as migration0057."""
    install_execution_admission_table_triggers(connection, "submission_unit_admissions")


class AccountingRawReceipt(TemporalMixin, Base):
    """An immutable uninterpreted observation, not a deduplicated venue execution fact."""

    __tablename__ = "accounting_raw_receipts"
    __table_args__ = (
        *accounting_evidence_constraints("acct_raw"),
        CheckConstraint("length(scope_digest) = 64", name="ck_acct_raw_scope_digest"),
        Index("ix_acct_raw_scope", "scope_digest", "id"),
        Index("ix_acct_raw_claimed", "claimed_public_id"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    claimed_public_id: Mapped[str] = mapped_column(UUIDColumn())
    scope_digest: Mapped[str] = mapped_column(String(64))
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    route_authority_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    kind: Mapped[str] = mapped_column(String(32))
    observed_at: Mapped[datetime] = mapped_column(TZDateTime())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


class AccountingScopeHold(TemporalMixin, Base):
    """An append-only account-family refusal independent of checkpoints and engine halts."""

    __tablename__ = "accounting_scope_holds"
    __table_args__ = (
        *accounting_evidence_constraints("acct_hold", has_payload=False),
        UniqueConstraint("raw_receipt_public_id", "reason", name="uq_acct_hold_receipt_reason"),
        CheckConstraint("length(scope_digest) = 64", name="ck_acct_hold_scope_digest"),
        Index("ix_acct_hold_scope", "scope_digest", "margin_account", "id"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    scope_digest: Mapped[str] = mapped_column(String(64))
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    raw_receipt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    reason: Mapped[str] = mapped_column(String(64))


class AccountingHoldResolution(TemporalMixin, Base):
    """A separately proven release; raw evidence and the original hold remain immutable."""

    __tablename__ = "accounting_hold_resolutions"
    __table_args__ = (
        *accounting_evidence_constraints("acct_resolution"),
        UniqueConstraint("hold_public_id", name="uq_acct_resolution_hold"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    hold_public_id: Mapped[str] = mapped_column(UUIDColumn())
    accounting_event_public_id: Mapped[str] = mapped_column(UUIDColumn())
    route_authority_public_id: Mapped[str] = mapped_column(UUIDColumn())
    resolution_kind: Mapped[str] = mapped_column(String(32))
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


class ContractAccountingAnchor(TemporalMixin, Base):
    """An actual account-currency seed with explicit native balance/position source evidence."""

    __tablename__ = "contract_accounting_anchors"
    __table_args__ = (
        *accounting_evidence_constraints("contract_anchor"),
        UniqueConstraint(
            "source_receipt_public_id", "account_scope_digest", name="uq_contract_anchor_source"
        ),
        CheckConstraint("length(account_scope_digest) = 64", name="ck_contract_anchor_scope"),
        CheckConstraint(
            "anchor_kind IN ('native_cash_old_balance', 'venue_account_snapshot', 'position_source_seed')",
            name="ck_contract_anchor_kind",
        ),
        CheckConstraint(
            "(source_execution_prefix_status = 'unavailable' AND source_execution_scope_sequence IS NULL) OR (source_execution_prefix_status = 'sealed' AND source_execution_scope_sequence IS NOT NULL AND source_execution_scope_sequence >= 0)",
            name="ck_contract_anchor_prefix",
        ),
        Index("ix_contract_anchor_scope", "account_scope_digest", "id"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    account_scope_digest: Mapped[str] = mapped_column(String(64))
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str] = mapped_column(String(128))
    route_authority_public_id: Mapped[str] = mapped_column(UUIDColumn())
    source_receipt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    anchor_kind: Mapped[str] = mapped_column(String(32))
    source_execution_prefix_status: Mapped[str] = mapped_column(String(16))
    source_execution_scope_sequence: Mapped[int | None] = mapped_column(BigInteger())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


class ContractAccountingEvent(TemporalMixin, Base):
    """An immutable position or native-cash event committed with exact source deduplication."""

    __tablename__ = "contract_accounting_events"
    __table_args__ = (
        *accounting_evidence_constraints("contract_event"),
        UniqueConstraint(
            "account_scope_digest", "ledger_sequence", name="uq_contract_event_sequence"
        ),
        UniqueConstraint(
            "account_scope_digest", "kind", "source_identity", name="uq_contract_event_source"
        ),
        Index(
            "uq_contract_event_execution",
            "execution_public_id",
            unique=True,
            sqlite_where=text("execution_public_id IS NOT NULL"),
            postgresql_where=text("execution_public_id IS NOT NULL"),
        ),
        CheckConstraint("ledger_sequence > 0", name="ck_contract_event_sequence"),
        CheckConstraint("length(account_scope_digest) = 64", name="ck_contract_event_scope"),
        Index("ix_contract_event_scope", "account_scope_digest", "ledger_sequence"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    account_scope_digest: Mapped[str] = mapped_column(String(64))
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str] = mapped_column(String(128))
    route_authority_public_id: Mapped[str] = mapped_column(UUIDColumn())
    anchor_public_id: Mapped[str] = mapped_column(UUIDColumn())
    raw_receipt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    ledger_sequence: Mapped[int] = mapped_column(BigInteger())
    kind: Mapped[str] = mapped_column(String(32))
    source_identity: Mapped[str] = mapped_column(String(256))
    instrument_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    execution_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    unit_snapshot_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


_JOURNAL_AMOUNT_LIMIT = 64
CK_ONESHOT_ROUNDTRIP_PHASE = "phase IN ('buy_sent', 'buy_filled', 'sell_sent', 'done')"
CK_ONESHOT_ROUNDTRIP_OUTCOME = (
    "(phase = 'done' AND outcome IS NOT NULL AND outcome IN ('success', 'incident')) OR "
    "(phase != 'done' AND outcome IS NULL)"
)
CK_ONESHOT_ROUNDTRIP_SELL_SIGNAL = "(phase != 'sell_sent' OR sell_signal_public_id IS NOT NULL)"
CK_ONESHOT_ROUNDTRIP_EXIT_DEADLINE = (
    "(phase NOT IN ('buy_filled', 'sell_sent') OR exit_deadline IS NOT NULL)"
)
CK_ONESHOT_ROUNDTRIP_BUY_PROOF = (
    "(phase NOT IN ('buy_filled', 'sell_sent') AND "
    "NOT (phase = 'done' AND outcome = 'success')) OR ("
    "buy_command_public_id IS NOT NULL AND "
    "buy_execution_public_id IS NOT NULL AND length(buy_execution_public_id) > 0 AND "
    "buy_checkpoint_watermark IS NOT NULL AND "
    "proven_long_text IS NOT NULL AND length(proven_long_text) > 0 AND "
    "exit_deadline IS NOT NULL)"
)
CK_ONESHOT_ROUNDTRIP_SELL_COMMAND = (
    "sell_command_public_id IS NULL OR "
    "(sell_signal_public_id IS NOT NULL AND exit_deadline IS NOT NULL)"
)
CK_ONESHOT_ROUNDTRIP_SUCCESS_COMMANDS = (
    "outcome IS NULL OR outcome != 'success' OR "
    "(buy_command_public_id IS NOT NULL AND sell_command_public_id IS NOT NULL)"
)
CK_ONESHOT_ROUNDTRIP_AMOUNTS = "length(quantity_text) > 0 AND length(max_order_base_qty_text) > 0"


def journal_amount_text(value: Decimal) -> str:
    """Return canonical text that fits the one-shot amount columns.

    Args:
        value: Finite decimal to store.

    Returns:
        Fixed-point text of at most 64 characters.

    Raises:
        ValueError: The value is not a finite decimal, or its text exceeds the column.
    """
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("journal amount must be a finite decimal")
    text = format(value, "f")
    if len(text) > _JOURNAL_AMOUNT_LIMIT:
        raise ValueError("journal amount does not fit the column")
    return text


def oneshot_journal_amounts(quantity: Decimal, cap: Decimal) -> tuple[str, str]:
    """Return canonical quantity and cap text for one journal row.

    Args:
        quantity: Base quantity for the single buy.
        cap: Maximum live order quantity pinned with the buy.

    Returns:
        The quantity text and the cap text.

    Raises:
        ValueError: Either amount is not a finite decimal in range, or its text
            exceeds the column.
    """
    quantity_text = journal_amount_text(quantity)
    cap_text = journal_amount_text(cap)
    parsed_quantity = Decimal(quantity_text)
    if parsed_quantity <= 0 or parsed_quantity > 1:
        raise ValueError("quantity must be greater than zero and at most one")
    if Decimal(cap_text) < parsed_quantity:
        raise ValueError("cap must be at least the quantity")
    return quantity_text, cap_text


def read_journal_amount(value: str) -> Decimal:
    """Read one canonical journal amount.

    Args:
        value: Fixed-point text stored in the journal.

    Returns:
        The finite decimal represented by that text.

    Raises:
        ValueError: The text is empty, longer than the column, or not the canonical
            form of a finite decimal.
    """
    if not isinstance(value, str) or not value or len(value) > _JOURNAL_AMOUNT_LIMIT:
        raise ValueError("journal amount does not fit the column")
    try:
        amount = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError("journal amount must be a finite decimal") from exc
    if not amount.is_finite() or journal_amount_text(amount) != value:
        raise ValueError("journal amount must be a finite decimal")
    return amount


class OneshotRoundtripJournal(Base):
    """Durable one-shot round trip for a single strategy name.

    Absence of a row means the round trip has not started. The unique
    strategy name is the claim. A fresh configured name is required for
    each approved run. A filled buy stores the execution identity, the
    checkpoint watermark, and the proven long. Terminal ``done`` rows
    keep ``success`` or ``incident``. Success also keeps both command
    ids so an operator can reconcile exposure after the process goes idle.
    """

    __tablename__ = "oneshot_roundtrip_journal"
    __table_args__ = (
        UniqueConstraint("strategy_name", name="uq_oneshot_roundtrip_strategy_name"),
        CheckConstraint(CK_ONESHOT_ROUNDTRIP_PHASE, name="ck_oneshot_roundtrip_phase"),
        CheckConstraint(CK_ONESHOT_ROUNDTRIP_OUTCOME, name="ck_oneshot_roundtrip_outcome"),
        CheckConstraint(CK_ONESHOT_ROUNDTRIP_SELL_SIGNAL, name="ck_oneshot_roundtrip_sell_signal"),
        CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_EXIT_DEADLINE, name="ck_oneshot_roundtrip_exit_deadline"
        ),
        CheckConstraint(CK_ONESHOT_ROUNDTRIP_BUY_PROOF, name="ck_oneshot_roundtrip_buy_proof"),
        CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_SELL_COMMAND, name="ck_oneshot_roundtrip_sell_command"
        ),
        CheckConstraint(
            CK_ONESHOT_ROUNDTRIP_SUCCESS_COMMANDS, name="ck_oneshot_roundtrip_success_commands"
        ),
        CheckConstraint(CK_ONESHOT_ROUNDTRIP_AMOUNTS, name="ck_oneshot_roundtrip_amounts"),
    )
    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    strategy_name: Mapped[str] = mapped_column(String(64), nullable=False)
    phase: Mapped[str] = mapped_column(String(16), nullable=False)
    outcome: Mapped[str | None] = mapped_column(String(16), nullable=True)
    incident_reason: Mapped[str | None] = mapped_column(String(256), nullable=True)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    instrument: Mapped[str] = mapped_column(String(64), nullable=False)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    operator_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    quantity_text: Mapped[str] = mapped_column(String(64), nullable=False)
    max_order_base_qty_text: Mapped[str] = mapped_column(String(64), nullable=False)
    buy_signal_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    buy_deadline: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    buy_limit_price: Mapped[float | None] = mapped_column(Float, nullable=True)
    buy_price_source_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    buy_command_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    buy_execution_public_id: Mapped[str | None] = mapped_column(String(512), nullable=True)
    buy_checkpoint_watermark: Mapped[int | None] = mapped_column(Integer, nullable=True)
    sell_signal_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    exit_deadline: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    sell_command_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    credential_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    credential_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    proven_long_text: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)


@event.listens_for(AccountingRawReceipt.__table__, "after_create")
@event.listens_for(AccountingScopeHold.__table__, "after_create")
@event.listens_for(AccountingHoldResolution.__table__, "after_create")
@event.listens_for(ContractAccountingAnchor.__table__, "after_create")
@event.listens_for(ContractAccountingEvent.__table__, "after_create")
def _install_contract_accounting_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Protect create_all evidence stores before any application writes can occur."""
    install_contract_accounting_table_triggers(connection, str(getattr(target, "name", "")))


class FinancialPublicationIntent(TemporalMixin, Base):
    """A ledger-bound notification committed atomically with its actual financial facts."""

    __tablename__ = "financial_publication_intents"
    __table_args__ = (
        *financial_intent_constraints(),
        Index("ix_financial_intent_scope", "account_scope_digest", "id"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str] = mapped_column(String(128))
    account_scope_digest: Mapped[str] = mapped_column(String(64))
    source_execution_id: Mapped[str] = mapped_column(String(256))
    execution_public_id: Mapped[str] = mapped_column(UUIDColumn())
    position_event_public_id: Mapped[str] = mapped_column(UUIDColumn())
    topic: Mapped[str] = mapped_column(String(256))
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


class FinancialPublicationDelivery(TemporalMixin, Base):
    """Evidence that a local publisher returned, without asserting downstream consumption."""

    __tablename__ = "financial_publication_deliveries"
    __table_args__ = financial_delivery_constraints()
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str] = mapped_column(String(128))
    publication_public_id: Mapped[str] = mapped_column(UUIDColumn())
    publication_digest: Mapped[str] = mapped_column(String(64))
    delivery_semantics: Mapped[str] = mapped_column(String(32))
    published_at: Mapped[datetime] = mapped_column(TZDateTime())


@event.listens_for(FinancialPublicationIntent.__table__, "after_create")
@event.listens_for(FinancialPublicationDelivery.__table__, "after_create")
def _install_financial_publication_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Apply the same physical publication guards to create-all and migrated databases."""
    install_financial_publication_triggers(connection, str(getattr(target, "name", "")))


class AccountingNativeSourceClaim(TemporalMixin, Base):
    """One actual native log owner, independent of financial kind and margin metadata."""

    __tablename__ = "accounting_native_source_claims"
    __table_args__ = (
        *accounting_native_source_constraints(),
        Index("ix_acct_native_claim_family", "scope_digest", "id"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str] = mapped_column(String(128))
    scope_digest: Mapped[str] = mapped_column(String(64))
    account_scope_digest: Mapped[str] = mapped_column(String(64))
    source_domain: Mapped[str] = mapped_column(Text)
    source_log_id: Mapped[str] = mapped_column(Text)
    source_identity_digest: Mapped[str] = mapped_column(String(64))
    semantic_digest: Mapped[str] = mapped_column(String(64))
    raw_receipt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    accounting_event_public_id: Mapped[str] = mapped_column(UUIDColumn())
    route_authority_public_id: Mapped[str] = mapped_column(UUIDColumn())
    kind: Mapped[str] = mapped_column(String(32))
    booking_uid: Mapped[str] = mapped_column(Text)
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


@event.listens_for(AccountingNativeSourceClaim.__table__, "after_create")
def _install_accounting_native_source_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Apply the exact migration guards to model-created native source claims."""
    install_accounting_native_source_triggers(connection, str(getattr(target, "name", "")))


class NativeAccountReadAttempt(TemporalMixin, Base):
    """An actual read committed before HTTP, ordered across margin labels and credentials."""

    __tablename__ = "native_account_read_attempts"
    __table_args__ = (
        *native_account_read_attempt_constraints(),
        Index("ix_native_read_attempt_family", "scope_digest", "family_sequence"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    scope_digest: Mapped[str] = mapped_column(String(64))
    family_sequence: Mapped[int] = mapped_column(BigInteger())
    client_selection_digest: Mapped[str] = mapped_column(String(64))
    started_at: Mapped[datetime] = mapped_column(TZDateTime())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


class NativeAccountReadOutcome(TemporalMixin, Base):
    """A historical attempt-bound result whose arrival cannot supersede a newer request."""

    __tablename__ = "native_account_read_outcomes"
    __table_args__ = (
        *native_account_read_outcome_constraints(),
        Index("ix_native_read_outcome_family", "scope_digest", "family_sequence"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    scope_digest: Mapped[str] = mapped_column(String(64))
    family_sequence: Mapped[int] = mapped_column(BigInteger())
    attempt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    attempt_content_digest: Mapped[str] = mapped_column(String(64))
    completed_at: Mapped[datetime] = mapped_column(TZDateTime())
    result_kind: Mapped[str] = mapped_column(String(16))
    raw_receipt_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


@event.listens_for(NativeAccountReadAttempt.__table__, "after_create")
@event.listens_for(NativeAccountReadOutcome.__table__, "after_create")
def _install_native_account_read_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Apply identical physical lifecycle guards to model-created and migrated databases."""
    install_native_account_read_triggers(connection, str(getattr(target, "name", "")))


class NativeAccountIdentityProof(TemporalMixin, Base):
    """A redacted selected-key observation tied to one actual attempt and its original owner."""

    __tablename__ = "native_account_identity_proofs"
    __table_args__ = (
        *native_account_identity_constraints(),
        *native_account_identity_root_indexes(),
        Index("ix_native_identity_family", "scope_digest", "family_sequence"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    scope_digest: Mapped[str] = mapped_column(String(64))
    family_sequence: Mapped[int] = mapped_column(BigInteger())
    client_selection_digest: Mapped[str] = mapped_column(String(64))
    attempt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    attempt_content_digest: Mapped[str] = mapped_column(String(64))
    owner_root_public_id: Mapped[str | None] = mapped_column(UUIDColumn())
    owner_root_content_digest: Mapped[str | None] = mapped_column(String(64))
    owner_root_account_uid: Mapped[str | None] = mapped_column(UUIDColumn())
    source_policy: Mapped[str] = mapped_column(String(64))
    account_uid: Mapped[str] = mapped_column(UUIDColumn())
    general_access: Mapped[str] = mapped_column(String(16))
    transfer_access: Mapped[str] = mapped_column(String(16))
    request_started_at: Mapped[datetime] = mapped_column(TZDateTime())
    observed_at: Mapped[datetime] = mapped_column(TZDateTime())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


@event.listens_for(NativeAccountIdentityProof.__table__, "after_create")
def _install_native_account_identity_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Apply the exact 0062 physical identity guards to model-created proof history."""
    install_native_account_identity_triggers(connection, str(getattr(target, "name", "")))


class NativeAccountAuthority(TemporalMixin, Base):
    """One actual native profile/read authority whose original source cannot be renewed in place."""

    __tablename__ = "native_account_authorities"
    __table_args__ = (
        *native_account_authority_constraints(),
        Index("ix_native_authority_scope", "account_scope_digest", "timestamp"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str] = mapped_column(String(128))
    account_scope_digest: Mapped[str] = mapped_column(String(64))
    credential_public_id: Mapped[str] = mapped_column(UUIDColumn())
    credential_timestamp: Mapped[datetime] = mapped_column(TZDateTime())
    public_api_origin: Mapped[str] = mapped_column(String(256))
    venue_account_id: Mapped[str] = mapped_column(UUIDColumn())
    owner_proof_public_id: Mapped[str] = mapped_column(UUIDColumn())
    read_attempt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    read_outcome_public_id: Mapped[str] = mapped_column(UUIDColumn())
    raw_receipt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    observed_at: Mapped[datetime] = mapped_column(TZDateTime())
    valid_until: Mapped[datetime] = mapped_column(TZDateTime())
    route_revision: Mapped[str] = mapped_column(String(64))
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


@event.listens_for(NativeAccountAuthority.__table__, "after_create")
def _install_native_account_authority_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Apply identical physical native-authority guards to model-created and migrated databases."""
    install_native_account_authority_triggers(connection, str(getattr(target, "name", "")))


class PrivateSourceOwnershipReceipt(TemporalMixin, Base):
    """Original private receive ownership or directly rooted recovery, never a financial permit."""

    __tablename__ = "private_source_ownership_receipts"
    __table_args__ = (
        *private_source_ownership_constraints(),
        Index("ix_private_owner_family", "account_family_digest", "timestamp"),
        Index("ix_private_owner_receive", "frame_receive_public_id", "target_json_pointer"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer(), "sqlite"), primary_key=True
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128), nullable=True)
    account_family_digest: Mapped[str] = mapped_column(String(64))
    client_selection_digest: Mapped[str] = mapped_column(String(64))
    credential_public_id: Mapped[str] = mapped_column(UUIDColumn())
    credential_timestamp: Mapped[datetime] = mapped_column(TZDateTime())
    public_api_origin: Mapped[str] = mapped_column(String(256))
    raw_receipt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    raw_content_digest: Mapped[str] = mapped_column(String(64))
    target_json_pointer: Mapped[str | None] = mapped_column(Text(), nullable=True)
    frame_basis_digest: Mapped[str] = mapped_column(String(64))
    key_proof_public_id: Mapped[str] = mapped_column(UUIDColumn())
    key_proof_content_digest: Mapped[str] = mapped_column(String(64))
    key_proof_recorded_at: Mapped[datetime] = mapped_column(TZDateTime())
    key_owner_root_public_id: Mapped[str] = mapped_column(UUIDColumn())
    key_owner_root_content_digest: Mapped[str] = mapped_column(String(64))
    client_capture_public_id: Mapped[str] = mapped_column(UUIDColumn())
    connection_epoch_public_id: Mapped[str] = mapped_column(UUIDColumn())
    subscription_dispatch_public_id: Mapped[str] = mapped_column(UUIDColumn())
    frame_receive_public_id: Mapped[str] = mapped_column(UUIDColumn())
    subscription_feed: Mapped[str] = mapped_column(String(32))
    raw_feed: Mapped[str] = mapped_column(String(32))
    auth_encoded_at: Mapped[datetime] = mapped_column(TZDateTime())
    ack_observed_at: Mapped[datetime] = mapped_column(TZDateTime())
    frame_observed_at: Mapped[datetime] = mapped_column(TZDateTime())
    raw_observed_at: Mapped[datetime] = mapped_column(TZDateTime())
    raw_recorded_at: Mapped[datetime] = mapped_column(TZDateTime())
    family: Mapped[str] = mapped_column(String(32))
    schema_version: Mapped[int] = mapped_column(Integer())
    source_policy: Mapped[str] = mapped_column(String(64))
    binding_kind: Mapped[str] = mapped_column(String(24))
    origin_sidecar_public_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    origin_sidecar_content_digest: Mapped[str | None] = mapped_column(String(64), nullable=True)
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text())


@event.listens_for(PrivateSourceOwnershipReceipt.__table__, "after_create")
def _install_private_source_ownership_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Apply the same physical guards to fresh model-created transport ownership stores."""
    install_private_source_ownership_triggers(connection, str(getattr(target, "name", "")))


class FuturesProductReadAttempt(TemporalMixin, Base):
    """An actual read committed before HTTP, ordered across margin labels and credentials."""

    __tablename__ = "futures_product_read_attempts"
    __table_args__ = (
        *futures_product_read_attempt_constraints(),
        Index("ix_futures_product_attempt_family", "scope_digest", "family_sequence"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    scope_digest: Mapped[str] = mapped_column(String(64))
    family_sequence: Mapped[int] = mapped_column(BigInteger())
    client_selection_digest: Mapped[str] = mapped_column(String(64))
    key_proof_public_id: Mapped[str] = mapped_column(UUIDColumn())
    key_proof_content_digest: Mapped[str] = mapped_column(String(64))
    started_at: Mapped[datetime] = mapped_column(TZDateTime())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


class FuturesProductReadOutcome(TemporalMixin, Base):
    """A historical attempt-bound result whose arrival cannot supersede a newer request."""

    __tablename__ = "futures_product_read_outcomes"
    __table_args__ = (
        *futures_product_read_outcome_constraints(),
        Index("ix_futures_product_outcome_family", "scope_digest", "family_sequence"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    scope_digest: Mapped[str] = mapped_column(String(64))
    family_sequence: Mapped[int] = mapped_column(BigInteger())
    attempt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    attempt_content_digest: Mapped[str] = mapped_column(String(64))
    completed_at: Mapped[datetime] = mapped_column(TZDateTime())
    result_kind: Mapped[str] = mapped_column(String(16))
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


@event.listens_for(FuturesProductReadAttempt.__table__, "after_create")
@event.listens_for(FuturesProductReadOutcome.__table__, "after_create")
def _install_futures_product_read_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Apply identical physical lifecycle guards to model-created and migrated databases."""
    install_futures_product_read_triggers(connection, str(getattr(target, "name", "")))


class FuturesInventoryReadAttempt(TemporalMixin, Base):
    """An actual read committed before HTTP, ordered across margin labels and credentials."""

    __tablename__ = "futures_inventory_read_attempts"
    __table_args__ = (
        *futures_inventory_read_attempt_constraints(),
        Index("ix_futures_inventory_attempt_family", "scope_digest", "purpose", "family_sequence"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    scope_digest: Mapped[str] = mapped_column(String(64))
    purpose: Mapped[str] = mapped_column(String(40))
    family_sequence: Mapped[int] = mapped_column(BigInteger())
    client_selection_digest: Mapped[str] = mapped_column(String(64))
    key_proof_public_id: Mapped[str] = mapped_column(UUIDColumn())
    key_proof_content_digest: Mapped[str] = mapped_column(String(64))
    started_at: Mapped[datetime] = mapped_column(TZDateTime())
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


class FuturesInventoryReadOutcome(TemporalMixin, Base):
    """A historical attempt-bound result whose arrival cannot supersede a newer request."""

    __tablename__ = "futures_inventory_read_outcomes"
    __table_args__ = (
        *futures_inventory_read_outcome_constraints(),
        Index("ix_futures_inventory_outcome_family", "scope_digest", "purpose", "family_sequence"),
    )
    id: Mapped[int] = mapped_column(BigInteger().with_variant(Integer, "sqlite"), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn())
    exchange: Mapped[str] = mapped_column(String(32))
    mode: Mapped[str] = mapped_column(String(8))
    environment: Mapped[str] = mapped_column(String(16))
    margin_account: Mapped[str | None] = mapped_column(String(128))
    scope_digest: Mapped[str] = mapped_column(String(64))
    purpose: Mapped[str] = mapped_column(String(40))
    family_sequence: Mapped[int] = mapped_column(BigInteger())
    attempt_public_id: Mapped[str] = mapped_column(UUIDColumn())
    attempt_content_digest: Mapped[str] = mapped_column(String(64))
    completed_at: Mapped[datetime] = mapped_column(TZDateTime())
    result_kind: Mapped[str] = mapped_column(String(16))
    content_digest: Mapped[str] = mapped_column(String(64))
    canonical_payload: Mapped[str] = mapped_column(Text)


@event.listens_for(FuturesInventoryReadAttempt.__table__, "after_create")
@event.listens_for(FuturesInventoryReadOutcome.__table__, "after_create")
def _install_futures_inventory_read_immutability(
    target: object, connection: Connection, **kw: object
) -> None:
    """Apply identical physical lifecycle guards to model-created and migrated databases."""
    install_futures_inventory_read_triggers(connection, str(getattr(target, "name", "")))


CK_VENUE_LEDGER_EXCHANGE = (
    "exchange IS NOT NULL AND LENGTH(TRIM(exchange)) > 0 AND exchange = LOWER(exchange)"
)
CK_VENUE_LEDGER_MODE = "mode = 'live'"
CK_VENUE_LEDGER_ENTRY_TEXT = (
    "LENGTH(TRIM(venue_ledger_id)) > 0 AND venue_ledger_id = TRIM(venue_ledger_id) AND "
    "LENGTH(TRIM(ledger_time_text)) > 0 AND ledger_time_text = TRIM(ledger_time_text) AND "
    "LENGTH(TRIM(ledger_type)) > 0 AND ledger_type = TRIM(ledger_type) AND "
    "LENGTH(TRIM(aclass)) > 0 AND aclass = TRIM(aclass) AND "
    "LENGTH(TRIM(asset)) > 0 AND asset = TRIM(asset) AND "
    "LENGTH(TRIM(amount_text)) > 0 AND amount_text = TRIM(amount_text) AND "
    "LENGTH(TRIM(fee_text)) > 0 AND fee_text = TRIM(fee_text) AND "
    "LENGTH(TRIM(balance_text)) > 0 AND balance_text = TRIM(balance_text)"
)
CK_VENUE_LEDGER_EVIDENCE_STATUS = (
    "evidence_status IS NULL OR evidence_status IN "
    "('ledger_cursor_gap', 'ledger_backlog', 'ledger_permission_missing')"
)
CK_VENUE_LEDGER_CURSOR_COUNTS = (
    "api_points_used >= 0 AND ingested_count >= 0 AND "
    "(reported_count IS NULL OR reported_count >= 0) AND "
    "(cursor_second IS NULL OR cursor_second >= 0) AND "
    "LENGTH(cursor_ids_json) > 0"
)
CK_VENUE_LEDGER_WINDOW = (
    "(window_start IS NULL AND window_end IS NULL AND next_ofs IS NULL AND "
    "expected_count IS NULL AND window_cursor_second IS NULL AND "
    "window_cursor_ids_json IS NULL) OR "
    "(window_start IS NOT NULL AND window_end IS NOT NULL AND next_ofs IS NOT NULL AND "
    "window_cursor_ids_json IS NOT NULL AND window_start >= 0 AND "
    "window_end >= window_start AND next_ofs >= 0 AND "
    "(expected_count IS NULL OR expected_count >= 0) AND "
    "(window_cursor_second IS NULL OR window_cursor_second >= 0))"
)


class VenueLedgerEntry(Base):
    """Append-only Kraken ledger posting observed for one live account.

    Identity is ``(wallet_public_id, exchange, mode, venue_ledger_id)``. Amounts
    stay the venue's decimal text. Rows are inserted once and never updated.
    """

    __tablename__ = "venue_ledger_entries"
    __table_args__ = (
        UniqueConstraint(
            "wallet_public_id",
            "exchange",
            "mode",
            "venue_ledger_id",
            name="uq_venue_ledger_entries_identity",
        ),
        CheckConstraint(CK_VENUE_LEDGER_EXCHANGE, name="ck_venue_ledger_entries_exchange"),
        CheckConstraint(CK_VENUE_LEDGER_MODE, name="ck_venue_ledger_entries_mode"),
        CheckConstraint(CK_VENUE_LEDGER_ENTRY_TEXT, name="ck_venue_ledger_entries_text"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    venue_ledger_id: Mapped[str] = mapped_column(String(64), nullable=False)
    refid: Mapped[str] = mapped_column(String(64), nullable=False)
    ledger_time_text: Mapped[str] = mapped_column(String(64), nullable=False)
    ledger_type: Mapped[str] = mapped_column(String(32), nullable=False)
    subtype: Mapped[str] = mapped_column(String(32), nullable=False)
    aclass: Mapped[str] = mapped_column(String(32), nullable=False)
    asset: Mapped[str] = mapped_column(String(32), nullable=False)
    amount_text: Mapped[str] = mapped_column(String(64), nullable=False)
    fee_text: Mapped[str] = mapped_column(String(64), nullable=False)
    balance_text: Mapped[str] = mapped_column(String(64), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    observation_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)


class KrakenSpotTradeGroupEvidence(Base):
    """Immutable link between deconsolidated Kraken fills and one ledger trade.

    The private reads belong to one wallet, native account and exact credential revision.
    The proof keeps the provider IDs and decimal lexemes without modifying executions
    or ledger entries.
    """

    __tablename__ = KRAKEN_SPOT_TRADE_GROUP_EVIDENCE_TABLE
    __table_args__ = (
        CheckConstraint(
            "length(proof_json) BETWEEN 1 AND 65536",
            name="ck_kraken_spot_trade_group_proof_size",
        ),
    )

    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    account_scope: Mapped[str] = mapped_column(String(160), primary_key=True)
    credential_public_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    credential_timestamp: Mapped[datetime] = mapped_column(TZDateTime(), primary_key=True)
    aggregate_refid: Mapped[str] = mapped_column(String(64), primary_key=True)
    order_id: Mapped[str] = mapped_column(String(64), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    proof_json: Mapped[str] = mapped_column(Text, nullable=False)


@event.listens_for(KrakenSpotTradeGroupEvidence.__table__, "after_create")
def _install_kraken_spot_trade_group_evidence_guards(
    _target: object, connection: Connection, **_: object
) -> None:
    """Protect proof records created from model metadata."""
    install_kraken_spot_trade_group_triggers(connection)


class VenueLedgerWindowObservation(Base):
    """Immutable record of one Kraken ledger pagination pass.

    The retained parsed pages belong to this pass only. The reported count and
    accumulated received count describe the whole requested window, including
    earlier passes. A successful pass does not certify an account snapshot.
    """

    __tablename__ = "venue_ledger_window_observations"
    __table_args__ = (
        Index(
            "uq_venue_ledger_window_receipt_scope",
            "observation_id",
            "wallet_public_id",
            "exchange",
            "mode",
            unique=True,
        ),
        Index(
            "ix_venue_ledger_windows_account",
            "wallet_public_id",
            "window_start",
            "window_end",
            "completed_at",
        ),
        CheckConstraint("exchange = 'kraken'", name="ck_venue_ledger_windows_exchange"),
        CheckConstraint(CK_VENUE_LEDGER_MODE, name="ck_venue_ledger_windows_mode"),
        CheckConstraint(CK_VENUE_LEDGER_EVIDENCE_STATUS, name="ck_venue_ledger_windows_status"),
        CheckConstraint(
            "window_start >= 0 AND window_end >= window_start "
            "AND first_offset >= 0 AND next_offset >= 0",
            name="ck_venue_ledger_windows_bounds",
        ),
        CheckConstraint(
            "received_count >= 0 AND (reported_count IS NULL OR reported_count >= 0)",
            name="ck_venue_ledger_windows_counts",
        ),
    )

    observation_id: Mapped[str] = mapped_column(UUIDColumn(), primary_key=True)
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    window_start: Mapped[int] = mapped_column(BigInteger, nullable=False)
    window_end: Mapped[int] = mapped_column(BigInteger, nullable=False)
    first_offset: Mapped[int] = mapped_column(Integer, nullable=False)
    next_offset: Mapped[int] = mapped_column(Integer, nullable=False)
    previous_observation_id: Mapped[str | None] = mapped_column(UUIDColumn(), nullable=True)
    reported_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    received_count: Mapped[int] = mapped_column(Integer, nullable=False)
    evidence_status: Mapped[str | None] = mapped_column(String(40), nullable=True)
    started_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    completed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    pages_json: Mapped[str] = mapped_column(Text, nullable=False)


class VenueLedgerCursor(Base):
    """Latest Kraken ledger cursor and pass evidence for one live account.

    The reconciliation boundary columns are written on the first insert and
    left unchanged when a later pass updates the cursor. Frozen-window columns
    retain paging progress across passes and clear after a reconciled drain.
    """

    __tablename__ = "venue_ledger_cursors"
    __table_args__ = (
        UniqueConstraint(
            "wallet_public_id",
            "exchange",
            "mode",
            name="uq_venue_ledger_cursors_scope",
        ),
        CheckConstraint(CK_VENUE_LEDGER_EXCHANGE, name="ck_venue_ledger_cursors_exchange"),
        CheckConstraint(CK_VENUE_LEDGER_MODE, name="ck_venue_ledger_cursors_mode"),
        CheckConstraint(CK_VENUE_LEDGER_EVIDENCE_STATUS, name="ck_venue_ledger_cursors_status"),
        CheckConstraint(CK_VENUE_LEDGER_CURSOR_COUNTS, name="ck_venue_ledger_cursors_counts"),
        CheckConstraint(CK_VENUE_LEDGER_WINDOW, name="ck_venue_ledger_cursors_window"),
    )
    id: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        primary_key=True,
        autoincrement=True,
    )
    wallet_public_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    exchange: Mapped[str] = mapped_column(String(32), nullable=False)
    mode: Mapped[str] = mapped_column(String(8), nullable=False)
    cursor_second: Mapped[int | None] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        nullable=True,
    )
    cursor_ids_json: Mapped[str] = mapped_column(Text, nullable=False)
    window_start: Mapped[int | None] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        nullable=True,
    )
    window_end: Mapped[int | None] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        nullable=True,
    )
    next_ofs: Mapped[int | None] = mapped_column(Integer, nullable=True)
    expected_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    window_cursor_second: Mapped[int | None] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        nullable=True,
    )
    window_cursor_ids_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    boundary_as_of: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    boundary_watermark: Mapped[int] = mapped_column(
        BigInteger().with_variant(Integer, "sqlite"),
        nullable=False,
    )
    boundary_session_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    boundary_sequence_id: Mapped[int] = mapped_column(Integer, nullable=False)
    evidence_status: Mapped[str | None] = mapped_column(String(64), nullable=True)
    reported_count: Mapped[int | None] = mapped_column(Integer, nullable=True)
    ingested_count: Mapped[int] = mapped_column(Integer, nullable=False)
    pass_started_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(TZDateTime(), nullable=False)
    observation_id: Mapped[str] = mapped_column(UUIDColumn(), nullable=False)
    trade_balance_json: Mapped[str | None] = mapped_column(Text, nullable=True)
    trade_balance_observed_at: Mapped[datetime | None] = mapped_column(TZDateTime(), nullable=True)
    api_points_used: Mapped[int] = mapped_column(Integer, nullable=False)
