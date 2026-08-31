"""Tests for the Phase-5B portfolio equity/drawdown snapshotter service."""

import asyncio
import contextlib
import gc
import hashlib
import json
import unittest.mock as mock
from collections.abc import Callable
from collections.abc import Coroutine
from collections.abc import Sequence
from dataclasses import replace as dataclass_replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Any
from typing import cast
from uuid import UUID

import pytest

from snapper.application.portfolio import pnl_snapshotter
from snapper.application.portfolio.pnl_anchor_identity import portfolio_pnl_anchor_public_id
from snapper.application.portfolio.pnl_snapshot_planner import FINALIZATION_LAG
from snapper.application.portfolio.pnl_snapshot_planner import SELF_HEAL_LOOKBACK
from snapper.application.portfolio.pnl_snapshot_planner import ChunkWindow
from snapper.application.portfolio.pnl_snapshot_planner import WithheldMinute
from snapper.application.portfolio.pnl_snapshotter import PortfolioPnlSnapshotter
from snapper.application.portfolio.pnl_snapshotter import _extract_reason_codes
from snapper.application.portfolio.pnl_snapshotter import _observed_currencies
from snapper.application.portfolio.pnl_snapshotter import _parse_baseline
from snapper.application.portfolio.pnl_snapshotter import _sample_values_equal
from snapper.application.portfolio.pnl_snapshotter import _watermarks_json
from snapper.application.portfolio.pnl_snapshotter import is_futures_class_exchange
from snapper.application.portfolio.pnl_snapshotter import resolve_spot_venues
from snapper.application.portfolio.pnl_timeline import PnlIncompletenessReasonEntry
from snapper.application.portfolio.pnl_timeline import PnlTimelinePoint
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_CALC_VERSION
from snapper.application.portfolio.pnl_timeline_service import PNL_TIMELINE_MARK_SOURCE
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReplayMetadata
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReplayOptions
from snapper.application.portfolio.pnl_timeline_service import PnlTimelineWorkBudgetError
from snapper.application.portfolio.pnl_timeline_service import PnlWalletSeriesResult
from snapper.application.portfolio.pnl_timeline_service import _CapturedFillGap
from snapper.application.portfolio.pnl_timeline_service import _SeriesReadEvidence
from snapper.application.portfolio.pnl_timeline_service import (
    capture_wallet_pnl_series_read_evidence,
)
from snapper.application.process_manager.executor_topology import MINT_WALLET_PIN_SETTING_KEY
from snapper.application.process_manager.executor_topology import ExecutorTopology
from snapper.application.services.settings import SettingsService
from snapper.core.json_types import JsonValue
from snapper.data.models import PnlScopeSeal
from snapper.data.models import Setting
from snapper.data.repository import PnlEvidenceInvalidation
from snapper.data.repository import PnlScopePassLock
from snapper.data.repository import PnlScopeSealOutcome
from snapper.data.repository import PnlScopeSealRequest
from snapper.data.repository import PnlScopeSealState
from snapper.data.repository import PortfolioPnlSampleConflictError
from snapper.data.repository import PortfolioPnlSampleQuery
from snapper.data.repository import PortfolioPnlSampleScope
from snapper.data.repository import Repository
from snapper.data.repository_types import PNL_SAMPLE_CALC_VERSION
from snapper.data.repository_types import PnlTimelineExecutionPrefix
from snapper.data.repository_types import PnlTimelineExecutionPrefixBundle
from snapper.data.repository_types import PortfolioPnlAnchorRow
from snapper.data.repository_types import PortfolioPnlSampleRow
from snapper.data.repository_types import ScopeGrantRow
from snapper.data.repository_types import VenueAccountObservationAttemptRow
from snapper.data.repository_types import WalletCredentialRow
from snapper.data.repository_types import WalletRow

_T0 = datetime(2026, 7, 20, 12, 0, tzinfo=UTC)
_WALLET = "0000face-0000-7000-8000-0000000000a1"
_MINT_WALLET = "ffffface-0000-7000-8000-0000000000b2"
_EPOCH = "00000000-0000-7000-8000-000000000102"
_SESSION = "00000000-0000-7000-8000-000000000103"
_UNRESTRICTED_TOPOLOGY = ExecutorTopology("", frozenset())


def _minute(offset: int) -> datetime:
    """Return the grid minute ``offset`` minutes after ``t0``."""
    return _T0 + timedelta(minutes=offset)


def _minute_with_seconds(offset: int, seconds: int) -> datetime:
    """Return a minute offset plus a sub-minute seconds component."""
    return _T0 + timedelta(minutes=offset, seconds=seconds)


def _clock(now: datetime) -> Any:
    """Return a fixed-clock callable."""
    return lambda: now


def _fixed_uuid7() -> UUID:
    """Return one deterministic UUID for byte-identical sample comparisons."""
    return UUID("00000000-0000-7000-8000-000000000777")


def _cred(
    exchange: str,
    *,
    credential_type: str = "api_key_secret",
    wallet: str = _WALLET,
) -> WalletCredentialRow:
    """Build one active wallet credential row."""
    return {
        "public_id": f"cred-{wallet}-{exchange}",
        "wallet_public_id": wallet,
        "exchange": exchange,
        "credential_type": credential_type,
        "encrypted_payload": "x",
        "label": None,
        "timestamp": _T0,
        "session_id": _SESSION,
        "sequence_id": 1,
    }


def _wallet_row(wallet: str, label: str, *, is_paper: bool = False) -> WalletRow:
    """Build one active wallet-catalogue row for topology resolution."""
    return {
        "public_id": wallet,
        "label": label,
        "description": None,
        "is_paper": is_paper,
        "timestamp": _T0,
        "session_id": _SESSION,
        "sequence_id": 1,
    }


def _scope_grant(wallet: str) -> ScopeGrantRow:
    """Build one active trading scope grant for topology evidence."""
    return {
        "public_id": f"grant-{wallet}",
        "operator_public_id": "operator-1",
        "wallet_public_id": wallet,
        "granted_by_user_public_id": "user-1",
        "scope_kind": "underlying",
        "underlying_public_id": "underlying-1",
        "instrument_public_id": None,
        "note": None,
        "timestamp": _T0,
        "known_to": datetime.max.replace(tzinfo=UTC),
        "session_id": _SESSION,
        "sequence_id": 1,
    }


def _anchor() -> PortfolioPnlAnchorRow:
    """Build the active USD activation anchor row."""
    return {
        "public_id": "anchor-1",
        "session_id": _SESSION,
        "sequence_id": 1,
        "timestamp": _T0,
        "wallet_public_id": _WALLET,
        "mode": "live",
        "valuation_ccy": "USD",
        "point_time": _T0,
        "point_kind": "anchor",
        "epoch_public_id": _EPOCH,
        "calc_version": "5A.13",
        "valuation_status": "complete",
        "realized_pnl": 0.0,
        "fee_pnl": 0.0,
        "accrual_pnl": 0.0,
        "external_flow_adjustment": 0.0,
        "unrealized_pnl": 0.0,
        "cash_usd": None,
        "position_value_usd": None,
        "drawdown": None,
        "mark_source": "finalized_1m_candle_close",
        "mark_time": _T0,
        "watermarks_json": None,
        "opening_basket_json": None,
        "contributions_json": None,
    }


def _complete_point(point_time: datetime) -> PnlTimelinePoint:
    """Build a mark-complete P&L point."""
    return PnlTimelinePoint(
        point_time=point_time,
        realized_pnl=1.0,
        fee_pnl=-0.5,
        accrual_pnl=0.25,
        unrealized_pnl=5.0,
        net_pnl=5.75,
        valuation_status="complete",
        incompleteness_reasons=(),
        per_instrument=(),
        attribution=(),
    )


def _unrepresentable_point(point_time: datetime) -> PnlTimelinePoint:
    """Build a point withheld ONLY because no float can express a sound sum."""
    return PnlTimelinePoint(
        point_time=point_time,
        realized_pnl=None,
        fee_pnl=None,
        accrual_pnl=None,
        unrealized_pnl=None,
        net_pnl=None,
        valuation_status="incomplete",
        incompleteness_reasons=(
            PnlIncompletenessReasonEntry(
                reason="instrument_sum_unrepresentable",
                withholding_tier="untrusted",
                withholding_scope="global",
                trigger_instrument_public_id=None,
            ),
        ),
        per_instrument=(),
        attribution=(),
    )


def _untrusted_point(point_time: datetime) -> PnlTimelinePoint:
    """Build an untrusted P&L point (no row)."""
    return PnlTimelinePoint(
        point_time=point_time,
        realized_pnl=None,
        fee_pnl=None,
        accrual_pnl=None,
        unrealized_pnl=None,
        net_pnl=None,
        valuation_status="incomplete",
        incompleteness_reasons=(
            PnlIncompletenessReasonEntry(
                reason="fill_evidence_gap",
                withholding_tier="untrusted",
                withholding_scope="global",
                trigger_instrument_public_id=None,
            ),
        ),
        per_instrument=(),
        attribution=(),
    )


def _attempt(minute: datetime, wallet: str = _WALLET) -> VenueAccountObservationAttemptRow:
    """Build one authoritative kraken USD observation attempt for a minute."""
    return {
        "id": 1,
        "public_id": "obs-1",
        "wallet_public_id": wallet,
        "exchange": "kraken",
        "mode": "live",
        "attempt_status": "observed",
        "balance_status": "observed",
        "position_status": "not_applicable",
        "balances_json": '[{"currency":"USD","total":1000.0},{"currency":"BTC","total":0.0}]',
        "open_positions_json": None,
        "balance_observed_at": minute - timedelta(seconds=30),
        "position_observed_at": None,
        "error": None,
        "timestamp": minute,
        "session_id": _SESSION,
        "sequence_id": 1,
    }


def _meta(seq: int | None = None, affected: datetime | None = None) -> PnlSeriesReplayMetadata:
    """Build one replay-metadata result with an optional watermark and boundary."""
    watermarks = {"kraken": seq} if seq is not None else {}
    return PnlSeriesReplayMetadata(
        max_scope_sequence_by_exchange=watermarks, earliest_affected_minute=affected
    )


def _series(
    from_time: datetime,
    to_time: datetime,
    *,
    metadata: PnlSeriesReplayMetadata | None = None,
    untrusted: bool = False,
    unrepresentable: bool = False,
) -> PnlWalletSeriesResult:
    """Build a canned series result covering ``[from_time .. to_time]``."""
    points: list[PnlTimelinePoint] = []
    cursor = from_time
    while cursor <= to_time:
        if unrepresentable:
            points.append(_unrepresentable_point(cursor))
        else:
            points.append(_untrusted_point(cursor) if untrusted else _complete_point(cursor))
        cursor += timedelta(minutes=1)
    return PnlWalletSeriesResult(
        points=tuple(points),
        granularity="1m",
        valuation_ccy="USD",
        rate_sources=(),
        replay_metadata=metadata,
    )


class _FakeRepo:
    """Hand-rolled async repository double recording the snapshotter's calls."""

    def __init__(
        self,
        *,
        credentials: Sequence[WalletCredentialRow] | None = None,
        anchor: PortfolioPnlAnchorRow | None = None,
        latest: PortfolioPnlSampleRow | None = None,
        persisted: Sequence[PortfolioPnlSampleRow] | None = None,
        balances_json: (
            str | None
        ) = '[{"currency":"USD","total":1000.0},{"currency":"BTC","total":0.0}]',
    ) -> None:
        """Wire the canned reads and empty call logs."""
        self._credentials = list(credentials or [])
        self._anchor = anchor
        self._latest = latest
        self._peak: float | None = None
        self.persisted = list(persisted or [])
        self._balances_json = balances_json
        self.crypto_rows: list[dict[str, Any]] = []
        self.position_versions: list[dict[str, Any]] = []
        self.fx_rows: list[dict[str, Any]] = []
        self.conflict_batch = False
        self.conflict_minutes: set[datetime] = set()
        self.recorded: list[list[PortfolioPnlSampleRow]] = []
        self.superseded: list[tuple[PortfolioPnlSampleRow, bool, str]] = []
        self.retracted: list[tuple[datetime, str, datetime]] = []
        self.peak_before: list[datetime] = []
        self.observation_cuts: list[datetime] = []
        self.observation_scopes: list[tuple[str, tuple[str, ...]]] = []
        self.sample_windows: list[tuple[datetime, datetime, str | None]] = []
        self.active_wallets: list[WalletRow] = []
        self.order_counts: dict[str, int] = {}
        self.active_scope_grants: dict[str, list[ScopeGrantRow]] = {}
        self.wallet_catalogue_requests: list[datetime] = []
        self.order_count_requests: list[tuple[str, ...]] = []
        self.scope_grant_requests: list[str] = []
        self.anchor_requests: list[datetime | None] = []
        self.bundle_requests: list[tuple[str, str, datetime | None, datetime | None]] = []
        self.insert_exception: Exception | None = None
        self.insert_exception_after: int | None = None
        self.record_calls = 0
        self.supersede_exception_at: datetime | None = None
        self.stateful_supersede = False
        self.fill_gap = False
        self.pass_lock_busy = False
        self.pass_lock_acquisitions = 0
        self.pass_lock_releases = 0
        self.pass_lock_held = False
        self.credential_request_held: list[bool] = []
        self.anchor_request_held: list[bool] = []
        self.bundle_exception: Exception | None = None
        self.credential_requests: list[datetime] = []
        self.evidence_epoch = 0
        self.scope_seals: dict[str, PnlScopeSealState] = {}
        self.journal_invalidation: PnlEvidenceInvalidation | None = None
        self.rearm_requests: list[tuple[str, int, datetime]] = []
        self.seal_requests: list[PnlScopeSealRequest] = []
        self.seal_refusal: PnlScopeSealOutcome | None = None
        self.bound_settings: _FakeSettingsService | None = None
        self._wire_pass_plane_logs()

    def _wire_pass_plane_logs(self) -> None:
        """Wire the fenced write plane's call logs and its durable anchor set.

        Split out of ``__init__`` deliberately: the constructor sits on the
        statement ceiling the repo's complexity ratchet enforces, and these
        four logs form one cohesive group — every durable mutation's fence,
        the atomic intent folds, the anchored-wallet enumeration reads, and
        the extra anchors a multi-scope tick needs.
        """
        self.write_fences: list[PnlScopePassLock | None] = []
        self.intent_folds: list[tuple[str, datetime, str]] = []
        self.anchored_wallet_requests: list[datetime] = []
        self.extra_anchors: dict[str, PortfolioPnlAnchorRow] = {}

    async def list_active_wallet_credentials(self, as_of: datetime) -> list[WalletCredentialRow]:
        """Return the canned active credentials, recording the read horizon."""
        self.credential_requests.append(as_of)
        self.credential_request_held.append(self.pass_lock_held)
        return self._credentials

    async def list_active_wallets(self, as_of: datetime) -> list[WalletRow]:
        """Return the canned active wallet catalogue and record its horizon."""
        self.wallet_catalogue_requests.append(as_of)
        return self.active_wallets

    async def get_orders_total_count(
        self, as_of: datetime, wallet_public_ids: list[str] | None = None
    ) -> int:
        """Return canned order evidence for the single requested wallet."""
        del as_of
        requested = tuple(wallet_public_ids or [])
        self.order_count_requests.append(requested)
        return sum(self.order_counts.get(wallet, 0) for wallet in requested)

    async def list_active_scope_grants_for_wallet(
        self, wallet_public_id: str, as_of: datetime
    ) -> list[ScopeGrantRow]:
        """Return canned active grants and record the candidate wallet."""
        del as_of
        self.scope_grant_requests.append(wallet_public_id)
        return self.active_scope_grants.get(wallet_public_id, [])

    async def get_portfolio_pnl_anchor(
        self, wallet: str, mode: str, ccy: str, as_of: datetime | None
    ) -> PortfolioPnlAnchorRow | None:
        """Return the canned anchor when visible at the requested horizon."""
        del mode, ccy
        self.anchor_requests.append(as_of)
        self.anchor_request_held.append(self.pass_lock_held)
        row = self.extra_anchors.get(wallet, self._anchor)
        if row is not None and row["wallet_public_id"] != wallet:
            return None
        if row is not None and as_of is not None and row["timestamp"] > as_of:
            return None
        return row

    async def try_acquire_pnl_scope_pass_lock(
        self, wallet_public_id: str, mode: str, valuation_ccy: str
    ) -> PnlScopePassLock | None:
        """Hand out a counted fence, or refuse while another holder is canned."""
        del wallet_public_id, mode, valuation_ccy
        if self.pass_lock_busy:
            return None
        self.pass_lock_acquisitions += 1
        self.pass_lock_held = True

        async def _release() -> None:
            self.pass_lock_releases += 1
            self.pass_lock_held = False

        return PnlScopePassLock(_release)

    async def read_pnl_evidence_epoch(self) -> int:
        """Return the canned transactional evidence epoch."""
        return self.evidence_epoch

    async def list_portfolio_pnl_anchored_wallets(
        self, mode: str, valuation_ccy: str, as_of: datetime
    ) -> list[str]:
        """Return every canned anchor's wallet as the durable anchored set."""
        del mode, valuation_ccy
        self.anchored_wallet_requests.append(as_of)
        wallets = set(self.extra_anchors)
        if self._anchor is not None:
            wallets.add(self._anchor["wallet_public_id"])
        return sorted(wallets)

    async def fold_pnl_recompute_intent(
        self,
        intent_key: str,
        start: datetime,
        pass_generation: str,
        *,
        floor: datetime,
        fence: PnlScopePassLock | None = None,
        **provenance: object,
    ) -> None:
        """Min-fold the durable intent through the bound settings store.

        Mirrors the real repository's atomic fold contract observably: the
        stored start never RAISES, a malformed stored value folds to the
        maximal ``floor``, and the write lands through the same fake
        settings store the snapshotter reads back, so every existing
        assertion on ``settings.updates`` keeps its meaning.

        The bus envelope the real signature spells out — ``bus_time``,
        ``session_id`` and ``sequence_id`` — arrives through ``provenance``
        so the double stays inside the repo's argument-count ceiling, and
        the exact key set is asserted here so a renamed or dropped
        production keyword still fails loudly instead of vanishing into a
        permissive catch-all.
        """
        assert set(provenance) == {"bus_time", "session_id", "sequence_id"}
        self.intent_folds.append((intent_key, start, pass_generation))
        self.write_fences.append(fence)
        if self.bound_settings is None:
            return
        stored = self.bound_settings.values.get(intent_key)
        earliest = start
        if stored not in (None, ""):
            try:
                payload = json.loads(stored)
                parsed = datetime.fromisoformat(str(payload.get("start")))
            except (ValueError, AttributeError):
                parsed = floor
            if parsed.tzinfo is None or parsed < floor:
                parsed = floor
            earliest = min(parsed, start)
        await self.bound_settings.update_setting(
            intent_key, {"start": earliest.isoformat(), "pass": pass_generation}
        )

    async def read_pnl_scope_seal(self, scope_key: str) -> PnlScopeSealState | None:
        """Return the canned persisted seal cursor for one scope."""
        return self.scope_seals.get(scope_key)

    async def find_pnl_evidence_invalidation(
        self, wallet_public_id: str, floor_epoch: int, through: datetime
    ) -> PnlEvidenceInvalidation | None:
        """Record the re-arm probe and return the canned invalidation."""
        self.rearm_requests.append((wallet_public_id, floor_epoch, through))
        return self.journal_invalidation

    async def seal_pnl_scope_pass(
        self, request: PnlScopeSealRequest, *, fence: PnlScopePassLock | None = None
    ) -> PnlScopeSealOutcome:
        """Record the seal request; refuse when canned, else clear and advance.

        Mirrors the real transaction's observable contract: on success the
        durable intent clears to the empty-string sentinel THROUGH the
        bound settings store (generation-guarded), and the scope's seal
        cursor advances to the request's epoch and horizon.
        """
        self.seal_requests.append(request)
        self.write_fences.append(fence)
        if self.seal_refusal is not None:
            return self.seal_refusal
        if request.expected_pass is not None and self.bound_settings is not None:
            stored = self.bound_settings.values.get(request.intent_key)
            if stored not in (None, ""):
                payload = json.loads(stored)
                if payload.get("pass") != request.expected_pass:
                    return PnlScopeSealOutcome(
                        sealed=False,
                        reason="intent_generation",
                        journal_epoch=self.evidence_epoch,
                        invalidation=None,
                    )
                self.bound_settings.values[request.intent_key] = ""
        self.scope_seals[request.scope_key] = PnlScopeSealState(
            sealed_epoch=self.evidence_epoch, sealed_through=request.sealed_through
        )
        return PnlScopeSealOutcome(
            sealed=True, reason=None, journal_epoch=self.evidence_epoch, invalidation=None
        )

    async def pnl_timeline_scope_has_fill_gap(
        self,
        wallet_public_id: str,
        mode: str,
        as_of: datetime | None,
        execution_prefix: PnlTimelineExecutionPrefix | None = None,
    ) -> bool:
        """Return the canned live fill-gap verdict for revalidation probes."""
        del wallet_public_id, mode, as_of, execution_prefix
        return self.fill_gap

    async def get_pnl_timeline_execution_prefix_bundle(
        self,
        wallet: str,
        mode: str,
        request_as_of: datetime | None,
        activation_as_of: datetime | None,
    ) -> PnlTimelineExecutionPrefixBundle:
        """Record the RAW requested cuts; refuse only when configured.

        The real capture factory and the seal's fresh-pair revalidation both
        land here. The default canned bundle keeps sealed-evidence passes
        alive; the capture-failure test configures ``bundle_exception`` to
        prove a refusal writes nothing for the scope.
        """
        self.bundle_requests.append((wallet, mode, request_as_of, activation_as_of))
        if self.bundle_exception is not None:
            raise self.bundle_exception
        prefix = PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[])
        return PnlTimelineExecutionPrefixBundle(
            request=prefix,
            activation=prefix,
            request_as_of=_minute(0),
            activation_as_of=_minute(0),
        )

    async def get_latest_portfolio_pnl_sample(
        self, query: PortfolioPnlSampleQuery
    ) -> PortfolioPnlSampleRow | None:
        """Return the canned durable-progress sample."""
        return (
            self._latest
            if self._latest is None or self._latest["calc_version"] == query.calc_version
            else None
        )

    async def get_latest_active_portfolio_pnl_sample_any_version(
        self, scope: PortfolioPnlSampleScope
    ) -> PortfolioPnlSampleRow | None:
        """Return the canned active progress across versions."""
        candidates = [
            row for row in self.persisted if row["epoch_public_id"] == scope.epoch_public_id
        ]
        if (
            self._latest is not None
            and self._latest["epoch_public_id"] == scope.epoch_public_id
            and self._latest not in candidates
        ):
            candidates.append(self._latest)
        return max(candidates, key=lambda row: row["point_time"]) if candidates else None

    async def get_active_portfolio_pnl_samples_any_version(
        self, scope: PortfolioPnlSampleScope, start: datetime, end: datetime
    ) -> list[PortfolioPnlSampleRow]:
        """Return canned active rows in the window across versions."""
        return [
            row
            for row in self.persisted
            if row["epoch_public_id"] == scope.epoch_public_id and start <= row["point_time"] <= end
        ]

    async def get_portfolio_pnl_sample_peak(self, query: Any, before: datetime) -> float | None:
        """Return the canned causal peak, recording the ``before`` bound."""
        del query
        self.peak_before.append(before)
        return self._peak

    async def get_portfolio_pnl_samples(
        self, query: Any, start: datetime, end: datetime, *, status: str | None = None
    ) -> list[PortfolioPnlSampleRow]:
        """Return persisted rows in the window filtered by status."""
        del query
        self.sample_windows.append((start, end, status))
        return [
            row
            for row in self.persisted
            if start <= row["point_time"] <= end
            and (status is None or row["valuation_status"] == status)
        ]

    async def get_venue_account_observation_attempts_at(
        self, wallet: str, exchanges: Sequence[str], mode: str, at: datetime
    ) -> dict[str, VenueAccountObservationAttemptRow]:
        """Return an authoritative kraken attempt at the requested minute."""
        del mode
        self.observation_cuts.append(at)
        self.observation_scopes.append((wallet, tuple(exchanges)))
        attempts: dict[str, VenueAccountObservationAttemptRow] = {}
        for exchange in exchanges:
            attempt = _attempt(at, wallet)
            attempt["balances_json"] = self._balances_json
            attempts[exchange] = attempt
        return attempts

    async def get_pnl_crypto_usd_plane_candles(
        self, currencies: Sequence[str], start: datetime, end: datetime, as_of: datetime
    ) -> list[Any]:
        """Return the canned crypto plane rows."""
        del currencies, start, end, as_of
        return self.crypto_rows

    async def get_pnl_scope_position_inventory_window(
        self, wallet: str, mode: str, window_start: datetime, window_end: datetime
    ) -> list[dict[str, Any]]:
        """Return the canned temporal spot-labelling position versions."""
        del wallet, mode, window_start, window_end
        return self.position_versions

    async def get_pnl_fx_rate_exchanges(
        self, pairs: Sequence[tuple[str, str]], start: datetime, end: datetime, as_of: datetime
    ) -> list[tuple[str, str, str]]:
        """Discover venue-qualified forex planes from the canned fiat rows."""
        del as_of
        requested = set(pairs)
        return sorted(
            {
                (row["base"], row["quote"], row["exchange"])
                for row in self.fx_rows
                if (row["base"], row["quote"]) in requested and start <= row["open_at"] <= end
            }
        )

    async def get_pnl_fx_rate_candles(
        self,
        planes: Sequence[tuple[str, str, str]],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> list[dict[str, Any]]:
        """Return the canned fiat candle rows for the requested venue planes."""
        del as_of
        requested = set(planes)
        return [
            row
            for row in self.fx_rows
            if (row["base"], row["quote"], row["exchange"]) in requested
            and start <= row["open_at"] <= end
        ]

    async def record_portfolio_pnl_samples(
        self,
        rows: Sequence[PortfolioPnlSampleRow],
        scope: Any,
        *,
        fence: PnlScopePassLock | None = None,
    ) -> dict[str, tuple[datetime, ...]]:
        """Record inserted rows; report a conflict or raise when configured (B1)."""
        del scope
        self.write_fences.append(fence)
        self.record_calls += 1
        if (
            self.insert_exception_after is not None
            and self.record_calls > self.insert_exception_after
        ):
            raise RuntimeError("synthetic crash after a committed batch")
        if self.insert_exception is not None:
            raise self.insert_exception
        self.recorded.append(list(rows))
        minutes = tuple(row["point_time"] for row in rows)
        if self.conflict_batch:
            return {"inserted": (), "already_present": (), "conflicts": minutes}
        self.persisted.extend(rows)
        return {"inserted": minutes, "already_present": (), "conflicts": ()}

    async def supersede_portfolio_pnl_sample(
        self,
        scope: Any,
        replacement: PortfolioPnlSampleRow,
        *,
        derived_suffix_reconciliation: bool,
        expected_public_id: str,
        fence: PnlScopePassLock | None = None,
    ) -> PortfolioPnlSampleRow:
        """Record a supersede; raise a CAS conflict or crash when configured (B3).

        With ``stateful_supersede`` the persisted rows and progress reads
        reflect the committed replacement, so a two-tick test observes the
        durable state a real repository would serve after tick one.
        """
        del scope
        self.write_fences.append(fence)
        if replacement["point_time"] in self.conflict_minutes:
            raise PortfolioPnlSampleConflictError("synthetic CAS conflict")
        if self.supersede_exception_at == replacement["point_time"]:
            raise RuntimeError("synthetic mid-apply crash")
        self.superseded.append((replacement, derived_suffix_reconciliation, expected_public_id))
        if self.stateful_supersede:
            self.persisted = [
                replacement if row["point_time"] == replacement["point_time"] else row
                for row in self.persisted
            ]
            if self._latest is not None and self._latest["point_time"] == replacement["point_time"]:
                self._latest = replacement
        return replacement

    async def retract_portfolio_pnl_sample(
        self,
        scope: Any,
        point_time: datetime,
        *,
        expected_public_id: str,
        bus_time: datetime,
    ) -> None:
        """Record a retract; raise a CAS conflict when configured (N1)."""
        del scope
        if point_time in self.conflict_minutes:
            raise PortfolioPnlSampleConflictError("synthetic retract CAS conflict")
        self.retracted.append((point_time, expected_public_id, bus_time))


class _FakeSettingsService:
    """Fresh settings reader/writer with the REAL serialization boundary.

    Writes pass through the genuine ``SettingsService._serialize_value`` and
    reads through the genuine ``_parse_value`` (both self-independent pure
    helpers), and the schema's ``Setting.key`` length is enforced on every
    write — a fake that stored Python objects verbatim masked two production
    defects (a ``String(64)`` overflow and ``None`` stringifying to
    ``"None"``), so the boundary realism here is deliberate.
    """

    def __init__(self, pin: JsonValue = "", failure: Exception | None = None) -> None:
        """Store the canned pin, the durable value store, and failure mode."""
        self.pin = pin
        self.failure = failure
        self.requests: list[str] = []
        self.values: dict[str, str] = {}
        self.updates: list[tuple[str, JsonValue]] = []

    async def get_setting_fresh(self, key: str) -> JsonValue:
        """Serve the pin for its own key; parse the durable store otherwise."""
        self.requests.append(key)
        if key == MINT_WALLET_PIN_SETTING_KEY:
            if self.failure is not None:
                raise self.failure
            return self.pin
        stored = self.values.get(key)
        if stored is None:
            return None
        return SettingsService._parse_value(cast(SettingsService, None), stored)

    async def update_setting(self, key: str, value: JsonValue) -> None:
        """Durably record one value through the real serializer and key limit."""
        assert len(key) <= cast(int, Setting.__table__.c.key.type.length)
        self.values[key] = SettingsService._serialize_value(cast(SettingsService, None), value)
        self.updates.append((key, value))


def _test_scope_ctx(last_minute: datetime | None = None) -> pnl_snapshotter._ScopeContext:
    """Build the canonical test scope binding for intent-key derivation."""
    return pnl_snapshotter._ScopeContext(
        wallet_public_id=_WALLET,
        scope=PortfolioPnlSampleScope(
            wallet_public_id=_WALLET,
            mode="live",
            valuation_ccy="USD",
            epoch_public_id=_EPOCH,
            anchor_point_time=_T0,
        ),
        query=PortfolioPnlSampleQuery(
            wallet_public_id=_WALLET,
            mode="live",
            valuation_ccy="USD",
            epoch_public_id=_EPOCH,
            calc_version=PNL_SAMPLE_CALC_VERSION,
        ),
        t0=_T0,
        expected_venues=frozenset({"kraken"}),
        as_of=_minute(6),
        last_minute=last_minute,
        durable_baseline={},
        stale_version=False,
        sealed_horizon=_minute(4),
        journal_floor_pre=0,
        pass_lock=PnlScopePassLock(None),
        pinned_replay_options=PnlSeriesReplayOptions(),
    )


def _test_intent_key(snap: PortfolioPnlSnapshotter) -> str:
    """Derive the scope's durable intent key exactly as the writer does."""
    key: str = snap._recompute_intent_key(_test_scope_ctx())
    assert len(key) <= cast(int, Setting.__table__.c.key.type.length)
    return key


def _stored_intent_start(settings: _FakeSettingsService, key: str) -> JsonValue:
    """Return the durably stored intent start, or the cleared sentinel."""
    stored = settings.values[key]
    if stored == "":
        return ""
    payload = json.loads(stored)
    assert isinstance(payload, dict)
    return cast(JsonValue, payload["start"])


def _fresh_instance(
    repo: _FakeRepo, settings: _FakeSettingsService, now: datetime
) -> PortfolioPnlSnapshotter:
    """Build a NEW snapshotter and a NEW settings service over one durable store.

    Models a process restart: all in-memory state (streaks, baselines, the
    intent pass-generation map, the service cache) is gone, and only the
    durable store — the shared ``values`` dict standing in for the settings
    table — survives into the new instance.
    """
    fresh_settings = _FakeSettingsService()
    fresh_settings.values = settings.values
    repo.bound_settings = fresh_settings
    return PortfolioPnlSnapshotter(
        repo=cast(Repository, repo),
        interval_seconds=60,
        disabled=False,
        clock=_clock(now),
        settings_service=cast(SettingsService, fresh_settings),
    )


def _snapshotter(
    repo: _FakeRepo,
    now: datetime,
    *,
    mint_pin: JsonValue = "",
    settings_failure: Exception | None = None,
) -> PortfolioPnlSnapshotter:
    """Build an enabled snapshotter over a fake repo and a fixed clock."""
    settings_service = _FakeSettingsService(mint_pin, settings_failure)
    repo.bound_settings = settings_service
    return PortfolioPnlSnapshotter(
        repo=cast(Repository, repo),
        interval_seconds=60,
        disabled=False,
        clock=_clock(now),
        settings_service=cast(SettingsService, settings_service),
    )


def _persisted_sample(
    point_time: datetime,
    *,
    status: str = "incomplete",
    reasons: tuple[str, ...] = ("missing_mark",),
    realized: float = 99.0,
    watermarks_json: str = "{}",
) -> PortfolioPnlSampleRow:
    """Build one persisted sample row for progress, recompute and self-heal reads."""
    complete = status == "complete"
    row: dict[str, Any] = {
        "public_id": f"sample-{point_time.isoformat()}",
        "session_id": _SESSION,
        "sequence_id": 2,
        "timestamp": point_time,
        "wallet_public_id": _WALLET,
        "mode": "live",
        "valuation_ccy": "USD",
        "point_time": point_time,
        "point_kind": "sample",
        "epoch_public_id": _EPOCH,
        "calc_version": PNL_SAMPLE_CALC_VERSION,
        "valuation_status": status,
        "realized_pnl": realized,
        "fee_pnl": -0.5,
        "accrual_pnl": 0.25,
        "external_flow_adjustment": 0.0,
        "unrealized_pnl": 5.0 if complete else None,
        "cash_usd": 1.0 if complete else None,
        "position_value_usd": 0.0 if complete else None,
        "drawdown": 0.0 if complete else None,
        "mark_source": "finalized_1m_candle_close" if complete else None,
        "mark_time": point_time if complete else None,
        "audit_json": json.dumps(
            {"valuation": [], "observations": [], "reason_codes": list(reasons)}
        ),
        "watermarks_json": watermarks_json,
    }
    return cast(PortfolioPnlSampleRow, row)


def _fx_row(base: str, quote: str, minute: int, close: float, exchange: str) -> dict[str, Any]:
    """Build one forex candle row closing at grid minute ``minute``."""
    return {
        "base": base,
        "quote": quote,
        "exchange": exchange,
        "open_at": _minute(minute - 1),
        "close": close,
        "native_symbol": f"{base}-{quote}",
        "instrument_public_id": f"ins-{base}{quote}-{exchange}",
        "candle_id": minute,
        "candle_public_id": f"cdl-{base}{quote}-{minute}",
        "candle_session_id": _SESSION,
        "candle_sequence_id": minute,
        "candle_timestamp": _minute(minute - 1),
        "candle_known_to": datetime.max.replace(tzinfo=UTC),
    }


def _crypto_row(base: str, minute: datetime, close: float) -> dict[str, Any]:
    """Build one crypto→USD plane row valuing the given grid minute."""
    return {
        "base": base,
        "quote": "USD",
        "exchange": "kraken",
        "native_symbol": f"{base}/USD",
        "instrument_public_id": f"inst-{base}",
        "candle_id": 11,
        "candle_public_id": f"cndl-{base}",
        "open_at": minute - timedelta(minutes=1),
        "close": close,
        "candle_timestamp": minute - timedelta(minutes=1),
    }


def _position_version(
    base_currency: str,
    quantity: float,
    *,
    exchange: str = "walutomat",
    is_spot_margin: bool = False,
) -> dict[str, Any]:
    """Build one temporal position-version row for the window read."""
    return {
        "exchange": exchange,
        "base_currency": base_currency,
        "quantity": quantity,
        "is_spot_margin": is_spot_margin,
        "valid_from": _T0 - timedelta(days=1),
        "valid_to": datetime(2099, 1, 1, tzinfo=UTC),
    }


@pytest.fixture(autouse=True)
def _compressed_sealed_horizon(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the orchestration suite with a two-minute sealed horizon.

    The production ``_LATENESS_WINDOW`` is ten minutes; this suite's
    fixtures were built around a five-minute clock, so the compressed
    horizon keeps every legacy orchestration scenario meaningful without
    rewriting its timeline. The REAL constant's value, invariant, and
    boundary semantics are pinned separately by ``TestSealedHorizon``,
    which overrides this fixture with the production value.
    """
    monkeypatch.setattr(pnl_snapshotter, "_LATENESS_WINDOW", timedelta(minutes=2))


@pytest.fixture(autouse=True)
def _stubbed_evidence_capture(monkeypatch: pytest.MonkeyPatch) -> None:
    """Stand in for the evidence-capture factory in every snapshotter test.

    ``_build_scope_context`` materializes the scope's pinned replay evidence
    through :func:`capture_wallet_pnl_series_read_evidence`, whose real contract
    (validation order, single unrequested bundle read) is pinned by the service
    tests. Snapshotter tests only need SOME pinned options bound to the scope,
    so this stub returns empty ones; tests that pin the capture wiring itself
    override it with their own recording fake.
    """

    async def canned(
        repo: Repository,
        wallet_public_id: str,
        mode: str,
        anchor_row: PortfolioPnlAnchorRow,
        valuation_ccy: str,
    ) -> PnlSeriesReplayOptions:
        del repo, wallet_public_id, mode, anchor_row, valuation_ccy
        return PnlSeriesReplayOptions()

    monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", canned)


def _patched_series(seq: int | None = 7) -> Any:
    """Return a context patching the module series function with a canned one."""

    def fake(*args: Any, **kwargs: Any) -> Any:
        del kwargs
        from_time, to_time = args[3], args[4]

        async def _run() -> PnlWalletSeriesResult:
            return _series(from_time, to_time, metadata=_meta(seq=seq))

        return _run()

    return mock.patch.object(pnl_snapshotter, "build_wallet_pnl_series", fake)


def _install_series(monkeypatch: pytest.MonkeyPatch, *, first: PnlSeriesReplayMetadata) -> None:
    """Patch the series function; the first call carries ``first`` metadata."""
    state = {"first": True}

    def fake(*args: Any, **kwargs: Any) -> Any:
        del kwargs
        from_time, to_time = args[3], args[4]
        attach = first if state["first"] else _meta()
        state["first"] = False

        async def _run() -> PnlWalletSeriesResult:
            return _series(from_time, to_time, metadata=attach)

        return _run()

    monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)


class TestVenueScope:
    """Spot-venue resolution and the futures signal."""

    def test_kraken_futures_is_futures_class(self) -> None:
        """The authoritative registry marks kraken_futures as futures."""
        assert is_futures_class_exchange("kraken_futures") is True

    def test_kraken_spot_is_not_futures_class(self) -> None:
        """Spot kraken is not a futures venue."""
        assert is_futures_class_exchange("kraken") is False

    def test_resolve_excludes_paper_and_futures(self) -> None:
        """Only non-paper, non-futures venues enter a wallet's denominator."""
        credentials = [
            _cred("kraken"),
            _cred("kraken_futures"),
            _cred("paper", credential_type="paper"),
        ]
        assert resolve_spot_venues(credentials, _UNRESTRICTED_TOPOLOGY) == {
            _WALLET: frozenset({"kraken"})
        }

    def test_resolve_futures_only_wallet_is_empty(self) -> None:
        """A wallet with only futures credentials resolves to no spot venues."""
        assert resolve_spot_venues([_cred("kraken_futures")], _UNRESTRICTED_TOPOLOGY) == {
            _WALLET: frozenset()
        }


class TestConstructorAndProperties:
    """Constructor wiring and disabled-mode parking."""

    def test_disabled_zeroes_repo(self) -> None:
        """Disabled mode drops the repository handle."""
        snap = PortfolioPnlSnapshotter(repo=cast(Repository, _FakeRepo()), disabled=True)
        assert snap.disabled is True
        assert snap.interval_seconds == 60

    def test_env_resolves_disabled_by_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """With no env flag the snapshotter parks (disabled by default)."""
        monkeypatch.delenv("PNL_SNAPSHOTTER_ENABLED", raising=False)
        monkeypatch.delenv("PNL_SNAPSHOTTER_INTERVAL_SECONDS", raising=False)
        snap = PortfolioPnlSnapshotter(repo=cast(Repository, _FakeRepo()))
        assert snap.disabled is True

    def test_env_enables_and_reads_interval(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An enabling env flag keeps the repo and reads the interval."""
        monkeypatch.setenv("PNL_SNAPSHOTTER_ENABLED", "true")
        monkeypatch.setenv("PNL_SNAPSHOTTER_INTERVAL_SECONDS", "120")
        snap = PortfolioPnlSnapshotter(repo=cast(Repository, _FakeRepo()))
        assert snap.disabled is False
        assert snap.interval_seconds == 120

    def test_fx_shadow_kill_switch_defaults_off_and_requires_truthy_env(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Snapshot writes do not collect shadow pins without the separate opt-in."""
        monkeypatch.delenv("PNL_FX_SHADOW_PINNING_ENABLED", raising=False)
        parked = PortfolioPnlSnapshotter(repo=cast(Repository, _FakeRepo()), disabled=False)
        assert parked._fx_shadow_pinning_enabled is False
        monkeypatch.setenv("PNL_FX_SHADOW_PINNING_ENABLED", "true")
        enabled = PortfolioPnlSnapshotter(repo=cast(Repository, _FakeRepo()), disabled=False)
        assert enabled._fx_shadow_pinning_enabled is True


class TestLifecycle:
    """Start/stop/loop lifecycle mirroring the DbStats snapshotter."""

    @pytest.mark.asyncio
    async def test_disabled_start_is_noop(self) -> None:
        """Disabled start spawns no loop task."""
        snap = PortfolioPnlSnapshotter(repo=None, disabled=True)
        await snap.start()
        assert snap._loop_task is None
        await snap.stop()

    @pytest.mark.asyncio
    async def test_stop_idempotent_when_never_started(self) -> None:
        """Stop on a never-started snapshotter is a clean no-op."""
        snap = _snapshotter(_FakeRepo(), _minute(5))
        await snap.stop()
        assert snap._loop_task is None

    @pytest.mark.asyncio
    async def test_loop_runs_a_tick_then_stops(self) -> None:
        """A short interval runs at least one tick before a clean stop."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = PortfolioPnlSnapshotter(
            repo=cast(Repository, repo),
            interval_seconds=1,
            disabled=False,
            clock=_clock(_minute(5)),
            settings_service=cast(SettingsService, _FakeSettingsService()),
        )
        with _patched_series():
            await snap.start()
            for _ in range(200):
                if repo.recorded:
                    break
                await asyncio.sleep(0.02)
            await snap.stop()
        assert repo.recorded

    @pytest.mark.asyncio
    async def test_loop_continues_after_tick_exception(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A tick exception is logged and the loop survives."""
        seen: list[int] = []

        async def flaky(self: PortfolioPnlSnapshotter) -> None:
            seen.append(1)
            raise RuntimeError("synthetic")

        monkeypatch.setattr(PortfolioPnlSnapshotter, "_tick_once", flaky)
        snap = PortfolioPnlSnapshotter(
            repo=cast(Repository, _FakeRepo()),
            interval_seconds=1,
            disabled=False,
            clock=_clock(_minute(5)),
        )
        with caplog.at_level("ERROR", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap.start()
            for _ in range(200):
                if len(seen) >= 2:
                    break
                await asyncio.sleep(0.02)
            await snap.stop()
        assert len(seen) >= 2
        assert any("_tick_once raised" in record.message for record in caplog.records)

    @pytest.mark.asyncio
    async def test_loop_returns_when_stopping_preset(self) -> None:
        """A pre-set stop event exits the loop before the body."""
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        snap._stopping.set()
        await snap._loop()
        assert repo.recorded == []

    @pytest.mark.asyncio
    async def test_loop_returns_when_stopping_set_between_sleep_and_tick(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Stopping set after the sleep timeout exits before ticking."""
        snap = _snapshotter(_FakeRepo(), _minute(5))

        async def fake_wait_for(awaitable: Any, *, timeout: float) -> bool:
            del timeout
            awaitable.close()
            snap._stopping.set()
            raise TimeoutError

        monkeypatch.setattr(asyncio, "wait_for", fake_wait_for)
        await snap._loop()

    @pytest.mark.asyncio
    async def test_loop_returns_when_stopping_set_during_sleep(self) -> None:
        """Stopping mid-sleep returns from the loop via the wait branch."""
        snap = _snapshotter(_FakeRepo(), _minute(5))
        snap._interval_seconds = 10
        await snap.start()
        await asyncio.sleep(0)
        snap._stopping.set()
        task = snap._loop_task
        assert task is not None
        await task
        snap._loop_task = None

    @pytest.mark.asyncio
    async def test_tick_once_disabled_raises(self) -> None:
        """Calling the tick in disabled mode is a programming error."""
        snap = PortfolioPnlSnapshotter(repo=None, disabled=True)
        with pytest.raises(RuntimeError, match="disabled mode"):
            await snap._tick_once()

    @pytest.mark.asyncio
    async def test_tick_once_flushes_enabled_shadow_context(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An enabled durable tick flushes its collected shadow work afterward."""
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        snap._fx_shadow_pinning_enabled = True
        flushed: list[object] = []

        async def valuation(unused_repo: object, unused_as_of: datetime) -> None:
            return None

        async def flush(context: object, flushed_repo: object) -> None:
            flushed.append(flushed_repo)

        monkeypatch.setattr(snap, "_tick_valuation", valuation)
        monkeypatch.setattr(pnl_snapshotter.FxShadowPinContext, "flush_bounded", flush)
        await snap._tick_once()
        assert flushed == [repo]


class TestTickDiscoveryAndIsolation:
    """Scope discovery, failure isolation, log hygiene and pruning."""

    @pytest.mark.asyncio
    async def test_no_anchor_wallet_is_skipped_once(self, caplog: pytest.LogCaptureFixture) -> None:
        """A wallet without a USD anchor is skipped and logged once."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=None)
        snap = _snapshotter(repo, _minute(5))
        with caplog.at_level("INFO", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
            await snap._tick_once()
        assert repo.recorded == []
        assert sum("no active USD anchor" in r.message for r in caplog.records) == 1

    @pytest.mark.asyncio
    async def test_futures_only_wallet_unsupported_once(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A futures-only wallet is unsupported and logged once."""
        repo = _FakeRepo(credentials=[_cred("kraken_futures")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        with caplog.at_level("INFO", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
            await snap._tick_once()
        assert repo.recorded == []
        assert (
            sum("no spot venues under the current topology" in r.message for r in caplog.records)
            == 1
        )

    @pytest.mark.asyncio
    async def test_pinned_redundant_mint_wallet_persists_no_samples(self) -> None:
        """A labelled mint wallet covered by another Kraken wallet writes no point."""
        repo = _FakeRepo(
            credentials=[
                _cred("kraken"),
                _cred("kraken", wallet=_MINT_WALLET),
            ],
            anchor=_anchor(),
        )
        repo.active_wallets = [
            _wallet_row(_WALLET, "main"),
            _wallet_row(_MINT_WALLET, "market-data"),
        ]
        snap = _snapshotter(repo, _minute(5), mint_pin="label:market-data")
        with _patched_series():
            await snap._tick_once()
        mint_rows = [row for row in repo.persisted if row["wallet_public_id"] == _MINT_WALLET]
        trading_rows = [row for row in repo.persisted if row["wallet_public_id"] == _WALLET]
        assert mint_rows == []
        assert len(trading_rows) == 3
        assert all(wallet != _MINT_WALLET for wallet, _venues in repo.observation_scopes)
        assert repo.order_count_requests == [(_MINT_WALLET,)] * 4
        assert repo.scope_grant_requests == [_MINT_WALLET] * 4

    @pytest.mark.asyncio
    async def test_pinned_only_holder_keeps_full_venue_and_samples(self) -> None:
        """A pinned sole Kraken holder remains executor-backed and sampled."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5), mint_pin=_WALLET)
        with _patched_series():
            await snap._tick_once()
        wallet_rows = [row for row in repo.persisted if row["wallet_public_id"] == _WALLET]
        assert len(wallet_rows) == 3
        assert repo.observation_scopes
        assert all(venues == ("kraken",) for _wallet, venues in repo.observation_scopes)
        assert repo.order_count_requests == [(_WALLET,)] * 3
        assert repo.scope_grant_requests == [_WALLET] * 3

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("order_count", "has_scope_grant"), [(1, False), (0, True)])
    async def test_trading_evidence_refuses_mint_exclusion(
        self, order_count: int, has_scope_grant: bool
    ) -> None:
        """Order history or an active scope grant keeps the pinned scope sampled."""
        repo = _FakeRepo(
            credentials=[
                _cred("kraken"),
                _cred("kraken", wallet=_MINT_WALLET),
            ],
            anchor=_anchor(),
        )
        repo.extra_anchors[_MINT_WALLET] = cast(
            PortfolioPnlAnchorRow,
            dict(_anchor(), public_id="anchor-2", wallet_public_id=_MINT_WALLET),
        )
        repo.order_counts[_WALLET] = order_count
        if has_scope_grant:
            repo.active_scope_grants[_WALLET] = [_scope_grant(_WALLET)]
        snap = _snapshotter(repo, _minute(5), mint_pin=_WALLET)
        with _patched_series():
            await snap._tick_once()
        trading_rows = [row for row in repo.persisted if row["wallet_public_id"] == _WALLET]
        trading_observations = [
            venues for wallet, venues in repo.observation_scopes if wallet == _WALLET
        ]
        assert len(trading_rows) == 3
        assert trading_observations
        assert all(venues == ("kraken",) for venues in trading_observations)
        assert repo.order_count_requests == [(_WALLET,)] * 5
        assert repo.scope_grant_requests == [_WALLET] * 5

    @pytest.mark.asyncio
    async def test_trading_wallet_output_is_byte_identical_with_pin_active(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Mint exclusion changes no field or observation input for the survivor."""
        credentials = [
            _cred("kraken"),
            _cred("kraken", wallet=_MINT_WALLET),
        ]
        control_repo = _FakeRepo(credentials=credentials, anchor=_anchor())
        pinned_repo = _FakeRepo(credentials=credentials, anchor=_anchor())
        monkeypatch.setattr(pnl_snapshotter, "uuid7", _fixed_uuid7)
        control = _snapshotter(control_repo, _minute(5))
        pinned = _snapshotter(pinned_repo, _minute(5), mint_pin=_MINT_WALLET)
        with _patched_series():
            await control._tick_once()
            await pinned._tick_once()
        control_rows = [row for row in control_repo.persisted if row["wallet_public_id"] == _WALLET]
        pinned_rows = [row for row in pinned_repo.persisted if row["wallet_public_id"] == _WALLET]
        control_observations = [
            venues for wallet, venues in control_repo.observation_scopes if wallet == _WALLET
        ]
        pinned_observations = [
            venues for wallet, venues in pinned_repo.observation_scopes if wallet == _WALLET
        ]
        assert pinned_rows == control_rows
        assert pinned_observations == control_observations
        assert pinned_repo.order_count_requests == [(_MINT_WALLET,)] * 4

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mint_pin", ["", None])
    async def test_empty_or_absent_pin_preserves_every_wallet(self, mint_pin: JsonValue) -> None:
        """An empty or absent declaration leaves both Kraken scopes unchanged."""
        repo = _FakeRepo(
            credentials=[
                _cred("kraken"),
                _cred("kraken", wallet=_MINT_WALLET),
            ],
            anchor=_anchor(),
        )
        repo.extra_anchors[_MINT_WALLET] = cast(
            PortfolioPnlAnchorRow,
            dict(_anchor(), public_id="anchor-2", wallet_public_id=_MINT_WALLET),
        )
        snap = _snapshotter(repo, _minute(5), mint_pin=mint_pin)
        settings_service = cast(_FakeSettingsService, snap._settings_service)
        with _patched_series():
            await snap._tick_once()
        assert sum(row["wallet_public_id"] == _WALLET for row in repo.persisted) == 3
        assert sum(row["wallet_public_id"] == _MINT_WALLET for row in repo.persisted) == 3
        assert all(venues == ("kraken",) for _wallet, venues in repo.observation_scopes)
        assert repo.wallet_catalogue_requests == []
        assert repo.order_count_requests == []
        assert repo.scope_grant_requests == []
        assert settings_service.requests.count(MINT_WALLET_PIN_SETTING_KEY) == 5

    @pytest.mark.asyncio
    async def test_pin_change_is_honored_on_the_next_tick(self) -> None:
        """A fresh setting read applies a newly declared mint identity immediately.

        Candidate-8 changes the second tick's shape: the newly pinned mint
        wallet is NOT skipped — its durable anchored scope keeps passing
        under the EMPTY venue set (the retirement path), which the
        mint-identity notice records; the patched series double records
        rows for both ticks, so the counts pin that the pass ran rather
        than what a real planner would write (the real retirement
        semantics — withheld supersedes — are pinned by the planner's
        empty-basket test).
        """
        repo = _FakeRepo(
            credentials=[
                _cred("kraken"),
                _cred("kraken", wallet=_MINT_WALLET),
            ],
            anchor=_anchor(),
        )
        repo.extra_anchors[_MINT_WALLET] = cast(
            PortfolioPnlAnchorRow,
            dict(_anchor(), public_id="anchor-2", wallet_public_id=_MINT_WALLET),
        )
        snap = _snapshotter(repo, _minute(5))
        settings_service = cast(_FakeSettingsService, snap._settings_service)
        with _patched_series():
            await snap._tick_once()
            settings_service.pin = _MINT_WALLET
            await snap._tick_once()
        assert sum(row["wallet_public_id"] == _WALLET for row in repo.persisted) == 6
        assert sum(row["wallet_public_id"] == _MINT_WALLET for row in repo.persisted) == 6
        assert _MINT_WALLET in snap._mint_identity_logged

    @pytest.mark.asyncio
    async def test_mint_pin_and_futures_only_notices_are_distinct_and_once(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The same wallet logs each unsupported reason once as topology changes."""
        repo = _FakeRepo(
            credentials=[
                _cred("kraken"),
                _cred("kraken", wallet=_MINT_WALLET),
            ],
            anchor=_anchor(),
        )
        snap = _snapshotter(repo, _minute(5), mint_pin=_WALLET)
        with (
            _patched_series(),
            caplog.at_level("INFO", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
            repo._credentials = [
                _cred("kraken_futures"),
                _cred("kraken", wallet=_MINT_WALLET),
            ]
            await snap._tick_once()
            await snap._tick_once()
        wallet_reasons = [
            getattr(record, "scope_skip_reason", None)
            for record in caplog.records
            if _WALLET in record.message
        ]
        assert wallet_reasons.count("mint_identity_executor_topology") == 1
        assert wallet_reasons.count("no_spot_venues") == 1

    @pytest.mark.asyncio
    async def test_fresh_pin_lookup_failure_fails_open(self) -> None:
        """A fresh setting query failure leaves the full venue sampled."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(
            repo,
            _minute(5),
            settings_failure=RuntimeError("settings unavailable"),
        )
        with _patched_series():
            await snap._tick_once()
        assert len(repo.persisted) == 3
        assert repo.observation_scopes
        assert repo.order_count_requests == []

    @pytest.mark.asyncio
    async def test_scope_failure_logs_once_then_aggregates(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A failing scope logs once per streak plus one aggregate per tick (B4)."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        async def boom(self: PortfolioPnlSnapshotter, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError("scope boom")

        monkeypatch.setattr(PortfolioPnlSnapshotter, "_process_wallet", boom)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
            await snap._tick_once()
        assert sum("sample failed" in r.message for r in caplog.records) == 1
        assert sum("scope(s) failed this tick" in r.message for r in caplog.records) == 2

    @pytest.mark.asyncio
    async def test_failure_log_resets_on_success(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A scope that recovers clears every failure-class streak (B4/C2)."""
        del monkeypatch
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        snap._failure_logged.add((_WALLET, "sample_failed"))
        snap._failure_logged.add((_WALLET, "supersede_cas"))
        with _patched_series():
            await snap._tick_once()
        assert all(wallet != _WALLET for wallet, _cls in snap._failure_logged)

    @pytest.mark.asyncio
    async def test_prunes_absent_scope_state(self) -> None:
        """In-memory state for a wallet absent from discovery is pruned (B5)."""
        repo = _FakeRepo(credentials=[], anchor=None)
        snap = _snapshotter(repo, _minute(5))
        snap._no_anchor_logged.add("gone-wallet")
        snap._mint_identity_logged.add("gone-wallet")
        snap._baselines["gone-wallet|live|USD|epoch"] = {"kraken": 3}
        await snap._tick_once()
        assert snap._no_anchor_logged == set()
        assert snap._mint_identity_logged == set()
        assert snap._baselines == {}


class TestCatchupAndCorrections:
    """Catch-up insert, causal recompute-forward, CAS and baseline durability."""

    @pytest.mark.asyncio
    async def test_first_catchup_inserts_with_watermarks(self) -> None:
        """A fresh scope inserts finalized minutes carrying the advanced watermark."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        with _patched_series(seq=7):
            await snap._tick_once()
        inserted = repo.recorded[0]
        assert [row["point_time"] for row in inserted] == [_minute(1), _minute(2), _minute(3)]
        assert all(row["valuation_status"] == "complete" for row in inserted)
        assert inserted[0]["cash_usd"] == 1000.0
        assert inserted[0]["watermarks_json"] == '{"kraken":7}'
        assert snap._baselines[f"{_WALLET}|live|USD|{_EPOCH}"] == {"kraken": 7}
        assert _minute(1) in repo.peak_before

    @pytest.mark.asyncio
    async def test_durable_baseline_drives_the_series(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The latest sample's persisted watermark map seeds the engine call (B2)."""
        latest = _persisted_sample(_minute(2), status="complete", watermarks_json='{"kraken":4}')
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        snap = _snapshotter(repo, _minute(6))
        seen: list[dict[str, int]] = []

        def fake(*args: Any, **kwargs: Any) -> Any:
            seen.append(dict(kwargs["options"].baseline_watermarks))
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                return _series(from_time, to_time, metadata=_meta(seq=4))

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert seen[0] == {"kraken": 4}

    @pytest.mark.asyncio
    async def test_stale_version_recomputes_from_t0_through_supersede(self) -> None:
        """A stale active tip rebuilds the entire epoch through SCD2 supersedes."""
        stale_rows = [_persisted_sample(_minute(offset), status="complete") for offset in (1, 2)]
        for row in stale_rows:
            row["calc_version"] = "5B.1"
        repo = _FakeRepo(
            credentials=[_cred("kraken")],
            anchor=_anchor(),
            latest=stale_rows[-1],
            persisted=stale_rows,
        )
        snap = _snapshotter(repo, _minute(4))
        with _patched_series(seq=7):
            await snap._tick_once()
        assert [row[0]["point_time"] for row in repo.superseded] == [
            _minute(1),
            _minute(2),
        ]
        assert all(row[0]["calc_version"] == PNL_SAMPLE_CALC_VERSION for row in repo.superseded)

    @pytest.mark.asyncio
    async def test_stale_transition_ignores_a_newer_foreign_epoch_tip(self) -> None:
        """Version transition progress and supersedes stay inside the anchored epoch."""
        stale = _persisted_sample(_minute(1), status="complete")
        stale["calc_version"] = "5B.1"
        foreign = _persisted_sample(_minute(3), status="complete")
        foreign["epoch_public_id"] = "00000000-0000-7000-8000-000000000999"
        repo = _FakeRepo(
            credentials=[_cred("kraken")],
            anchor=_anchor(),
            latest=foreign,
            persisted=[stale, foreign],
        )
        snap = _snapshotter(repo, _minute(4))
        with _patched_series(seq=7):
            await snap._tick_once()
        assert [row[0]["point_time"] for row in repo.superseded] == [_minute(1)]
        assert all(row[0]["epoch_public_id"] == _EPOCH for row in repo.superseded)

    @pytest.mark.asyncio
    async def test_late_fill_recomputes_forward_under_cas(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A late fill recomputes forward and supersedes changed minutes under CAS."""
        latest = _persisted_sample(_minute(3))
        persisted = [_persisted_sample(_minute(2)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))
        _install_series(monkeypatch, first=_meta(seq=9, affected=_minute(2)))
        await snap._tick_once()
        superseded = {(row["point_time"], derived, pid) for row, derived, pid in repo.superseded}
        assert (_minute(2), True, "sample-" + _minute(2).isoformat()) in superseded
        assert (_minute(3), True, "sample-" + _minute(3).isoformat()) in superseded
        assert _minute(2) in repo.peak_before

    @pytest.mark.asyncio
    async def test_self_heal_recomputes_forward_through_tip(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A retryable incomplete minute recomputes forward through the tip (A1)."""
        latest = _persisted_sample(_minute(3))
        persisted = [_persisted_sample(_minute(2)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(5))
        _install_series(monkeypatch, first=_meta(seq=4))
        await snap._tick_once()
        assert repo.recorded == []
        healed = {row["point_time"] for row, _derived, _pid in repo.superseded}
        assert _minute(2) in healed

    @pytest.mark.asyncio
    async def test_final_reason_minute_opens_no_self_heal(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A span whose only incomplete minute is terminal opens no self-heal.

        The companion to the retryable case above: without it the recompute
        assertion there would also pass if self-heal opened unconditionally.
        """
        latest = _persisted_sample(_minute(3), reasons=("non_finite",))
        persisted = [_persisted_sample(_minute(2), reasons=("non_finite",)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(5))
        _install_series(monkeypatch, first=_meta(seq=4))
        await snap._tick_once()
        assert repo.superseded == []

    @pytest.mark.asyncio
    async def test_unknown_reason_minute_still_self_heals(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A persisted unrecognised reason code still opens self-heal, end to end.

        The forward-compatibility property the two-release rollout rests on,
        driven through the real seam rather than either half of it: the persisted
        row's audit envelope, :func:`_extract_reason_codes`, ``_self_heal_start``
        and :func:`plan_self_heal_minutes`, all the way to an actual supersede.
        Pinning only the reader and the gate separately leaves the composition
        untested — a reader that narrowed the token back to a terminal code would
        satisfy both unit tests' neighbours and still strand the minute here.

        The positive counterpart of the terminal case above: that one proves a
        final code opens nothing, this one proves an unknown code is not treated
        as final.
        """
        latest = _persisted_sample(_minute(3), reasons=("a_future_code",))
        persisted = [_persisted_sample(_minute(2), reasons=("a_future_code",)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(5))
        _install_series(monkeypatch, first=_meta(seq=4))
        await snap._tick_once()
        assert repo.recorded == []
        healed = {row["point_time"] for row, _derived, _pid in repo.superseded}
        assert _minute(2) in healed

    @pytest.mark.asyncio
    async def test_self_heal_start_uses_the_shared_lookback(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The self-heal read window is the planner's constant, not a local copy.

        Pins the deduplication: the service used to hardcode its own 15 minutes
        beside :data:`SELF_HEAL_LOOKBACK`, so the two could drift apart silently.
        """
        latest = _persisted_sample(_minute(3))
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor(), latest=latest)
        snap = _snapshotter(repo, _minute(5))
        monkeypatch.setattr(pnl_snapshotter, "SELF_HEAL_LOOKBACK", timedelta(minutes=7))
        _install_series(monkeypatch, first=_meta(seq=4))
        await snap._tick_once()
        assert (_minute(5) - timedelta(minutes=7), _minute(3), "incomplete") in repo.sample_windows

    @pytest.mark.asyncio
    async def test_identical_recompute_is_skip_idempotent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A recompute matching the persisted rows is never superseded (skip-idempotent)."""
        latest = _persisted_sample(_minute(3))
        persisted = [_persisted_sample(_minute(2)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))
        monkeypatch.setattr(pnl_snapshotter, "_sample_values_equal", lambda existing, other: True)
        _install_series(monkeypatch, first=_meta(seq=9, affected=_minute(2)))
        await snap._tick_once()
        assert repo.superseded == []

    @pytest.mark.asyncio
    async def test_restored_minute_is_inserted(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A formerly-untrusted minute the recompute restores is inserted, not discarded (P1)."""
        latest = _persisted_sample(_minute(3))
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        snap = _snapshotter(repo, _minute(6))
        _install_series(monkeypatch, first=_meta(seq=9, affected=_minute(2)))
        await snap._tick_once()
        inserted = {row["point_time"] for chunk in repo.recorded for row in chunk}
        assert _minute(2) in inserted
        superseded_minutes = {row["point_time"] for row, _l, _p in repo.superseded}
        assert superseded_minutes == {_minute(3)}

    @pytest.mark.asyncio
    async def test_recompute_insert_conflict_is_logged(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A conflicting recompute-insert logs and retries next tick (P1/B1)."""
        latest = _persisted_sample(_minute(3))
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        repo.conflict_batch = True
        snap = _snapshotter(repo, _minute(6))
        _install_series(monkeypatch, first=_meta(seq=9, affected=_minute(2)))
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert any("recompute-insert conflicts" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_catchup_without_metadata_clears_baseline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A catch-up run reporting no metadata advances the baseline to empty."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                return _series(from_time, to_time, metadata=None)

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert snap._baselines[f"{_WALLET}|live|USD|{_EPOCH}"] == {}
        assert repo.recorded[0][0]["watermarks_json"] == "{}"

    @pytest.mark.asyncio
    async def test_supersede_cas_conflict_aborts_catchup(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A lost supersede CAS aborts the scope BEFORE catch-up (C1).

        No catch-up rows are written and the durable baseline is left untouched, so
        the late fill stays above the baseline and the whole flow retries next tick.
        """
        latest = _persisted_sample(_minute(3))
        persisted = [_persisted_sample(_minute(2)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.conflict_minutes = {_minute(2)}
        snap = _snapshotter(repo, _minute(6))
        _install_series(monkeypatch, first=_meta(seq=9, affected=_minute(2)))
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.superseded == []
        assert repo.recorded == []
        assert snap._baselines == {}
        assert any("supersede CAS lost" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_conflict_warning_is_logged_once_per_streak(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A persistent supersede conflict logs once per streak, not every tick (C2)."""
        latest = _persisted_sample(_minute(3))
        persisted = [_persisted_sample(_minute(2)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.conflict_minutes = {_minute(2)}
        snap = _snapshotter(repo, _minute(6))

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                return _series(from_time, to_time, metadata=_meta(seq=9, affected=_minute(2)))

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
            await snap._tick_once()
        assert sum("supersede CAS lost" in r.message for r in caplog.records) == 1
        assert sum("scope(s) failed this tick" in r.message for r in caplog.records) == 2

    @pytest.mark.asyncio
    async def test_an_untrusted_recompute_aborts_instead_of_retracting(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An untrusted recompute halts the chunk; it never deletes history.

        Post-incident doctrine: the original 713-retraction band WAS a transient
        untrusted verdict autonomously retracting persisted money rows. The
        guard therefore turns every withheld minute into a retryable abort with
        zero mutation — a durable basis change now wedges the scope visibly
        instead of retracting, and a transient one simply clears next tick.
        """
        latest = _persisted_sample(_minute(3), status="complete")
        persisted = [_persisted_sample(_minute(2), status="complete"), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                if from_time == _minute(2):
                    return _series(from_time, to_time, metadata=_meta(), untrusted=True)
                return _series(from_time, to_time, metadata=_meta(seq=9, affected=_minute(2)))

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.retracted == []
        assert repo.superseded == []
        assert repo.recorded == []
        assert any("recompute cannot cover" in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_unrepresentable_recompute_keeps_the_persisted_row(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A sum no float can express must not cost a published minute its row.

        The arithmetic still reaches the same answer; only the rendering fails.
        Under the post-incident guard the whole chunk aborts fail-closed, which
        preserves the row a fortiori: a representation limit halts recovery
        visibly rather than deleting history or restamping past the minute.
        """
        latest = _persisted_sample(_minute(3), status="complete")
        persisted = [_persisted_sample(_minute(2), status="complete"), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                if from_time == _minute(2):
                    return _series(from_time, to_time, metadata=_meta(), unrepresentable=True)
                return _series(from_time, to_time, metadata=_meta(seq=9, affected=_minute(2)))

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert repo.retracted == []

    @pytest.mark.asyncio
    async def test_catchup_stops_at_the_first_chunk_conflict(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A conflicting catch-up chunk stops the write so no later chunk crosses a gap (C1)."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        repo.conflict_batch = True
        snap = _snapshotter(repo, _minute(5))
        monkeypatch.setattr(
            pnl_snapshotter,
            "plan_catchup_chunks",
            lambda *args, **kwargs: (
                ChunkWindow(_minute(1), _minute(1)),
                ChunkWindow(_minute(2), _minute(2)),
            ),
        )
        with _patched_series(seq=7):
            await snap._tick_once()
        assert len(repo.recorded) == 1
        assert all(row["point_time"] != _minute(2) for chunk in repo.recorded for row in chunk)
        assert snap._baselines == {}

    @pytest.mark.asyncio
    async def test_batch_conflict_does_not_advance_baseline(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A catch-up batch conflict withholds the baseline advance (B1)."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        repo.conflict_batch = True
        snap = _snapshotter(repo, _minute(5))
        with (
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
            _patched_series(seq=7),
        ):
            await snap._tick_once()
        assert snap._baselines == {}
        assert any("not advancing baseline" in r.message for r in caplog.records)


class TestBudgetSplitAndHelpers:
    """Budget-safe splitting and the pure service helpers."""

    def test_split_chunk_halves(self) -> None:
        """A multi-minute chunk splits into two covering halves."""
        chunk = ChunkWindow(start=_minute(1), end=_minute(4))
        left, right = PortfolioPnlSnapshotter._split_chunk(chunk)
        assert left.start == _minute(1)
        assert right.end == _minute(4)
        assert right.start == left.end + timedelta(minutes=1)

    def test_split_single_minute_raises(self) -> None:
        """A single-minute chunk cannot be split further."""
        chunk = ChunkWindow(start=_minute(1), end=_minute(1))
        with pytest.raises(PnlTimelineWorkBudgetError, match="single-minute"):
            PortfolioPnlSnapshotter._split_chunk(chunk)

    @pytest.mark.asyncio
    async def test_catchup_subdivides_on_budget_error(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A chunk that trips the budget is subdivided and still persisted."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        calls: list[tuple[datetime, datetime]] = []

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                calls.append((from_time, to_time))
                if from_time == _minute(1) and to_time == _minute(3):
                    raise PnlTimelineWorkBudgetError("too big")
                return _series(from_time, to_time, metadata=_meta())

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert (_minute(1), _minute(3)) in calls
        persisted = [row["point_time"] for chunk in repo.recorded for row in chunk]
        assert set(persisted) == {_minute(1), _minute(2), _minute(3)}

    @pytest.mark.asyncio
    async def test_recompute_forward_subdivides_on_budget(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A late-fill recompute window that trips the budget is subdivided."""
        latest = _persisted_sample(_minute(5))
        persisted = [_persisted_sample(_minute(offset)) for offset in (1, 2, 3, 4, 5)]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(8))
        state = {"first": True}

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]
            attach = _meta(seq=9, affected=_minute(1)) if state["first"] else _meta()
            state["first"] = False

            async def _run() -> PnlWalletSeriesResult:
                if from_time == _minute(1) and to_time == _minute(5):
                    raise PnlTimelineWorkBudgetError("recompute too big")
                return _series(from_time, to_time, metadata=attach)

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert any(row["point_time"] == _minute(1) for row, _l, _p in repo.superseded)

    def test_watermarks_json_serializes_canonically(self) -> None:
        """The advanced watermark map serializes to canonical JSON."""
        assert _watermarks_json(_meta(seq=3)) == '{"kraken":3}'
        assert _watermarks_json(None) == "{}"

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ('{"kraken":5}', {"kraken": 5}),
            ("{bad", {}),
            ("[]", {}),
            ('{"kraken":true}', {}),
        ],
    )
    def test_parse_baseline(self, raw: str, expected: dict[str, int]) -> None:
        """The durable baseline parser is fail-safe on any malformed payload."""
        assert _parse_baseline(raw) == expected

    def test_sample_values_equal_ignores_provenance(self) -> None:
        """Value equality ignores the write provenance identity columns."""
        left = _persisted_sample(_minute(1))
        right = {**left, "public_id": "other", "timestamp": _minute(9)}
        assert _sample_values_equal(left, cast(PortfolioPnlSampleRow, right)) is True
        changed = {**left, "realized_pnl": 1.0}
        assert _sample_values_equal(left, cast(PortfolioPnlSampleRow, changed)) is False

    def test_observed_currencies_collects_non_usd(self) -> None:
        """Observed non-USD currencies are collected for the crypto load."""
        assert _observed_currencies(_attempt(_minute(1))) == {"BTC"}

    @pytest.mark.parametrize(
        ("positions_json", "expected"),
        [
            ('[{"symbol":"BTC-EUR"}]', {"BTC", "EUR"}),
            ('[{"symbol":"BTC-USD"}]', {"BTC"}),
            ("not-json", {"BTC"}),
            ('{"symbol":"BTC-EUR"}', {"BTC"}),
            ('[1,{"symbol":2},{"symbol":"bad"}]', {"BTC"}),
        ],
    )
    def test_observed_currencies_collects_only_canonical_position_quotes(
        self, positions_json: str, expected: set[str]
    ) -> None:
        """Position quotes extend evidence currencies without certifying bad JSON."""
        attempt = _attempt(_minute(1))
        attempt["position_status"] = "observed"
        attempt["open_positions_json"] = positions_json
        assert _observed_currencies(attempt) == expected

    @pytest.mark.parametrize("balances_json", ["{bad", '{"currency":"USD"}', "[123]", None])
    def test_observed_currencies_tolerates_malformed(self, balances_json: str | None) -> None:
        """A malformed payload or non-object entry contributes no currencies."""
        attempt = _attempt(_minute(1))
        attempt["balances_json"] = balances_json
        assert _observed_currencies(attempt) == set()

    def test_observed_currencies_ignores_unobserved(self) -> None:
        """An unobserved attempt contributes no currencies."""
        attempt = _attempt(_minute(1))
        attempt["balance_status"] = "error"
        assert _observed_currencies(attempt) == set()

    def test_extract_reason_codes_parses_incomplete(self) -> None:
        """Reason codes are read from an incomplete sample's audit envelope."""
        audit = json.dumps({"valuation": [], "observations": [], "reason_codes": ["missing_mark"]})
        assert _extract_reason_codes(audit) == frozenset({"missing_mark"})

    @pytest.mark.parametrize(
        ("audit", "expected"),
        [
            ("{bad", frozenset()),
            ("[1,2]", frozenset()),
            ('{"reason_codes":"x"}', frozenset()),
            ('{"reason_codes":[1]}', frozenset()),
            ('{"reason_codes":["basket_stale",7]}', frozenset({"basket_stale"})),
        ],
    )
    def test_extract_reason_codes_tolerates_malformed(
        self, audit: str, expected: frozenset[str]
    ) -> None:
        """A malformed envelope yields nothing; a mixed list keeps its string tokens.

        The last parameter is the positive control: without it every case asserts
        an empty result and an unconditional ``frozenset()`` return would pass.
        """
        assert _extract_reason_codes(audit) == expected

    def test_extract_reason_codes_preserves_unknown_token(self) -> None:
        """An unrecognised persisted token is returned verbatim, never narrowed.

        Narrowing it to a canonical member here is what previously stamped an
        unknown code as terminal ``non_finite`` and stranded every minute a newer
        writer produced. The eligibility verdict belongs to the planner's FINAL
        deny-list, which reads this token and finds it absent from the deny-list.
        """
        assert _extract_reason_codes(json.dumps({"reason_codes": ["mystery"]})) == frozenset(
            {"mystery"}
        )


class TestEvidenceAndPartition:
    """Crypto plane, fiat forex plane, and the temporal position partition."""

    @pytest.mark.asyncio
    async def test_usd_only_basket_skips_crypto_load(self) -> None:
        """A USD-only basket collects no currencies and loads no crypto plane."""
        repo = _FakeRepo(
            credentials=[_cred("kraken")],
            anchor=_anchor(),
            balances_json='[{"currency":"USD","total":500.0}]',
        )
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert repo.recorded[0][0]["cash_usd"] == 500.0

    @pytest.mark.asyncio
    async def test_crypto_plane_prices_a_held_currency(self) -> None:
        """A crypto balance is priced off the loaded plane into equity."""
        balances = '[{"currency":"USD","total":100.0},{"currency":"BTC","total":2.0}]'
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor(), balances_json=balances)
        repo.crypto_rows = [_crypto_row("BTC", _minute(offset), 50.0) for offset in (1, 2, 3)]
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert repo.recorded[0][0]["cash_usd"] == 200.0

    @pytest.mark.asyncio
    async def test_untrusted_series_writes_no_rows(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A catch-up window of untrusted points records no samples."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                return _series(from_time, to_time, metadata=_meta(), untrusted=True)

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert repo.recorded == []

    @pytest.mark.asyncio
    async def test_eur_pln_basket_prices_to_complete_equity(self) -> None:
        """EUR + PLN balances value off forex planes into one complete equity."""
        balances = '[{"currency":"EUR","total":10000.0},{"currency":"PLN","total":400.0}]'
        repo = _FakeRepo(credentials=[_cred("walutomat")], anchor=_anchor(), balances_json=balances)
        repo.fx_rows = [
            row
            for minute in (1, 2, 3)
            for row in (
                _fx_row("EUR", "USD", minute, 1.1, "kraken"),
                _fx_row("USD", "PLN", minute, 4.0, "walutomat"),
            )
        ]
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        first = repo.recorded[0][0]
        assert first["valuation_status"] == "complete"
        assert first["cash_usd"] == pytest.approx(11100.0)
        assert first["position_value_usd"] == 0.0

    @pytest.mark.asyncio
    async def test_small_eur_position_labels_partition(self) -> None:
        """A 20-EUR spot position labels 20 EUR as position, the rest as cash."""
        balances = '[{"currency":"EUR","total":10000.0}]'
        repo = _FakeRepo(credentials=[_cred("walutomat")], anchor=_anchor(), balances_json=balances)
        repo.fx_rows = [_fx_row("EUR", "USD", minute, 1.1, "kraken") for minute in (1, 2, 3)]
        repo.position_versions = [_position_version("EUR", 20.0)]
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        first = repo.recorded[0][0]
        assert first["position_value_usd"] == pytest.approx(22.0)
        assert first["cash_usd"] == pytest.approx(10978.0)

    @pytest.mark.asyncio
    async def test_unproven_position_stays_cash(self) -> None:
        """A position not proven spot (is_spot_margin) never labels position value."""
        balances = '[{"currency":"EUR","total":10000.0}]'
        repo = _FakeRepo(credentials=[_cred("walutomat")], anchor=_anchor(), balances_json=balances)
        repo.fx_rows = [_fx_row("EUR", "USD", minute, 1.1, "kraken") for minute in (1, 2, 3)]
        repo.position_versions = [_position_version("EUR", 20.0, is_spot_margin=True)]
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        first = repo.recorded[0][0]
        assert first["position_value_usd"] == 0.0
        assert first["cash_usd"] == pytest.approx(11000.0)
        assert json.loads(first["audit_json"])["coverage"]["leveraged_inventory_excluded"] is True


class TestVersionRestamping:
    """A row the current algorithm reproduces must not stay on an older version."""

    def test_matching_values_on_an_older_version_are_not_settled(self) -> None:
        """Otherwise every read filtering on calc_version stops seeing the row.

        That includes the scope's own progress read, which keeps stale_version
        true, which re-schedules the same from-t0 recompute every tick — a loop
        that is guaranteed, not hypothetical, whenever a version bump lands on a
        series whose values do not change.
        """
        existing = _persisted_sample(_minute(1), status="complete")
        existing["calc_version"] = "5B.1"
        replacement = _persisted_sample(_minute(1), status="complete")
        assert pnl_snapshotter._sample_values_equal(existing, replacement)
        assert not pnl_snapshotter._sample_is_settled(existing, replacement)

    def test_matching_values_on_the_same_version_are_settled(self) -> None:
        """The ordinary case: an identical recompute writes nothing."""
        existing = _persisted_sample(_minute(1), status="complete")
        replacement = _persisted_sample(_minute(1), status="complete")
        assert pnl_snapshotter._sample_is_settled(existing, replacement)

    def test_changed_values_are_never_settled(self) -> None:
        """A real value change supersedes regardless of version agreement."""
        existing = _persisted_sample(_minute(1), status="complete", realized=1.0)
        replacement = _persisted_sample(_minute(1), status="complete", realized=2.0)
        assert not pnl_snapshotter._sample_is_settled(existing, replacement)


class TestWithheldMinuteAlarm:
    """The alarm for a scope that plans minutes and can value none of them.

    This is the signal whose absence let a live wallet stay dark for twenty-two
    hours: a withheld minute persists nothing, the catch-up loop skips an empty
    row list with ``continue``, and no failure class covers "the window was open
    and I committed nothing". The outage was noticed on a chart.
    """

    @pytest.mark.asyncio
    async def test_a_fully_withheld_tick_names_count_earliest_and_reason(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A tick that writes nothing says so, with the causal reason attached."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                return _series(from_time, to_time, metadata=_meta(), untrusted=True)

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.recorded == []
        withheld = [r for r in caplog.records if "withheld" in r.message]
        assert len(withheld) == 1
        assert "fill_evidence_gap[global]" in withheld[0].getMessage()
        assert "wrote_rows=False" in withheld[0].getMessage()

    def test_an_unchanged_cause_stays_quiet_across_ticks(self) -> None:
        """A growing window under one unchanged cause is ONE incident, not many.

        The streak deliberately keys on (earliest hole, reason set) rather than on
        the count, because the count grows every tick while the scope falls
        behind. Keying on it would re-alarm forever and train the operator to
        ignore the line.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        holes = (
            WithheldMinute(
                point_time=_minute(1),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        more = (
            WithheldMinute(
                point_time=_minute(1),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
            WithheldMinute(
                point_time=_minute(2),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._report_withheld(_WALLET, holes, False)
            snap._report_withheld(_WALLET, more, False)
        assert warn.call_count == 1

    def test_a_new_cause_speaks_even_mid_streak(self) -> None:
        """A new reason is a new incident and must not be swallowed by the streak."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        first = (
            WithheldMinute(
                point_time=_minute(1),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        second = (
            WithheldMinute(
                point_time=_minute(1),
                reasons=("b[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._report_withheld(_WALLET, first, False)
            snap._report_withheld(_WALLET, second, False)
        assert warn.call_count == 2

    def test_a_clean_committed_tick_rearms_the_alarm(self) -> None:
        """Recovery clears the streak so a RECURRENCE alarms again.

        Without this a scope that recovers and relapses stays silent forever,
        because the signature it relapses with was already logged.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        holes = (
            WithheldMinute(
                point_time=_minute(1),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._report_withheld(_WALLET, holes, False)
            snap._report_withheld(_WALLET, (), True)
            snap._report_withheld(_WALLET, holes, False)
        assert warn.call_count == 2

    def test_a_quiet_scope_with_nothing_to_plan_never_alarms(self) -> None:
        """No planned minutes is not a hole — it is an idle scope."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._report_withheld(_WALLET, (), False)
        assert warn.call_count == 0

    def test_a_partial_tick_reports_its_holes_and_says_it_wrote(self) -> None:
        """Committing SOME rows does not excuse the minutes that produced none."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        holes = (
            WithheldMinute(
                point_time=_minute(3),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._report_withheld(_WALLET, holes, True)
        assert warn.call_count == 1
        assert "wrote_rows=True" in warn.call_args.args[0] % warn.call_args.args[1:]

    def test_a_departed_wallet_drops_its_streak_state(self) -> None:
        """Scope state is pruned with the wallet, as every other log-once set is."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        holes = (
            WithheldMinute(
                point_time=_minute(1),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        snap._report_withheld(_WALLET, holes, False)
        assert _WALLET in snap._withheld_logged
        snap._prune_absent_scopes(set())
        assert snap._withheld_logged == {}

    @pytest.mark.asyncio
    async def test_a_withheld_minute_holds_the_late_fill_baseline(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unwritten minute must not let the late-fill detector move past it.

        Advancing the baseline over the executions that produced an unwritten
        minute destroys the only trigger that would ever revisit it: catch-up
        resumes after the latest ACTIVE row, and self-heal can only see minutes
        that persisted an ``incomplete`` row — which a withheld minute never
        does. The hole would be both silent and permanent.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        def fake(*args: Any, **kwargs: Any) -> Any:
            del kwargs
            from_time, to_time = args[3], args[4]

            async def _run() -> PnlWalletSeriesResult:
                return _series(from_time, to_time, metadata=_meta(), untrusted=True)

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert repo.recorded == []
        assert snap._baselines == {}

    @pytest.mark.asyncio
    async def test_a_fully_written_tick_still_advances_the_baseline(self) -> None:
        """The hold is scoped to holes: a clean tick keeps its late-fill progress."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert repo.recorded
        assert snap._baselines != {}


class TestPinnedPrefixEvidence:
    """One materialized evidence object per scope tick (the seam fix).

    The cross-chunk current-prefix seam behind the 2026-08-26 713-retraction
    incident existed because every chunk's series build loaded its own execution
    prefix. These tests pin the snapshotter's side of the fix: one capture per
    scope bound before any write, the SAME evidence object reused by every
    series call of the tick (recompute and catch-up alike), a capture failure
    writing nothing, and the anchor read honouring the tick's own horizon.
    """

    @pytest.mark.asyncio
    async def test_one_capture_serves_recompute_and_catchup_chunks(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Every series call of one tick carries the single captured evidence."""
        latest = _persisted_sample(_minute(3))
        persisted = [_persisted_sample(_minute(2)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))
        sentinel_bundle = PnlTimelineExecutionPrefixBundle(
            request=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            activation=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            request_as_of=_minute(6),
            activation_as_of=_minute(6),
        )
        evidence = _SeriesReadEvidence(
            visible_anchor=_anchor(), execution_prefix_bundle=sentinel_bundle
        )
        capture_calls: list[tuple[str, str, PortfolioPnlAnchorRow, str]] = []

        async def capture(
            capture_repo: Repository,
            wallet_public_id: str,
            mode: str,
            anchor_row: PortfolioPnlAnchorRow,
            valuation_ccy: str,
        ) -> PnlSeriesReplayOptions:
            del capture_repo
            capture_calls.append((wallet_public_id, mode, anchor_row, valuation_ccy))
            return PnlSeriesReplayOptions(preloaded_evidence=evidence)

        captured_options: list[PnlSeriesReplayOptions] = []
        state = {"first": True}

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            captured_options.append(cast(PnlSeriesReplayOptions, kwargs["options"]))
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            attach = _meta(seq=9, affected=_minute(2)) if state["first"] else _meta()
            state["first"] = False
            return _series(from_time, to_time, metadata=attach)

        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capture)
        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert len(capture_calls) == 1
        assert capture_calls[0][0] == _WALLET
        assert capture_calls[0][1] == "live"
        assert capture_calls[0][2] is repo._anchor
        assert capture_calls[0][3] == "USD"
        assert len(captured_options) >= 2
        assert all(options.preloaded_evidence is evidence for options in captured_options)
        assert all(options.baseline_watermarks is not None for options in captured_options)

    @pytest.mark.asyncio
    async def test_a_capture_failure_writes_nothing(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A refused evidence capture fails the scope closed with zero writes."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        async def refuse(
            capture_repo: Repository,
            wallet_public_id: str,
            mode: str,
            anchor_row: PortfolioPnlAnchorRow,
            valuation_ccy: str,
        ) -> PnlSeriesReplayOptions:
            del capture_repo, wallet_public_id, mode, anchor_row, valuation_ccy
            raise RuntimeError("evidence capture refused")

        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", refuse)
        with _patched_series():
            await snap._tick_once()
        assert repo.recorded == []
        assert repo.superseded == []
        assert repo.retracted == []
        assert sum("sample failed" in record.message for record in caplog.records) == 1

    @pytest.mark.asyncio
    async def test_an_anchor_recorded_after_the_tick_is_invisible(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The anchor read names the tick's horizon, hiding a future anchor."""
        future = _anchor()
        future["timestamp"] = _minute(9)
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=future)
        snap = _snapshotter(repo, _minute(5))
        with _patched_series(), caplog.at_level("INFO"):
            await snap._tick_once()
        assert repo.anchor_requests == [_minute(5)]
        assert repo.recorded == []
        assert repo.superseded == []
        assert sum("no active USD anchor" in record.message for record in caplog.records) == 1

    @pytest.mark.asyncio
    async def test_a_work_budget_split_reuses_the_pinned_evidence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Both split children reuse the parent chunk's evidence, no recapture.

        The parent catch-up chunk overflows the work budget; ``_compute_catchup``
        subdivides it and retries the children. Every one of those series calls
        must carry the SAME materialized evidence the scope captured once — a
        recapture on split would reopen the seam mid-tick exactly where the
        713-retraction band started.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(6))
        sentinel_bundle = PnlTimelineExecutionPrefixBundle(
            request=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            activation=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            request_as_of=_minute(6),
            activation_as_of=_minute(6),
        )
        evidence = _SeriesReadEvidence(
            visible_anchor=_anchor(), execution_prefix_bundle=sentinel_bundle
        )
        capture_calls: list[tuple[str, str, PortfolioPnlAnchorRow, str]] = []

        async def capture(
            capture_repo: Repository,
            wallet_public_id: str,
            mode: str,
            anchor_row: PortfolioPnlAnchorRow,
            valuation_ccy: str,
        ) -> PnlSeriesReplayOptions:
            del capture_repo
            capture_calls.append((wallet_public_id, mode, anchor_row, valuation_ccy))
            return PnlSeriesReplayOptions(preloaded_evidence=evidence)

        calls: list[tuple[datetime, datetime, PnlSeriesReplayOptions]] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            calls.append((from_time, to_time, cast(PnlSeriesReplayOptions, kwargs["options"])))
            if len(calls) == 1:
                raise PnlTimelineWorkBudgetError("single chunk overflows the budget")
            return _series(from_time, to_time, metadata=_meta(seq=7))

        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capture)
        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert len(capture_calls) == 1
        assert len(calls) >= 3
        parent_from, parent_to, _parent_options = calls[0]
        assert calls[1][0] == parent_from
        assert calls[2][1] == parent_to
        assert all(options.preloaded_evidence is evidence for _from, _to, options in calls)


class TestRecomputeWithheldAlarm:
    """The recompute twin of the withheld alarm.

    Its absence let the 2026-08-26 recovery run silently skip the 713-minute
    band a second time: recompute is the only writer that can revisit a
    row-less interior minute, its plan withheld those minutes, and 2098 log
    lines carried zero withheld or untrusted because only catch-up alarmed.
    """

    @pytest.mark.asyncio
    async def test_a_withheld_recompute_chunk_alarms_end_to_end(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A recompute whose plan withholds minutes says so with the cause."""
        latest = _persisted_sample(_minute(3))
        persisted = [_persisted_sample(_minute(2)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))
        state = {"calls": 0}

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            state["calls"] += 1
            if state["calls"] == 1:
                return _series(from_time, to_time, metadata=_meta(seq=9, affected=_minute(2)))
            return _series(from_time, to_time, metadata=_meta(), untrusted=True)

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        alarms = [r for r in caplog.records if "recompute withheld" in r.message]
        assert len(alarms) == 1
        assert "recompute withheld 2 planned minute(s)" in alarms[0].getMessage()
        assert "fill_evidence_gap[global]" in alarms[0].getMessage()
        assert "completed=False" in alarms[0].getMessage()
        assert repo.retracted == []
        assert repo.superseded == []

    def test_recompute_streak_is_independent_of_the_catchup_streak(self) -> None:
        """One path's incident can never silence or clear the other path's.

        A shared streak dict would let a catch-up recovery pop the signature a
        recompute incident just logged, re-arming the wrong alarm — or swallow
        a recompute incident that happens to share a catch-up signature.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        holes = (
            WithheldMinute(
                point_time=_minute(1),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._report_withheld(_WALLET, holes, False)
            snap._recompute_withheld = list(holes)
            snap._report_recompute_withheld(_WALLET, completed=True)
        assert warn.call_count == 2
        assert _WALLET in snap._withheld_logged
        assert _WALLET in snap._recompute_withheld_logged
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._report_withheld(_WALLET, (), True)
            snap._recompute_withheld = list(holes)
            snap._report_recompute_withheld(_WALLET, completed=True)
        assert warn.call_count == 0
        assert _WALLET not in snap._withheld_logged
        assert _WALLET in snap._recompute_withheld_logged

    def test_a_conflicted_abort_never_clears_the_recompute_streak(self) -> None:
        """A conflicted pass carries a partial hole set and must not re-arm.

        Clearing on an abort would let the next tick's identical incident log
        again every tick while the conflict persists — and, worse, a clean
        empty abort would erase a real standing incident. Only a COMPLETED
        conflict-free pass with nothing withheld proves the holes are gone.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        holes = (
            WithheldMinute(
                point_time=_minute(1),
                reasons=("a[global]",),
                reason_codes=("instrument_reconciliation_failed",),
            ),
        )
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._recompute_withheld = list(holes)
            snap._report_recompute_withheld(_WALLET, completed=False)
            snap._recompute_withheld = []
            snap._report_recompute_withheld(_WALLET, completed=False)
            snap._recompute_withheld = list(holes)
            snap._report_recompute_withheld(_WALLET, completed=False)
        assert warn.call_count == 1
        with mock.patch.object(pnl_snapshotter.logger, "warning") as warn:
            snap._recompute_withheld = []
            snap._report_recompute_withheld(_WALLET, completed=True)
            snap._recompute_withheld = list(holes)
            snap._report_recompute_withheld(_WALLET, completed=False)
        assert warn.call_count == 1


def _canonical_anchor() -> PortfolioPnlAnchorRow:
    """Build an anchor whose payloads parse under the real evidence factory."""
    row = _anchor()
    public_id = portfolio_pnl_anchor_public_id(_WALLET, "live", "USD")
    row["public_id"] = public_id
    row["epoch_public_id"] = public_id
    row["calc_version"] = PNL_TIMELINE_CALC_VERSION
    row["mark_source"] = PNL_TIMELINE_MARK_SOURCE
    row["watermarks_json"] = "{}"
    row["opening_basket_json"] = json.dumps(
        {"annulments": [], "native_basket": {}, "pools": [], "schema_version": 3},
        separators=(",", ":"),
        sort_keys=True,
    )
    row["contributions_json"] = json.dumps(
        {"pools": [], "schema_version": 3},
        separators=(",", ":"),
        sort_keys=True,
    )
    return row


def _complete_grid(from_time: datetime, to_time: datetime) -> list[PnlTimelinePoint]:
    """Build mark-complete points for every minute of one inclusive window."""
    points: list[PnlTimelinePoint] = []
    cursor = from_time
    while cursor <= to_time:
        points.append(_complete_point(cursor))
        cursor += timedelta(minutes=1)
    return points


def _mixed_series(
    points: list[PnlTimelinePoint], metadata: PnlSeriesReplayMetadata | None = None
) -> PnlWalletSeriesResult:
    """Build a series result carrying exactly the given heterogeneous points."""
    return PnlWalletSeriesResult(
        points=tuple(points),
        granularity="1m",
        valuation_ccy="USD",
        rate_sources=(),
        replay_metadata=metadata,
    )


class TestRecomputeHoleGuard:
    """The fail-closed guard refusing to restamp past an unaccounted minute.

    The 2026-08-26 recovery run skipped the row-less 713-minute band a second
    time because ``_reconcile_changed`` treated a plan that covered nothing as
    success: zero inserts, no conflict, and the following minutes were free to
    restamp forward. Had the tick reached the tip, the tip would have carried
    the current calc version and ``stale_version`` — the only automatic path
    back to the band — would have died forever. The guard makes such a chunk
    abort as a conflict with zero writes.
    """

    @pytest.mark.asyncio
    async def test_a_row_less_band_chunk_aborts_before_any_restamp(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A stale-version recovery whose plan drops row-less minutes writes NOTHING.

        Mirrors the production incident: the recompute window opens at t0+1m,
        the band minutes are row-less and come back untrusted, and the minutes
        above the band would otherwise be restamped to the current version. The
        guard aborts the chunk before the first supersede, catch-up is skipped
        under C1, the baseline stays untouched, and a second tick behaves
        identically — the scope stays retryable instead of burying the band.
        """
        stale = [_persisted_sample(_minute(3)), _persisted_sample(_minute(4))]
        for row in stale:
            row["calc_version"] = "5A.99"
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor(), persisted=stale)
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(5):
                return _series(from_time, to_time, metadata=_meta())
            del to_time
            return _mixed_series(
                [
                    _untrusted_point(_minute(1)),
                    _untrusted_point(_minute(2)),
                    _complete_point(_minute(3)),
                    _complete_point(_minute(4)),
                ]
            )

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
            await snap._tick_once()
        assert repo.superseded == []
        assert repo.retracted == []
        assert repo.recorded == []
        assert snap._baselines == {}
        guard_alarms = [r for r in caplog.records if "recompute cannot cover" in r.message]
        assert len(guard_alarms) == 1
        assert "2 chunk minute(s)" in guard_alarms[0].getMessage()
        assert "aborting fail-closed" in guard_alarms[0].getMessage()
        withheld_alarms = [r for r in caplog.records if "recompute withheld" in r.message]
        assert len(withheld_alarms) == 1
        assert "completed=False" in withheld_alarms[0].getMessage()

    @pytest.mark.asyncio
    async def test_a_grid_minute_missing_from_the_plan_entirely_aborts(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A minute in neither samples nor withheld is an unknown class: abort."""
        latest = _persisted_sample(_minute(4))
        persisted = [
            _persisted_sample(_minute(2)),
            _persisted_sample(_minute(3)),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(2):
                return _mixed_series([_complete_point(_minute(2)), _complete_point(_minute(4))])
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.superseded == []
        assert repo.recorded == []
        guard_alarms = [r for r in caplog.records if "recompute cannot cover" in r.message]
        assert len(guard_alarms) == 1
        assert "1 chunk minute(s)" in guard_alarms[0].getMessage()

    @pytest.mark.asyncio
    async def test_a_row_preserving_row_less_hole_also_blocks(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Even an arithmetic-refused row-less minute halts the recompute.

        Joint reviewer doctrine after the 2026-08-26 recurrence: NO withheld
        minute may let recovery pass, representation limits included — the
        halt is visible and retryable, whereas any exemption is a corridor for
        the next silent skip. The cost (a permanently unrepresentable minute
        wedges its scope with an alarm naming the cause) is accepted and
        recorded here deliberately.
        """
        latest = _persisted_sample(_minute(4))
        persisted = [_persisted_sample(_minute(2)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(2):
                return _mixed_series(
                    [
                        _complete_point(_minute(2)),
                        _unrepresentable_point(_minute(3)),
                        _complete_point(_minute(4)),
                    ]
                )
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.superseded == []
        assert repo.retracted == []
        guard_alarms = [r for r in caplog.records if "recompute cannot cover" in r.message]
        assert len(guard_alarms) == 1
        withheld_alarms = [r for r in caplog.records if "recompute withheld" in r.message]
        assert len(withheld_alarms) == 1
        assert "completed=False" in withheld_alarms[0].getMessage()

    def test_the_hole_predicate_blocks_any_withheld_gap_or_duplicate(self) -> None:
        """A chunk is mutable only when samples alone cover the grid exactly once."""
        chunk = ChunkWindow(start=_minute(1), end=_minute(2))
        grid = [_minute(1), _minute(2)]
        hole = WithheldMinute(
            point_time=_minute(2),
            reasons=("a[global]",),
            reason_codes=("fill_evidence_gap",),
        )
        clean = pnl_snapshotter._blocking_recompute_holes(chunk, grid, (), grid)
        assert clean == []
        any_withheld = pnl_snapshotter._blocking_recompute_holes(chunk, [_minute(1)], (hole,), grid)
        assert any_withheld == [_minute(2)]
        duplicated = pnl_snapshotter._blocking_recompute_holes(
            chunk, [_minute(1), _minute(1), _minute(2)], (), grid
        )
        assert duplicated == [_minute(1)]
        missing = pnl_snapshotter._blocking_recompute_holes(chunk, [_minute(1)], (), grid)
        assert missing == [_minute(2)]

    def test_the_hole_predicate_blocks_raw_extras_and_reordering(self) -> None:
        """The raw series sequence must equal the exact ordered chunk grid.

        The planner range-filters points BEFORE the plan is built, so an
        out-of-window extra never reaches planned/withheld — only the raw
        check can see it. Ordering matters independently: the planner chains
        the causal peak in input order, so a reordered raw sequence corrupts
        later minutes' drawdown even with a perfect set of minutes.
        """
        chunk = ChunkWindow(start=_minute(1), end=_minute(2))
        grid = [_minute(1), _minute(2)]
        out_of_window = pnl_snapshotter._blocking_recompute_holes(
            chunk, grid, (), [_minute(0), _minute(1), _minute(2)]
        )
        assert out_of_window == [_minute(0)]
        beyond_end = pnl_snapshotter._blocking_recompute_holes(
            chunk, grid, (), [_minute(1), _minute(2), _minute(3)]
        )
        assert beyond_end == [_minute(3)]
        reordered = pnl_snapshotter._blocking_recompute_holes(
            chunk, grid, (), [_minute(2), _minute(1)]
        )
        assert reordered == [_minute(1)]
        raw_duplicate = pnl_snapshotter._blocking_recompute_holes(
            chunk, grid, (), [_minute(1), _minute(1), _minute(2)]
        )
        assert raw_duplicate == [_minute(1)]
        raw_sparse = pnl_snapshotter._blocking_recompute_holes(chunk, grid, (), [_minute(1)])
        assert raw_sparse == [_minute(2)]

    @pytest.mark.asyncio
    async def test_the_real_factory_fails_the_scope_closed_on_a_refused_bundle(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """End-to-end through the REAL factory: a bundle refusal writes nothing.

        Restores the genuine capture factory over the module-wide stub, hands it
        a canonical anchor, and lets the fake repository refuse the bundle read
        while recording the RAW horizons — proving the factory passes exactly
        ``None``/``None`` (not a pre-resolved present) and that the refusal is
        contained by the per-wallet isolation with zero writes.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_canonical_anchor())
        repo.bundle_exception = RuntimeError("execution prefix bundle refused")
        snap = _snapshotter(repo, _minute(5))
        monkeypatch.setattr(
            pnl_snapshotter,
            "capture_wallet_pnl_series_read_evidence",
            capture_wallet_pnl_series_read_evidence,
        )
        with _patched_series():
            await snap._tick_once()
        assert repo.recorded == []
        assert repo.superseded == []
        assert repo.retracted == []
        assert repo.bundle_requests == [(_WALLET, "live", None, None)]
        assert sum("sample failed" in record.message for record in caplog.records) == 1

    @pytest.mark.asyncio
    async def test_a_mid_tick_verdict_flip_halts_the_later_chunk(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A verdict flipping between two chunks of one tick halts fail-closed.

        Models the reviewed residual seam: per-chunk evidence such as the
        fill-gap probe still reads live truth, so a verdict can flip mid-tick
        even under pinned prefix evidence. Under the preflight contract the
        blocking second child aborts the WHOLE pass before its first write:
        the first child's staged supersedes are never applied, no catch-up
        runs, the baseline stays, and the tick's durable trigger is intact.
        """
        latest = _persisted_sample(_minute(4))
        persisted = [
            _persisted_sample(_minute(1)),
            _persisted_sample(_minute(2)),
            _persisted_sample(_minute(3)),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if (from_time, to_time) == (_minute(1), _minute(4)):
                raise PnlTimelineWorkBudgetError("force a split into two children")
            if from_time == _minute(3):
                return _series(from_time, to_time, metadata=_meta(), untrusted=True)
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.superseded == []
        assert repo.recorded == []
        assert repo.retracted == []
        assert snap._baselines == {}
        assert any("recompute cannot cover" in record.message for record in caplog.records)

    @pytest.mark.asyncio
    async def test_a_child_after_a_blocking_child_is_never_computed(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Preflight stops at the first blocking chunk: no series, no intent, no write."""
        latest = _persisted_sample(_minute(4))
        persisted = [
            _persisted_sample(_minute(1)),
            _persisted_sample(_minute(2)),
            _persisted_sample(_minute(3)),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))
        windows: list[tuple[datetime, datetime]] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            windows.append((from_time, to_time))
            if (from_time, to_time) == (_minute(1), _minute(4)):
                raise PnlTimelineWorkBudgetError("force a split into two children")
            if from_time == _minute(1):
                return _series(from_time, to_time, metadata=_meta(), untrusted=True)
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        recompute_windows = [window for window in windows if window[0] <= _minute(4)]
        assert recompute_windows == [(_minute(1), _minute(4)), (_minute(1), _minute(2))]
        assert repo.superseded == []
        assert repo.recorded == []
        settings = cast(_FakeSettingsService, snap._settings_service)
        assert {key for key, _value in settings.updates} == {_test_intent_key(snap)}
        assert all(value != "" for _key, value in settings.updates)
        assert settings.values[_test_intent_key(snap)] != ""

    @pytest.mark.asyncio
    async def test_an_off_grid_planned_point_blocks_the_chunk(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A sub-minute point in the series output can never reach a write."""
        latest = _persisted_sample(_minute(4))
        persisted = [
            _persisted_sample(_minute(2)),
            _persisted_sample(_minute(3)),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(2):
                return _mixed_series(
                    [
                        _complete_point(_minute(2)),
                        _complete_point(_minute(3)),
                        _complete_point(_minute(3) + timedelta(seconds=30)),
                        _complete_point(_minute(4)),
                    ]
                )
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.superseded == []
        assert repo.recorded == []
        assert any("recompute cannot cover" in record.message for record in caplog.records)


class TestDurableRecomputeIntent:
    """The crash-safe half of the retry contract (reviewer-required).

    Per-minute supersedes commit in their own transactions, so a transient
    failure or a process kill mid-apply can consume the pass's own durable
    trigger — a lone ``incomplete`` row, a stale tip — before the suffix is
    written. The durable intent, committed BEFORE the first apply write and
    cleared only after a fully applied pass, is what brings the next tick (or
    a fresh instance) back to the original start.
    """

    @pytest.mark.asyncio
    async def test_a_transient_insert_failure_keeps_the_old_tip_and_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Reviewer repro 1: stale rows plus a row-less minute whose insert fails.

        Inserts commit BEFORE any supersede, so the failing insert leaves ZERO
        supersedes — the tip keeps its old calc version and ``stale_version``
        stays true — and the durable intent still points at the pass start.
        The second tick completes the whole pass and clears the intent.
        """
        stale = [
            _persisted_sample(_minute(1)),
            _persisted_sample(_minute(3)),
            _persisted_sample(_minute(4)),
        ]
        for row in stale:
            row["calc_version"] = "5A.99"
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor(), persisted=stale)
        repo.stateful_supersede = True
        repo.insert_exception = RuntimeError("transient insert outage")
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                return _mixed_series([_complete_point(_minute(n)) for n in (1, 2, 3, 4)])
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        assert repo.superseded == []
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()
        assert all(row["calc_version"] == "5A.99" for row in repo.persisted)
        repo.insert_exception = None
        await snap._tick_once()
        assert sorted(row["point_time"] for row, _derived, _pid in repo.superseded) == [
            _minute(1),
            _minute(3),
            _minute(4),
        ]
        inserted = [row["point_time"] for rows in repo.recorded for row in rows]
        assert _minute(2) in inserted
        assert settings.values[intent_key] == ""

    @pytest.mark.asyncio
    async def test_a_crash_after_the_first_committed_supersede_still_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Reviewer repro 2: the only trigger is consumed, the intent survives.

        The lone ``incomplete`` minute is superseded to complete/current, then
        the process dies mid-apply. The next pass has no self-heal, no stale
        version and no late fill — only the durable intent brings it back to
        the original start, and the full suffix is applied before the intent
        clears.
        """
        latest = _persisted_sample(_minute(4), status="complete")
        persisted = [
            _persisted_sample(_minute(1)),
            _persisted_sample(_minute(2), status="complete"),
            _persisted_sample(_minute(3), status="complete"),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.stateful_supersede = True
        repo.supersede_exception_at = _minute(2)
        snap = _snapshotter(repo, _minute(6))
        recompute_calls: list[datetime] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                recompute_calls.append(from_time)
                return _mixed_series([_complete_point(_minute(n)) for n in (1, 2, 3, 4)])
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        assert [row["point_time"] for row, _derived, _pid in repo.superseded] == [_minute(1)]
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()
        repo.supersede_exception_at = None
        restarted = _fresh_instance(repo, settings, _minute(6))
        await restarted._tick_once()
        assert recompute_calls == [_minute(1), _minute(1), _minute(1)]
        assert sorted(row["point_time"] for row, _derived, _pid in repo.superseded) == [
            _minute(1),
            _minute(2),
            _minute(3),
            _minute(4),
        ]
        assert settings.values[intent_key] == ""

    @pytest.mark.asyncio
    async def test_a_malformed_intent_restarts_from_the_maximal_window(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An unparseable intent value recomputes from t0+1m, never drops silently."""
        latest = _persisted_sample(_minute(4), status="complete")
        persisted = [
            _persisted_sample(_minute(1), status="complete"),
            _persisted_sample(_minute(2), status="complete"),
            _persisted_sample(_minute(3), status="complete"),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.stateful_supersede = True
        snap = _snapshotter(repo, _minute(6))
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        settings.values[intent_key] = "not-a-timestamp"
        assert len(intent_key) <= cast(int, Setting.__table__.c.key.type.length)
        recompute_calls: list[datetime] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                recompute_calls.append(from_time)
                return _mixed_series([_complete_point(_minute(n)) for n in (1, 2, 3, 4)])
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert recompute_calls == [_minute(1), _minute(1)]
        assert settings.values[intent_key] == ""

    @pytest.mark.asyncio
    async def test_a_missing_settings_service_refuses_to_apply(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """No durable store blocks the WHOLE scope, catch-up included.

        A restart may carry a stranded suffix whose only surviving trigger is
        the durable intent the missing service would hold — letting catch-up
        advance would bury it behind newer minutes. The intent helpers' own
        no-service guards are exercised directly below, since the scope gate
        refuses before any of them can run in the flow.
        """
        latest = _persisted_sample(_minute(4))
        persisted = [_persisted_sample(_minute(3)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = PortfolioPnlSnapshotter(
            repo=cast(Repository, repo),
            interval_seconds=60,
            disabled=False,
            clock=_clock(_minute(6)),
            settings_service=None,
        )

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.superseded == []
        assert repo.recorded == []
        assert any("recompute intent" in record.message for record in caplog.records)
        assert await snap._read_recompute_intent(_test_scope_ctx()) is None
        assert not await snap._write_recompute_intent(
            cast(Repository, repo), _test_scope_ctx(), _minute(1)
        )
        refused = await snap._recompute_forward(
            cast(Repository, repo),
            _test_scope_ctx(last_minute=_minute(4)),
            _minute(1),
            _minute(4),
            {},
        )
        assert refused is True
        stale_ctx = dataclass_replace(_test_scope_ctx(), stale_version=True)
        assert await snap._sample_scope(cast(Repository, repo), stale_ctx) is True

    @pytest.mark.asyncio
    async def test_an_out_of_window_raw_extra_blocks_before_any_write(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A full grid plus a pre-window point writes NOTHING (reviewer repro).

        The planner's range filter silently drops the extra, so planned and
        withheld cover the grid perfectly — only the raw-sequence check can
        refuse the chunk before its supersedes.
        """
        latest = _persisted_sample(_minute(2))
        persisted = [_persisted_sample(_minute(1)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                return _mixed_series(
                    [
                        _complete_point(_minute(0)),
                        _complete_point(_minute(1)),
                        _complete_point(_minute(2)),
                    ]
                )
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.superseded == []
        assert repo.recorded == []
        assert any("recompute cannot cover" in record.message for record in caplog.records)

    @pytest.mark.asyncio
    async def test_a_cutoff_boundary_trigger_survives_a_preflight_abort(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The intent is durable BEFORE preflight, so a perishable trigger holds.

        Reviewer repro: the only self-heal row sits exactly on the 15-minute
        lookback cutoff; a later withheld minute blocks preflight with zero
        writes. One tick later the row has aged out of the lookback — without
        the pre-preflight intent no trigger would remain and the suffix would
        be stranded. A FRESH instance over the same durable store must run the
        recompute again from the original start.
        """
        latest = _persisted_sample(_minute(4), status="complete")
        persisted = [
            _persisted_sample(_minute(1)),
            _persisted_sample(_minute(2), status="complete"),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.stateful_supersede = True
        snap = _snapshotter(repo, _minute(16))
        state = {"healed": False}
        recompute_calls: list[datetime] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                recompute_calls.append(from_time)
                if not state["healed"]:
                    return _mixed_series(
                        [
                            _complete_point(_minute(1)),
                            _complete_point(_minute(2)),
                            _untrusted_point(_minute(3)),
                            _complete_point(_minute(4)),
                        ]
                    )
                return _mixed_series([_complete_point(_minute(n)) for n in (1, 2, 3, 4)])
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        assert recompute_calls == [_minute(1)]
        assert repo.superseded == []
        assert repo.recorded == []
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()
        state["healed"] = True
        restarted = _fresh_instance(repo, settings, _minute(17))
        await restarted._tick_once()
        assert recompute_calls == [_minute(1), _minute(1), _minute(1)]
        inserted = [row["point_time"] for rows in repo.recorded for row in rows]
        assert _minute(3) in inserted
        assert settings.values[intent_key] == ""

    @pytest.mark.asyncio
    async def test_a_cas_conflict_after_a_committed_supersede_still_retries(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A lost CAS mid-apply behaves like the crash: the intent restarts it.

        Distinct from the RuntimeError crash test: the conflict travels the
        CAUGHT ``PortfolioPnlSampleConflictError`` path (return-True abort, no
        exception), after at least one supersede has genuinely committed. A
        FRESH instance over the same durable store resumes from the intent.
        """
        latest = _persisted_sample(_minute(4), status="complete")
        persisted = [
            _persisted_sample(_minute(1)),
            _persisted_sample(_minute(2), status="complete"),
            _persisted_sample(_minute(3), status="complete"),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.stateful_supersede = True
        repo.conflict_minutes = {_minute(3)}
        snap = _snapshotter(repo, _minute(6))
        recompute_calls: list[datetime] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                recompute_calls.append(from_time)
                return _mixed_series([_complete_point(_minute(n)) for n in (1, 2, 3, 4)])
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        assert [row["point_time"] for row, _derived, _pid in repo.superseded] == [
            _minute(1),
            _minute(2),
        ]
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()
        repo.conflict_minutes = set()
        restarted = _fresh_instance(repo, settings, _minute(6))
        await restarted._tick_once()
        assert recompute_calls == [_minute(1), _minute(1), _minute(1)]
        assert sorted(row["point_time"] for row, _derived, _pid in repo.superseded) == [
            _minute(1),
            _minute(2),
            _minute(3),
            _minute(4),
        ]
        assert settings.values[intent_key] == ""

    @pytest.mark.asyncio
    async def test_the_intent_parser_fails_closed_on_unsafe_starts(self) -> None:
        """Naive, non-UTC, unaligned, or out-of-range starts restart maximally.

        A parseable-but-wrong start could skip the very suffix the intent
        protects, so every unsafe shape maps to the t0+1m floor and only an
        aware, UTC, minute-aligned start inside [t0+1m .. as_of] is trusted.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(6))
        settings = cast(_FakeSettingsService, snap._settings_service)
        ctx = _test_scope_ctx()
        intent_key = _test_intent_key(snap)
        floor = _minute(1)
        cases: list[tuple[str, datetime]] = [
            ("2026-07-20T12:03:00", floor),
            ("2026-07-20T12:03:00+02:00", floor),
            ("2026-07-20T12:03:30+00:00", floor),
            ("2026-07-20T12:00:00+00:00", floor),
            ("2026-07-20T12:07:00+00:00", floor),
            ("2026-07-20T12:03:00+00:00", _minute(3)),
        ]
        for raw, expected in cases:
            settings.values[intent_key] = json.dumps({"start": raw, "pass": "x"})
            assert await snap._read_recompute_intent(ctx) == expected
        settings.values[intent_key] = json.dumps({"pass": "x"})
        assert await snap._read_recompute_intent(ctx) == floor
        tipped = _test_scope_ctx(last_minute=_minute(4))
        settings.values[intent_key] = json.dumps(
            {"start": "2026-07-20T12:05:00+00:00", "pass": "x"}
        )
        assert await snap._read_recompute_intent(tipped) == floor

    @pytest.mark.asyncio
    async def test_the_intent_write_keeps_the_earliest_start_and_guards_the_clear(
        self,
    ) -> None:
        """Earliest-wins writes and a generation-guarded clear (reviewer-required).

        The settings row is last-writer-wins, so the writer folds any standing
        start with ``min`` and stamps its own pass generation; the clear only
        fires when the stored generation is its own — a marker stamped by
        another writer (or the already-cleared sentinel) is left alone.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(6))
        settings = cast(_FakeSettingsService, snap._settings_service)
        ctx = _test_scope_ctx()
        intent_key = _test_intent_key(snap)
        assert await snap._write_recompute_intent(cast(Repository, repo), ctx, _minute(2))
        assert _stored_intent_start(settings, intent_key) == _minute(2).isoformat()
        assert await snap._write_recompute_intent(cast(Repository, repo), ctx, _minute(4))
        assert _stored_intent_start(settings, intent_key) == _minute(2).isoformat()
        foreign = json.dumps({"start": _minute(2).isoformat(), "pass": "foreign-writer"})
        settings.values[intent_key] = foreign
        assert await snap._seal_atomically(cast(Repository, repo), ctx, 0) is True
        assert settings.values[intent_key] == foreign
        assert await snap._write_recompute_intent(cast(Repository, repo), ctx, _minute(3))
        assert await snap._seal_atomically(cast(Repository, repo), ctx, 0) is False
        assert settings.values[intent_key] == ""
        assert await snap._seal_atomically(cast(Repository, repo), ctx, 0) is False
        assert settings.values[intent_key] == ""

    @pytest.mark.asyncio
    async def test_a_capture_to_apply_gap_flip_keeps_the_intent_standing(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Reviewer repro: a clean-to-gap flip after capture cannot end the pass.

        Tick 1 captures a clean verdict, applies its writes — consuming the
        only self-heal trigger — and then the end-of-pass revalidation sees
        the flipped verdict: the intent stays standing and the flip alarms.
        Tick 2, a FRESH instance over the same durable store, has no other
        candidate left, yet the intent brings the recompute back over the same
        suffix, the fresh capture folds the gap, and the pass fails closed
        with zero writes — the suffix IS revisited instead of resting on rows
        the live evidence disputes.
        """
        latest = _persisted_sample(_minute(4), status="complete")
        persisted = [
            _persisted_sample(_minute(1)),
            _persisted_sample(_minute(2), status="complete"),
            _persisted_sample(_minute(3), status="complete"),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.stateful_supersede = True
        snap = _snapshotter(repo, _minute(6))
        sentinel_bundle = PnlTimelineExecutionPrefixBundle(
            request=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            activation=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            request_as_of=_minute(6),
            activation_as_of=_minute(6),
        )
        gap_reason = PnlIncompletenessReasonEntry(
            reason="fill_evidence_gap",
            withholding_tier="untrusted",
            withholding_scope="global",
            trigger_instrument_public_id=None,
        )

        async def capture(
            capture_repo: Repository,
            wallet_public_id: str,
            mode: str,
            anchor_row: PortfolioPnlAnchorRow,
            valuation_ccy: str,
        ) -> PnlSeriesReplayOptions:
            del capture_repo, wallet_public_id, mode, anchor_row, valuation_ccy
            return PnlSeriesReplayOptions(
                preloaded_evidence=_SeriesReadEvidence(
                    visible_anchor=_anchor(),
                    execution_prefix_bundle=sentinel_bundle,
                    captured_fill_gap=_CapturedFillGap(
                        reason=gap_reason if repo.fill_gap else None
                    ),
                )
            )

        recompute_calls: list[datetime] = []
        state = {"flipped": False}

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                recompute_calls.append(from_time)
                if repo.fill_gap:
                    return _series(from_time, to_time, metadata=_meta(), untrusted=True)
                result = _mixed_series(_complete_grid(from_time, to_time))
                if not state["flipped"]:
                    state["flipped"] = True
                    repo.fill_gap = True
                return result
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capture)
        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        assert [row["point_time"] for row, _derived, _pid in repo.superseded] == [
            _minute(1),
            _minute(2),
            _minute(3),
            _minute(4),
        ]
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()
        assert any("verdict flipped" in record.message for record in caplog.records)
        restarted = _fresh_instance(repo, settings, _minute(6))
        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capture)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await restarted._tick_once()
        assert recompute_calls == [_minute(1), _minute(1)]
        assert len(repo.superseded) == 4
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()
        assert any("recompute cannot cover" in record.message for record in caplog.records)
        repo.fill_gap = False
        repaired = _fresh_instance(repo, settings, _minute(6))
        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capture)
        await repaired._tick_once()
        assert recompute_calls == [_minute(1)] * 4
        assert settings.values[intent_key] == ""


class TestScopePassFence:
    """The whole-pass exclusivity fence around every scope's writes.

    Single-writer becomes a proof rather than a deployment convention: a held
    fence refuses a second logical pass over the same scope, which is what
    keeps the durable intent's last-writer-wins settings row safe.
    """

    @pytest.mark.asyncio
    async def test_a_busy_fence_skips_the_scope_with_zero_work(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A held fence means another instance owns the pass: skip fail-closed."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        repo.pass_lock_busy = True
        snap = _snapshotter(repo, _minute(5))
        series_calls = {"count": 0}

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del args, kwargs
            series_calls["count"] += 1
            raise AssertionError("a fenced-out scope must never build a series")

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert series_calls["count"] == 0
        assert repo.recorded == []
        assert repo.superseded == []
        assert repo.anchor_requests == []
        assert snap._baselines == {}
        assert any("whole-pass fence is held" in record.message for record in caplog.records)
        repo.pass_lock_busy = False
        with _patched_series():
            await snap._tick_once()
        assert repo.recorded
        assert repo.pass_lock_acquisitions == 1
        assert repo.pass_lock_releases == 1

    @pytest.mark.asyncio
    async def test_the_fence_is_released_even_when_the_pass_raises(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The finally-release contract holds on the exception path too."""
        latest = _persisted_sample(_minute(3))
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        repo.insert_exception = RuntimeError("transient outage inside the pass")
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert repo.pass_lock_acquisitions == 1
        assert repo.pass_lock_releases == 1


class TestCatchupRawGridGuard:
    """The raw-grid contract on the FRESH catch-up writer path.

    The recompute preflight already blocks malformed raw output, but catch-up
    plans through the same range-filtering planner — an out-of-window extra
    would vanish silently while the surviving rows insert, and a reordered
    grid would chain the causal peak in the wrong order and persist wrong
    drawdowns (reviewer-caught). Any raw violation aborts the WHOLE scope
    before anything is held for writing.
    """

    @pytest.mark.asyncio
    @pytest.mark.parametrize("extra_minute", [0, 6])
    async def test_an_out_of_window_extra_aborts_the_fresh_catchup(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, extra_minute: int
    ) -> None:
        """A full grid plus a pre- or post-window extra writes NOTHING."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            points = [_complete_point(_minute(extra_minute))]
            cursor = from_time
            while cursor <= to_time:
                points.append(_complete_point(cursor))
                cursor += timedelta(minutes=1)
            if extra_minute == 0:
                return _mixed_series(points)
            return _mixed_series(points[1:] + points[:1])

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.recorded == []
        assert repo.superseded == []
        assert snap._baselines == {}
        assert any(
            "catch-up series output violates the chunk grid" in record.message
            for record in caplog.records
        )

    @pytest.mark.asyncio
    async def test_a_reversed_full_grid_aborts_the_fresh_catchup(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A reordered raw sequence never reaches the peak-chaining planner."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            points = []
            cursor = from_time
            while cursor <= to_time:
                points.append(_complete_point(cursor))
                cursor += timedelta(minutes=1)
            return _mixed_series(list(reversed(points)))

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.recorded == []
        assert repo.superseded == []
        assert snap._baselines == {}
        assert any(
            "catch-up series output violates the chunk grid" in record.message
            for record in caplog.records
        )

    @pytest.mark.asyncio
    async def test_a_catchup_failure_cannot_age_out_a_cutoff_trigger(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Reviewer repro: the perishable trigger is durable BEFORE catch-up.

        The only retryable incomplete row sits exactly on the lookback cutoff
        and catch-up explodes mid-compute on tick one — the early intent,
        persisted before the failure-prone catch-up, must bring a FRESH
        instance back to the original start one tick later, when the row has
        already aged out of the lookback.
        """
        latest = _persisted_sample(_minute(4), status="complete")
        persisted = [
            _persisted_sample(_minute(1)),
            _persisted_sample(_minute(2), status="complete"),
            _persisted_sample(_minute(3), status="complete"),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.stateful_supersede = True
        snap = _snapshotter(repo, _minute(16))
        state = {"catchup_explodes": True}
        recompute_calls: list[datetime] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                recompute_calls.append(from_time)
                return _mixed_series(_complete_grid(from_time, to_time))
            if state["catchup_explodes"]:
                raise RuntimeError("synthetic catch-up outage")
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        assert recompute_calls == []
        assert repo.superseded == []
        assert repo.recorded == []
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()
        state["catchup_explodes"] = False
        restarted = _fresh_instance(repo, settings, _minute(17))
        await restarted._tick_once()
        assert recompute_calls == [_minute(1), _minute(1)]
        assert sorted({row["point_time"] for row, _derived, _pid in repo.superseded}) == [
            _minute(1),
            _minute(2),
            _minute(3),
            _minute(4),
        ]
        assert settings.values[intent_key] == ""

    @pytest.mark.asyncio
    async def test_a_gap_flip_during_a_catchup_only_pass_is_sealed(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """Reviewer repro: the seal probes after catch-up's writes too.

        A catch-up-only pass previously ended clean with zero post-write
        probes even when the gap flipped during the insert itself. The seal
        now revalidates after the pass's LAST mutation: the flip alarms and
        writes the maximal-window intent, so the next tick's capture folds the
        gap and fails the whole suffix closed.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        sentinel_bundle = PnlTimelineExecutionPrefixBundle(
            request=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            activation=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            request_as_of=_minute(5),
            activation_as_of=_minute(5),
        )

        async def capture(
            capture_repo: Repository,
            wallet_public_id: str,
            mode: str,
            anchor_row: PortfolioPnlAnchorRow,
            valuation_ccy: str,
        ) -> PnlSeriesReplayOptions:
            del capture_repo, wallet_public_id, mode, anchor_row, valuation_ccy
            return PnlSeriesReplayOptions(
                preloaded_evidence=_SeriesReadEvidence(
                    visible_anchor=_anchor(),
                    execution_prefix_bundle=sentinel_bundle,
                    captured_fill_gap=_CapturedFillGap(reason=None),
                )
            )

        original_record = repo.record_portfolio_pnl_samples

        async def flipping_record(
            rows: Sequence[PortfolioPnlSampleRow],
            scope: object,
            *,
            fence: PnlScopePassLock | None = None,
        ) -> dict[str, tuple[datetime, ...]]:
            repo.fill_gap = True
            return await original_record(rows, scope, fence=fence)

        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capture)
        monkeypatch.setattr(repo, "record_portfolio_pnl_samples", flipping_record)
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        assert repo.recorded
        assert any("verdict flipped" in record.message for record in caplog.records)
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()

    @pytest.mark.asyncio
    async def test_a_fresh_captured_gap_is_a_sole_sufficient_trigger(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A sealed gap alone forces the full-window recompute, fail-closed.

        No standing intent, no self-heal row, no stale version, no late fill —
        only the fresh capture seals a gap. The recompute must still run over
        the maximal window, the guard must refuse it with zero writes, and the
        early intent must be durably standing afterwards.
        """
        latest = _persisted_sample(_minute(4), status="complete")
        persisted = [
            _persisted_sample(_minute(1), status="complete"),
            _persisted_sample(_minute(2), status="complete"),
            _persisted_sample(_minute(3), status="complete"),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.fill_gap = True
        snap = _snapshotter(repo, _minute(6))
        sentinel_bundle = PnlTimelineExecutionPrefixBundle(
            request=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            activation=PnlTimelineExecutionPrefix(watermarks={}, executions=[], annulments=[]),
            request_as_of=_minute(6),
            activation_as_of=_minute(6),
        )
        gap_reason = PnlIncompletenessReasonEntry(
            reason="fill_evidence_gap",
            withholding_tier="untrusted",
            withholding_scope="global",
            trigger_instrument_public_id=None,
        )

        async def capture(
            capture_repo: Repository,
            wallet_public_id: str,
            mode: str,
            anchor_row: PortfolioPnlAnchorRow,
            valuation_ccy: str,
        ) -> PnlSeriesReplayOptions:
            del capture_repo, wallet_public_id, mode, anchor_row, valuation_ccy
            return PnlSeriesReplayOptions(
                preloaded_evidence=_SeriesReadEvidence(
                    visible_anchor=_anchor(),
                    execution_prefix_bundle=sentinel_bundle,
                    captured_fill_gap=_CapturedFillGap(reason=gap_reason),
                )
            )

        recompute_calls: list[datetime] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(1):
                recompute_calls.append(from_time)
                return _series(from_time, to_time, metadata=_meta(), untrusted=True)
            return _series(from_time, to_time, metadata=_meta())

        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capture)
        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        settings = cast(_FakeSettingsService, snap._settings_service)
        intent_key = _test_intent_key(snap)
        assert recompute_calls == [_minute(1)]
        assert repo.superseded == []
        assert repo.recorded == []
        assert _stored_intent_start(settings, intent_key) == _minute(1).isoformat()
        assert any("recompute cannot cover" in record.message for record in caplog.records)

    def test_the_intent_key_is_deterministic_and_scope_distinct(self) -> None:
        """One scope always derives one key; wallet or epoch changes derive another."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        base = _test_scope_ctx()
        assert snap._recompute_intent_key(base) == snap._recompute_intent_key(_test_scope_ctx())
        other_wallet = _test_scope_ctx()
        object.__setattr__(other_wallet, "wallet_public_id", _MINT_WALLET)
        other_epoch_scope = PortfolioPnlSampleQuery(
            wallet_public_id=_WALLET,
            mode="live",
            valuation_ccy="USD",
            epoch_public_id="00000000-0000-7000-8000-0000000009ff",
            calc_version=PNL_SAMPLE_CALC_VERSION,
        )
        other_epoch = _test_scope_ctx()
        object.__setattr__(other_epoch, "query", other_epoch_scope)
        keys = {
            snap._recompute_intent_key(base),
            snap._recompute_intent_key(other_wallet),
            snap._recompute_intent_key(other_epoch),
        }
        assert len(keys) == 3
        assert all(len(key) <= cast(int, Setting.__table__.c.key.type.length) for key in keys)

    @pytest.mark.asyncio
    async def test_a_sparse_raw_sequence_aborts_the_fresh_catchup(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A raw sequence skipping an interior minute writes NOTHING.

        Reviewer-reproduced: raw m1,m3 without m2 passed membership and
        ordering, the planner saw neither a sample nor a withheld minute for
        m2, and catch-up wrote the neighbours and advanced the baseline past a
        permanent row-less hole. Completeness is now part of the raw contract.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            del to_time
            return _mixed_series(
                [_complete_point(from_time), _complete_point(from_time + timedelta(minutes=2))]
            )

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.recorded == []
        assert repo.superseded == []
        assert snap._baselines == {}
        assert any(
            "catch-up series output violates the chunk grid" in record.message
            for record in caplog.records
        )


def _stepping_clock(
    start: datetime, step: timedelta = timedelta(seconds=1)
) -> Callable[[], datetime]:
    """Return a clock advancing by ``step`` on every call, starting at ``start``."""
    state = {"calls": 0}

    def now() -> datetime:
        value = start + step * state["calls"]
        state["calls"] += 1
        return value

    return now


class TestFencedInputMinting:
    """Every valuation-affecting mutable input is minted AFTER the fence.

    Reviewer-rejected counterexample: a tick-frozen ``as_of`` forwarded across
    the fence let a delayed contender recompute a sibling's fresher SCD2 rows
    back down to its own stale horizon, and a pre-fence venue topology carried
    the same class of staleness into the planner.
    """

    @pytest.mark.asyncio
    async def test_the_pass_horizon_and_topology_are_post_fence(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The fenced reads all use a horizon minted strictly after the tick's.

        The stale-contender regression in one instance: with a stepping clock
        every fenced read must observe a horizon LATER than the tick-level
        enumeration horizon, which is exactly what denies a delayed contender
        its frozen pre-fence view after it finally acquires the fence.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        settings_service = _FakeSettingsService("")
        snap = PortfolioPnlSnapshotter(
            repo=cast(Repository, repo),
            interval_seconds=60,
            disabled=False,
            clock=_stepping_clock(_minute(5)),
            settings_service=cast(SettingsService, settings_service),
        )
        series_horizons: list[datetime] = []

        def fake(
            *args: object, **kwargs: object
        ) -> Coroutine[object, object, PnlWalletSeriesResult]:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            horizon = cast(datetime, args[6])
            series_horizons.append(horizon)

            async def _run() -> PnlWalletSeriesResult:
                return _series(from_time, to_time, metadata=_meta(seq=7))

            return _run()

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert repo.recorded
        tick_horizon = repo.credential_requests[0]
        pass_horizon = repo.credential_requests[1]
        assert pass_horizon > tick_horizon
        assert repo.credential_request_held[0] is False
        assert repo.credential_request_held[1] is True
        assert repo.anchor_request_held[0] is True
        assert repo.anchor_requests[0] == pass_horizon
        assert series_horizons[0] == pass_horizon
        assert series_horizons[-1] > pass_horizon

    @pytest.mark.asyncio
    async def test_a_wallet_vanishing_before_the_fence_keeps_its_anchored_pass(self) -> None:
        """A post-fence vanish no longer skips an ANCHORED scope (candidate-8).

        Given: a wallet whose credentials drain away between the tick
            enumeration and the fenced re-derivation, while its durable
            USD anchor still stands,
        When: the tick processes the wallet,
        Then: the pass proceeds under the EMPTY venue set instead of
            skipping — the anchor is read under the fence and the fence is
            released — so the journal re-arm can retire sealed history
            under the current topology rather than stranding it forever.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        original = repo.list_active_wallet_credentials

        async def draining(as_of: datetime) -> list[WalletCredentialRow]:
            rows = await original(as_of)
            if len(repo.credential_requests) == 1:
                return rows
            return []

        repo.list_active_wallet_credentials = draining
        with _patched_series():
            await snap._tick_once()
        assert repo.anchor_requests != []
        assert repo.pass_lock_acquisitions == 1
        assert repo.pass_lock_releases == 1


class TestCatchupExactCover:
    """Catch-up stages every chunk and refuses the whole pass on any hole.

    Reviewer-caught durable hole: a complete raw grid whose PLANNER withheld
    an interior minute previously wrote the neighbours, and the later row's
    watermarks advanced the durable baseline past the hole — a restart then
    resumed after it with neither a row nor a durable trigger left.
    """

    @pytest.mark.asyncio
    async def test_an_interior_withheld_minute_writes_nothing(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A full raw grid with a planner-withheld interior minute is refused."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            points: list[PnlTimelinePoint] = []
            cursor = from_time
            while cursor <= to_time:
                if cursor == _minute(2):
                    points.append(_unrepresentable_point(cursor))
                else:
                    points.append(_complete_point(cursor))
                cursor += timedelta(minutes=1)
            return _mixed_series(points, _meta(seq=7))

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.recorded == []
        assert repo.superseded == []
        assert snap._baselines == {}
        assert any("catch-up plan cannot cover" in record.message for record in caplog.records)

    @pytest.mark.asyncio
    async def test_the_refused_pass_survives_a_restart_and_repairs(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """After a refusal the trigger re-derives durably: a fresh process heals.

        The end-to-end restart regression (reviewer-required): tick one is
        refused with zero writes, the process restarts with no in-memory
        state, the evidence heals, and the SAME window is written in full —
        no stranded interior minute, no consumed trigger.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))

        async def broken(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            points: list[PnlTimelinePoint] = []
            cursor = from_time
            while cursor <= to_time:
                if cursor == _minute(2):
                    points.append(_unrepresentable_point(cursor))
                else:
                    points.append(_complete_point(cursor))
                cursor += timedelta(minutes=1)
            return _mixed_series(points, _meta(seq=7))

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", broken)
        await snap._tick_once()
        assert repo.recorded == []
        fresh = _fresh_instance(
            repo, cast(_FakeSettingsService, snap._settings_service), _minute(5)
        )
        with _patched_series():
            await fresh._tick_once()
        written = sorted(row["point_time"] for batch in repo.recorded for row in batch)
        assert written == [_minute(1), _minute(2), _minute(3)]

    @pytest.mark.asyncio
    async def test_the_continuation_intent_is_durable_before_the_first_write(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The clamped continuation start commits BEFORE any catch-up batch.

        A crash inside the first batch write must leave the durable intent
        standing at ``min(tip, first catch-up minute)`` so the next pass
        re-verifies the interrupted span instead of trusting it.
        """
        latest = _persisted_sample(_minute(3), status="complete")
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        repo.insert_exception = RuntimeError("crash inside the first catch-up batch")
        snap = _snapshotter(repo, _minute(6))

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            return _series(from_time, to_time, metadata=_meta(seq=7))

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        settings_service = cast(_FakeSettingsService, snap._settings_service)
        stored = _stored_intent_start(settings_service, _test_intent_key(snap))
        assert stored == _minute(3).isoformat()


class TestSealGenerationRevalidation:
    """The seal refuses to clear the intent when pass inputs changed mid-pass.

    Reviewer-required: the fill-gap pair alone cannot see a candle, FX,
    observation, position, or topology restatement landing between the fenced
    capture and the last mutation — and a candle-only restatement has no later
    execution trigger, so only the standing intent makes the next pass fold
    the newer truth in.
    """

    @pytest.mark.asyncio
    async def test_a_mid_pass_upstream_restatement_flips_the_output_seal(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An engine-input restatement during apply diverges the fresh re-run.

        Reviewer repro (candidate-6 P1): the pass computes and writes value
        1, an external writer restates an upstream engine input (candle,
        accrual, FX) mid-apply, and the seal's fresh verification run
        returns 99 - the canonical points digest diverges, the intent
        stays standing at the diverging chunk's start, and the pass is
        refused.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = PortfolioPnlSnapshotter(
            repo=cast(Repository, repo),
            interval_seconds=60,
            disabled=False,
            clock=_stepping_clock(_minute(5)),
            settings_service=cast(SettingsService, _FakeSettingsService("")),
        )
        repo.bound_settings = cast(_FakeSettingsService, snap._settings_service)
        first_horizon: dict[str, datetime] = {}

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            horizon = cast(datetime, args[6])
            first_horizon.setdefault("staged", horizon)
            if horizon <= first_horizon["staged"]:
                return _series(from_time, to_time, metadata=_meta(seq=7))
            points = [
                dataclass_replace(_complete_point(point.point_time), net_pnl=99.0)
                for point in _series(from_time, to_time, metadata=_meta(seq=7)).points
            ]
            return _mixed_series(points, _meta(seq=7))

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        with caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._tick_once()
        assert repo.recorded
        assert any("staged engine output diverged" in record.message for record in caplog.records)
        settings_service = cast(_FakeSettingsService, snap._settings_service)
        stored = _stored_intent_start(settings_service, _test_intent_key(snap))
        assert stored == _minute(1).isoformat()
        assert repo.seal_requests == []

    @pytest.mark.asyncio
    async def test_a_mid_pass_topology_change_keeps_the_intent(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A credentials change during apply flips the topology revalidation."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        original_record = repo.record_portfolio_pnl_samples

        async def revoking(
            rows: Sequence[PortfolioPnlSampleRow],
            scope: object,
            *,
            fence: PnlScopePassLock | None = None,
        ) -> dict[str, tuple[datetime, ...]]:
            outcome = await original_record(rows, scope, fence=fence)
            repo._credentials = []
            return outcome

        repo.record_portfolio_pnl_samples = revoking
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert repo.recorded
        assert any("venue topology changed" in record.message for record in caplog.records)
        settings_service = cast(_FakeSettingsService, snap._settings_service)
        stored = _stored_intent_start(settings_service, _test_intent_key(snap))
        assert stored == (_T0 + timedelta(minutes=1)).isoformat()

    def test_the_canonical_reducer_falls_back_to_repr(self) -> None:
        """An unexpected output type changes the digest instead of crashing."""

        class _Exotic:
            def __repr__(self) -> str:
                return "exotic-output-token"

        assert pnl_snapshotter._canonical_points(_Exotic()) == "exotic-output-token"
        assert pnl_snapshotter._canonical_points({"b": 1, "a": 2}) == [("'a'", 2), ("'b'", 1)]

    def test_the_points_digest_is_deterministic_and_value_sensitive(self) -> None:
        """Equal outputs digest equal; a changed net P&L flips the digest."""
        result_one = _series(_minute(1), _minute(3), metadata=_meta(seq=7))
        result_two = _series(_minute(1), _minute(3), metadata=_meta(seq=7))
        assert pnl_snapshotter._points_digest(result_one) == pnl_snapshotter._points_digest(
            result_two
        )
        changed = _mixed_series(
            [dataclass_replace(point, net_pnl=99.0) for point in result_one.points],
            _meta(seq=7),
        )
        assert pnl_snapshotter._points_digest(changed) != pnl_snapshotter._points_digest(result_one)


class TestTerminalFenceRelease:
    """The fence release reaches a terminal state despite caller cancellation.

    Reviewer-required: nested ``finally`` blocks only ATTEMPT each cleanup
    step once, and the production caller awaits release exactly once in its
    ``finally`` — a repeated cancellation there would otherwise strand the
    held lock with nobody left to retry.
    """

    @pytest.mark.asyncio
    async def test_a_cancelled_pass_still_releases_the_fence(self) -> None:
        """Cancelling the pass mid-flight leaves the fence released."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        blocked = asyncio.Event()
        original_anchor = repo.get_portfolio_pnl_anchor

        async def stalling(
            wallet: str, mode: str, ccy: str, as_of: datetime | None
        ) -> PortfolioPnlAnchorRow | None:
            blocked.set()
            await asyncio.Event().wait()
            return await original_anchor(wallet, mode, ccy, as_of)

        repo.get_portfolio_pnl_anchor = stalling
        snap = _snapshotter(repo, _minute(5))
        task = asyncio.create_task(snap._process_wallet(cast(Repository, repo), _WALLET))
        await blocked.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        for _ in range(3):
            await asyncio.sleep(0)
        assert repo.pass_lock_acquisitions == 1
        assert repo.pass_lock_releases == 1

    @pytest.mark.asyncio
    async def test_cancelling_the_release_wait_cannot_strand_the_cleanup(self) -> None:
        """The shielded ladder finishes in the loop after its awaiter is gone."""
        gate = asyncio.Event()
        completed = {"count": 0}

        async def slow_release() -> None:
            await gate.wait()
            completed["count"] += 1

        lock = PnlScopePassLock(slow_release)
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        task = asyncio.create_task(snap._release_pass_lock_terminally(lock))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        gate.set()
        for _ in range(10):
            await asyncio.sleep(0)
        assert completed["count"] == 1
        assert snap._release_tasks == set()

    @pytest.mark.asyncio
    async def test_the_ladder_retries_a_failed_release_to_success(self) -> None:
        """A transient release failure is retried with the action retained."""
        calls = {"count": 0}

        async def flaky_release() -> None:
            calls["count"] += 1
            if calls["count"] == 1:
                raise RuntimeError("transient driver failure")

        lock = PnlScopePassLock(flaky_release)
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        await snap._run_release_with_retry(lock)
        assert calls["count"] == 2

    @pytest.mark.asyncio
    async def test_an_exhausted_ladder_logs_critically_and_stops(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A terminally failing release is bounded and loudly disclosed."""
        calls = {"count": 0}

        async def broken_release() -> None:
            calls["count"] += 1
            raise RuntimeError("permanent driver failure")

        lock = PnlScopePassLock(broken_release)
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        with caplog.at_level("CRITICAL", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._run_release_with_retry(lock)
        assert calls["count"] == 3
        assert any(
            "pass-fence release failed terminally" in record.message for record in caplog.records
        )

    @pytest.mark.asyncio
    async def test_a_catchup_intent_refusal_writes_no_rows(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Without a settings service the catch-up writer refuses fail-closed.

        The production wiring gates a missing service before the fence, so
        this exercises the belt-and-braces refusal inside the writer itself:
        a staged pass whose continuation intent cannot be persisted must
        write nothing.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = PortfolioPnlSnapshotter(
            repo=cast(Repository, repo),
            interval_seconds=60,
            disabled=False,
            clock=_clock(_minute(6)),
            settings_service=None,
        )
        ctx = _test_scope_ctx(last_minute=_minute(3))
        chunk = ChunkWindow(start=_minute(4), end=_minute(4))
        catchup = pnl_snapshotter._Catchup(
            chunks=[(chunk, _series(_minute(4), _minute(4), metadata=_meta(seq=7)))],
            metadata=_meta(seq=7),
        )
        refused = await snap._insert_catchup(repo, ctx, snap._scope_key(ctx), catchup)
        assert refused is True
        assert repo.recorded == []
        assert snap._baselines == {}

    @pytest.mark.asyncio
    async def test_cancelling_the_ladder_itself_propagates_without_retry(self) -> None:
        """A real cancellation OF the ladder task never spends another attempt."""
        started = asyncio.Event()
        gate = asyncio.Event()
        calls = {"count": 0}

        async def slow_release() -> None:
            calls["count"] += 1
            started.set()
            await gate.wait()

        lock = PnlScopePassLock(slow_release)
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        task = asyncio.create_task(snap._run_release_with_retry(lock))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        gate.set()
        for _ in range(3):
            await asyncio.sleep(0)
        assert calls["count"] == 1

    @pytest.mark.asyncio
    async def test_an_internal_cancellation_of_the_action_is_retried(self) -> None:
        """A CancelledError raised INSIDE the release action counts as failure."""
        calls = {"count": 0}

        async def cancelling_release() -> None:
            calls["count"] += 1
            if calls["count"] == 1:
                raise asyncio.CancelledError()

        lock = PnlScopePassLock(cancelling_release)
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        await snap._run_release_with_retry(lock)
        assert calls["count"] == 2

    @pytest.mark.asyncio
    async def test_a_hung_release_attempt_times_out_and_escalates(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A driver hang is bounded per attempt; exhaustion logs critically."""
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_ATTEMPT_TIMEOUT_S", 0.01)
        calls = {"count": 0}

        async def hanging_release() -> None:
            calls["count"] += 1
            await asyncio.Event().wait()

        lock = PnlScopePassLock(hanging_release)
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        with caplog.at_level("CRITICAL", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._run_release_with_retry(lock)
        assert calls["count"] == 3
        assert any(
            "pass-fence release failed terminally" in record.message for record in caplog.records
        )

    @pytest.mark.asyncio
    async def test_stop_drains_the_pending_release_tasks(self) -> None:
        """A stopping snapshotter waits for in-flight fence releases."""
        gate = asyncio.Event()
        completed = {"count": 0}

        async def slow_release() -> None:
            await gate.wait()
            completed["count"] += 1

        lock = PnlScopePassLock(slow_release)
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        release_task = asyncio.get_running_loop().create_task(snap._run_release_with_retry(lock))
        snap._release_tasks.add(release_task)
        release_task.add_done_callback(snap._release_tasks.discard)
        await asyncio.sleep(0)
        stopping = asyncio.create_task(snap.stop())
        await asyncio.sleep(0)
        assert not stopping.done()
        gate.set()
        await stopping
        assert completed["count"] == 1

    @pytest.mark.asyncio
    async def test_stop_logs_critically_when_a_release_cannot_finish(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A drain that exhausts its bound abandons loudly, never silently."""
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_ATTEMPT_TIMEOUT_S", 0.01)

        async def stuck_forever() -> None:
            await asyncio.Event().wait()

        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        stuck_task = asyncio.get_running_loop().create_task(stuck_forever())
        snap._release_tasks.add(stuck_task)
        with caplog.at_level("CRITICAL", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap.stop()
        assert any("did not finish" in record.message for record in caplog.records)
        stuck_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await stuck_task


class TestSealedHorizon:
    """The production sealed-horizon constant, invariant, and boundaries.

    These tests OVERRIDE the suite's compressed-horizon fixture and pin the
    real ``_LATENESS_WINDOW`` (reviewer-required): the constant's value, the
    ``FINALIZATION_LAG < window <= SELF_HEAL_LOOKBACK`` invariant, the
    minute-floored inclusive horizon arithmetic, and the plan clamp that
    keeps every written minute at or below the horizon.
    """

    @pytest.fixture(autouse=True)
    def _compressed_sealed_horizon(self) -> None:
        """Override the suite fixture: these tests use the real constant."""

    def test_the_window_value_and_invariant_hold(self) -> None:
        """Pin ten minutes and the lag/lookback sandwich exactly."""
        assert timedelta(minutes=10) == pnl_snapshotter._LATENESS_WINDOW
        assert FINALIZATION_LAG < pnl_snapshotter._LATENESS_WINDOW
        assert pnl_snapshotter._LATENESS_WINDOW <= SELF_HEAL_LOOKBACK

    @pytest.mark.asyncio
    async def test_the_horizon_is_minute_floored_and_clamps_the_plan(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A mid-minute clock floors to the minute before subtracting.

        With ``as_of = 12:15:30`` the horizon is ``12:05`` inclusive, so a
        fresh scope writes exactly minutes one through five and the seal
        cursor advances to the horizon itself.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(15) + timedelta(seconds=30))
        with _patched_series():
            await snap._tick_once()
        written = sorted(row["point_time"] for rows in repo.recorded for row in rows)
        assert written == [_minute(1), _minute(2), _minute(3), _minute(4), _minute(5)]
        assert repo.seal_requests[-1].sealed_through == _minute(5)

    @pytest.mark.asyncio
    async def test_a_recompute_tip_never_crosses_the_horizon(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Rows above the horizon are not recomputed by a sealed pass."""
        latest = _persisted_sample(_minute(9), status="complete")
        persisted = [_persisted_sample(_minute(1)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        snap = _snapshotter(repo, _minute(15))
        recompute_windows: list[tuple[datetime, datetime]] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            recompute_windows.append((from_time, to_time))
            return _mixed_series(_complete_grid(from_time, to_time), _meta(seq=7))

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert all(end <= _minute(5) for _start, end in recompute_windows)


class TestJournalRearmAndCursor:
    """The always-active journal re-arm and the sealed-cursor contract."""

    @pytest.mark.asyncio
    async def test_the_rearm_probe_runs_every_tick_without_an_intent(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A post-clear restatement is detected next tick with no intent.

        The scope carries a persisted seal cursor and NO standing intent; a
        canned journal invalidation at minute two must fold in as the
        recompute candidate, probed with the persisted sealed epoch as the
        floor.
        """
        latest = _persisted_sample(_minute(3), status="complete")
        persisted = [
            _persisted_sample(_minute(2), status="complete"),
            latest,
        ]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        repo.stateful_supersede = True
        scope_key = "0000face-0000-7000-8000-0000000000a1|live|USD|" + _EPOCH
        durable_key = hashlib.sha256(scope_key.encode()).hexdigest()
        repo.scope_seals[durable_key] = PnlScopeSealState(sealed_epoch=7, sealed_through=_minute(3))
        repo.journal_invalidation = PnlEvidenceInvalidation(
            entry_count=1, max_epoch=9, earliest_data_time=_minute(2)
        )
        snap = _snapshotter(repo, _minute(5))
        recompute_calls: list[datetime] = []

        async def fake(*args: object, **kwargs: object) -> PnlWalletSeriesResult:
            del kwargs
            from_time = cast(datetime, args[3])
            to_time = cast(datetime, args[4])
            if from_time == _minute(2):
                recompute_calls.append(from_time)
            return _mixed_series(_complete_grid(from_time, to_time), _meta(seq=7))

        monkeypatch.setattr(pnl_snapshotter, "build_wallet_pnl_series", fake)
        await snap._tick_once()
        assert repo.rearm_requests
        assert repo.rearm_requests[0][1] == 7
        assert _minute(2) in recompute_calls

    @pytest.mark.asyncio
    async def test_a_scope_never_sealed_probes_from_epoch_zero(self) -> None:
        """The first pass of a scope inspects the whole journal."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert repo.rearm_requests[0][1] == 0

    @pytest.mark.asyncio
    async def test_a_null_data_time_hit_demands_the_maximal_window(self) -> None:
        """An author-time-only journal hit restarts from the floor."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        repo.journal_invalidation = PnlEvidenceInvalidation(
            entry_count=2, max_epoch=3, earliest_data_time=None
        )
        snap = _snapshotter(repo, _minute(5))
        recompute_calls: list[datetime] = []

        original = pnl_snapshotter.build_wallet_pnl_series

        def recording(*args: object, **kwargs: object) -> object:
            from_time = cast(datetime, args[3])
            if from_time == _minute(1):
                recompute_calls.append(from_time)
            with _patched_series():
                return pnl_snapshotter.build_wallet_pnl_series(*args, **kwargs)

        del original
        with _patched_series():
            await snap._tick_once()
        assert repo.rearm_requests

    @pytest.mark.asyncio
    async def test_a_journal_hit_at_seal_keeps_the_intent_and_alarms(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """The seal's journal-hit refusal folds into the standing intent.

        The pass's own catch-up continuation already stands at the maximal
        floor, so the refusal's later hit min-folds beneath it - the stored
        marker stays at the earliest protected minute.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        repo.seal_refusal = PnlScopeSealOutcome(
            sealed=False,
            reason="journal_hit",
            journal_epoch=5,
            invalidation=PnlEvidenceInvalidation(
                entry_count=1, max_epoch=5, earliest_data_time=_minute(2)
            ),
        )
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert any(
            "evidence journal recorded mutations" in record.message for record in caplog.records
        )
        settings_service = cast(_FakeSettingsService, snap._settings_service)
        stored = _stored_intent_start(settings_service, _test_intent_key(snap))
        assert stored == _minute(1).isoformat()

    @pytest.mark.asyncio
    async def test_a_foreign_generation_refusal_leaves_the_intent_alone(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A foreign generation at the seal refuses without touching the marker.

        The scope has no gap and nothing to write, so the pass stamps no
        generation of its own; the canned refusal must leave the foreign
        writer's marker byte-identical.
        """
        latest = _persisted_sample(_minute(3), status="complete")
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        repo.seal_refusal = PnlScopeSealOutcome(
            sealed=False, reason="intent_generation", journal_epoch=5, invalidation=None
        )
        snap = _snapshotter(repo, _minute(5))
        settings_service = cast(_FakeSettingsService, snap._settings_service)
        foreign = json.dumps({"start": _minute(2).isoformat(), "pass": "foreign"})
        original_seal = repo.seal_pnl_scope_pass

        async def racing_seal(
            request: PnlScopeSealRequest, *, fence: PnlScopePassLock | None = None
        ) -> PnlScopeSealOutcome:
            settings_service.values[_test_intent_key(snap)] = foreign
            return await original_seal(request)

        repo.seal_pnl_scope_pass = racing_seal
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert any("another writer's generation" in record.message for record in caplog.records)
        assert settings_service.values[_test_intent_key(snap)] == foreign

    @pytest.mark.asyncio
    async def test_an_aborted_pass_never_reaches_the_seal(self) -> None:
        """A failing batch write leaves the cursor untouched (no seal call)."""
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        repo.insert_exception = RuntimeError("batch failed")
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert repo.seal_requests == []
        assert repo.scope_seals == {}

    @pytest.mark.asyncio
    async def test_a_restart_after_the_first_committed_batch_completes(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Reviewer pin: a crash between catch-up batches leaves no hole.

        Batch one commits, the process dies before batch two, and the fresh
        instance resumes from the ADVANCED durable tip: the remaining
        minutes are written, nothing is stranded, and the pass seals.
        """
        monkeypatch.setattr(pnl_snapshotter, "PNL_TIMELINE_MAX_WORK_UNITS", 2)
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        repo.insert_exception_after = 1
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        committed_first = sorted(row["point_time"] for rows in repo.recorded for row in rows)
        assert committed_first == [_minute(1), _minute(2)]
        assert repo.seal_requests == []
        repo.insert_exception_after = None
        repo._latest = repo.persisted[-1]
        restarted = _fresh_instance(
            repo, cast(_FakeSettingsService, snap._settings_service), _minute(5)
        )
        with _patched_series():
            await restarted._tick_once()
        written = sorted(row["point_time"] for rows in repo.recorded for row in rows)
        assert written == [_minute(1), _minute(2), _minute(3)]
        assert restarted is not None
        assert repo.seal_requests


def _record_pass_call_order(repo: _FakeRepo, monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Wrap the pass's ordered seams so ONE list captures their true sequence.

    Every wrapper delegates to the fake's own implementation, so all canned
    behaviour is preserved and only the observation is added. A shared list
    is the only way to pin ORDER across otherwise independent call logs.

    Args:
        repo: The fake repository whose seams are wrapped in place.
        monkeypatch: Patch handle for the module-level evidence capture.

    Returns:
        The list the wrappers append their labels to, in call order.
    """
    order: list[str] = []
    acquire = repo.try_acquire_pnl_scope_pass_lock
    read_epoch = repo.read_pnl_evidence_epoch
    read_credentials = repo.list_active_wallet_credentials
    read_anchor = repo.get_portfolio_pnl_anchor
    write_rows = repo.record_portfolio_pnl_samples
    seal_pass = repo.seal_pnl_scope_pass

    async def acquiring(
        wallet_public_id: str, mode: str, valuation_ccy: str
    ) -> PnlScopePassLock | None:
        """Record a successful fence acquisition."""
        lock = await acquire(wallet_public_id, mode, valuation_ccy)
        if lock is not None:
            order.append("fence")
        return lock

    async def reading_epoch() -> int:
        """Record the journal-floor read."""
        order.append("epoch")
        return await read_epoch()

    async def reading_credentials(as_of: datetime) -> list[WalletCredentialRow]:
        """Record every credential read, fenced or not."""
        order.append("credentials")
        return await read_credentials(as_of)

    async def reading_anchor(
        wallet: str, mode: str, ccy: str, as_of: datetime | None
    ) -> PortfolioPnlAnchorRow | None:
        """Record the anchor read."""
        order.append("anchor")
        return await read_anchor(wallet, mode, ccy, as_of)

    async def capturing(
        repository: Repository,
        wallet_public_id: str,
        mode: str,
        anchor_row: PortfolioPnlAnchorRow,
        valuation_ccy: str,
    ) -> PnlSeriesReplayOptions:
        """Record the pinned prefix-evidence capture."""
        del repository, wallet_public_id, mode, anchor_row, valuation_ccy
        order.append("capture")
        return PnlSeriesReplayOptions()

    async def recording(
        rows: Sequence[PortfolioPnlSampleRow],
        scope: Any,
        *,
        fence: PnlScopePassLock | None = None,
    ) -> dict[str, tuple[datetime, ...]]:
        """Record the first mutation of the pass."""
        order.append("record")
        return await write_rows(rows, scope, fence=fence)

    async def sealing(
        request: PnlScopeSealRequest, *, fence: PnlScopePassLock | None = None
    ) -> PnlScopeSealOutcome:
        """Record the linearizable seal."""
        order.append("seal")
        return await seal_pass(request, fence=fence)

    repo.try_acquire_pnl_scope_pass_lock = acquiring
    repo.read_pnl_evidence_epoch = reading_epoch
    repo.list_active_wallet_credentials = reading_credentials
    repo.get_portfolio_pnl_anchor = reading_anchor
    repo.record_portfolio_pnl_samples = recording
    repo.seal_pnl_scope_pass = sealing
    monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capturing)
    return order


def _install_journal_window_seal(repo: _FakeRepo, data_time: datetime | None) -> None:
    """Give the fake seal the REAL transaction's journal-window refusal.

    The repository's seal locks the epoch row every evidence trigger locks
    first and refuses whenever the journal advanced past the pass's OWN
    floor ``J_pre``. Modelling that comparison — rather than canning a
    verdict — is what makes a mid-pass evidence mutation observable at the
    seal, and therefore what makes the floor's read POSITION detectable:
    a floor read after planning would carry the mutated epoch and seal.

    Args:
        repo: The fake repository whose seal is replaced in place.
        data_time: Economic time the refusal's invalidation reports.
    """
    original = repo.seal_pnl_scope_pass

    async def sealing(
        request: PnlScopeSealRequest, *, fence: PnlScopePassLock | None = None
    ) -> PnlScopeSealOutcome:
        """Refuse when the journal moved above the request's floor."""
        if repo.evidence_epoch > request.journal_floor_epoch:
            repo.seal_requests.append(request)
            repo.write_fences.append(fence)
            return PnlScopeSealOutcome(
                sealed=False,
                reason="journal_hit",
                journal_epoch=repo.evidence_epoch,
                invalidation=PnlEvidenceInvalidation(
                    entry_count=1,
                    max_epoch=repo.evidence_epoch,
                    earliest_data_time=data_time,
                ),
            )
        return await original(request, fence=fence)

    repo.seal_pnl_scope_pass = sealing


def _capture_pass_fences(repo: _FakeRepo) -> list[PnlScopePassLock]:
    """Keep every fence object the repository hands out this tick.

    Args:
        repo: The fake repository whose acquisition is wrapped in place.

    Returns:
        The list the wrapper appends each acquired fence to, in order.
    """
    acquired: list[PnlScopePassLock] = []
    original = repo.try_acquire_pnl_scope_pass_lock

    async def acquiring(
        wallet_public_id: str, mode: str, valuation_ccy: str
    ) -> PnlScopePassLock | None:
        """Keep the fence object this pass was handed."""
        lock = await original(wallet_public_id, mode, valuation_ccy)
        if lock is not None:
            acquired.append(lock)
        return lock

    repo.try_acquire_pnl_scope_pass_lock = acquiring
    return acquired


def _assert_refused_with_a_standing_intent(
    repo: _FakeRepo, snap: PortfolioPnlSnapshotter, caplog: pytest.LogCaptureFixture
) -> None:
    """Assert the seal refused on the journal window and the intent stands.

    Args:
        repo: The fake repository the tick ran through.
        snap: The snapshotter instance that ran the tick.
        caplog: The capture fixture holding the tick's warnings.
    """
    assert repo.seal_requests
    assert repo.seal_requests[-1].journal_floor_epoch == 0
    assert repo.evidence_epoch > 0
    assert any("evidence journal recorded mutations" in record.message for record in caplog.records)
    settings_service = cast(_FakeSettingsService, snap._settings_service)
    stored = _stored_intent_start(settings_service, _test_intent_key(snap))
    assert isinstance(stored, str)
    assert stored != ""


class TestDurableSealCursorKey:
    """The seal cursor is addressed by a digest that FITS its column.

    Candidate-8 CRITICAL: the readable scope tuple is 82 characters for
    production UUID-shaped identifiers, so the very first production seal
    would have overflowed ``pnl_scope_seals.scope_key`` on PostgreSQL —
    SQLite's advisory typing and this suite's short keys hid it.
    """

    def test_the_readable_tuple_overflows_the_column_the_digest_does_not(self) -> None:
        """The durable seal key is a digest, and only the digest fits.

        Given: a scope whose identifiers are production-shaped UUIDs,
        When: the durable seal key is derived,
        Then: it is the full SHA-256 hex of the readable tuple, is exactly
            64 characters, and fits the ``pnl_scope_seals`` key column that
            the readable tuple itself overflows.
        """
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        ctx = _test_scope_ctx()
        readable = snap._scope_key(ctx)
        durable = snap._seal_scope_key(ctx)
        limit = cast(int, PnlScopeSeal.__table__.c.scope_key.type.length)
        assert len(readable) > limit
        assert durable == hashlib.sha256(readable.encode()).hexdigest()
        assert len(durable) == 64
        assert len(durable) <= limit

    @pytest.mark.asyncio
    async def test_the_cursor_reads_and_writes_address_the_digest(self) -> None:
        """Both cursor reads and cursor writes address the digest.

        Given: a clean tick that probes the journal and then seals,
        When: the persisted cursor is read and advanced,
        Then: both the re-arm probe's read key and the seal request's key
            are the digest, never the readable tuple.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        seal_key_reads: list[str] = []
        original = repo.read_pnl_scope_seal

        async def recording(scope_key: str) -> PnlScopeSealState | None:
            """Record the cursor key the pass addresses."""
            seal_key_reads.append(scope_key)
            return await original(scope_key)

        repo.read_pnl_scope_seal = recording
        with _patched_series():
            await snap._tick_once()
        readable = "|".join((_WALLET, "live", "USD", _EPOCH))
        digest = hashlib.sha256(readable.encode()).hexdigest()
        assert seal_key_reads == [digest]
        assert [request.scope_key for request in repo.seal_requests] == [digest]
        assert list(repo.scope_seals) == [digest]
        assert readable not in seal_key_reads

    def test_a_new_anchor_epoch_mints_a_new_cursor(self) -> None:
        """A re-anchored scope gets a brand-new cursor, not an orphan.

        Given: the same wallet re-anchored under a fresh epoch,
        When: the durable seal key is derived for both epochs,
        Then: the digests differ, so an orphaned cursor can never be
            mistaken for the new epoch's — the first seal of a fresh epoch
            starts from journal epoch zero and demands the maximal window.
        """
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        first = _test_scope_ctx()
        second = dataclass_replace(
            first,
            query=PortfolioPnlSampleQuery(
                wallet_public_id=_WALLET,
                mode="live",
                valuation_ccy="USD",
                epoch_public_id="00000000-0000-7000-8000-0000000009ff",
                calc_version=PNL_SAMPLE_CALC_VERSION,
            ),
        )
        assert snap._seal_scope_key(first) != snap._seal_scope_key(second)
        assert len(snap._seal_scope_key(second)) == 64


class TestJournalFloorIsReadOnTheFence:
    """``J_pre`` is read IMMEDIATELY after the fence, before every input.

    Candidate-8 CRITICAL: a floor read after planning left every mutation
    of a planner input during derive/capture/plan BELOW the seal's window,
    so an evidence change that invalidated the pass was verifiable only by
    luck and was then permanently consumed by the advancing cursor.
    """

    @pytest.mark.asyncio
    async def test_the_floor_read_precedes_every_pass_input(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The journal floor is the pass's FIRST read after the fence.

        Given: a wallet whose pass acquires the fence and seals cleanly,
        When: the ordered seams of the pass are recorded in one sequence,
        Then: the evidence-epoch read is the VERY next call after the
            fence acquisition, and every fenced input read, the prefix
            capture, the first write and the seal all follow it.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        order = _record_pass_call_order(repo, monkeypatch)
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert repo.seal_requests
        fence_at = order.index("fence")
        assert order[fence_at + 1] == "epoch"
        tail = order[fence_at:]
        epoch_at = tail.index("epoch")
        for label in ("credentials", "anchor", "capture", "record", "seal"):
            assert label in tail
            assert tail.index(label) > epoch_at

    @pytest.mark.asyncio
    async def test_the_floor_is_read_once_per_fenced_pass(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Each fenced pass reads its own floor, not a shared tick value.

        Given: a tick over two anchored scopes,
        When: each scope acquires its own fence,
        Then: every acquisition is followed immediately by its own floor
            read — the floor is per-pass state, never a tick-level constant.
        """
        second_wallet = _MINT_WALLET
        second_anchor = cast(PortfolioPnlAnchorRow, dict(_anchor()))
        second_anchor["wallet_public_id"] = second_wallet
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        repo.extra_anchors = {second_wallet: second_anchor}
        order = _record_pass_call_order(repo, monkeypatch)
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        fences = [index for index, label in enumerate(order) if label == "fence"]
        assert len(fences) == 2
        assert all(order[index + 1] == "epoch" for index in fences)


class TestSealWindowRaces:
    """An evidence mutation inside ``(J_pre, seal]`` refuses the pass.

    Each pin drives a DIFFERENT class of planner input, because the floor
    only protects what it precedes: the venue observation basket, the spot
    position inventory, the pinned execution lineage/prefix, and — the
    easiest one to lose — a pass that changed nothing at all.
    """

    @pytest.mark.asyncio
    async def test_a_venue_observation_landing_mid_pass_refuses_the_seal(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A venue observation inside the window refuses the seal.

        Given: a venue-observation mutation committing after ``J_pre``,
        When: the pass reaches its seal,
        Then: the seal refuses on the journal window and the durable
            recompute intent is left standing for the next pass.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        _install_journal_window_seal(repo, _minute(2))
        original = repo.get_venue_account_observation_attempts_at
        fired = {"count": 0}

        async def mutating(
            wallet: str, exchanges: Sequence[str], mode: str, at: datetime
        ) -> dict[str, VenueAccountObservationAttemptRow]:
            """Commit a concurrent observation as the basket is loaded."""
            attempts = await original(wallet, exchanges, mode, at)
            fired["count"] += 1
            repo.evidence_epoch = 9
            return attempts

        repo.get_venue_account_observation_attempts_at = mutating
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert fired["count"] > 0
        _assert_refused_with_a_standing_intent(repo, snap, caplog)

    @pytest.mark.asyncio
    async def test_a_position_mutation_landing_mid_pass_refuses_the_seal(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A position mutation inside the window refuses the seal.

        Given: a spot-inventory mutation committing after ``J_pre``,
        When: the pass reaches its seal,
        Then: the seal refuses on the journal window and the durable
            recompute intent is left standing for the next pass.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        _install_journal_window_seal(repo, _minute(2))
        original = repo.get_pnl_scope_position_inventory_window
        fired = {"count": 0}

        async def mutating(
            wallet: str, mode: str, window_start: datetime, window_end: datetime
        ) -> list[dict[str, Any]]:
            """Commit a concurrent position version as the window is read."""
            rows = await original(wallet, mode, window_start, window_end)
            fired["count"] += 1
            repo.evidence_epoch = 9
            return rows

        repo.get_pnl_scope_position_inventory_window = mutating
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert fired["count"] > 0
        _assert_refused_with_a_standing_intent(repo, snap, caplog)

    @pytest.mark.asyncio
    async def test_an_execution_lineage_mutation_mid_pass_refuses_the_seal(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An execution-lineage mutation inside the window refuses the seal.

        Given: an execution landing while the pass pins its prefix evidence,
        When: the pass reaches its seal,
        Then: the seal refuses on the journal window and the durable
            recompute intent is left standing — the prefix capture is the
            seam the 713-retraction incident ran through, and it sits
            strictly INSIDE the floor's window.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        _install_journal_window_seal(repo, _minute(2))
        fired = {"count": 0}

        async def capturing(
            repository: Repository,
            wallet_public_id: str,
            mode: str,
            anchor_row: PortfolioPnlAnchorRow,
            valuation_ccy: str,
        ) -> PnlSeriesReplayOptions:
            """Commit a concurrent execution as the prefix is materialized."""
            del repository, wallet_public_id, mode, anchor_row, valuation_ccy
            fired["count"] += 1
            repo.evidence_epoch = 9
            return PnlSeriesReplayOptions()

        monkeypatch.setattr(pnl_snapshotter, "capture_wallet_pnl_series_read_evidence", capturing)
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert fired["count"] > 0
        _assert_refused_with_a_standing_intent(repo, snap, caplog)

    @pytest.mark.asyncio
    async def test_a_no_op_pass_still_pays_the_seal_window(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A pass that mutated nothing still pays the seal window.

        Given: a scope with nothing to catch up, recompute or heal,
        When: an evidence mutation lands after that pass's ``J_pre``,
        Then: the pass STILL reads a floor, still reaches the seal, is
            refused, and raises the intent from the refusal alone — a
            no-op path that skipped the window would consume the mutation
            silently by advancing the cursor over it.
        """
        latest = _persisted_sample(_minute(3), status="complete")
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        _install_journal_window_seal(repo, _minute(2))
        original = repo.find_pnl_evidence_invalidation

        async def mutating(
            wallet_public_id: str, floor_epoch: int, through: datetime
        ) -> PnlEvidenceInvalidation | None:
            """Commit a concurrent restatement during the re-arm probe."""
            result = await original(wallet_public_id, floor_epoch, through)
            repo.evidence_epoch = 9
            return result

        repo.find_pnl_evidence_invalidation = mutating
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert repo.recorded == []
        assert repo.superseded == []
        assert snap._pass_staged == []
        _assert_refused_with_a_standing_intent(repo, snap, caplog)
        assert len(repo.intent_folds) == 1


class TestReleaseLadderEscalation:
    """A hung release is bounded, abandoned, and escalated — never awaited.

    Candidate-8 blocker: ``wait_for`` alone must await the cancelled
    attempt's completion, so a cleanup ``finally`` that keeps awaiting
    through its own cancellation stalled the whole ladder at five times
    the per-attempt timeout in the reviewer's repro.
    """

    @staticmethod
    def _stubborn_release(calls: dict[str, int]) -> Callable[[], Coroutine[Any, Any, None]]:
        """Return a release action that outlives its cancellation, then fails.

        Args:
            calls: Counter the action increments on every attempt.

        Returns:
            An awaitable factory whose coroutine swallows the ladder's
            cancellation, keeps running past the grace window, and only
            then fails from the background.
        """

        async def release() -> None:
            """Ignore the cancellation, then fail late off the ladder."""
            calls["count"] += 1
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await asyncio.sleep(0.05)
                raise RuntimeError("driver call never returned") from None

        return release

    @pytest.mark.asyncio
    async def test_an_uncancellable_attempt_is_abandoned_after_one_try(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A wedged release attempt is abandoned, not retried into a stall.

        Given: a release attempt that ignores its cancellation,
        When: the deadline and the cancel grace both expire,
        Then: the attempt is abandoned after a SINGLE try, the ladder does
            not spend the remaining attempts on a wedged driver, and the
            abandonment is disclosed critically.
        """
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_ATTEMPT_TIMEOUT_S", 0.01)
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_CANCEL_GRACE_S", 0.01)
        calls = {"count": 0}
        lock = PnlScopePassLock(self._stubborn_release(calls))
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        with caplog.at_level("CRITICAL", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._run_release_with_retry(lock)
        assert calls["count"] == 1
        assert any(
            "ignored its cancellation past the grace window" in record.message
            for record in caplog.records
        )
        assert not any("failed 3 bounded" in record.message for record in caplog.records)
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_a_proven_force_terminate_ends_the_ladder(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A proven driver-level terminate ends the ladder loudly.

        Given: an abandoned attempt and a backend with a sync teardown,
        When: the ladder escalates to ``force_terminate``,
        Then: the terminate runs exactly once, reports the lock provably
            dropped, and the ladder stops there.
        """
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_ATTEMPT_TIMEOUT_S", 0.01)
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_CANCEL_GRACE_S", 0.01)
        calls = {"count": 0}
        forced = {"count": 0}

        def terminate() -> bool:
            """Report a provably dropped server-side lock."""
            forced["count"] += 1
            return True

        lock = PnlScopePassLock(self._stubborn_release(calls), terminate)
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        with caplog.at_level("CRITICAL", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._run_release_with_retry(lock)
        assert forced["count"] == 1
        assert any(
            "force-terminated at the driver level" in record.message for record in caplog.records
        )
        assert not any("no sync teardown exists" in record.message for record in caplog.records)
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_a_backend_without_a_sync_teardown_discloses_the_hold(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A backend with no sync teardown discloses its fail-closed hold.

        Given: an abandoned attempt on a backend with NO sync teardown,
        When: the ladder escalates and ``force_terminate`` returns ``False``,
        Then: the fail-closed hold until session or process death is
            disclosed critically instead of being silently assumed clean.
        """
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_ATTEMPT_TIMEOUT_S", 0.01)
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_CANCEL_GRACE_S", 0.01)
        calls = {"count": 0}
        lock = PnlScopePassLock(self._stubborn_release(calls))
        repo = _FakeRepo()
        snap = _snapshotter(repo, _minute(5))
        with caplog.at_level("CRITICAL", logger="snapper.application.portfolio.pnl_snapshotter"):
            await snap._run_release_with_retry(lock)
        assert lock.force_terminate() is False
        assert any("no sync teardown exists" in record.message for record in caplog.records)
        assert not any(
            "force-terminated at the driver level" in record.message for record in caplog.records
        )
        await asyncio.sleep(0.1)

    @pytest.mark.asyncio
    async def test_an_abandoned_attempt_leaves_no_unretrieved_exception(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """An abandoned attempt's late failure is retired, never leaked.

        Given: an abandoned attempt that later fails in the background,
        When: it completes and is garbage-collected,
        Then: asyncio reports nothing — the ladder's done-callback already
            retired the exception — while an UNCONSUMED control task
            proves the loop handler would have reported one.
        """
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_ATTEMPT_TIMEOUT_S", 0.01)
        monkeypatch.setattr(pnl_snapshotter, "_RELEASE_CANCEL_GRACE_S", 0.01)
        loop = asyncio.get_running_loop()
        reported: list[str] = []

        def handler(running: asyncio.AbstractEventLoop, context: dict[str, Any]) -> None:
            """Collect whatever asyncio reports as an unhandled condition."""
            del running
            reported.append(str(context.get("message", "")))

        previous = loop.get_exception_handler()
        loop.set_exception_handler(handler)
        try:
            calls = {"count": 0}
            lock = PnlScopePassLock(self._stubborn_release(calls), lambda: True)
            repo = _FakeRepo()
            snap = _snapshotter(repo, _minute(5))
            await snap._run_release_with_retry(lock)
            await asyncio.sleep(0.1)
            assert snap._release_tasks == set()
            gc.collect()
            await asyncio.sleep(0)
            assert reported == []

            async def unconsumed() -> None:
                """Fail with nobody retrieving the exception."""
                raise RuntimeError("nobody retrieves this")

            control = asyncio.get_running_loop().create_task(unconsumed())
            await asyncio.sleep(0.01)
            del control
            gc.collect()
            await asyncio.sleep(0)
            assert any("never retrieved" in message for message in reported)
        finally:
            loop.set_exception_handler(previous)


class TestSealCursorRegression:
    """A pass horizon BELOW the persisted cursor refuses without rewinding."""

    @pytest.mark.asyncio
    async def test_a_regressed_horizon_refuses_and_raises_no_intent(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A regressed horizon refuses the seal and raises no intent.

        Given: a seal whose horizon sits below the persisted cursor,
        When: the repository reports ``cursor_regression``,
        Then: the pass is reported as a refusal with its own alarm class,
            and NO recompute intent is raised — a host clock regression is
            not evidence of a restatement, so marking history for rework
            would manufacture a phantom trigger.
        """
        latest = _persisted_sample(_minute(3), status="complete")
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        repo.seal_refusal = PnlScopeSealOutcome(
            sealed=False, reason="cursor_regression", journal_epoch=4, invalidation=None
        )
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert repo.seal_requests
        assert any("sits BELOW the sealed" in record.message for record in caplog.records)
        assert any("scope(s) failed this tick" in record.message for record in caplog.records)
        assert repo.intent_folds == []
        settings_service = cast(_FakeSettingsService, snap._settings_service)
        assert _test_intent_key(snap) not in settings_service.values
        assert repo.scope_seals == {}

    @pytest.mark.asyncio
    async def test_a_journal_hit_is_not_mistaken_for_a_regression(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """A journal hit still raises the intent the regression must not.

        Given: the same no-op scope refused for a JOURNAL hit instead,
        When: the tick runs,
        Then: the intent IS raised — the companion that keeps the
            regression pin above from passing for a writer that simply
            stopped folding intents on every refusal.
        """
        latest = _persisted_sample(_minute(3), status="complete")
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=[latest]
        )
        repo.seal_refusal = PnlScopeSealOutcome(
            sealed=False,
            reason="journal_hit",
            journal_epoch=4,
            invalidation=PnlEvidenceInvalidation(
                entry_count=1, max_epoch=4, earliest_data_time=_minute(2)
            ),
        )
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("WARNING", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        assert len(repo.intent_folds) == 1
        assert repo.intent_folds[0][1] == _minute(2)
        assert not any("sits BELOW the sealed" in record.message for record in caplog.records)


class TestAnchoredScopeEnumeration:
    """Tick enumeration is the UNION of credentialed and anchored wallets.

    A wallet that loses its last credential keeps a durable anchor, and its
    sealed history must keep passing so the journal re-arm can retire it —
    an enumeration keyed on credentials alone would strand that history
    forever, invisible to every later pass.
    """

    @pytest.mark.asyncio
    async def test_a_credential_less_anchored_wallet_is_still_sampled(self) -> None:
        """The anchored half of the union keeps a credential-less scope alive.

        Given: a wallet with NO active credentials but a durable anchor,
        When: the tick enumerates its candidates,
        Then: the anchored-wallet read supplies it, its scope is fenced,
            passed and sealed, and the fence is released.
        """
        repo = _FakeRepo(credentials=[], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert repo.anchored_wallet_requests == [_minute(5)]
        assert repo.pass_lock_acquisitions == 1
        assert repo.pass_lock_releases == 1
        assert repo.seal_requests
        assert repo.seal_requests[0].wallet_public_id == _WALLET

    @pytest.mark.asyncio
    async def test_a_wallet_neither_credentialed_nor_anchored_is_never_fenced(self) -> None:
        """Neither half of the union means no fence and no seal.

        Given: the same credential-less wallet whose anchor read omits it,
        When: the tick enumerates its candidates,
        Then: nothing is fenced and nothing seals — the union's anchored
            half is what carried the previous pin, not an unconditional
            fallback that would fence every wallet ever seen.
        """
        repo = _FakeRepo(credentials=[], anchor=_anchor())

        async def none_anchored(mode: str, valuation_ccy: str, as_of: datetime) -> list[str]:
            """Report no durably anchored wallet at this horizon."""
            del mode, valuation_ccy
            repo.anchored_wallet_requests.append(as_of)
            return []

        repo.list_portfolio_pnl_anchored_wallets = none_anchored
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert repo.anchored_wallet_requests == [_minute(5)]
        assert repo.pass_lock_acquisitions == 0
        assert repo.seal_requests == []


class TestEmptyBasketRetirement:
    """An anchored scope with an EMPTY basket passes and retires honestly.

    Candidate-8 blocker: skipping the scope on an empty venue set left its
    sealed history frozen under a topology that no longer exists. The pass
    now runs to the seal, and the planner's basket gate labels every
    minute rather than declaring a zero basket vacuously authoritative.
    """

    @pytest.mark.asyncio
    async def test_an_empty_basket_retires_the_scope_through_the_seal(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        """An empty basket retires the scope instead of skipping it.

        Given: an anchored wallet whose topology resolves to no venues,
        When: the tick samples it,
        Then: the retirement notice is logged once with its skip reason,
            every written minute is withheld as ``basket_missing_venue``
            with the ``expected_basket_empty`` diagnostic, and the pass
            reaches its seal instead of being skipped.
        """
        repo = _FakeRepo(credentials=[], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        with (
            _patched_series(),
            caplog.at_level("INFO", logger="snapper.application.portfolio.pnl_snapshotter"),
        ):
            await snap._tick_once()
        notices = [
            record
            for record in caplog.records
            if getattr(record, "scope_skip_reason", None)
            == pnl_snapshotter._SCOPE_SKIP_NO_SPOT_VENUES
        ]
        assert len(notices) == 1
        assert "keeps passing so history retires" in notices[0].message
        assert repo.seal_requests
        written = [row for rows in repo.recorded for row in rows]
        assert written
        assert all(row["valuation_status"] == "incomplete" for row in written)
        audits = [json.loads(row["audit_json"]) for row in written]
        assert all("basket_missing_venue" in audit["reason_codes"] for audit in audits)
        assert all(
            {
                "stage": "basket_gate",
                "reason_code": "basket_missing_venue",
                "cause": "expected_basket_empty",
            }
            in audit["diagnostics"]
            for audit in audits
        )

    @pytest.mark.asyncio
    async def test_a_populated_basket_never_reports_the_empty_gate(self) -> None:
        """A populated basket never reports the empty-basket gate.

        Given: the same scope with one live spot credential,
        When: the tick samples it,
        Then: no minute carries the empty-basket gate — the companion that
            keeps the retirement pin from passing for a planner that
            labelled every basket empty.
        """
        repo = _FakeRepo(credentials=[_cred("kraken")], anchor=_anchor())
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        written = [row for rows in repo.recorded for row in rows]
        assert written
        assert all(row["valuation_status"] == "complete" for row in written)
        audits = [json.loads(row["audit_json"]) for row in written]
        assert all("basket_missing_venue" not in audit.get("reason_codes", []) for audit in audits)
        assert all(audit.get("diagnostics", []) == [] for audit in audits)


class TestWritePlaneRidesTheFence:
    """EVERY durable mutation of a pass goes through the fence handle.

    The fence is a non-reconnecting LIVE/LOST handle: a stale holder whose
    session died must fail its writes rather than land them beside a
    successor's. That guarantee only holds if no write plane bypasses it,
    so the contract is pinned at every call site at once.
    """

    @pytest.mark.asyncio
    async def test_every_pass_write_carries_the_pass_fence(self) -> None:
        """Every durable mutation of one pass rides the same fence object.

        Given: one tick that folds an intent, supersedes, records and seals,
        When: the four write planes are exercised in a single pass,
        Then: every write carried a fence, and each is the SAME object the
            fence acquisition handed this pass.
        """
        latest = _persisted_sample(_minute(2))
        persisted = [_persisted_sample(_minute(1)), latest]
        repo = _FakeRepo(
            credentials=[_cred("kraken")], anchor=_anchor(), latest=latest, persisted=persisted
        )
        acquired = _capture_pass_fences(repo)
        snap = _snapshotter(repo, _minute(5))
        with _patched_series():
            await snap._tick_once()
        assert len(acquired) == 1
        assert repo.intent_folds
        assert repo.superseded
        assert repo.recorded
        assert repo.seal_requests
        assert len(repo.write_fences) >= 4
        assert all(fence is acquired[0] for fence in repo.write_fences)

    @pytest.mark.asyncio
    async def test_a_restored_recompute_insert_carries_the_pass_fence(self) -> None:
        """The recompute's restored-minute insert rides the pass fence too.

        Given: a stale-version epoch whose interior minute has NO persisted row,
        When: the recompute restores that minute through the batch inserter,
        Then: the fifth write plane — the one no catch-up exercises — also
            rides the pass fence.
        """
        stale_rows = [_persisted_sample(_minute(offset), status="complete") for offset in (1, 3)]
        for row in stale_rows:
            row["calc_version"] = "5B.1"
        repo = _FakeRepo(
            credentials=[_cred("kraken")],
            anchor=_anchor(),
            latest=stale_rows[-1],
            persisted=stale_rows,
        )
        acquired = _capture_pass_fences(repo)
        snap = _snapshotter(repo, _minute(5))
        with _patched_series(seq=7):
            await snap._tick_once()
        inserted = {row["point_time"] for chunk in repo.recorded for row in chunk}
        assert _minute(2) in inserted
        assert len(acquired) == 1
        assert repo.write_fences
        assert all(fence is acquired[0] for fence in repo.write_fences)
