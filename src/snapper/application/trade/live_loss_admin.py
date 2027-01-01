"""Admin actions and status of the live loss halt: seal, confirm funding, re-anchor.

Every action runs in the caller's transaction under the live halt writer lock,
so it cannot interleave with a sample, a latch, a reset or a send claim. It
closes the open anchor version and inserts a successor, writes one ``control``
audit row and does not commit.

Only a seal or a re-anchor starts a new loss budget. Confirming funding moves
the anchor by the confirmed amount, so the accumulated loss stays.
"""

from collections.abc import Collection
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade.live_halt import HaltWrite
from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltAuditedRefusalError
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import audit_live_halt
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_loss_gate import exposure_block
from snapper.core.json_types import JsonObject
from snapper.core.live_loss_risk import CLOCK_SKEW
from snapper.core.live_loss_risk import DERIVATIVES_LEDGER_RESULT_TYPES
from snapper.core.live_loss_risk import LIVE_LOSS_ANCHOR_MISSING
from snapper.core.live_loss_risk import SEAL_MAX_AGE
from snapper.core.live_loss_risk import AnchorKind
from snapper.core.live_loss_risk import OutageStage
from snapper.core.live_loss_risk import adjusted_anchor_eur
from snapper.core.live_loss_risk import confirmation_floor_eur
from snapper.core.live_loss_risk import funding_value_eur
from snapper.core.live_loss_risk import outage_stage
from snapper.core.live_wallet_risk import WalletSnapshot
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_loss_store import StoreClock
from snapper.data.live_loss_store import funding_claim
from snapper.data.live_loss_store import open_anchors
from snapper.data.live_loss_store import read_loss_limit
from snapper.data.live_loss_store import require_clock
from snapper.data.live_loss_store import sample_holdings
from snapper.data.live_loss_store import sample_prices
from snapper.data.live_loss_store import sample_read_window
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletCredentialChangedError
from snapper.data.live_wallet_store import live_kraken_wallet_ids
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossSample
from snapper.data.models import Setting
from snapper.data.repository import where_open_setting
from snapper.messaging.infrastructure.publisher import SequenceTracker

_MAX_REASON_LENGTH = 256
_MAX_EUR_TEXT = 80
"""Width of every stored EUR column."""


@dataclass(frozen=True, slots=True)
class LossAdminRequest:
    """Who asks for an admin action, on which wallet and why.

    Attributes:
        wallet_id: Live wallet public ID.
        reason: Why, at most 256 characters.
        actor: Authenticated human.
        confirm_no_pending_withdrawals: Human verification of settlement before starting a budget.
        refused_caller: Attribution of a refused caller from its effective permissions. Its
            ``actor_kind`` replaces the actor's kind in the refusal audit.
    """

    wallet_id: str
    reason: str
    actor: LiveHaltActor
    confirm_no_pending_withdrawals: bool = False
    refused_caller: JsonObject | None = None


@dataclass(frozen=True, slots=True)
class LossFundingStatus:
    """One ledger entry that waits for an admin."""

    ledger_id: str
    entry_type: str
    subtype: str
    asset: str
    amount: str
    fee: str
    ledger_time: datetime
    detected_at: datetime
    proposed_eur: str | None
    """Ledger-derived anchor adjustment, or None for a credit still waiting for a price."""
    minimum_eur: str | None
    """Conservative signed adjustment, absent while a credit waits for a price."""


@dataclass(frozen=True, slots=True)
class LossHolding:
    """One balance of the newest sample."""

    asset: str
    quantity: str
    value_eur: str | None
    stale: bool


@dataclass(frozen=True, slots=True)
class LossAnchorStatus:
    """The open anchor."""

    anchor_id: str
    kind: str
    equity_eur: str
    sealed_at: datetime
    changed_at: datetime
    reason: str
    actor: str


@dataclass(frozen=True, slots=True)
class OtherAccountBudget:
    """An open budget of the wallet on an account that its newest sample doesn't name.

    It still counts. Only a reset that names its anchor ID closes it.
    """

    account_id: str
    anchor: LossAnchorStatus


@dataclass(frozen=True, slots=True)
class LossSampleStatus:
    """One stored sample."""

    requested_at: datetime
    age_seconds: float
    valid: bool
    invalid_reason: str | None
    kraken_eur: str | None
    own_eur: str | None
    equity_eur: str | None
    breach: bool
    exposure: bool
    holdings: list[LossHolding]


@dataclass(frozen=True, slots=True)
class LiveLossStatus:
    """Where one live Kraken wallet stands against its loss limit.

    Attributes:
        wallet_public_id: Live wallet.
        account_id: Kraken account of the newest sample.
        limit_eur: Loss limit in force.
        anchor: Open anchor of that account, if any.
        loss_eur: Current loss, with unconfirmed incoming funds taken out.
        newest_sample: Last attempt, valid or not.
        last_valid_sample: Last sample that counts.
        breach: Whether a breaching sample is less than a minute old.
        blindness: Outage stage: ``none``, ``block`` or ``latch``.
        exposure_block: Code that refuses new exposure now, or None.
        pending_funding: Entries that wait for confirmation.
        other_account_budgets: Open budgets of this wallet on other Kraken accounts.
    """

    wallet_public_id: str
    account_id: str | None
    limit_eur: str
    anchor: LossAnchorStatus | None
    loss_eur: str | None
    newest_sample: LossSampleStatus | None
    last_valid_sample: LossSampleStatus | None
    breach: bool
    blindness: OutageStage
    exposure_block: str | None
    pending_funding: list[LossFundingStatus]
    other_account_budgets: list[OtherAccountBudget]


async def seal_anchor(session: AsyncSession, request: LossAdminRequest) -> LiveLossStatus:
    """Seal the first anchor of the wallet's current Kraken account.

    Args:
        session: Fresh session.
        request: Wallet, reason and actor.

    Returns:
        Status with the new anchor.

    Raises:
        LiveHaltRequestError: When an anchor exists or the account is not at rest.
    """
    work = await _Work.begin(session, request)
    if work.anchor is not None:
        raise LiveHaltRequestError(
            "live_loss_anchor_exists", "This account has an anchor. Use re-anchor to replace it"
        )
    return await work.start_budget("seal")


async def re_anchor(
    session: AsyncSession, request: LossAdminRequest, *, anchor_id: str
) -> LiveLossStatus:
    """Replace the anchor and grant a new loss budget.

    Args:
        session: Fresh session.
        request: Wallet, reason and actor.
        anchor_id: Anchor the admin reviewed. A newer one refuses the action.

    Returns:
        Status with the new anchor.

    Raises:
        LiveHaltRequestError: When the anchor differs or the account is not at rest.
    """
    work = await _Work.begin(session, request)
    _require_anchor(work.anchor, anchor_id)
    return await work.start_budget("re_anchor")


async def confirm_funding(
    session: AsyncSession,
    request: LossAdminRequest,
    ledger_ids: Collection[str],
    *,
    anchor_id: str,
) -> LiveLossStatus:
    """Move the anchor by the confirmed EUR value of pending ledger entries.

    The adjustment comes from stored ledger units and observed marks. A credit
    without a price stays pending. The existing budget and halt remain in force.

    Args:
        session: Fresh session.
        request: Wallet, reason and actor.
        ledger_ids: Pending ledger entries reviewed by the owner.
        anchor_id: Anchor the admin reviewed.

    Returns:
        Status with the moved anchor.

    Raises:
        LiveHaltRequestError: When the anchor, an entry or an amount does not match.
    """
    work = None
    try:
        work = await _Work.begin(session, request)
        anchor = _require_anchor(work.anchor, anchor_id)
        pending = {row.ledger_id: row for row in await work.store.pending(anchor.account_id)}
        amounts = await _checked_funding(work, anchor, pending, ledger_ids)
        equity = _adjusted_anchor(Decimal(anchor.equity_eur), amounts.values())
    except LiveHaltRequestError as exc:
        if work is None:
            await audit_funding_refusal(session, request, ledger_ids, anchor_id, exc)
        else:
            work.audit("live-loss-funding-refused", _funding_refusal(ledger_ids, anchor_id, exc))
        raise LiveHaltAuditedRefusalError(exc.code, str(exc)) from exc
    for ledger_id, amount in amounts.items():
        await work.store.confirm_funding(pending[ledger_id], amount, request.actor.name, work.clock)
    return await work.write(
        "funding",
        {
            "equity_eur": str(equity),
            "sample_id": anchor.sample_id,
            "budget_started_at": anchor.budget_started_at,
            "ledger_through": anchor.ledger_through,
            "holdings": anchor.holdings,
        },
        {"confirmed": {ledger_id: str(amount) for ledger_id, amount in amounts.items()}},
    )


async def reclassify_futures_results(
    session: AsyncSession,
    request: LossAdminRequest,
    ledger_ids: Collection[str],
    *,
    anchor_id: str,
) -> LiveLossStatus:
    """Release stored derivatives results under the account's existing loss budget.

    Args:
        session: Caller-owned session for the audit and funding revisions.
        request: Wallet, reason and authenticated operator.
        ledger_ids: Exact Kraken ledger entries reviewed by the operator.
        anchor_id: The current anchor the operator reviewed.

    Returns:
        The account status after any reclassification.

    Raises:
        LiveHaltRequestError: When the identity, anchor or selected entries cannot be verified.
    """
    work = await _Work.begin(session, request)
    anchor = _require_anchor(work.anchor, anchor_id)
    ids = sorted(set(ledger_ids))
    entries = await work.store.current_wallet_funding(anchor.account_id, ids)
    if not ids or len(ids) != len(ledger_ids) or len(entries) != len(ids):
        raise LiveHaltRequestError(
            "live_loss_funding_unknown",
            "Name each reviewed ledger entry once for this wallet and account",
        )
    if any(
        row.entry_type not in DERIVATIVES_LEDGER_RESULT_TYPES
        or (row.state != "pending" and (row.state != "baseline" or row.actor is None))
        for row in entries
    ):
        raise LiveHaltRequestError(
            "live_loss_funding_not_derivatives_result",
            "Select pending derivatives results or results already reclassified by an operator",
        )
    pending = [row for row in entries if row.state == "pending"]
    if pending:
        require_clock(work.clock, anchor.timestamp)
        for row in pending:
            require_clock(work.clock, row.timestamp)
        wallet = LiveWalletStore(session, work.store.wallet_id)
        snapshot = await work.account_snapshot(wallet)
        if snapshot.requested_at <= work.credential_since + CLOCK_SKEW:
            raise _unusable(
                "The wallet snapshot does not postdate the current Kraken credential beyond "
                "clock skew. Restart the executor and wait for a new sample"
            )
        for row in pending:
            await work.store.mark_funding_baseline(row, work.clock, actor=request.actor.name)
        work.audit(
            "live-loss-derivatives-results-reclassified",
            {"anchor_id": anchor.anchor_id, "ledger_ids": [row.ledger_id for row in pending]},
        )
        await session.flush()
    return await wallet_loss_status(session, work.store.wallet_id)


async def audit_funding_refusal(
    session: AsyncSession,
    request: LossAdminRequest,
    ledger_ids: Collection[str],
    anchor_id: str,
    error: LiveHaltRequestError,
) -> None:
    """Record a funding refusal before any action has loaded the account.

    The request is already refused and only a control row is appended, so this
    takes no halt writer reservation. A refusal inside a write that already holds
    the reservation stays inside that transaction.

    Args:
        session: Caller-owned audit transaction.
        request: Wallet, actor and reason.
        ledger_ids: Ledger entries named in the refused request.
        anchor_id: Anchor the caller reviewed.
        error: Refusal code and message to record.
    """
    audit_live_halt(
        session,
        "live-loss-funding-refused",
        {
            "wallet_public_id": request.wallet_id,
            "reason": request.reason.strip(),
            **_funding_refusal(ledger_ids, anchor_id, error),
            **(request.refused_caller or {}),
        },
        HaltWrite(request.actor, datetime.now(UTC), SequenceTracker()),
    )


def _funding_refusal(
    ledger_ids: Collection[str], anchor_id: str, error: LiveHaltRequestError
) -> JsonObject:
    """Build the evidence shared by authorization and funding validation refusals."""
    return {
        "reviewed_anchor_id": anchor_id,
        "ledger_ids": list(ledger_ids),
        "error": error.code,
        "message": str(error),
    }


async def _checked_funding(
    work: _Work,
    anchor: LiveLossAnchor,
    pending: dict[str, LiveLossFunding],
    ledger_ids: Collection[str],
) -> dict[str, Decimal]:
    """Compute each selected ledger adjustment once, before writing any changes.

    Each entry is confirmed once: a confirmed one is no longer pending.
    """
    ids = set(ledger_ids)
    if not ids or not ids <= pending.keys() or len(ids) != len(ledger_ids):
        raise LiveHaltRequestError(
            "live_loss_funding_unknown", "Name at least one pending ledger entry, each only once"
        )
    valid = await work.store.last_valid(anchor.account_id)
    sealed = await work.store.budget_reference(anchor, anchor.sample_id)
    amounts = _funding_amounts((pending[key] for key in sorted(ids)), valid, work.newest, sealed)
    confirmed = {}
    for ledger_id, amount in amounts.items():
        if amount is None:
            raise LiveHaltRequestError(
                "live_loss_amount_refused",
                f"{ledger_id} needs a fresh EUR price before confirmation",
            )
        confirmed[ledger_id] = amount
    return confirmed


async def live_loss_status(session: AsyncSession) -> list[LiveLossStatus]:
    """Describe every live Kraken wallet and every wallet that holds an anchor.

    Args:
        session: Caller-owned session.

    Returns:
        One status per wallet.
    """
    anchored = {anchor.wallet_id for anchor in await open_anchors(session)}
    wallets = sorted(anchored | set(await live_kraken_wallet_ids(session)))
    return [await wallet_loss_status(session, wallet) for wallet in wallets]


async def wallet_loss_status(session: AsyncSession, wallet_id: str) -> LiveLossStatus:
    """Describe one wallet on its current Kraken account.

    Args:
        session: Caller-owned session.
        wallet_id: Live wallet public ID.

    Returns:
        The wallet's status.
    """
    store, now = LiveLossStore(session, wallet_id), datetime.now(UTC)
    newest = await store.newest_sample()
    account_id = None if newest is None else newest.account_id
    anchor = None if account_id is None else await store.anchor(account_id)
    position = None if anchor is None else await store.position(anchor)
    valid = None if account_id is None else await store.last_valid(account_id)
    loss = None if position is None else position.loss
    funding = []
    if position is not None:
        sealed = await store.budget_reference(position.anchor, position.anchor.sample_id)
        review = position.funding_for_review(now)
        amounts = _funding_amounts(review, valid, newest, sealed)
        funding = [_funding_status(row, amounts[row.ledger_id]) for row in review]
    return LiveLossStatus(
        wallet_public_id=wallet_id,
        account_id=account_id,
        limit_eur=str(await read_loss_limit(session)),
        anchor=None if anchor is None else _anchor_status(anchor),
        loss_eur=None if loss is None else str(loss),
        newest_sample=_sample_status(newest, now),
        last_valid_sample=_sample_status(valid, now),
        breach=position is not None and position.recent_breach(now),
        blindness="none" if position is None else outage_stage(position.seen_at, now),
        exposure_block=(
            LIVE_LOSS_ANCHOR_MISSING if position is None else exposure_block(position, now)
        ),
        pending_funding=funding,
        other_account_budgets=[
            OtherAccountBudget(row.account_id, _anchor_status(row))
            for row in await open_anchors(session)
            if row.wallet_id == wallet_id and row.account_id != account_id
        ],
    )


@dataclass(frozen=True, slots=True)
class _Work:
    """One admin action on the wallet's current account, under the writer lock."""

    store: LiveLossStore
    request: LossAdminRequest
    account_id: str
    anchor: LiveLossAnchor | None
    clock: StoreClock
    newest: LiveLossSample
    credential_since: datetime

    @classmethod
    async def begin(cls, session: AsyncSession, request: LossAdminRequest) -> _Work:
        """Take the writer lock, pin the current credential, and load the account."""
        if request.actor.kind not in ("owner", "operator"):
            raise LiveHaltRequestError("live_loss_human_only", "Only an admin can do this")
        if not 0 < len(request.reason.strip()) <= _MAX_REASON_LENGTH:
            raise LiveHaltRequestError(
                "live_loss_invalid_reason", f"reason must be 1 to {_MAX_REASON_LENGTH} characters"
            )
        await reserve_live_halt_write(session)
        await open_anchors(session)
        wallet_id = str(UUID(request.wallet_id))
        if wallet_id not in await live_kraken_wallet_ids(session):
            raise LiveHaltRequestError("live_loss_wallet_unknown", "No such live Kraken wallet")
        wallet = LiveWalletStore(session, wallet_id)
        try:
            credential_since = await wallet.pin_current_credential()
        except WalletCredentialChangedError as exc:
            raise _unusable(
                "The wallet has no current Kraken credential. "
                "Restart the executor after restoring the key and wait for a new sample"
            ) from exc
        store = LiveLossStore(session, wallet_id)
        newest = await store.newest_sample()
        if newest is None or newest.account_id is None:
            raise _unusable("The executor has not sampled this wallet's account yet")
        if newest.requested_at <= credential_since + CLOCK_SKEW:
            raise _unusable(
                "The newest sample does not postdate the current Kraken credential beyond "
                "clock skew. Restart the executor and wait for a new sample"
            )
        clock = StoreClock(datetime.now(UTC), SequenceTracker())
        account_id = newest.account_id
        if await store.has_other_account_anchor(account_id):
            raise LiveHaltRequestError(
                "live_loss_account_shared", "This account has an open loss budget on another wallet"
            )
        return cls(
            store,
            request,
            account_id,
            await store.anchor(account_id),
            clock,
            newest,
            credential_since,
        )

    async def start_budget(self, kind: AnchorKind) -> LiveLossStatus:
        """Anchor the equity of a fresh sample while the account is at rest."""
        await _require_halted(self.store.session)
        if self.request.confirm_no_pending_withdrawals is not True:
            raise _unusable(
                "Check Kraken for pending withdrawals and confirm none remain with "
                "--confirm-no-pending-withdrawals or confirm_no_pending_withdrawals=true"
            )
        if await self.store.pending(self.account_id):
            raise LiveHaltRequestError(
                "live_loss_funding_unconfirmed", "Confirm the pending account funding first"
            )
        sample = await self.store.latest_attempt()
        assert sample is not None
        if (
            not sample.valid
            or sample.account_id != self.account_id
            or sample.equity_eur is None
            or sample.ledger_through is None
            or sample.requested_at > sample.ledger_through
            or sample.requested_at < self.clock.now - SEAL_MAX_AGE
        ):
            raise _unusable(
                "The newest attempt must be valid, ledger-covered and at most 60 seconds old"
            )
        if self.anchor is not None and self.anchor.sample_id == sample.public_id:
            raise _unusable("Wait for a new sample before re-anchoring")
        if (sample.evidence or {}).get("pending_withdrawal"):
            raise _unusable("Wait for the pending withdrawal to settle")
        if await self.store.has_funding_since(self.account_id, sample.requested_at):
            raise _unusable("Account funding was just detected. Try again after the next sample")
        await self._require_rest(sample)
        evidence = sample.evidence or {}
        return await self.write(
            kind,
            {
                "equity_eur": sample.equity_eur,
                "sample_id": sample.public_id,
                "budget_started_at": sample.requested_at,
                "ledger_through": sample.ledger_through,
                "holdings": evidence.get("holdings", {}),
            },
            {"sample_id": sample.public_id, "confirm_no_pending_withdrawals": True},
        )

    async def _require_rest(self, sample: LiveLossSample) -> None:
        """Refuse while an order works, a send is unresolved or the records are behind."""
        wallet = LiveWalletStore(self.store.session, self.store.wallet_id)
        snapshot = await self.account_snapshot(wallet)
        unresolved = any(item.send is not None for item in (await wallet.reservations()).values())
        if (
            snapshot.evidence.shows_open_orders
            or unresolved
            or await self.store.claimed_since(self.account_id, sample.requested_at - CLOCK_SKEW)
        ):
            raise LiveHaltRequestError(
                "live_loss_orders_unresolved", "Wait until no order works and every send is settled"
            )

    async def account_snapshot(self, wallet: LiveWalletStore) -> WalletSnapshot:
        """Require current wallet evidence that identifies the same Kraken account."""
        try:
            snapshot = await wallet.fresh_snapshot()
        except ValueError as exc:
            raise _unusable("The wallet's own account snapshot is missing or stale") from exc
        if snapshot.account_id != self.account_id:
            raise _unusable("The wallet snapshot and the sample name different Kraken accounts")
        return snapshot

    def audit(self, message_type: str, document: JsonObject) -> None:
        """Add one control audit row about this wallet and account."""
        audit_live_halt(
            self.store.session,
            message_type,
            {
                "wallet_public_id": self.store.wallet_id,
                "account_id": self.account_id,
                "reason": self.request.reason.strip(),
                **document,
            },
            HaltWrite(self.request.actor, self.clock.now, self.clock.tracker),
        )

    async def write(
        self, kind: AnchorKind, values: dict[str, object], document: JsonObject
    ) -> LiveLossStatus:
        """Insert the successor version and its audit row, then describe the result."""
        actor, previous = self.request.actor, self.anchor
        if previous is not None:
            require_clock(self.clock, previous.timestamp)
        anchor = await self.store.write_anchor(
            self.account_id,
            {
                **values,
                "kind": kind,
                "reason": self.request.reason.strip(),
                "actor_kind": actor.kind,
                "actor": actor.name,
            },
            self.clock,
        )
        self.audit(
            f"live-loss-{kind.replace('_', '-')}",
            {
                "previous_anchor_id": None if previous is None else previous.anchor_id,
                "previous_equity_eur": None if previous is None else previous.equity_eur,
                "anchor_id": anchor.anchor_id,
                "equity_eur": anchor.equity_eur,
                **document,
            },
        )
        await self.store.session.flush()
        return await wallet_loss_status(self.store.session, self.store.wallet_id)


def _unusable(message: str) -> LiveHaltRequestError:
    """Build the refusal for evidence that a later sample can repair."""
    return LiveHaltRequestError("live_loss_sample_unusable", message)


def _require_anchor(anchor: LiveLossAnchor | None, anchor_id: str) -> LiveLossAnchor:
    """Require the open anchor to be the one the admin reviewed."""
    if anchor is None:
        raise LiveHaltRequestError(LIVE_LOSS_ANCHOR_MISSING, "This account has no anchor yet")
    if anchor.anchor_id != anchor_id:
        raise LiveHaltRequestError(
            "live_loss_anchor_mismatch", "A different anchor is active. Read its status first"
        )
    return anchor


async def _require_halted(session: AsyncSession) -> None:
    """Require the durable trading mode to be ``halted`` and hold it."""
    mode = (
        await session.execute(
            select(Setting).where(*where_open_setting("live_trading_mode")).with_for_update()
        )
    ).scalar_one_or_none()
    if mode is None or mode.value != "halted" or mode.is_encrypted:
        raise LiveHaltRequestError(
            "live_loss_requires_halted_mode", "Set live_trading_mode to halted first"
        )


def _adjusted_anchor(equity: Decimal, amounts: Collection[Decimal]) -> Decimal:
    """Refuse an amount that vanishes in rounding, or text that the columns cannot hold."""
    moved = adjusted_anchor_eur(equity, amounts)
    if moved is None or any(len(str(value)) > _MAX_EUR_TEXT for value in (moved, *amounts)):
        raise LiveHaltRequestError(
            "live_loss_amount_refused",
            f"Each amount must move the anchor and fit in {_MAX_EUR_TEXT} characters",
        )
    return moved


def _funding_amounts(
    pending: Iterable[LiveLossFunding],
    valid: LiveLossSample | None,
    newest: LiveLossSample | None,
    sealed: LiveLossSample | None,
) -> dict[str, Decimal | None]:
    """Value ledger units at the conservative end of the available post-detection prices.

    Outflows only reduce the anchor when they are known to follow the sealed
    balance read. A positive entry without a usable price cannot be confirmed.
    """
    prices = [
        (sample.timestamp, sample_prices(sample))
        for sample in (valid, newest)
        if sample is not None
    ]
    seal_end = None if sealed is None else sample_read_window(sealed)[1]
    amounts: dict[str, Decimal | None] = {}
    for row in pending:
        current = max(
            (
                funding_value_eur(Decimal(row.amount), marks[row.asset])
                for at, marks in prices
                if at >= row.detected_at and row.asset in marks
            ),
            default=None,
        )
        claim = funding_claim(
            row,
            current_eur=current,
            before_anchor=seal_end is None or row.ledger_time <= seal_end,
        )
        adjustment = confirmation_floor_eur(claim)
        amounts[row.ledger_id] = None if claim.amount > 0 and adjustment <= 0 else adjustment
    return amounts


def _anchor_status(anchor: LiveLossAnchor) -> LossAnchorStatus:
    """Project the anchor for the status."""
    return LossAnchorStatus(
        anchor_id=anchor.anchor_id,
        kind=anchor.kind,
        equity_eur=anchor.equity_eur,
        sealed_at=anchor.budget_started_at,
        changed_at=anchor.timestamp,
        reason=anchor.reason,
        actor=anchor.actor,
    )


def _sample_status(sample: LiveLossSample | None, now: datetime) -> LossSampleStatus | None:
    """Project one sample for the status."""
    if sample is None:
        return None
    return LossSampleStatus(
        requested_at=sample.requested_at,
        age_seconds=(now - sample.requested_at).total_seconds(),
        valid=sample.valid,
        invalid_reason=sample.invalid_reason,
        kraken_eur=sample.kraken_eur,
        own_eur=sample.own_eur,
        equity_eur=sample.equity_eur,
        breach=sample.breach,
        exposure=sample.exposure,
        holdings=[
            LossHolding(
                asset,
                str(item["quantity"]),
                None if item["value_eur"] is None else str(item["value_eur"]),
                item["stale"] is True,
            )
            for asset, item in sample_holdings(sample).items()
        ],
    )


def _funding_status(row: LiveLossFunding, amount: Decimal | None) -> LossFundingStatus:
    """Project one pending entry and its current ledger-derived adjustment."""
    priced = None if amount is None else str(amount)
    return LossFundingStatus(
        ledger_id=row.ledger_id,
        entry_type=row.entry_type,
        subtype=row.subtype,
        asset=row.asset,
        amount=row.amount,
        fee=row.fee,
        ledger_time=row.ledger_time,
        detected_at=row.detected_at,
        proposed_eur=priced,
        minimum_eur=priced,
    )
