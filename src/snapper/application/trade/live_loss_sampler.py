"""Sample the equity of the live Kraken account and stop on a 50 EUR loss.

The credentialed Kraken executor runs :class:`LiveLossSampler` as its own task,
also while the halt is latched. One pass reads the account, stores one sample
and decides in the same transaction. The commit of a latching sample is the
stop: the existing sweep cancels the working orders and the existing
``live_halt_latched`` alert pages the owner.

The task takes the account fence shared with reconciliation before taking
the live halt writer lock, which orders the sample against send claims,
seals and resets. It never takes the wallet fence.
"""

import asyncio
from collections.abc import Callable
from collections.abc import Iterable
from dataclasses import dataclass
from dataclasses import field
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from typing import Final
from typing import Literal
from uuid import UUID

from loguru import logger

from snapper.application.trade.live_halt import LiveHaltActor
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import latch_live_halt
from snapper.application.trade.live_halt import read_live_halt
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_loss_account import LEDGER_READ_DEADLINE
from snapper.application.trade.live_loss_account import READ_DEADLINE
from snapper.application.trade.live_loss_account import AccountReading
from snapper.application.trade.live_loss_account import KrakenAccountReader
from snapper.application.trade.live_loss_account import LedgerPass
from snapper.application.trade.live_loss_account import LedgerReference
from snapper.application.trade.live_loss_account import LedgerWalker
from snapper.application.trade.live_loss_account import PatientReader
from snapper.application.trade.live_loss_account import SplitReadingError
from snapper.application.trade.live_loss_account import read_account
from snapper.application.trade.live_loss_account import read_marks
from snapper.config.credentials import CredentialVersion
from snapper.core.json_types import JsonObject
from snapper.core.live_loss_risk import BREACH_RETAKE_DELAY
from snapper.core.live_loss_risk import BREACH_RETAKE_SPAN
from snapper.core.live_loss_risk import LEDGER_INTERVAL
from snapper.core.live_loss_risk import LEDGER_MAX_AGE
from snapper.core.live_loss_risk import SAMPLE_INTERVAL
from snapper.core.live_loss_risk import AssetMark
from snapper.core.live_loss_risk import EquityReading
from snapper.core.live_loss_risk import Holding
from snapper.core.live_loss_risk import account_holdings
from snapper.core.live_loss_risk import breach_verdict
from snapper.core.live_loss_risk import funding_value_eur
from snapper.core.live_loss_risk import halt_reason
from snapper.core.live_loss_risk import has_unexplained_inflow
from snapper.core.live_loss_risk import holds_assets
from snapper.core.live_loss_risk import is_earn_move
from snapper.core.live_loss_risk import loss_eur
from snapper.core.live_loss_risk import pending_incoming_eur
from snapper.core.live_loss_risk import read_equity
from snapper.core.live_wallet_risk import SETTLEMENT_CURRENCY
from snapper.data.live_loss_store import FUNDING_UNVALUED
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_loss_store import LossPosition
from snapper.data.live_loss_store import StoreClock
from snapper.data.live_loss_store import marked_funding
from snapper.data.live_loss_store import sample_prices
from snapper.data.live_loss_store import sample_read_window
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletAccountSharedError
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossSample
from snapper.data.repository import Repository
from snapper.messaging.infrastructure.publisher import SequenceTracker

LOSS_HALT_ACTOR: Final[LiveHaltActor] = LiveHaltActor("system", "live loss halt", "system")

type SampleOutcome = Literal["valid", "invalid", "breach", "latched", "uncertain"]


@dataclass(frozen=True, slots=True)
class Observation:
    """Everything one pass learned before its transaction.

    Attributes:
        requested_at: When the first venue read began.
        account_id: Account identity, when Kraken named it.
        reading: Balances and Kraken's equity, when both were read.
        marks: EUR prices of the current and previously held assets.
        ledger: Ledger pass made after the balances, if any.
        fault: Why the account could not be read, if it could not.
        started: Monotonic time within the executor session.
    """

    requested_at: datetime
    account_id: str | None = None
    reading: AccountReading | None = None
    marks: dict[str, AssetMark] = field(default_factory=dict)
    ledger: LedgerPass | None = None
    fault: str | None = None
    started: float = field(default_factory=lambda: asyncio.get_running_loop().time())


@dataclass(frozen=True, slots=True)
class _Judgement:
    """The sample's numbers and whether they count."""

    invalid: str | None
    equity: EquityReading | None = None
    holdings: tuple[Holding, ...] = ()
    exposure: bool = True


@dataclass
class LiveLossSampler:
    """Take, store and judge equity samples for one live wallet.

    Attributes:
        repository: Repository for the configured database.
        client: The executor's Kraken client.
        credential: Exact wallet credential loaded by the executor.
        busy: Whether an order or another private call needs the connection.
        valid_samples: How many valid samples this sampler has stored. Other
            readers of the account wait for the next one between their own reads.
    """

    repository: Repository
    client: KrakenAccountReader
    credential: CredentialVersion
    busy: Callable[[], bool]
    valid_samples: int = field(default=0, init=False)
    _walker: LedgerWalker | None = field(default=None, init=False)
    _tracker: SequenceTracker = field(default_factory=SequenceTracker, init=False)
    _ledger_account: str | None = field(default=None, init=False)
    _breach_started: float | None = field(default=None, init=False)
    _uncertain_retried: bool = field(default=False, init=False)

    @property
    def wallet_id(self) -> str:
        """Return the canonical identity of the credential's wallet.

        Returns:
            Wallet public ID.
        """
        return str(UUID(self.credential.wallet_public_id))

    async def run(self, running: Callable[[], bool]) -> None:
        """Sample until the executor stops. A failed pass is retried at the next one.

        Args:
            running: Whether the executor still runs.
        """
        loop = asyncio.get_running_loop()
        while running():
            started = loop.time()
            outcome: SampleOutcome = "invalid"
            try:
                outcome = await self.sample()
            except Exception as exc:
                logger.error("Live loss sample failed, will retry: {}", type(exc).__name__)
            elapsed = loop.time() - started
            delay = self._next_delay(outcome, started)
            await asyncio.sleep(max(0.0, delay.total_seconds() - elapsed))

    def _next_delay(self, outcome: SampleOutcome, started: float) -> timedelta:
        """Retake a breaching sample at once, and an unreadable retake for a short while."""
        first_uncertain = outcome == "uncertain" and not self._uncertain_retried
        self._uncertain_retried = outcome == "uncertain"
        if outcome == "breach":
            self._breach_started = started
            return BREACH_RETAKE_DELAY
        if first_uncertain:
            return BREACH_RETAKE_DELAY
        if (
            outcome in ("invalid", "uncertain")
            and self._breach_started is not None
            and started - self._breach_started <= BREACH_RETAKE_SPAN.total_seconds()
        ):
            return BREACH_RETAKE_DELAY
        self._breach_started = None
        return SAMPLE_INTERVAL

    async def sample(self) -> SampleOutcome:
        """Read the account and store one judged sample.

        Returns:
            What the sample showed.
        """
        observation = await self._observe()
        async with self.repository.session() as session:
            outcome = await store_observation(
                LiveLossStore(session, self.wallet_id),
                observation,
                self._tracker,
                credential=self.credential,
            )
            await session.commit()
        if outcome == "valid":
            self.valid_samples += 1
        return outcome

    async def _observe(self) -> Observation:
        """Read the account, its marks and, when it is due, its ledger."""
        seen = Observation(datetime.now(UTC))
        loop = asyncio.get_running_loop()
        reader = PatientReader(self.busy, loop.time() + READ_DEADLINE.total_seconds())
        observe_timeout = (
            READ_DEADLINE + LEDGER_READ_DEADLINE + timedelta(seconds=5)
        ).total_seconds()
        try:
            async with asyncio.timeout(observe_timeout):
                account_id = await reader.read(self.client.read_wallet_account_id)
                if self._walker is None or account_id != self._ledger_account:
                    self._walker = LedgerWalker(self.client)
                    self._ledger_account = account_id
                seen = replace(seen, account_id=account_id)
                reading = await read_account(self.client, reader)
                history = await self._history(account_id)
                marks = await read_marks(
                    self.repository,
                    self.wallet_id,
                    {*history.balances, *reading.balances, *history.pending_assets},
                )
                seen = replace(seen, reading=reading, marks=marks)
                if self._walker.active or history.needs_ledger(seen):
                    ledger_reader = PatientReader(
                        self.busy, loop.time() + LEDGER_READ_DEADLINE.total_seconds()
                    )
                    ledger = await self._walker.advance(ledger_reader, history.walk_from)
                    seen = replace(seen, ledger=ledger)
                    assets = {entry.asset for entry in ledger.funding().values()}
                    missing = assets - marks.keys() - {SETTLEMENT_CURRENCY}
                    if missing:
                        marks.update(await read_marks(self.repository, self.wallet_id, missing))
        except SplitReadingError:
            return replace(seen, fault="account_moved")
        except Exception as exc:
            if seen.ledger is not None:
                logger.warning("Live loss funding price lookup failed: {}", type(exc).__name__)
                return seen
            if seen.reading is not None:
                logger.warning("Live loss ledger read failed: {}", type(exc).__name__)
                return seen
            logger.warning("Live loss account read failed: {}", type(exc).__name__)
            return replace(seen, fault="account_unreadable")
        return seen

    async def _history(self, account_id: str) -> _History:
        """Read what earlier samples established about the account."""
        async with self.repository.session() as session:
            store = LiveLossStore(session, self.wallet_id)
            anchor = await store.anchor(account_id)
            previous = await store.last_valid(account_id)
            through = await store.ledger_through(account_id) or datetime.now(UTC)
            pending = await store.pending(account_id)
            return _History(
                sample_balances(previous),
                {item.asset for item in pending},
                anchor is not None,
                through,
                through if previous is None else min(through, previous.requested_at),
                any(_is_earn_credit(item) for item in pending),
            )


@dataclass(frozen=True, slots=True)
class _History:
    """Balance, funding and ledger history for one account."""

    balances: dict[str, Decimal]
    pending_assets: set[str]
    anchored: bool
    ledger_through: datetime
    walk_from: datetime
    pending_earn: bool

    def needs_ledger(self, seen: Observation) -> bool:
        """Read when due, on sudden inflows, before a seal or to resolve Earn credits."""
        return (
            not self.anchored
            or self.pending_earn
            or datetime.now(UTC) - self.ledger_through >= LEDGER_INTERVAL
            or seen.reading is None
            or has_unexplained_inflow(self.balances, seen.reading.balances, seen.marks, None)
        )


def sample_balances(sample: LiveLossSample | None) -> dict[str, Decimal]:
    """Read the balances a stored sample measured.

    Args:
        sample: Stored sample, if any.

    Returns:
        Units by asset, empty without a sample.
    """
    evidence = None if sample is None else sample.evidence
    held = None if evidence is None else evidence["holdings"]
    return {
        asset: Decimal(str(item["quantity"]))
        for asset, item in (held.items() if isinstance(held, dict) else ())
        if isinstance(item, dict)
    }


async def store_observation(
    store: LiveLossStore,
    seen: Observation,
    tracker: SequenceTracker,
    *,
    credential: CredentialVersion,
) -> SampleOutcome:
    """Store one sample with its funding entries and latch when it confirms a breach.

    Everything happens in the caller's transaction, whose commit is the stop.

    Args:
        store: Loss evidence of the wallet in a fresh session.
        seen: What the pass read.
        tracker: Provenance of the sampling task.
        credential: Loaded client revision for executor observations.

    Returns:
        What the sample showed.
    """
    if not await _admit_observation(store, seen.account_id, credential):
        return "invalid"
    clock = StoreClock(datetime.now(UTC), tracker)
    if seen.account_id is None:
        store.session.add(_sample_row(store, seen, _Judgement(seen.fault), clock))
        return "invalid"
    anchor = await store.anchor(seen.account_id)
    previous = await store.last_valid(seen.account_id)
    await _store_funding(store, seen, anchor, previous, clock)
    through = await store.ledger_through(seen.account_id)
    if seen.ledger is not None and seen.ledger.complete:
        through = seen.ledger.started_at
    judged = _judge(seen, previous, through)
    row = _sample_row(store, seen, judged, clock)
    row.ledger_through = through
    row.exposure = judged.exposure or await store.may_have_orders_or_margin()
    outcome: SampleOutcome = "valid" if row.valid else "invalid"
    if anchor is not None:
        outcome = await _measure_loss(store, anchor, seen, row, clock)
    store.session.add(row)
    return outcome


async def _admit_observation(
    store: LiveLossStore, account_id: str | None, credential: CredentialVersion
) -> bool:
    """Pin the credential and forbid another wallet from classifying this account's funding."""
    if account_id is not None:
        await store.lock_account(account_id)
    await reserve_live_halt_write(store.session)
    try:
        wallet = await LiveWalletStore.open(store.session, store.wallet_id, credential=credential)
        if account_id is not None:
            await wallet.require_sole_account(account_id)
            if await store.has_other_account_anchor(account_id):
                raise WalletAccountSharedError(
                    "Kraken account has another wallet's open loss budget"
                )
    except WalletAccountSharedError as exc:
        logger.error("Discarding live loss sample for wallet {}: {}", store.wallet_id, exc)
        return False
    except ValueError:
        logger.warning("Discarding live loss sample after wallet or credential change")
        return False
    return True


def _judge(
    seen: Observation, previous: LiveLossSample | None, through: datetime | None
) -> _Judgement:
    """Value the account and find any reason not to trust the result."""
    if seen.reading is None:
        return _Judgement(seen.fault)
    holdings = account_holdings(seen.reading.balances, seen.marks)
    equity = read_equity(seen.reading.kraken_eur, seen.reading.unrealized_eur, holdings)
    entries = seen.ledger.balances() if seen.ledger is not None and seen.ledger.complete else None
    reason = seen.fault or equity.invalid
    if reason is None and (through is None or seen.requested_at - through > LEDGER_MAX_AGE):
        reason = "ledger_stale"
    if (
        reason is None
        and previous is not None
        and has_unexplained_inflow(
            sample_balances(previous), seen.reading.balances, seen.marks, entries
        )
    ):
        reason = "unexplained_inflow"
    return _Judgement(
        reason,
        equity,
        holdings,
        seen.reading.margin_open or holds_assets(holdings),
    )


async def _store_funding(
    store: LiveLossStore,
    seen: Observation,
    anchor: LiveLossAnchor | None,
    previous: LiveLossSample | None,
    clock: StoreClock,
) -> None:
    """Keep the original classification across overlapping walks.

    Record a proven internal credit as baseline so a later walk that lacks
    its debit cannot charge it again. Incomplete walks cannot prove a move,
    so a complete one reviews the Earn credits they left pending.
    """
    if seen.ledger is None:
        return
    funding = seen.ledger.funding()
    internal = set[str]()
    if previous is not None and seen.reading is not None:
        reference = await _reference(store, previous)
        internal = seen.ledger.internal_credits(reference, seen.reading.balances, seen.marks)
    if anchor is not None:
        await _release_paired_credits(store, seen, anchor, funding.keys(), clock)
    known = await store.known_ledger_ids(str(seen.account_id), funding)
    for ledger_id, entry in sorted(funding.items()):
        if ledger_id in known:
            continue
        amount = Decimal(entry.amount)
        value = _value(entry.asset, amount, seen.marks)
        store.session.add(
            LiveLossFunding(
                wallet_id=store.wallet_id,
                account_id=str(seen.account_id),
                ledger_id=ledger_id,
                entry_type=entry.ledger_type[:64],
                subtype=entry.subtype[:64],
                asset=entry.asset,
                amount=entry.amount,
                fee=entry.fee,
                ledger_time=datetime.fromtimestamp(float(entry.ledger_time), UTC),
                detected_at=clock.now,
                detected_eur=None if value is None else str(value),
                state="baseline" if anchor is None or ledger_id in internal else "pending",
                reference_sample_id=None if previous is None else previous.public_id,
                **clock.columns(),
            )
        )
        if ledger_id not in internal:
            logger.warning(
                "Live account funding {} {} {} {}",
                entry.ledger_type,
                ledger_id,
                amount,
                entry.asset,
            )
    await store.session.flush()


async def _release_paired_credits(
    store: LiveLossStore,
    seen: Observation,
    anchor: LiveLossAnchor,
    walked: Iterable[str],
    clock: StoreClock,
) -> None:
    """Pair pending credits from the valid sample recorded when they were detected.

    That sample is bound by its ID, so no clock step can choose another
    one. It must not precede the sample that started the budget: a debit
    after its balance read then left value inside the budget, and the
    credit only brings it back.

    A legacy credit without a reference stays pending for owner review.
    No other sample can prove which balance read preceded that credit.
    """
    ledger = seen.ledger
    if ledger is None or not ledger.complete or seen.reading is None:
        return
    ids = set(walked)
    rows = [
        row
        for row in await store.pending(anchor.account_id)
        if row.ledger_id in ids and is_earn_move(row.entry_type, row.subtype)
    ]
    for sample_id in sorted(
        {row.reference_sample_id for row in rows if row.reference_sample_id is not None}
    ):
        reference = await store.budget_reference(anchor, sample_id)
        if reference is None:
            continue
        found = await _reference(store, reference)
        paired = ledger.internal_credits(found, seen.reading.balances, seen.marks)
        for row in rows:
            if row.reference_sample_id == sample_id and row.ledger_id in paired:
                logger.info("Live account Earn credit {} paired after all", row.ledger_id)
                await store.mark_funding_baseline(row, clock)


async def _reference(store: LiveLossStore, sample: LiveLossSample) -> LedgerReference:
    """Bound a sample's balance read by its start and its commit, allowing for skew."""
    return LedgerReference(
        sample_read_window(sample),
        sample_balances(sample),
        await store.seen_earn_debits(sample),
    )


def _value(asset: str, amount: Decimal, marks: dict[str, AssetMark]) -> Decimal | None:
    """Value a signed amount at the current mark, if there is one."""
    if asset == SETTLEMENT_CURRENCY:
        return amount
    mark = marks.get(asset)
    return None if mark is None or mark.stale else funding_value_eur(amount, mark.price_eur)


def _is_earn_credit(row: LiveLossFunding) -> bool:
    """Identify a credit that a later full ledger walk may prove internal."""
    return is_earn_move(row.entry_type, row.subtype) and Decimal(row.amount) > 0


def _pending_earn_cover(row: LiveLossSample, position: LossPosition) -> Decimal:
    """Value Earn credits already deducted from equity that could still prove internal.

    Use the same highest known values as the loss calculation. An unpriced
    credit provides zero cover. A complete walk can lack the debit or the
    balance evidence needed to prove a pair, so completeness alone does not
    establish that a credit was external.
    """
    prices = sample_prices(row)
    claims = (marked_funding(item, prices) for item in position.pending if _is_earn_credit(item))
    cover = pending_incoming_eur(claim for claim in claims if claim.known_values)
    assert cover is not None
    return cover


async def _measure_loss(
    store: LiveLossStore,
    anchor: LiveLossAnchor,
    seen: Observation,
    row: LiveLossSample,
    clock: StoreClock,
) -> SampleOutcome:
    """Compare the sample with its anchor and latch on a confirmed breach."""
    position = await store.position(anchor)
    for item in position.pending:
        value = _value(item.asset, Decimal(item.amount), seen.marks)
        if value is not None and value > 0:
            await store.raise_credit_value(item, value, clock)
    row.anchor_id = anchor.anchor_id
    sealed = Decimal(anchor.equity_eur)
    loss = _funding_adjusted_loss(row, position, sealed)
    if loss is None:
        if row.invalid_reason == FUNDING_UNVALUED or (row.evidence or {}).get("possible_breach"):
            return "uncertain"
        return "invalid"
    row.loss_eur = str(loss)
    if loss >= position.limit > loss_eur(loss, _pending_earn_cover(row, position), Decimal(0)):
        assert row.evidence is not None
        row.evidence["possible_breach"] = True
        row.valid = False
        row.invalid_reason = row.invalid_reason or "earn_funding_unproven"
        return "uncertain"
    _note_rewards(position, row, clock.now)
    last = position.last_breach
    verdict = breach_verdict(loss, position.limit, row.requested_at, _prior_time(row, last))
    row.breach = verdict != "clear"
    if verdict != "latch":
        return "breach" if row.breach else "valid"
    if not await _is_latched(store):
        assert last is not None and row.evidence is not None
        row.evidence["confirms_breach"] = last.public_id
        holdings = account_holdings(seen.reading.balances if seen.reading else {}, seen.marks)
        reason = halt_reason(loss, position.limit, sealed, holdings)
        await latch_live_halt(store.session, reason, LOSS_HALT_ACTOR)
    return "latched"


def _note_rewards(position: LossPosition, row: LiveLossSample, now: datetime) -> None:
    """Keep the reason on valid samples and log newly accepted credits once."""
    if not row.valid or not position.rewards:
        return
    accepted = position.small_rewards(now, reading=row)
    if not accepted:
        return
    added = accepted - position.recorded_rewards
    assert row.evidence is not None
    row.evidence["small_staking_rewards"] = [*sorted(accepted)]
    if added:
        logger.info(
            "{} new Kraken staking credits within the review allowance, still deducted from equity",
            len(added),
        )


def _funding_adjusted_loss(
    row: LiveLossSample, position: LossPosition, sealed: Decimal
) -> Decimal | None:
    """Use known inflows to prove a breach, never to clear an unpriced credit.

    An unknown positive inflow can only increase the loss. Apply the original
    reading checks before marking the sample invalid. Even an apparent gain
    could include proceeds from selling the credit, so start the watch deadline.
    """
    if not row.valid and row.invalid_reason not in (
        "stale_mark",
        "readings_disagree",
        "unexplained_inflow",
        "ledger_stale",
    ):
        return None
    prices = sample_prices(row)
    claims = [marked_funding(item, prices) for item in position.pending]
    pending = pending_incoming_eur(claims)
    if pending is not None:
        return _supported_loss(row, sealed, pending, position.limit)
    known = pending_incoming_eur(claim for claim in claims if claim.known_values)
    assert known is not None
    loss = _supported_loss(row, sealed, known, position.limit)
    row.valid, row.invalid_reason = False, FUNDING_UNVALUED
    return loss if loss is not None and loss >= position.limit else None


def _supported_loss(
    row: LiveLossSample, sealed: Decimal, pending: Decimal, limit: Decimal
) -> Decimal | None:
    """Separate proof of a loss from permission to reset or start a budget.

    An unexplained credit may mask a still larger loss. Require the higher
    valuation to prove a breach when the ledger or fresh readings disagree.
    A known stale local mark has no vote. Neither path restores freshness.
    """
    if row.valid:
        return loss_eur(sealed, Decimal(str(row.equity_eur)), pending)
    assert row.evidence is not None and row.own_eur is not None and row.kraken_eur is not None
    kraken = Decimal(row.kraken_eur)
    own = kraken if row.invalid_reason == "stale_mark" else Decimal(row.own_eur)
    if loss_eur(sealed, min(own, kraken), pending) >= limit:
        row.evidence["possible_breach"] = True
    lower_bound = loss_eur(sealed, max(own, kraken), pending)
    return lower_bound if lower_bound >= limit else None


def _prior_time(row: LiveLossSample, last: LiveLossSample | None) -> datetime | None:
    """Project elapsed loop time onto this sample, using UTC only across restarts."""
    if last is None:
        return None
    if row.session_id != last.session_id:
        return last.requested_at
    assert row.evidence is not None and last.evidence is not None
    elapsed = float(str(row.evidence["started"])) - float(str(last.evidence["started"]))
    return row.requested_at - timedelta(seconds=elapsed)


async def _is_latched(store: LiveLossStore) -> bool:
    """Read the halt. A corrupt one counts as released, because latching repairs it."""
    try:
        return (await read_live_halt(store.session)).latched
    except LiveHaltStateError:
        return False


def _sample_row(
    store: LiveLossStore, seen: Observation, judged: _Judgement, clock: StoreClock
) -> LiveLossSample:
    """Build the stored form of one sample. Exposure is assumed until it is disproved."""
    equity = judged.equity
    return LiveLossSample(
        wallet_id=store.wallet_id,
        account_id=seen.account_id,
        requested_at=seen.requested_at,
        valid=judged.invalid is None,
        invalid_reason=judged.invalid,
        kraken_eur=None if equity is None else str(equity.kraken_eur),
        own_eur=None if equity is None else str(equity.own_eur),
        equity_eur=None if equity is None else str(equity.equity_eur),
        breach=False,
        exposure=True,
        evidence=_evidence(seen, judged),
        **clock.columns(),
    )


def _evidence(seen: Observation, judged: _Judgement) -> JsonObject | None:
    """Keep the holdings and margin result behind the readings."""
    if seen.reading is None:
        return None
    holdings: JsonObject = {
        item.asset: {
            "quantity": str(item.quantity),
            "price_eur": None if item.mark is None else str(item.mark.price_eur),
            "value_eur": None if item.value_eur is None else str(item.value_eur),
            "stale": item.mark is not None and item.mark.stale,
        }
        for item in judged.holdings
    }
    return {
        "started": seen.started,
        "pending_withdrawal": any(
            entry.ledger_type == "withdrawal" and entry.subtype.casefold() == "pending"
            for entry in (() if seen.ledger is None else seen.ledger.entries)
        ),
        "holdings": holdings,
        "earn_debits": [*(() if seen.ledger is None else seen.ledger.earn_debits())],
        "other_prices_eur": {
            asset: str(mark.price_eur)
            for asset, mark in seen.marks.items()
            if asset not in holdings and not mark.stale
        },
        "unrealized_eur": str(seen.reading.unrealized_eur),
        "margin_open": seen.reading.margin_open,
    }
