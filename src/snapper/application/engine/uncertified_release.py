"""Durable, operator-visible record of an order released past the halt.

Recovery certification is process-global: one contradiction in one
recovered shard refuses order execution for every strategy, wallet,
instrument and mode this coordinator serves. That refusal is right for
a command that could OPEN exposure and wrong for the one that closes
it. Trailing stops and brackets in this system are SOFTWARE plans, not
venue-resting stop orders — on a threshold breach each emits an
ordinary ``reduce_only`` market command that travels the very same
outbox path a strategy entry takes. A halt that refuses both leaves a
live position with its protection silently switched off, and the
outbox keeps bouncing the close until the dispatch TTL expires it, so
the loss is not even visible as a rejection.

The fold that lets the closing command through keys on ``reduce_only``
rather than on the command's ``reason`` or its plan type. A reason is a
string any producer can type; ``reduce_only`` has enforced meaning at
the venue, which clamps the order to the position that actually exists.
Even with a wrong local projection it cannot open new exposure.

That argument holds only where the clamp actually BINDS, and that is two
questions rather than one. Our client has to put the flag on the wire —
``HONOURED_MANUAL_ORDER_FLAGS`` in
:mod:`snapper.application.trade.execution_modifiers` records that Kraken
spot and Kraken Futures do while Kraken Equities, Walutomat and the paper
venue drop it — AND the venue has to have a position kind to bind it to,
which Kraken spot does not for a cash order, because it binds the clamp
to a MARGIN position. A gate that checked only the first would believe it
held a bound it does not hold, and would release an unbounded market
order sized from the very projection that was just contradicted.

Both questions are therefore asked through one authority,
:func:`~snapper.application.trade.execution_modifiers.reduce_only_binds`,
which the REST and MCP submit paths also consult via ``modifier_refusal``.
The halt gate must not be looser than the manual surfaces for identical
parameters: it is the same order either way. The consequence is worth
stating plainly rather than burying — a default Kraken SPOT CASH
configuration gets no release, exactly as before this gate existed, so
its protective closes stay blocked for the duration of a halt.

That is a bound on the DIRECTION of the change and nothing more. It
says nothing about acting on state the system could not certify: the
quantity may be stale, the cycle may already be closed, the side may be
projected from a contradictory checkpoint. Releasing is therefore the
lesser of two known-bad options, never a safe one, so it must never be
quiet. Each release writes an ERROR log carrying the full command
identity and inserts a safety-critical ``alert_events`` row for every
system-status admin.

The log is the load-bearing half by design. Alert DELIVERY is a
separate subsystem with its own independent failure modes, so an
operator reading only logs must still be able to reconstruct exactly
what was released and why. The alert row adds a queryable durable trace
that survives even when delivery is suppressed, because the row is
written before any delivery decision is taken.
"""

from datetime import datetime
from typing import NamedTuple

from snapper.application.trade.execution_modifiers import REDUCE_ONLY
from snapper.application.trade.execution_modifiers import honoured_flags
from snapper.application.trade.execution_modifiers import reduce_only_binds
from snapper.auth.domain.permissions import Permission
from snapper.core.json_types import JsonObject
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.data.repository_types import TradeCommandRow
from snapper.messaging.infrastructure.publisher import SequenceTracker

RELEASE_ALERT_TYPE = "critical_system_error"
"""Reused canonical alert type.

The release is a critical system condition, and reusing the existing
type keeps the wire ``AlertType`` Literal, the generated frontend and
iOS unions, and the translation catalogs untouched. The row carries no
``title_loc_key`` / ``body_loc_key``, which the shared localization
funnel explicitly supports for a producer that opts out, so the stored
English title and body are what every surface renders.
"""

RELEASE_ALERT_PRIORITY = "high"

RELEASE_DEDUP_PREFIX = "uncertified_release"

RELEASE_THREAD_KEY = "snapper.system.uncertified_release"

RELEASE_TITLE = "Uncertified reduce-only release"

RELEASE_SEQUENCE_STREAM = "uncertified_release"

_RECIPIENT_PERMISSION = Permission.READ_SYSTEM_STATUS.value

RELEASE_ALERT_TIMEOUT_S = 5.0
"""Deadline for recording a release, applied after the close is published.

The outbox publish loop is serial and imposes no deadline of its own, so
an unbounded recipient lookup here would stall every later command in the
batch — including other protective closes — until it returned. The
database is also exactly the subsystem that has just failed to certify,
which makes a hang the expected failure rather than an exotic one. Five
seconds is far longer than a healthy indexed lookup and far shorter than
``TRADE_COMMAND_DISPATCH_TTL_S`` (30 s by default), so a stuck alert
write can never push a following close into a TTL expiry.
"""


class ReleaseAlertOutcome(NamedTuple):
    """What one release-alert emission actually managed to do.

    The two counts are kept apart because they mean opposite things to an
    operator and were previously collapsed into a single ``0``. No
    recipient at all is a misconfiguration — the release reached nobody
    and the log is its only trace. Recipients present but nothing
    inserted is the healthy dedup path — an earlier dispatch of the same
    command already wrote the trace, so it is already visible. Reporting
    the second as if it were the first teaches operators to ignore both.

    Attributes:
        recipients: Number of admins holding ``read:system_status``.
        inserted: Number of alert rows this call actually wrote.
    """

    recipients: int
    inserted: int


def inert_clamp_reason(exchange: str, leverage: int | None) -> str | None:
    """Explain why a reduce-only assertion cannot earn the halt release.

    The DECISION is taken once, by ``reduce_only_binds``, and only then
    is the message worded — never the other way round. Deriving the
    verdict from whichever explanation happened to match first is how a
    gate ends up admitting a case nobody wrote an explanation for.

    The wording matters because the two causes have DIFFERENT remedies:
    a venue whose client never forwards the flag needs a client change,
    while a Kraken spot cash order needs either leverage or a manual
    close at the venue. A message naming the wrong one sends an operator
    after the wrong fix mid-incident, which is why this returns prose
    rather than a code — its only consumer is an ERROR line a human
    reads under time pressure.

    Args:
        exchange: The resolved execution venue for the command.
        leverage: Requested margin leverage, or ``None`` for a cash order.

    Returns:
        The reason the clamp does not bind, or ``None`` when it does and
        the command is therefore releasable.
    """
    if reduce_only_binds(exchange, leverage=leverage):
        return None
    if REDUCE_ONLY not in honoured_flags(exchange):
        return (
            f"our own client for {exchange} never puts the clamp on the wire (see "
            f"HONOURED_MANUAL_ORDER_FLAGS), so the assertion is INERT"
        )
    return (
        f"{exchange} forwards the clamp but binds it to a MARGIN position and this "
        f"order carries no leverage, so there is nothing for it to clamp against "
        f"and the assertion is INERT"
    )


def release_trace(cmd: TradeCommandRow) -> str:
    """Render the operator-facing identity of one released command.

    Every identifier needed to find the command, the plan that emitted
    it, and the shard it belongs to sits on one greppable line, so a
    log-only reader never depends on the alert channel to reconstruct
    the release.

    Args:
        cmd: The exposure-reducing command being released.

    Returns:
        Single-line description of the released command.
    """
    return (
        f"command={cmd['public_id']} client_order_id={cmd['client_order_id']} "
        f"shard={cmd['shard_key']} venue={cmd['exchange']} "
        f"instrument={cmd['instrument']} mode={cmd['mode']} side={cmd['side']} "
        f"order_type={cmd['order_type']} quantity={cmd['quantity']} reduce_only=True "
        f"strategy={cmd['strategy_id']} plan={cmd.get('plan_public_id') or '-'} "
        f"correlation={cmd['correlation_id']} "
        f"wallet={cmd.get('wallet_public_id') or '-'} "
        f"source_surface={cmd['source_surface']}"
    )


def cancel_trace(cmd: TradeCommandRow) -> str:
    """Render the operator-facing identity of one halt-state cancel.

    Deliberately narrower than :func:`release_trace`: a cancel acts on a
    RESTING venue order, so the command row's own side and quantity
    describe the order being withdrawn rather than anything being sent,
    and the identifiers that matter are the ones that find that order.

    Args:
        cmd: The cancel command being dispatched.

    Returns:
        Single-line description of the cancelled order's identity.
    """
    return (
        f"command={cmd['public_id']} client_order_id={cmd['client_order_id']} "
        f"exchange_order_id={cmd.get('exchange_order_id') or '-'} "
        f"shard={cmd['shard_key']} venue={cmd['exchange']} "
        f"instrument={cmd['instrument']} mode={cmd['mode']}"
    )


def release_payload(cmd: TradeCommandRow) -> JsonObject:
    """Build the structured alert payload for one released command.

    Args:
        cmd: The exposure-reducing command being released.

    Returns:
        JSON payload mirroring :func:`release_trace` in structured form.
    """
    return {
        "deep_link_path": "/system",
        "reason": "recovery_certification_failed",
        "command_public_id": cmd["public_id"],
        "client_order_id": cmd["client_order_id"],
        "shard_key": cmd["shard_key"],
        "exchange": cmd["exchange"],
        "instrument": cmd["instrument"],
        "mode": cmd["mode"],
        "side": cmd["side"],
        "order_type": cmd["order_type"],
        "quantity": cmd["quantity"],
        "reduce_only": True,
        "strategy_id": cmd["strategy_id"],
        "plan_public_id": cmd.get("plan_public_id"),
        "correlation_id": cmd["correlation_id"],
        "source_surface": cmd["source_surface"],
    }


def release_body(cmd: TradeCommandRow) -> str:
    """Render the alert body for one released command.

    Kept deliberately short: the ``alert_events.body`` column is bounded
    and the full detail already lives in the payload and in the ERROR
    log line, so the body only has to make the condition unmistakable.

    Args:
        cmd: The exposure-reducing command being released.

    Returns:
        Body text for the alert row.
    """
    return (
        f"Recovery certification FAILED and a reduce-only close was released "
        f"anyway: {cmd['side']} {cmd['quantity']} {cmd['instrument']} on "
        f"{cmd['exchange']} ({cmd['mode']}). The venue clamps it to the real "
        f"position, but this system could not certify that position. Verify the "
        f"position and the emitting plan. Command {cmd['public_id']}."
    )


async def emit_uncertified_release_alert(
    repository: Repository,
    cmd: TradeCommandRow,
    tracker: SequenceTracker,
    now: datetime,
) -> ReleaseAlertOutcome:
    """Insert one safety-critical alert row per system-status admin.

    Dedup is keyed on the command's own ``public_id``, so a redispatch
    of the same command cannot multiply rows while two DIFFERENT
    releases are never collapsed into one — the operator sees exactly
    one trace per released command.

    Args:
        repository: Repository handle for the recipient lookup and the
            dedup-guarded inserts.
        cmd: The exposure-reducing command being released.
        tracker: Sequence source for the emitting coordinator.
        now: Entry-boundary timestamp for every inserted row.

    Returns:
        The recipient count alongside the number of rows actually
        written, so the caller can tell "nobody could receive this" from
        "an earlier dispatch already recorded it".
    """
    recipients = await repository.list_users_with_permission(_RECIPIENT_PERMISSION)
    dedup_key = f"{RELEASE_DEDUP_PREFIX}.{cmd['public_id']}"
    payload = release_payload(cmd)
    body = release_body(cmd)
    inserted = 0
    for recipient in recipients:
        row = AlertEventInsertRow(
            session_id=tracker.session_id,
            sequence_id=tracker.next_sequence(RELEASE_SEQUENCE_STREAM),
            timestamp=now,
            user_public_id=recipient,
            operator_public_id=cmd.get("operator_public_id"),
            wallet_public_id=cmd.get("wallet_public_id") or None,
            alert_type=RELEASE_ALERT_TYPE,
            priority=RELEASE_ALERT_PRIORITY,
            is_safety_critical=True,
            title=RELEASE_TITLE,
            body=body,
            payload=payload,
            dedup_key=dedup_key,
            thread_key=RELEASE_THREAD_KEY,
            source_topic=None,
        )
        if await repository.insert_alert_event_if_dedup_absent(row) is not None:
            inserted += 1
    return ReleaseAlertOutcome(recipients=len(recipients), inserted=inserted)
