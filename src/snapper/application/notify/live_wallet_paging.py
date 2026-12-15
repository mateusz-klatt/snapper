"""Page administrators about live wallet orders that do not close.

One pair of agreeing account snapshots closes one filled order. An order that
waits much longer keeps its capacity and may need ``live-wallet-release``. The
page starts from the durable terminal report, so a restart cannot lose it, and
each user receives it once per order. An order that was reserved and never sent
keeps its capacity too, so it is paged the same way, from its command.
"""

from datetime import datetime
from typing import Literal

from snapper.api.schemas.base import StrictDataSchema
from snapper.core.json_types import JsonObject
from snapper.core.live_wallet_risk import STALLED_FILL_AFTER
from snapper.data.live_wallet_fills import UnsentWalletOrder
from snapper.data.live_wallet_fills import stalled_wallet_fills
from snapper.data.live_wallet_fills import unresolved_late_acceptances
from snapper.data.live_wallet_fills import unsent_wallet_orders
from snapper.data.repository import Repository
from snapper.data.repository_types import AlertEventInsertRow
from snapper.messaging.schemas.data import AlertType

_PERMISSION_FOR_FAN_OUT = "read:system_status"
LIVE_WALLET_SAFETY_TOPIC = "bus.live_wallet_safety"
LIVE_WALLET_PAGE_PREFIX = "live_wallet_"
REJECTION_BACKLOG_PAGE_AFTER_MINUTES = 15
"""Age at which a queued Kraken rejection pages.

Reconciliation runs every minute, so a rejection whose delivery waits on a
failed Kraken read has been retried about fifteen times by then. A transient
outage or rate limit heals within a few cycles, so fifteen minutes stays clear
of those and pages only a backlog that needs an operator. The reservation keeps
its capacity meanwhile, so the page costs only attention, never exposure.
"""


type LiveWalletSafetyKind = Literal[
    "credential_changed",
    "unstored_order_id",
    "unreserved_command",
    "conflicting_material",
    "material_unavailable",
    "claim_account_mismatch",
    "late_acceptance",
    "fill_history_blocked",
    "rejection_backlog",
]
type _SafetyDescription = tuple[AlertType, str, str, str, JsonObject]


class LiveWalletSafetyPage(StrictDataSchema[Literal["live_wallet_safety"]]):
    """Internal notice of a wallet safety condition requiring operator attention."""

    type: Literal["live_wallet_safety"] = "live_wallet_safety"
    wallet_public_id: str
    revision: str
    client_order_id: str | None = None
    issue_kind: LiveWalletSafetyKind | None = None


def _late_acceptance_description(wallet: str, client_id: str) -> _SafetyDescription:
    """Describe the same incident on the bus and in durable page recovery."""
    return (
        "order_unknown",
        "Kraken acceptance found for a closed reservation",
        (
            f"Snapper found a Kraken acceptance for order {client_id} after its reservation closed."
            " New submits are blocked. Reconcile it and use live-wallet-release."
        ),
        f"{LIVE_WALLET_PAGE_PREFIX}late_acceptance.{wallet}.{client_id}",
        {
            "live_wallet_public_id": wallet,
            "body_suppressed": False,
            "client_order_id": client_id,
            "deep_link_path": f"/orders/{client_id}",
        },
    )


def _describe_wallet_safety_notice(notice: LiveWalletSafetyPage) -> _SafetyDescription:
    """Select alert type, copy, dedup key and payload for one live wallet safety page."""
    wallet = notice.wallet_public_id
    client_id = notice.client_order_id
    payload: JsonObject = {"live_wallet_public_id": wallet, "body_suppressed": False}
    if client_id is None:
        return (
            "critical_system_error",
            "Kraken wallet credential changed",
            f"Restart the Kraken executor for wallet {wallet} before it can trade or settle.",
            f"{LIVE_WALLET_PAGE_PREFIX}credential.{wallet}.{notice.revision}",
            payload,
        )
    if notice.issue_kind == "late_acceptance":
        return _late_acceptance_description(wallet, client_id)
    payload |= {"client_order_id": client_id, "deep_link_path": f"/orders/{client_id}"}
    if notice.issue_kind == "unreserved_command":
        return (
            "order_unknown",
            "Unreserved Kraken command requires review",
            (
                f"Dispatched Kraken order {client_id} has no wallet reservation and cannot be"
                " auto-rejected. Verify Kraken state and reconcile it manually."
            ),
            f"{LIVE_WALLET_PAGE_PREFIX}unreserved.{wallet}.{client_id}",
            payload,
        )
    if notice.issue_kind == "claim_account_mismatch":
        return (
            "order_unknown",
            "Kraken send claim belongs to another account",
            (
                f"The current Kraken account differs from the one that claimed order {client_id}."
                " Check the reservation status and reconcile the order against the original account."
            ),
            f"{LIVE_WALLET_PAGE_PREFIX}claim_account_mismatch.{wallet}.{client_id}",
            payload,
        )
    if notice.issue_kind == "material_unavailable":
        return (
            "order_unknown",
            "Kraken command verification delayed",
            (
                f"Unsent Kraken order {client_id} released its wallet capacity, but command"
                " evidence is unavailable. Check the command history. Verification will retry."
            ),
            f"{LIVE_WALLET_PAGE_PREFIX}material_unavailable.{wallet}.{client_id}",
            payload,
        )
    if notice.issue_kind == "fill_history_blocked":
        return (
            "order_unknown",
            "Kraken order fill cannot be booked",
            (
                f"A recorded fill of Kraken order {client_id} has no usable price, so the order"
                " stays blocked. Book the fill from Kraken's trade history, then restart the"
                " executor."
            ),
            f"{LIVE_WALLET_PAGE_PREFIX}fill_history_blocked.{wallet}.{client_id}",
            payload,
        )
    if notice.issue_kind == "rejection_backlog":
        return (
            "order_unknown",
            "Kraken rejection is not delivered",
            (
                f"The committed rejection of Kraken order {client_id} has waited more than"
                f" {REJECTION_BACKLOG_PAGE_AFTER_MINUTES} minutes, because Kraken evidence"
                " could not be read. Check Kraken and the executor log."
            ),
            f"{LIVE_WALLET_PAGE_PREFIX}rejection_backlog.{wallet}.{client_id}",
            payload,
        )
    if notice.issue_kind == "conflicting_material":
        return (
            "order_unknown",
            "Kraken command material conflict requires review",
            (
                f"Unsent Kraken order {client_id} released its wallet capacity, but conflicting"
                " durable command material blocked automatic rejection."
            ),
            f"{LIVE_WALLET_PAGE_PREFIX}material_conflict.{wallet}.{client_id}",
            payload,
        )
    return (
        "order_unknown",
        "Kraken order ID could not be stored",
        f"Kraken accepted order {client_id}, but Snapper could not store its Kraken order ID.",
        f"{LIVE_WALLET_PAGE_PREFIX}order_id.{client_id}",
        payload,
    )


async def build_wallet_safety_alert_rows(
    repo: Repository, notice: LiveWalletSafetyPage
) -> list[AlertEventInsertRow]:
    """Page system-status recipients through the usual safety-critical fanout.

    Args:
        repo: Repository that resolves recipients by permission.
        notice: Safety evidence from the running Kraken executor.

    Returns:
        One candidate alert per operator with system-status permission.
    """
    return _wallet_safety_alert_rows(
        await repo.list_users_with_permission(_PERMISSION_FOR_FAN_OUT),
        _describe_wallet_safety_notice(notice),
    )


def _wallet_safety_alert_rows(
    recipients: list[str], description: _SafetyDescription
) -> list[AlertEventInsertRow]:
    """Build matching alert identities for bus delivery and recovery."""
    alert_type, title, body, dedup_key, payload = description
    return [
        AlertEventInsertRow(
            user_public_id=user_id,
            alert_type=alert_type,
            priority="high",
            is_safety_critical=True,
            title=title,
            body=body,
            payload=payload,
            dedup_key=dedup_key,
            source_topic=LIVE_WALLET_SAFETY_TOPIC,
        )
        for user_id in recipients
    ]


async def build_stalled_fill_alert_rows(
    repo: Repository, now: datetime
) -> list[AlertEventInsertRow]:
    """Build pages for stalled reservations and unresolved late acceptances.

    Args:
        repo: Repository for the reservation and recipient reads.
        now: Entry-boundary timestamp of the scan.

    Returns:
        One candidate per administrator and stalled order. The sidecar claims each identity.
    """
    async with repo.session() as session:
        stalled = await stalled_wallet_fills(session, now - STALLED_FILL_AFTER)
        unsent = await unsent_wallet_orders(session, now - STALLED_FILL_AFTER)
        late = (await session.execute(unresolved_late_acceptances())).all()
    if not (stalled or unsent or late):
        return []
    recipients = await repo.list_users_with_permission(_PERMISSION_FOR_FAN_OUT)
    rows: list[AlertEventInsertRow] = []
    for fill in stalled:
        dedup_key = f"{LIVE_WALLET_PAGE_PREFIX}fill.{fill.client_id}"
        for user_id in recipients:
            rows.append(
                AlertEventInsertRow(
                    user_public_id=user_id,
                    operator_public_id=None,
                    wallet_public_id=None,
                    alert_type="order_unknown",
                    priority="high",
                    is_safety_critical=True,
                    title="Live wallet order not settled",
                    body=(
                        f"Kraken reported {fill.instrument} order {fill.client_id} as filled"
                        " more than 10 minutes ago. It still uses live wallet capacity."
                    ),
                    payload={
                        "deep_link_path": f"/orders/{fill.client_id}",
                        "client_order_id": fill.client_id,
                        "live_wallet_public_id": fill.wallet_id,
                        "reported_at": fill.reported_at.isoformat(),
                        "body_suppressed": False,
                    },
                    dedup_key=dedup_key,
                    thread_key=f"snapper.order.{fill.client_id}",
                    source_topic=None,
                )
            )
    return (
        rows
        + [_unsent_page(order, user_id) for order in unsent for user_id in recipients]
        + [
            row
            for wallet_id, client_id in late
            for row in _wallet_safety_alert_rows(
                recipients, _late_acceptance_description(wallet_id, client_id)
            )
        ]
    )


def _unsent_page(order: UnsentWalletOrder, user_id: str) -> AlertEventInsertRow:
    """Describe one reservation that still holds capacity for an order never sent."""
    return AlertEventInsertRow(
        user_public_id=user_id,
        operator_public_id=None,
        wallet_public_id=None,
        alert_type="order_unknown",
        priority="high",
        is_safety_critical=True,
        title="Live wallet order not sent",
        body=(
            f"{order.instrument} order {order.client_id} was created more than 10 minutes ago"
            " and never sent to Kraken. It still uses live wallet capacity."
        ),
        payload={
            "deep_link_path": f"/orders/{order.client_id}",
            "client_order_id": order.client_id,
            "live_wallet_public_id": order.wallet_id,
            "body_suppressed": False,
        },
        dedup_key=f"{LIVE_WALLET_PAGE_PREFIX}unsent.{order.wallet_id}.{order.client_id}",
        thread_key=f"snapper.order.{order.client_id}",
        source_topic=None,
    )
