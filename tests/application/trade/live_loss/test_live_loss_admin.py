"""Exercise wallet identity, human approval and the shared live halt lock."""

import asyncio
import json
from dataclasses import replace
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from functools import partial
from unittest.mock import AsyncMock
from uuid import uuid7

import pytest
from fastapi import FastAPI
from httpx import ASGITransport
from httpx import AsyncClient
from sqlalchemy import delete
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy import update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from snapper.application.trade import live_loss_admin
from snapper.application.trade.caps_enforcer import CapsViolationError
from snapper.application.trade.live_halt import LiveHaltAuditedRefusalError
from snapper.application.trade.live_halt import LiveHaltRequestError
from snapper.application.trade.live_halt import LiveHaltResetAcknowledgement
from snapper.application.trade.live_halt import LiveHaltState
from snapper.application.trade.live_halt import LiveHaltStateError
from snapper.application.trade.live_halt import commit_live_halt_write
from snapper.application.trade.live_halt import reserve_live_halt_write
from snapper.application.trade.live_halt import reset_live_halt
from snapper.application.trade.live_loss_account import AccountReading
from snapper.application.trade.live_loss_admin import LiveLossStatus
from snapper.application.trade.live_loss_admin import LossAdminRequest
from snapper.application.trade.live_loss_admin import confirm_funding
from snapper.application.trade.live_loss_admin import re_anchor
from snapper.application.trade.live_loss_admin import reclassify_futures_results
from snapper.application.trade.live_loss_admin import seal_anchor
from snapper.application.trade.live_loss_admin import wallet_loss_status
from snapper.application.trade.live_loss_sampler import store_observation
from snapper.application.trade.live_notional import LiveSubmitRefusalError
from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.auth.dependencies import get_current_user
from snapper.auth.domain.permissions import Permission
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.core.live_loss_risk import CLOCK_SKEW
from snapper.core.live_loss_risk import LIVE_LOSS_LIMIT_REACHED
from snapper.core.live_loss_risk import AssetMark
from snapper.data import repository as repository_module
from snapper.data.live_loss_store import LiveLossClockError
from snapper.data.live_loss_store import LiveLossStore
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.live_wallet_store import WalletCredentialChangedError
from snapper.data.models import Control
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossSample
from snapper.data.models import LiveWalletObservation
from snapper.data.models import LiveWalletReservation
from snapper.data.models import Setting
from snapper.data.models import TradeCommand
from snapper.data.models import WalletCredential
from snapper.data.order_locks import lock_wallet_fence
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import TemporalVersionConflictError
from snapper.data.repository import where_open_setting
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server import live_loss_routes
from snapper.server.dependencies import get_repository_dependency
from tests.application.trade.live_loss.test_live_loss_sampler import _entry
from tests.application.trade.live_loss.test_live_loss_sampler import _record
from tests.application.trade.live_loss.test_live_loss_sampler import _seen
from tests.application.trade.test_live_halt import _OWNER
from tests.application.trade.test_live_halt import _latch
from tests.application.trade.test_live_halt import _principal
from tests.application.trade.test_live_halt import _reset
from tests.application.trade.test_live_halt import _state
from tests.application.trade.test_live_wallet_admission import WalletCase
from tests.application.trade.test_live_wallet_admission import _add_wallet
from tests.application.trade.test_live_wallet_admission import _postgresql_case
from tests.application.trade.test_live_wallet_admission import _rotate_credential
from tests.data.test_apns_admission_pg_witness import _SKIP_REASON
from tests.data.test_apns_admission_pg_witness import _WITNESS_URL
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import raw_order_by_hand
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import OWNER_ACTOR
from tests.helpers.live_halt import SYSTEM_ACTOR
from tests.helpers.live_loss import loss_funding
from tests.helpers.live_loss import loss_sample
from tests.helpers.live_loss import seed_loss_anchor


def _request(case: WalletCase) -> LossAdminRequest:
    """Identify the wallet and the owner who reviewed it."""
    return LossAdminRequest(
        case.credential.wallet_public_id,
        "Reviewed balances",
        OWNER_ACTOR,
        confirm_no_pending_withdrawals=True,
    )


async def _unseal(case: WalletCase) -> LossAdminRequest:
    """Arrange a newly provisioned wallet in halted mode."""
    await case.set_value("live_trading_mode", "halted")
    async with case.primary.session() as session:
        await session.execute(delete(LiveLossAnchor))
        await session.commit()
    return _request(case)


async def _status(case: WalletCase) -> LiveLossStatus:
    """Read the status outside the writer transaction."""
    async with case.primary.session() as session:
        return await wallet_loss_status(session, _request(case).wallet_id)


def _pending_result(case: WalletCase, ledger_id: str) -> LiveLossFunding:
    """Build a pre-fix derivatives result that was stored as pending funding."""
    result = loss_funding(_request(case).wallet_id, "-0.01", asset="USD")
    result.ledger_id = ledger_id
    result.entry_type = "derivativesfuturestrade"
    result.fee = "0.002"
    return result


async def _reclassify(
    case: WalletCase,
    anchor_id: str,
    ledger_ids: list[str],
    *,
    request: LossAdminRequest | None = None,
) -> LiveLossStatus:
    """Commit the operator's reviewed ledger correction under the real writer."""
    return await commit_live_halt_write(
        case.primary,
        partial(
            reclassify_futures_results,
            request=request or _request(case),
            ledger_ids=ledger_ids,
            anchor_id=anchor_id,
        ),
    )


async def _reset_releasing(
    repository: SQLAlchemyRepository, episode_id: str | None, release: list[str]
) -> LiveHaltState:
    """Reset one episode and close the displaced budgets the owner named."""
    return await commit_live_halt_write(
        repository,
        partial(
            reset_live_halt,
            reason="Reviewed",
            actor=OWNER_ACTOR,
            episode_id=str(episode_id),
            acknowledged=LiveHaltResetAcknowledgement(release_anchor_ids=frozenset(release)),
        ),
    )


def _client(
    repo: SQLAlchemyRepository, principal: AuthPrincipal | None, *, browser: bool = False
) -> AsyncClient:
    """Use the actual permissions and CSRF dependencies with an isolated repository."""
    app = FastAPI()
    app.include_router(live_loss_routes.router, prefix="/api")
    app.dependency_overrides[get_current_user] = lambda: principal
    app.dependency_overrides[get_repository_dependency] = lambda: repo
    return AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test/api/live-loss/",
        headers={} if browser else {"Authorization": "Bearer fixture"},
    )


async def test_seal_confirm_reanchor_history(wallet_case: WalletCase) -> None:
    """Only re-anchoring forgets the loss.

    Given a halted wallet,
    When the owner seals and confirms a deposit,
    Then only re-anchoring forgets the loss.
    """
    case = wallet_case
    request = await _unseal(case)
    await case.observation("0")
    body = {"wallet_public_id": request.wallet_id, "reason": request.reason}
    async with _client(case.primary, _OWNER) as client:
        before = (await client.get("status")).json()[0]
        assert before["anchor"] is None and before["exposure_block"] == "live_loss_anchor_missing"
        reviewed = {**body, "confirm_no_pending_withdrawals": True}
        sealed = await client.post("seal", json=reviewed)
        assert sealed.status_code == 200, sealed.text
        identity = sealed.json()["anchor"]["anchor_id"]
        assert (await client.post("seal", json=reviewed)).status_code == 409
        funding = loss_funding(request.wallet_id)
        async with case.primary.session() as session:
            session.add_all((funding, loss_sample(request.wallet_id, "108")))
            await session.commit()
        status = (await client.get("status")).json()[0]
        evidence = status["last_valid_sample"]
        assert status["loss_eur"] == "12" and status["limit_eur"] == "50"
        assert evidence["kraken_eur"] == evidence["own_eur"] == "108"
        assert evidence["age_seconds"] >= 0 and evidence["holdings"][0]["asset"] == "EUR"
        assert not status["breach"] and status["blindness"] == "none"
        assert status["pending_funding"][0]["proposed_eur"] == "20"
        confirm = {**body, "anchor_id": identity, "ledger_ids": [funding.ledger_id]}
        result = await client.post("confirm-funding", json=confirm)
        assert result.status_code == 200, result.text
        after = result.json()
        assert after["loss_eur"] == "12" and after["anchor"]["equity_eur"] == "120"
        assert not after["pending_funding"]
        renew = {**reviewed, "anchor_id": after["anchor"]["anchor_id"]}
        assert (await client.post("re-anchor", json=renew)).status_code == 422
        assert (
            await client.post("re-anchor", json={**renew, "confirm_new_budget": False})
        ).status_code == 422
        assert (
            await client.post("re-anchor", json={**renew, "confirm_new_budget": 1})
        ).status_code == 422
        reset = await client.post("re-anchor", json={**renew, "confirm_new_budget": True})
        assert reset.status_code == 200, reset.text
        assert reset.json()["loss_eur"] == "0"
    async with case.primary.session() as session:
        anchors = (await session.scalars(select(LiveLossAnchor).order_by(LiveLossAnchor.id))).all()
        entries = (
            await session.scalars(select(LiveLossFunding).order_by(LiveLossFunding.id))
        ).all()
        audits = (await session.scalars(select(Control).order_by(Control.id))).all()
    first, second, third = anchors
    assert first.known_to == second.timestamp and second.known_to == third.timestamp
    assert first.budget_started_at == second.budget_started_at < third.budget_started_at
    assert first.holdings == second.holdings and first.ledger_through == second.ledger_through
    assert entries[0].known_to == entries[1].timestamp and entries[1].state == "confirmed"
    assert [r.message_type for r in audits] == [
        "live-loss-seal",
        "live-loss-funding",
        "live-loss-re-anchor",
    ]
    assert json.loads(audits[1].payload or "{}")["previous_anchor_id"] == identity


@pytest.mark.parametrize(
    "condition,code",
    [
        ("mode", "requires_halted_mode"),
        ("pending", "funding_unconfirmed"),
        ("stale", "sample_unusable"),
        ("no_ledger", "sample_unusable"),
        ("just_funded", "sample_unusable"),
        ("no_snapshot", "sample_unusable"),
        ("different", "sample_unusable"),
        ("no_sample", "sample_unusable"),
        ("working", "orders_unresolved"),
        ("unreadable", "orders_unresolved"),
        ("send", "orders_unresolved"),
        ("invalid", "sample_unusable"),
    ],
)
async def test_seal_requires_reviewable_evidence(
    wallet_case: WalletCase, condition: str, code: str
) -> None:
    """Refuse without creating an anchor.

    Given incomplete evidence,
    When a budget is requested,
    Then refuse without creating an anchor.
    """
    case = wallet_case
    await case.observation("0")
    if condition in ("working", "send"):
        await case.place(case.request(0.1))
        if condition == "working":
            await case.gate().refresh()
    if condition == "unreadable":
        case.venue.open["HAND"] = raw_order_by_hand(case.request(0.1))
        await case.gate().refresh()
    request = _request(case) if condition == "mode" else await _unseal(case)
    async with case.primary.session() as session:
        if condition == "mode":
            await session.execute(delete(LiveLossAnchor))
        await _spoil_evidence(session, request.wallet_id, condition)
        await session.commit()
    with pytest.raises(LiveHaltRequestError) as raised:
        await commit_live_halt_write(case.primary, partial(seal_anchor, request=request))
    assert raised.value.code == f"live_loss_{code}"
    assert (await _status(case)).anchor is None


async def _spoil_evidence(session: AsyncSession, wallet: str, condition: str) -> None:
    """Supply one unusable prerequisite at a time."""
    if condition in ("pending", "just_funded"):
        row = loss_funding(wallet)
        row.state = "pending" if condition == "pending" else "baseline"
        session.add(row)
    if condition == "no_sample":
        await session.execute(delete(LiveLossSample))
    if condition == "no_snapshot":
        await session.execute(delete(LiveWalletObservation))
    fields: dict[str, dict[str, object]] = {
        "stale": {"requested_at": datetime.now(UTC) - timedelta(seconds=61)},
        "no_ledger": {"ledger_through": None},
        "different": {"account_id": ACCOUNT_B},
        "invalid": {"valid": False},
    }
    if condition in fields:
        await session.execute(update(LiveLossSample).values(**fields[condition]))


async def test_human_and_review_required(wallet_case: WalletCase) -> None:
    """Reject before writing.

    Given an active budget,
    When the actor or reviewed identity is wrong,
    Then reject before writing.
    """
    case = wallet_case
    request = _request(case)
    for invalid, code in [
        (replace(request, actor=SYSTEM_ACTOR), "human_only"),
        (replace(request, reason=" "), "invalid_reason"),
        (replace(request, wallet_id=str(uuid7())), "wallet_unknown"),
    ]:
        with pytest.raises(LiveHaltRequestError) as raised:
            await commit_live_halt_write(case.primary, partial(seal_anchor, request=invalid))
        assert raised.value.code == f"live_loss_{code}"
    for code in ("anchor_mismatch", "anchor_missing"):
        with pytest.raises(LiveHaltRequestError) as raised:
            await commit_live_halt_write(
                case.primary, partial(re_anchor, request=request, anchor_id=str(uuid7()))
            )
        assert raised.value.code == f"live_loss_{code}"
        await _unseal(case)


async def test_confirmation_is_atomic_and_bounded(wallet_case: WalletCase) -> None:
    """No funds are credited.

    Given an unpriced token and a pre-anchor withdrawal,
    When an amount is unsafe,
    Then no funds are credited.
    """
    case = wallet_case
    request = _request(case)
    outgoing = loss_funding(request.wallet_id, "-25", age=10)
    incoming = loss_funding(request.wallet_id, "10", asset="BTC")
    async with case.primary.session() as session:
        session.add_all((outgoing, incoming))
        await session.commit()
    status = await _status(case)
    assert (
        status.anchor and status.loss_eur is None and status.pending_funding[1].proposed_eur is None
    )
    for ids in (
        [],
        ["unknown"],
        [outgoing.ledger_id] * 2,
        [outgoing.ledger_id, incoming.ledger_id],
    ):
        with pytest.raises(LiveHaltRequestError) as raised:
            await commit_live_halt_write(
                case.primary,
                partial(
                    confirm_funding,
                    request=request,
                    ledger_ids=ids,
                    anchor_id=status.anchor.anchor_id,
                ),
            )
        assert raised.value.code in {"live_loss_funding_unknown", "live_loss_amount_refused"}
    assert (await _status(case)).anchor == status.anchor


async def test_second_wallet_cannot_seal_against_an_open_account_budget(
    wallet_case: WalletCase,
) -> None:
    """Prevent a second wallet from creating an anchor it could confirm funding against.

    Given a second wallet with prior reconciled evidence for the anchored account,
    When the owner tries to seal it from otherwise usable evidence,
    Then the existing account budget refuses the second seal.
    """
    case = wallet_case
    await case.observation("0")
    duplicate = await _add_wallet(
        case.primary, "other wallet on the anchored account", age=timedelta(minutes=1)
    )
    await case.set_value("live_trading_mode", "halted")
    async with case.primary.session() as session:
        await session.execute(
            update(LiveWalletObservation).values(wallet_id=duplicate.wallet_public_id)
        )
        session.add(loss_sample(duplicate.wallet_public_id))
        await session.commit()
    request = replace(_request(case), wallet_id=duplicate.wallet_public_id)
    with pytest.raises(LiveHaltRequestError, match="another wallet"):
        await commit_live_halt_write(case.primary, partial(seal_anchor, request=request))


@pytest.mark.parametrize(
    "principal",
    [
        None,
        *[
            _principal(role, Permission.RESET_LIVE_HALT)
            for role in UserRole
            if role != UserRole.ADMIN
        ],
        _principal(UserRole.ADMIN, Permission.STOP_LIVE_TRADING),
        _OWNER.model_copy(update={"delegate_public_id": str(uuid7())}),
        _OWNER.model_copy(update={"is_active": False}),
    ],
)
async def test_only_humans_write(
    halt_repo: SQLAlchemyRepository, principal: AuthPrincipal | None
) -> None:
    """Refuse every write.

    Given anonymous, AI or restricted credentials,
    When a budget changes,
    Then refuse every write.
    """
    reviewed = str(uuid7())
    async with _client(halt_repo, principal) as client:
        if principal is None or principal.role != UserRole.ADMIN:
            assert (await client.get("status")).status_code == (401 if principal is None else 403)
        for path, fields in (
            ("seal", {"confirm_no_pending_withdrawals": True}),
            ("confirm-funding", {"ledger_ids": ["d"], "anchor_id": reviewed}),
            (
                "re-anchor",
                {
                    "anchor_id": str(uuid7()),
                    "confirm_new_budget": True,
                    "confirm_no_pending_withdrawals": True,
                },
            ),
        ):
            response = await client.post(
                path, json={"wallet_public_id": HALT_WALLET, "reason": "audit", **fields}
            )
            assert response.status_code == (401 if principal is None else 403)
    async with halt_repo.session() as session:
        rows = (await session.scalars(select(Control))).all()
    if principal is None:
        assert not rows
    else:
        (audit,) = rows
        assert audit.message_type == "live-loss-funding-refused"
        assert audit.transport == "rest" and audit.outcome == "error"
        payload = json.loads(audit.payload or "{}")
        assert payload["actor"] == principal.user_public_id
        assert payload["reviewed_anchor_id"] == reviewed and payload["ledger_ids"] == ["d"]
        if principal.delegate_public_id is not None:
            expected = "delegate"
            assert payload["delegate_public_id"] == principal.delegate_public_id
        else:
            expected = "user" if principal.is_active else "inactive_user"
        assert payload["actor_kind"] == expected


async def test_funding_refusal_needs_no_halt_reservation(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Audit a denied request without the lock that guards stops and seals.

    Given an AI delegate and a halt writer reservation that must not be taken,
    When the delegate asks to confirm funding,
    Then the request is refused and the refusal is still audited as the delegate's.
    """
    reserve = AsyncMock(side_effect=AssertionError("the refusal took the halt reservation"))
    monkeypatch.setattr(live_loss_admin, "reserve_live_halt_write", reserve)
    delegate = _OWNER.model_copy(update={"delegate_public_id": str(uuid7())})
    body = {"wallet_public_id": HALT_WALLET, "reason": "audit", "ledger_ids": ["d"]}
    async with _client(halt_repo, delegate) as client:
        response = await client.post("confirm-funding", json={**body, "anchor_id": str(uuid7())})
    assert response.status_code == 403
    reserve.assert_not_awaited()
    async with halt_repo.session() as session:
        payload = await session.scalar(select(Control.payload))
    assert json.loads(payload or "{}")["actor_kind"] == "delegate"


@pytest.mark.parametrize("ids", [[], [""], ["x" * 65], ["x"] * 101])
async def test_rest_funding_id_limits(halt_repo: SQLAlchemyRepository, ids: list[str]) -> None:
    """Reject malformed funding requests at the API boundary.

    Given missing or oversized ledger IDs,
    When the owner submits a confirmation,
    Then REST returns a validation error before the funding action runs.
    """
    payload = {
        "wallet_public_id": HALT_WALLET,
        "reason": "review",
        "anchor_id": str(uuid7()),
        "ledger_ids": ids,
    }
    async with _client(halt_repo, _OWNER) as client:
        response = await client.post("confirm-funding", json=payload)
    assert response.status_code == 422
    assert response.json()["detail"][0]["loc"][:2] == ["body", "ledger_ids"]


async def test_browser_and_unavailable_database(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fail without disclosing SQL.

    Given an owner,
    When CSRF evidence or the store is absent,
    Then fail without disclosing SQL.
    """
    body = {
        "wallet_public_id": HALT_WALLET,
        "reason": "audit",
        "confirm_no_pending_withdrawals": True,
    }
    async with _client(halt_repo, _OWNER, browser=True) as client:
        client.cookies.set("access_token", "cookie")
        for path in ("seal", "re-anchor", "confirm-funding"):
            assert (await client.post(path, json=body)).status_code == 403
    monkeypatch.setattr(
        live_loss_routes, "live_loss_status", AsyncMock(side_effect=SQLAlchemyError("secret"))
    )
    monkeypatch.setattr(
        live_loss_routes, "seal_anchor", AsyncMock(side_effect=SQLAlchemyError("secret"))
    )
    async with _client(halt_repo, _OWNER) as client:
        for response in (await client.get("status"), await client.post("seal", json=body)):
            assert response.status_code == 503 and "secret" not in response.text


@pytest.mark.parametrize(
    "equity,age,code",
    [("50", 0, "limit_reached"), ("100", 120, "sample_stale"), (None, 0, "sample_stale")],
)
async def test_reset_veto_even_with_override(
    wallet_case: WalletCase, equity: str | None, age: int, code: str
) -> None:
    """The unresolved-order override cannot bypass the loss check.

    Given a manual stop,
    When there is no valid sample, the reading is stale or loss reaches the limit,
    Then only a fresh recovery allows reset.
    """
    case = wallet_case
    await case.set_value("live_trading_mode", "halted")
    wallet = _request(case).wallet_id
    original = (await _status(case)).anchor
    episode = (await _latch(case.primary)).state.episode_id
    async with case.primary.session() as session:
        await session.execute(
            update(LiveLossSample).values(
                valid=equity is not None,
                equity_eur=equity,
                requested_at=datetime.now(UTC) - timedelta(seconds=age),
            )
        )
        await session.commit()
    action = partial(
        reset_live_halt,
        reason="review",
        actor=OWNER_ACTOR,
        episode_id=str(episode),
        acknowledged=LiveHaltResetAcknowledgement(override_unresolved=True),
    )
    with pytest.raises(LiveHaltRequestError) as raised:
        await commit_live_halt_write(case.primary, action)
    assert raised.value.code == f"live_loss_{code}"
    async with case.primary.session() as session:
        session.add(loss_sample(wallet, "51"))
        await session.commit()
    assert not (await _reset(case.primary, episode)).latched
    assert (await _status(case)).anchor == original


async def test_rotation_and_changed_account(wallet_case: WalletCase) -> None:
    """Preserve its anchor and isolate different accounts.

    Given the same key owner,
    When keys rotate,
    Then preserve its anchor and isolate different accounts.
    """
    case = wallet_case
    original = await _status(case)
    await _rotate_credential(case)
    assert (await _status(case)).anchor == original.anchor
    await case.set_value("live_trading_mode", "halted")
    episode = (await _latch(case.primary)).state.episode_id
    other = loss_sample(_request(case).wallet_id)
    other.account_id = ACCOUNT_B
    async with case.primary.session() as session:
        session.add(other)
        await session.commit()
    moved = await _status(case)
    assert moved.exposure_block == "live_loss_anchor_missing"
    assert [budget.account_id for budget in moved.other_account_budgets] == [ACCOUNT_A]
    with pytest.raises(LiveHaltRequestError) as raised:
        await _reset(case.primary, episode)
    assert raised.value.code == "live_loss_budget_displaced"
    assert original.anchor is not None
    released = await _reset_releasing(case.primary, episode, [original.anchor.anchor_id])
    assert not released.latched
    assert not (await _status(case)).other_account_budgets
    async with case.primary.session() as session:
        assert await LiveLossStore(session, _request(case).wallet_id).anchor(ACCOUNT_A) is None


async def test_reset_keeps_a_live_budget_after_a_mistaken_key(wallet_case: WalletCase) -> None:
    """Keep a live wallet's budget open when one sample names another account.

    Given a wallet that lost 45 EUR on its account while the halt is latched,
    When a wrong key stores one sample of another account and the right key comes back,
    Then the reset refuses, the status lists the budget, and the 45 EUR still count afterwards.
    """
    case = wallet_case
    await case.set_value("live_trading_mode", "halted")
    wallet = _request(case).wallet_id
    original = (await _status(case)).anchor
    assert original is not None
    async with case.primary.session() as session:
        session.add(loss_sample(wallet, "55"))
        await session.commit()
    episode = (await _latch(case.primary)).state.episode_id
    wrong = loss_sample(wallet)
    wrong.account_id = ACCOUNT_B
    async with case.primary.session() as session:
        session.add(wrong)
        await session.commit()
    with pytest.raises(LiveHaltRequestError) as raised:
        await _reset(case.primary, episode)
    assert raised.value.code == "live_loss_budget_displaced"
    displaced = await _status(case)
    assert displaced.account_id == ACCOUNT_B and displaced.anchor is None
    assert [(row.account_id, row.anchor) for row in displaced.other_account_budgets] == [
        (ACCOUNT_A, original)
    ]
    async with case.primary.session() as session:
        session.add(loss_sample(wallet, "55"))
        await session.commit()
    restored = await _status(case)
    assert restored.anchor == original and restored.loss_eur == "45"
    assert not restored.other_account_budgets
    with pytest.raises(LiveHaltRequestError) as raised:
        await _reset_releasing(case.primary, episode, [original.anchor_id])
    assert raised.value.code == "live_loss_release_invalid"
    assert not (await _reset(case.primary, episode)).latched
    assert (await _status(case)).anchor == original


async def _reset_after_move(case: WalletCase, episode: str | None, *, moved: bool) -> LiveHaltState:
    """Reset, naming the old budget when its live wallet sampled another account."""
    if not moved:
        return await _reset(case.primary, episode)
    with pytest.raises(LiveHaltRequestError) as raised:
        await _reset(case.primary, episode)
    assert raised.value.code == "live_loss_budget_displaced"
    (displaced,) = (await _status(case)).other_account_budgets
    return await _reset_releasing(case.primary, episode, [displaced.anchor.anchor_id])


@pytest.mark.parametrize("moved", [False, True])
async def test_owner_reset_closes_orphaned_budget(wallet_case: WalletCase, moved: bool) -> None:
    """The owner can explicitly close the old budget through the halt reset.

    Given an account with losses and pending funding whose wallet stops using it,
    When the owner resets the halt and then seals the replacement wallet,
    Then the former budget is closed with an audit and ledger IDs remain accounted for.
    """
    case = wallet_case
    await case.set_value("live_trading_mode", "halted")
    old_wallet = case.credential.wallet_public_id
    latest = _seen("40")
    funding = loss_funding(old_wallet, "20")
    assert await _record(case.primary, latest, case.credential) == "breach"
    async with case.primary.session() as session:
        session.add(funding)
        if moved:
            sample = loss_sample(old_wallet)
            sample.account_id = ACCOUNT_B
            session.add(sample)
        else:
            await session.execute(
                update(WalletCredential)
                .where(WalletCredential.public_id == case.credential.public_id)
                .values(known_to=datetime.now(UTC))
            )
        await session.commit()
    replacement = await _add_wallet(case.primary, "replacement", age=timedelta(minutes=1))
    await KrakenWalletAdmission(case.primary, case.client, replacement).refresh()
    entry = _entry(funding.ledger_id, amount="20", balance="40")
    seen = _seen("40", entry)
    assert await _record(case.primary, seen, replacement) == "invalid"
    episode = (await _latch(case.primary)).state.episode_id
    with pytest.raises(LiveHaltRequestError, match="Only the owner"):
        await _reset(case.primary, episode, SYSTEM_ACTOR)
    assert await _record(case.primary, seen, replacement) == "invalid"
    assert not (await _reset_after_move(case, episode, moved=moved)).latched
    assert await _record(case.primary, _seen("40", entry), replacement) == "valid"
    request = replace(_request(case), wallet_id=replacement.wallet_public_id)
    sealed = await commit_live_halt_write(case.primary, partial(seal_anchor, request=request))
    assert sealed.anchor is not None and sealed.anchor.equity_eur == "40"
    assert sealed.loss_eur == "0" and not sealed.pending_funding
    async with case.primary.session() as session:
        old = await session.scalar(
            select(LiveLossAnchor).where(LiveLossAnchor.wallet_id == old_wallet)
        )
        audit = await session.scalar(
            select(Control).where(Control.message_type == "live-loss-orphan-closed")
        )
        revisions = (
            await session.scalars(
                select(LiveLossFunding)
                .where(LiveLossFunding.ledger_id == funding.ledger_id)
                .order_by(LiveLossFunding.id)
            )
        ).all()
    assert old is not None and old.known_to.year < 9999
    assert [row.state for row in revisions] == ["pending", "baseline"]
    assert audit is not None and audit.outcome == "ok"
    payload = json.loads(audit.payload or "{}")
    assert payload["episode_id"] == episode and payload["reason"] == "Reviewed"
    assert payload["actor"] == OWNER_ACTOR.name
    assert payload["anchor_id"] == old.anchor_id and payload["loss_eur"] == "80"
    assert payload["ledger_ids"] == [funding.ledger_id]


async def test_owner_reset_preserves_funding_for_a_current_budget(wallet_case: WalletCase) -> None:
    """Keep account-wide pending entries when a legacy orphan shares the account.

    Given a current anchor and an orphaned anchor for the same account,
    When the owner resets the halt,
    Then only the orphan closes and the funding remains pending for the current anchor.
    """
    case = wallet_case
    await case.set_value("live_trading_mode", "halted")
    orphan = await seed_loss_anchor(case.primary, str(uuid7()))
    pending = loss_funding(orphan.wallet_id, "20")
    async with case.primary.session() as session:
        await session.execute(
            update(LiveLossSample).values(requested_at=datetime.now(UTC) - timedelta(minutes=10))
        )
        session.add(pending)
        await session.commit()
    episode = (await _latch(case.primary)).state.episode_id
    with pytest.raises(LiveHaltRequestError) as raised:
        await _reset(case.primary, episode)
    assert raised.value.code == "live_loss_sample_stale"
    async with case.primary.session() as session:
        session.add(loss_sample(case.credential.wallet_public_id))
        await session.commit()
    before = await _status(case)
    assert not (await _reset(case.primary, episode)).latched
    after = await _status(case)
    assert after.anchor == before.anchor
    assert after.pending_funding == before.pending_funding and after.pending_funding
    async with case.primary.session() as session:
        assert await LiveLossStore(session, orphan.wallet_id).anchor(ACCOUNT_A) is None


async def test_owner_reset_rolls_back_a_budget_ahead_of_its_clock(wallet_case: WalletCase) -> None:
    """Roll back every reset write if an orphan cannot be versioned safely.

    Given an orphan with unpriced funding and a funding revision ahead of the reset host,
    When the owner resets before and after the host clock catches up,
    Then the first attempt retains both the budget and latch, and the retry audits unknown loss.
    """
    case = wallet_case
    await case.set_value("live_trading_mode", "halted")
    orphan = await seed_loss_anchor(case.primary, str(uuid7()), account_id=ACCOUNT_B)
    pending = loss_funding(orphan.wallet_id, "1", asset="NEW")
    pending.account_id = ACCOUNT_B
    pending.timestamp += timedelta(seconds=60)
    async with case.primary.session() as session:
        session.add(pending)
        await session.commit()
    episode = (await _latch(case.primary)).state.episode_id
    async with case.primary.session() as session:
        store = LiveLossStore(session, orphan.wallet_id)
        with pytest.raises(LiveHaltStateError, match="ahead of this host"):
            await _reset(case.primary, episode)
        assert (await _state(case.primary)).latched
        assert await store.anchor(ACCOUNT_B) is not None
        await session.execute(
            update(LiveLossFunding)
            .where(LiveLossFunding.id == pending.id)
            .values(timestamp=pending.detected_at)
        )
        await session.commit()
    assert not (await _reset(case.primary, episode)).latched
    async with case.primary.session() as session:
        audit = await session.scalar(
            select(Control).where(Control.message_type == "live-loss-orphan-closed")
        )
    assert audit is not None and json.loads(audit.payload or "{}")["loss_eur"] is None


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_null_earn_reference_keeps_pending_funding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Exercise the nullable reference against the native PostgreSQL UUID column.

    Given a legacy pending Earn credit with a NULL sample reference,
    When the sampler sees that credit in a complete ledger walk,
    Then the transaction commits and the credit remains pending.
    """
    async with _postgresql_case(monkeypatch) as case:
        wallet = case.credential.wallet_public_id
        pending = loss_funding(wallet)
        pending.ledger_id, pending.entry_type, pending.subtype = "legacy", "earn", "deallocation"
        async with case.primary.session() as session:
            session.add(pending)
            await session.commit()
        entry = replace(_entry("legacy", "earn", "20", "100"), subtype="deallocation")
        assert await _record(case.primary, _seen("100", entry), case.credential) == "valid"
        status = await _status(case)
        assert [row.ledger_id for row in status.pending_funding] == ["legacy"]
        assert status.loss_eur == "20"


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_funding_refusal_does_not_wait_for_the_halt_writer(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Audit a denied request while another connection holds the halt writer lock.

    Given one PostgreSQL connection that holds the halt writer reservation,
    When an AI delegate's funding request is refused on another connection,
    Then the refusal is committed and attributed without waiting for the lock.
    """
    async with _postgresql_case(monkeypatch) as case:
        delegate = _OWNER.model_copy(update={"delegate_public_id": str(uuid7())})
        body = {
            "wallet_public_id": HALT_WALLET,
            "reason": "audit",
            "ledger_ids": ["d"],
            "anchor_id": str(uuid7()),
        }
        async with case.primary.session() as holder:
            await reserve_live_halt_write(holder)
            async with asyncio.timeout(5), _client(case.rival, delegate) as client:
                response = await client.post("confirm-funding", json=body)
            await holder.rollback()
        assert response.status_code == 403
        async with case.primary.session() as session:
            payload = await session.scalar(
                select(Control.payload).where(Control.message_type == "live-loss-funding-refused")
            )
        assert json.loads(payload or "{}")["actor_kind"] == "delegate"


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_concurrent_seals_and_reset(monkeypatch: pytest.MonkeyPatch) -> None:
    """One reviewed version wins.

    Given two admins on separate connections,
    When both seal or reset,
    Then one reviewed version wins.
    """
    async with _postgresql_case(monkeypatch) as case:
        await case.observation("0")
        request = await _unseal(case)
        action = partial(seal_anchor, request=request)
        results = await asyncio.gather(
            *(commit_live_halt_write(repo, action) for repo in (case.primary, case.rival)),
            return_exceptions=True,
        )
        assert sum(isinstance(item, LiveLossStatus) for item in results) == 1
        assert [item.code for item in results if isinstance(item, LiveHaltRequestError)] == [
            "live_loss_anchor_exists"
        ]
        episode = (await _latch(case.primary)).state.episode_id
        async with case.primary.session() as session:
            await store_observation(
                LiveLossStore(session, request.wallet_id),
                _seen("49"),
                SequenceTracker(),
                credential=case.credential,
            )
            reset = asyncio.create_task(_reset(case.rival, episode))
            await asyncio.sleep(0.1)
            assert not reset.done()
            await session.commit()
        with pytest.raises(LiveHaltRequestError) as raised:
            await reset
        assert raised.value.code == "live_loss_limit_reached"
        assert (await _state(case.primary)).latched


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_command_waits_for_first_blocking_sample(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Refuse a command whose reservation raced the first breach.

    Given an anchored account whose first breach sample holds the halt writer lock,
    When a live command is admitted on another connection,
    Then it waits for that sample and commits neither the command nor its reservation.
    """
    async with _postgresql_case(monkeypatch) as case:
        await case.observation("0")
        order = case.request(0.1)
        async with case.primary.session() as session:
            outcome = await store_observation(
                LiveLossStore(session, _request(case).wallet_id),
                _seen("50"),
                SequenceTracker(),
                credential=case.credential,
            )
            assert outcome == "breach"
            command = asyncio.create_task(case.command(order, case.rival))
            await asyncio.sleep(0.1)
            assert not command.done()
            await session.commit()
        with pytest.raises(CapsViolationError, match=LIVE_LOSS_LIMIT_REACHED):
            await command
        assert not (await _state(case.primary)).latched
        async with case.primary.session() as session:
            assert (
                await session.scalar(select(func.count()).select_from(LiveWalletReservation)) == 0
            )
            assert await session.scalar(select(func.count()).select_from(TradeCommand)) == 0


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_send_claim_waits_for_latching_sample(monkeypatch: pytest.MonkeyPatch) -> None:
    """Its pending send never reaches the venue.

    Given an admitted order,
    When two samples win the lock,
    Then its pending send never reaches the venue.
    """
    async with _postgresql_case(monkeypatch) as case:
        wallet = _request(case).wallet_id
        await case.observation("0")
        order = case.request(0.1)
        await case.command(order)
        assert await _record(case.primary, _seen("50"), case.credential) == "breach"
        async with case.primary.session() as session:
            assert (
                await store_observation(
                    LiveLossStore(session, wallet),
                    _seen("49"),
                    SequenceTracker(),
                    credential=case.credential,
                )
                == "latched"
            )
            send = asyncio.create_task(case.gate(case.rival).submit(order))
            another = asyncio.create_task(_record(case.rival, _seen("48"), case.credential))
            await asyncio.sleep(0.1)
            assert not send.done() and not another.done()
            await session.commit()
        assert await another == "latched"
        with pytest.raises(LiveSubmitRefusalError, match="live_halt_latched"):
            await send
        case.venue.create_order.assert_not_awaited()
        assert not await case.facts(order.client_order_id)
        async with case.primary.session() as session:
            assert len((await session.scalars(select(Control))).all()) == 1


async def test_seal_needs_withdrawal_review(wallet_case: WalletCase) -> None:
    """Require a human settlement check before sealing.

    Given a debit invisible to the ledger,
    When sealing without independent review,
    Then refuse.
    """
    case = wallet_case
    request = await _unseal(case)
    await case.observation("0")
    await _record(case.primary, _seen("75"), case.credential)
    body = {"wallet_public_id": request.wallet_id, "reason": "review"}
    async with _client(case.primary, _OWNER) as client:
        assert (await client.post("seal", json=body)).status_code == 422
        assert (
            await client.post("seal", json={**body, "confirm_no_pending_withdrawals": 1})
        ).status_code == 422
    assert (await _status(case)).anchor is None


async def test_visible_pending_withdrawal_blocks_seal(wallet_case: WalletCase) -> None:
    """Respect visible evidence despite a human confirmation.

    Given a baseline withdrawal,
    When a later sample still shows pending,
    Then refuse to seal.
    """
    case = wallet_case
    request = await _unseal(case)
    await case.observation("0")
    pending = replace(_entry("payment", "withdrawal", "-25", "75"), subtype="pending")
    for _ in range(2):
        await _record(case.primary, _seen("75", pending), case.credential)
    with pytest.raises(LiveHaltRequestError, match="withdrawal"):
        await commit_live_halt_write(case.primary, partial(seal_anchor, request=request))
    assert (await _status(case)).anchor is None


async def test_unpriced_deposit_stays_pending(wallet_case: WalletCase) -> None:
    """Prevent a zero valuation from granting more budget.

    Given a positive deposit without marks,
    When confirmation names the ledger ID,
    Then preserve the pending entry.
    """
    case = wallet_case
    request = _request(case)
    incoming = loss_funding(request.wallet_id, "1", asset="UNKNOWN")
    async with case.primary.session() as session:
        session.add(incoming)
        await session.commit()
    status = await _status(case)
    assert status.anchor
    async with _client(case.primary, _OWNER) as client:
        response = await client.get("status")
    assert response.status_code == 200
    (pending,) = response.json()[0]["pending_funding"]
    assert pending["proposed_eur"] is None and pending["minimum_eur"] is None
    with pytest.raises(LiveHaltRequestError):
        await commit_live_halt_write(
            case.primary,
            partial(
                confirm_funding,
                request=request,
                ledger_ids=[incoming.ledger_id],
                anchor_id=status.anchor.anchor_id,
            ),
        )
    assert (await _status(case)).anchor == status.anchor


async def test_seal_cannot_fall_back_past_invalid_sample(wallet_case: WalletCase) -> None:
    """Refuse an earlier good sample when current evidence is uncertain.

    Given an earlier sealable sample,
    When the latest balances show unexplained funding,
    Then even independent withdrawal review cannot make the old sample usable.
    """
    case = wallet_case
    request = await _unseal(case)
    await case.observation("0")
    assert await _record(case.primary, _seen("150"), case.credential) == "invalid"
    with pytest.raises(LiveHaltRequestError, match="newest"):
        await commit_live_halt_write(case.primary, partial(seal_anchor, request=request))


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_credential_pin_allows_readers_but_excludes_rotation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prevent a credential lock cycle between an order and a sample.

    Given an order holding its credential until it reads the halt,
    When a second transaction needs the same credential under the halt writer,
    Then the reader succeeds immediately while a rotation still cannot update the key.
    """
    async with _postgresql_case(monkeypatch) as case:
        revision = case.credential
        query = select(WalletCredential.public_id).where(
            WalletCredential.public_id == revision.public_id
        )
        async with case.primary.session() as order, case.rival.session() as other:
            await LiveWalletStore.open(order, revision.wallet_public_id, credential=revision)
            shared = query.with_for_update(read=True, nowait=True)
            assert await other.scalar(shared) == revision.public_id
            with pytest.raises(DBAPIError) as blocked:
                await other.scalar(query.with_for_update(nowait=True))
            assert getattr(blocked.value.orig, "sqlstate", None) == "55P03"


@pytest.mark.parametrize("condition", ["uncovered", "unidentified", "reuse"])
async def test_budget_requires_newest_complete_reading(
    wallet_case: WalletCase, condition: str
) -> None:
    """Never start a new budget against a previous reading.

    Given an older valid balance,
    When a newer attempt lacks coverage or identity or the same sample is reused,
    Then the old sample cannot authorize the budget.
    """
    case = wallet_case
    await case.observation("0")
    await case.set_value("live_trading_mode", "halted")
    request = _request(case)
    if condition != "reuse":
        await _unseal(case)
        row = loss_sample(request.wallet_id)
        async with case.primary.session() as session:
            prior = (await session.scalars(select(LiveLossSample))).one()
            row.ledger_through = prior.requested_at
            if condition == "unidentified":
                row.account_id, row.valid, row.invalid_reason = None, False, "account_unreadable"
            session.add(row)
            await session.commit()
        with pytest.raises(LiveHaltRequestError, match="newest"):
            await commit_live_halt_write(case.primary, partial(seal_anchor, request=request))
    else:
        status = await _status(case)
        assert status.anchor
        with pytest.raises(LiveHaltRequestError, match="new sample"):
            await commit_live_halt_write(
                case.primary, partial(re_anchor, request=request, anchor_id=status.anchor.anchor_id)
            )


async def test_token_deposit_requires_a_valuation_floor(wallet_case: WalletCase) -> None:
    """Refuse a token amount that cannot be checked.

    Given a deposit without any EUR price,
    When a human confirms it by ledger ID,
    Then confirmation waits for evidence and keeps the original budget.
    """
    case = wallet_case
    request = _request(case)
    incoming = loss_funding(request.wallet_id, "2", asset="NEW")
    async with case.primary.session() as session:
        session.add(incoming)
        await session.commit()
    status = await _status(case)
    assert status.anchor
    with pytest.raises(LiveHaltRequestError, match="fresh EUR price"):
        await commit_live_halt_write(
            case.primary,
            partial(
                confirm_funding,
                request=request,
                ledger_ids=[incoming.ledger_id],
                anchor_id=status.anchor.anchor_id,
            ),
        )
    assert (await _status(case)).anchor == status.anchor
    sample = loss_sample(request.wallet_id, "106")
    assert sample.evidence is not None
    sample.evidence["other_prices_eur"] = {"NEW": "3"}
    async with case.primary.session() as session:
        session.add(sample)
        await session.commit()
    confirmed = await commit_live_halt_write(
        case.primary,
        partial(
            confirm_funding,
            request=request,
            ledger_ids=[incoming.ledger_id],
            anchor_id=status.anchor.anchor_id,
        ),
    )
    assert confirmed.loss_eur == "0" and not confirmed.pending_funding


async def _blocked_by(session: AsyncSession, holder: int, lock: str) -> int:
    """Wait for a specific PostgreSQL dependency, without timing the competing clients."""
    async with asyncio.timeout(5):
        while True:
            waiting = await session.scalar(
                text(
                    "SELECT pid FROM pg_locks WHERE NOT granted AND locktype = :lock "
                    "AND :pid = ANY(pg_blocking_pids(pid))"
                ),
                {"pid": holder, "lock": lock},
            )
            if isinstance(waiting, int):
                return waiting
            await asyncio.sleep(0.01)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_send_sampler_and_real_rotation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Order a real credential rotation behind a guarded send during sampling.

    Given the sampler holds the halt and a send is waiting with a pinned credential,
    When the rotation queues on the send's wallet advisory fence,
    Then the stop wins, no task deadlocks and the old executor stops writing.
    """
    async with _postgresql_case(monkeypatch) as case:
        await case.observation("0")
        order = case.request(0.1)
        await case.command(order)
        revision = case.credential
        assert await _record(case.primary, _seen("50"), revision) == "breach"
        async with (
            asyncio.timeout(12),
            asyncio.TaskGroup() as tasks,
            case.primary.session() as session,
        ):
            await LiveLossStore(session, revision.wallet_public_id).lock_account(ACCOUNT_A)
            await reserve_live_halt_write(session)
            writer = await session.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(writer, int)
            send = tasks.create_task(_expect_halt(case, order))
            claimant = await _blocked_by(session, writer, "advisory")
            rotation = tasks.create_task(
                case.rival.rotate_wallet_credential(
                    revision.public_id, "rotated", "test", str(uuid7()), 1, datetime.now(UTC)
                )
            )
            await _blocked_by(session, claimant, "advisory")
            assert (
                await store_observation(
                    LiveLossStore(session, revision.wallet_public_id),
                    _seen("49"),
                    SequenceTracker(),
                    credential=revision,
                )
                == "latched"
            )
            assert not rotation.done() and not send.done()
            await session.commit()
        assert rotation.result()["public_id"] != revision.public_id
        assert await _record(case.primary, _seen("48"), revision) == "invalid"
        assert (await _state(case.primary)).latched
        assert not await case.facts(order.client_order_id)
        case.venue.create_order.assert_not_awaited()


async def _expect_halt(case: WalletCase, order: ExchangeOrderRequest) -> None:
    """Run the real claim and require a durable refusal before the venue call."""
    with pytest.raises(LiveSubmitRefusalError, match="live_halt_latched"):
        await case.gate(case.rival).submit(order)


async def test_stale_withdrawal_cannot_grant_budget(wallet_case: WalletCase) -> None:
    """Exclude stale marks from both withdrawal values.

    Given a withdrawal after the anchor,
    When only a stale high price exists,
    Then the withdrawal cannot lower the anchor.
    """
    case = wallet_case
    at = datetime.now(UTC).timestamp() + 10
    debit = replace(_entry("out", "withdrawal", "-1", "0", "NEW"), ledger_time=str(at))
    seen = replace(_seen("90", debit), marks={"NEW": AssetMark(Decimal(100), stale=True)})
    assert await _record(case.primary, seen, case.credential) == "valid"
    status = await _status(case)
    assert status.anchor and status.pending_funding[0].minimum_eur == "0"
    confirmed = await commit_live_halt_write(
        case.primary,
        partial(
            confirm_funding,
            request=_request(case),
            ledger_ids=["out"],
            anchor_id=status.anchor.anchor_id,
        ),
    )
    assert confirmed.anchor and confirmed.anchor.equity_eur == status.anchor.equity_eur
    assert not confirmed.pending_funding


async def test_stopped_owner_cannot_supply_a_manual_price(wallet_case: WalletCase) -> None:
    """Keep ledger funding unpriced even when the owner knows the active episode.

    Given an unpriced credit and an active stop,
    When the owner submits a manual amount or confirms the ID without a price,
    Then the old input is rejected and the refused ledger confirmation is audited.
    """
    case = wallet_case
    seen = _seen("100", _entry("gift", "transfer", "1", "0", "NEW"))
    assert await _record(case.primary, seen, case.credential) == "uncertain"
    await case.set_value("live_trading_mode", "halted")
    episode = (await _latch(case.primary)).state.episode_id
    status = await _status(case)
    assert status.anchor and episode
    body = {
        "wallet_public_id": status.wallet_public_id,
        "anchor_id": status.anchor.anchor_id,
        "reason": "Reviewed unpriced credit",
    }
    headers = {"X-Confirm-Unpriced-Episode": episode}
    async with _client(case.primary, _OWNER) as client:
        manual = await client.post(
            "confirm-funding", json={**body, "amounts_eur": {"gift": "60"}}, headers=headers
        )
        assert manual.status_code == 422
        result = await client.post(
            "confirm-funding", json={**body, "ledger_ids": ["gift"]}, headers=headers
        )
        assert result.status_code == 409
    assert await _refusals(case) == ["live_loss_amount_refused"]
    after = await _status(case)
    assert after.anchor == status.anchor and after.pending_funding == status.pending_funding


async def test_pre_detection_mark_cannot_authorize_withdrawal(wallet_case: WalletCase) -> None:
    """Never use a previous holding's price as a new withdrawal's current floor.

    Given a valid holding before detection and only stale marks at detection,
    When a withdrawal occurs on an invalid reading,
    Then an older high price cannot buy loss budget.
    """
    case = wallet_case
    before = loss_sample(case.credential.wallet_public_id, age=600)
    assert before.evidence
    before.evidence["other_prices_eur"] = {"NEW": "100"}
    async with case.primary.session() as session:
        session.add(before)
        await session.commit()
    at = datetime.now(UTC).timestamp() + 10
    debit = replace(_entry("out", "withdrawal", "-1", "0", "NEW"), ledger_time=str(at))
    seen = replace(_seen("130", debit), marks={"NEW": AssetMark(Decimal(100), stale=True)})
    assert await _record(case.primary, seen, case.credential) == "invalid"
    assert (await _status(case)).pending_funding[0].minimum_eur == "0"
    status = await _status(case)
    assert status.anchor
    after = await commit_live_halt_write(
        case.primary,
        partial(
            confirm_funding,
            request=_request(case),
            ledger_ids=["out"],
            anchor_id=status.anchor.anchor_id,
        ),
    )
    assert after.anchor and after.anchor.equity_eur == status.anchor.equity_eur


async def test_owner_recovers_split_deallocation(wallet_case: WalletCase) -> None:
    """Keep an audited recovery path for a false stop across samples.

    Given an Earn allocation followed by a debit that breaches the limit,
    When the returned cash arrives after the debit sample,
    Then the owner can confirm, reconcile and explicitly start a new budget under the latch.
    """
    case = wallet_case
    request = _request(case)
    allocation = replace(
        _seen(
            "40",
            replace(_entry("pay", "earn", "-60", "40"), subtype="allocation"),
            replace(_entry("earn", "earn", "60", "60", "EUR.F"), subtype="allocation"),
        ),
        reading=AccountReading(
            {"EUR": Decimal(40), "EUR.F": Decimal(60)}, Decimal(100), Decimal(0), False
        ),
        marks={"EUR.F": AssetMark(Decimal(1))},
    )
    assert await _record(case.primary, allocation, case.credential) == "valid"
    debit = replace(
        _entry("from", "earn", "-60", "0", "EUR.F"), subtype="deallocation", refid="return"
    )
    assert await _record(case.primary, _seen("40", debit), case.credential) == "breach"
    credit = replace(_entry("to", "earn", "60", "100"), subtype="deallocation", refid="return")
    assert allocation.ledger
    returned = _seen("100", *allocation.ledger.entries, debit, credit)
    assert await _record(case.primary, returned, case.credential) == "uncertain"
    await _latch(case.primary)
    status = await _status(case)
    assert status.anchor and status.loss_eur is None
    await case.set_value("live_trading_mode", "halted")
    confirmed = await commit_live_halt_write(
        case.primary,
        partial(
            confirm_funding,
            request=request,
            anchor_id=status.anchor.anchor_id,
            ledger_ids=["to"],
        ),
    )
    assert (
        confirmed.anchor and confirmed.anchor.equity_eur == "160" and not confirmed.pending_funding
    )
    assert await _record(case.primary, _seen("100", credit), case.credential) == "latched"
    await case.observation("0")
    renewed = await commit_live_halt_write(
        case.primary,
        partial(re_anchor, request=request, anchor_id=confirmed.anchor.anchor_id),
    )
    assert renewed.loss_eur == "0" and (await _state(case.primary)).latched
    async with case.primary.session() as session:
        actions = await session.scalars(
            select(Control.message_type)
            .where(Control.message_type.like("live-loss-%"))
            .order_by(Control.id)
        )
        assert list(actions) == ["live-loss-funding", "live-loss-re-anchor"]


async def test_pre_detection_price_cannot_value_new_credit(wallet_case: WalletCase) -> None:
    """Use only the credit's own price history when reporting loss.

    Given a previous valid price and a new unpriced deposit,
    When a negative balance invalidates the discovery sample,
    Then the old price cannot value the new deposit in status.
    """
    case = wallet_case
    before = replace(_seen("100"), marks={"NEW": AssetMark(Decimal(1))})
    assert await _record(case.primary, before, case.credential) == "valid"
    seen = replace(
        _seen("100", _entry("deposit", amount="1", asset="NEW")),
        reading=AccountReading(
            {"EUR": Decimal(100), "OTHER": Decimal(-1)}, Decimal(100), Decimal(0), False
        ),
    )
    assert await _record(case.primary, seen, case.credential) == "invalid"
    status = await _status(case)
    assert status.loss_eur is None and status.pending_funding[0].minimum_eur is None


_LONG_EQUITY = "10367.0028047347051767094214270204842"


async def test_long_anchor_accepts_exact_funding(wallet_case: WalletCase) -> None:
    """Confirm funding on an anchor sealed from a USD-priced reading.

    Given an anchor with 37 significant digits, a pre-anchor withdrawal and a deposit,
    When the owner confirms the two entries, followed by ledger values too small or wide to store,
    Then the exact amounts move the anchor and the others are refused.
    """
    case = wallet_case
    request = _request(case)
    outgoing = loss_funding(request.wallet_id, "-25", age=10)
    incoming = loss_funding(request.wallet_id, "10")
    later = loss_funding(request.wallet_id, "-5", age=-10)
    async with case.primary.session() as session:
        await session.execute(update(LiveLossAnchor).values(equity_eur=_LONG_EQUITY))
        session.add_all((outgoing, incoming, later))
        await session.commit()

    async def confirm(ids: list[str]) -> LiveLossStatus:
        """Confirm against the anchor in force."""
        anchor = (await _status(case)).anchor
        assert anchor
        return await commit_live_halt_write(
            case.primary,
            partial(confirm_funding, request=request, ledger_ids=ids, anchor_id=anchor.anchor_id),
        )

    first = await confirm([outgoing.ledger_id])
    assert first.anchor and first.anchor.equity_eur == _LONG_EQUITY
    second = await confirm([incoming.ledger_id])
    assert second.anchor and second.anchor.equity_eur == "10377.0028047347051767094214270204842"
    for amount in ("-1E-60", "-5." + "0" * 80):
        async with case.primary.session() as session:
            await session.execute(
                update(LiveLossFunding)
                .where(LiveLossFunding.ledger_id == later.ledger_id)
                .values(amount=amount)
            )
            await session.commit()
        with pytest.raises(LiveHaltRequestError, match="80 characters") as raised:
            await confirm([later.ledger_id])
        assert raised.value.code == "live_loss_amount_refused"
    assert (await _status(case)).anchor == second.anchor


async def test_version_conflict_is_unavailable(
    halt_repo: SQLAlchemyRepository, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Report a temporal version conflict as unavailable evidence.

    Given a funding version that another writer or a skewed host moved on,
    When the owner confirms funding,
    Then the route answers 503 without disclosing the version.
    """
    now = datetime.now(UTC)
    conflict = TemporalVersionConflictError("live_loss_funding", 7, now, now)
    monkeypatch.setattr(live_loss_routes, "confirm_funding", AsyncMock(side_effect=conflict))
    body = {
        "wallet_public_id": HALT_WALLET,
        "anchor_id": str(uuid7()),
        "ledger_ids": ["L1"],
        "reason": "audit",
    }
    async with _client(halt_repo, _OWNER) as client:
        response = await client.post("confirm-funding", json=body)
    assert response.status_code == 503
    assert response.json()["detail"]["error_code"] == "live_loss_state_unavailable"
    assert "live_loss_funding" not in response.text


async def _refusals(case: WalletCase) -> list[str]:
    """Read the committed refusal audits."""
    async with case.primary.session() as session:
        rows = await session.scalars(
            select(Control.payload).where(Control.message_type == "live-loss-funding-refused")
        )
        return [json.loads(row or "{}")["error"] for row in rows]


async def test_withdrawal_inside_the_sealed_read_cannot_reduce_the_anchor(
    wallet_case: WalletCase,
) -> None:
    """Use the end of the sealed balance read when deciding whether to credit a withdrawal.

    Given a withdrawal after the seal request and before its balance read completes,
    When the ledger publishes the withdrawal late,
    Then it has a zero adjustment because the balance already excluded it.
    """
    case = wallet_case
    async with case.primary.session() as session:
        sample = (await session.scalars(select(LiveLossSample))).one()
        sample.requested_at -= timedelta(seconds=15)
        await session.execute(
            update(WalletCredential).values(timestamp=sample.requested_at - timedelta(minutes=1))
        )
        at = sample.timestamp - timedelta(seconds=1)
        await session.execute(update(LiveLossAnchor).values(budget_started_at=sample.requested_at))
        withdrawal = loss_funding(case.credential.wallet_public_id, "-100")
        withdrawal.entry_type, withdrawal.ledger_time = "withdrawal", at
        session.add(withdrawal)
        await session.commit()
    status = await _status(case)
    pending = status.pending_funding
    assert [(row.ledger_id, row.proposed_eur) for row in pending] == [(withdrawal.ledger_id, "0")]
    assert status.anchor
    result = await commit_live_halt_write(
        case.primary,
        partial(
            confirm_funding,
            request=_request(case),
            ledger_ids=[withdrawal.ledger_id],
            anchor_id=status.anchor.anchor_id,
        ),
    )
    assert result.anchor and result.anchor.equity_eur == status.anchor.equity_eur
    assert not result.pending_funding


async def test_confirm_funding_uses_ledger_ids_and_waits_for_a_price(
    wallet_case: WalletCase,
) -> None:
    """Confirm both transfer directions, deposits and withdrawals directly from the ledger.

    Given a pending deposit, withdrawal and transfers in both directions,
    When the owner names ledger IDs before and after the inbound asset gets a mark,
    Then the first attempt is audited and the second applies the ledger-derived values atomically.
    """
    case = wallet_case
    rows = [
        loss_funding(case.credential.wallet_public_id, "20"),
        loss_funding(case.credential.wallet_public_id, "-7"),
        loss_funding(case.credential.wallet_public_id, "2", asset="NEW"),
        loss_funding(case.credential.wallet_public_id, "-5"),
    ]
    async with case.primary.session() as session:
        for row, kind in zip(rows, ("deposit", "withdrawal", "transfer", "transfer"), strict=True):
            row.entry_type = kind
            row.ledger_time += timedelta(seconds=10)
        session.add_all(rows)
        await session.commit()
    status = await _status(case)
    assert status.anchor
    body = {
        "wallet_public_id": status.wallet_public_id,
        "anchor_id": status.anchor.anchor_id,
        "ledger_ids": [row.ledger_id for row in rows],
        "reason": "Reviewed ledger",
    }
    async with _client(case.primary, _OWNER) as client:
        refusal = await client.post("confirm-funding", json=body)
        assert refusal.status_code == 409, refusal.text
        assert await _refusals(case) == ["live_loss_amount_refused"]
        assert len((await _status(case)).pending_funding) == 4
        priced = replace(_seen("130"), marks={"NEW": AssetMark(Decimal(3))})
        await _record(case.primary, priced, case.credential)
        result = await client.post("confirm-funding", json=body)
        assert result.status_code == 200, result.text
        assert result.json()["anchor"]["equity_eur"] == "114"
        assert not result.json()["pending_funding"]


async def test_eur_credit_is_confirmed_exactly_once(wallet_case: WalletCase) -> None:
    """Take an EUR credit's value from its ledger row and audit every refusal.

    Given a pending 10 EUR deposit,
    When the owner names a duplicate or unknown entry, confirms once, then confirms again,
    Then only the exact amount moves the anchor and each refusal leaves a committed audit row.
    """
    case = wallet_case
    request = _request(case)
    duplicate = await _add_wallet(case.primary, "original funding observer")
    deposit = loss_funding(duplicate.wallet_public_id, "10")
    async with case.primary.session() as session:
        session.add(deposit)
        await session.commit()

    async def confirm(ids: list[str]) -> LiveLossStatus:
        """Confirm against the anchor in force."""
        anchor = (await _status(case)).anchor
        assert anchor
        return await commit_live_halt_write(
            case.primary,
            partial(confirm_funding, request=request, ledger_ids=ids, anchor_id=anchor.anchor_id),
        )

    before = (await _status(case)).anchor
    assert before
    stale = partial(
        confirm_funding, request=request, ledger_ids=[deposit.ledger_id], anchor_id=str(uuid7())
    )
    unknown_wallet = partial(
        confirm_funding,
        request=replace(request, wallet_id=str(uuid7())),
        ledger_ids=[deposit.ledger_id],
        anchor_id=before.anchor_id,
    )
    for action, code in (
        (stale, "live_loss_anchor_mismatch"),
        (unknown_wallet, "live_loss_wallet_unknown"),
    ):
        with pytest.raises(LiveHaltRequestError) as refused:
            await commit_live_halt_write(case.primary, action)
        assert refused.value.code == code
    for ids in ([deposit.ledger_id] * 2, ["unknown"]):
        with pytest.raises(LiveHaltRequestError):
            await confirm(ids)
    assert (await _status(case)).anchor == before
    moved = await confirm([deposit.ledger_id])
    assert moved.anchor and Decimal(moved.anchor.equity_eur) == Decimal(before.equity_eur) + 10
    with pytest.raises(LiveHaltRequestError) as again:
        await confirm([deposit.ledger_id])
    assert again.value.code == "live_loss_funding_unknown"
    assert await _refusals(case) == [
        "live_loss_anchor_mismatch",
        "live_loss_wallet_unknown",
        *(["live_loss_funding_unknown"] * 3),
    ]


@pytest.mark.parametrize("has_deposit", [False, True])
async def test_reclassification_preserves_anchor_and_versions_results_once(
    wallet_case: WalletCase, has_deposit: bool
) -> None:
    """Keep the loss budget and preserve each historical funding revision.

    Given: The three supported derivatives result types, optionally alongside a genuine Spot deposit.
    When: An administrator reclassifies the result IDs and repeats the command.
    Then: The results create one new version each, the deposit stays pending and the anchor stays exact.
    """
    case = wallet_case
    await case.observation("0")
    request = replace(_request(case), reason="Compared the stored derivatives results with Kraken")
    spot_deposit = loss_funding(request.wallet_id)
    remaining = [spot_deposit] if has_deposit else []
    derivatives = [
        _pending_result(case, ledger_id) for ledger_id in ("fill", "payment", "conversion")
    ]
    derivatives[1].entry_type = "derivativesfundingratechange"
    derivatives[2].entry_type = "derivativesflexconversion"
    ledger_ids = [row.ledger_id for row in derivatives]
    async with case.primary.session() as session:
        anchor = (await session.scalars(select(LiveLossAnchor))).one()
        session.add_all([*remaining, *derivatives])
        await session.commit()
    initial = await _status(case)
    assert initial.anchor is not None
    assert len(initial.pending_funding) == len(derivatives) + len(remaining)
    assert initial.exposure_block == "live_loss_funding_unconfirmed"
    for _ in range(2):
        result = await _reclassify(case, initial.anchor.anchor_id, ledger_ids, request=request)
        assert result.anchor == initial.anchor and result.limit_eur == initial.limit_eur
        assert result.exposure_block == ("live_loss_funding_unconfirmed" if has_deposit else None)
        assert [row.ledger_id for row in result.pending_funding] == [
            row.ledger_id for row in remaining
        ]
    replay = _seen(
        "100",
        *(
            replace(_entry(row.ledger_id, row.entry_type, row.amount, asset=row.asset), fee=row.fee)
            for row in derivatives
        ),
    )
    assert await _record(case.primary, replay, case.credential) == "valid"
    assert (await _status(case)).pending_funding == result.pending_funding

    async with case.primary.session() as session:
        current_anchor = (await session.scalars(select(LiveLossAnchor))).one()
        revisions = (
            await session.scalars(select(LiveLossFunding).order_by(LiveLossFunding.id))
        ).all()
        audit = (await session.scalars(select(Control))).one()
    assert current_anchor.id == anchor.id and current_anchor.known_to == anchor.known_to
    assert current_anchor.holdings == anchor.holdings
    assert current_anchor.ledger_through == anchor.ledger_through
    assert current_anchor.budget_started_at == anchor.budget_started_at
    assert [row.state for row in revisions if row.ledger_id == spot_deposit.ledger_id] == [
        "pending" for row in remaining
    ]
    for ledger_id in ledger_ids:
        previous, current = [row for row in revisions if row.ledger_id == ledger_id]
        assert previous.state == "pending" and current.state == "baseline"
        assert previous.known_to == current.timestamp and current.known_to.year == 9999
        assert (current.entry_type, current.amount, current.fee, current.ledger_time) == (
            previous.entry_type,
            previous.amount,
            previous.fee,
            previous.ledger_time,
        )
        assert current.confirmed_eur is None and current.actor == request.actor.name
    assert (
        audit.message_type == "live-loss-derivatives-results-reclassified" and audit.outcome == "ok"
    )
    payload = json.loads(audit.payload or "{}")
    assert payload["actor"] == request.actor.name and payload["reason"] == request.reason
    assert payload["anchor_id"] == initial.anchor.anchor_id
    assert set(payload["ledger_ids"]) == set(ledger_ids)


@pytest.mark.parametrize(
    "kind,state",
    [
        ("deposit", "pending"),
        ("withdrawal", "pending"),
        ("transfer", "pending"),
        ("derivativestransfer", "pending"),
        ("derivativesnew", "pending"),
        ("derivativesfuturestrade", "confirmed"),
        ("derivativesfuturestrade", "baseline"),
    ],
)
async def test_reclassification_refuses_an_ineligible_entry_atomically(
    wallet_case: WalletCase, kind: str, state: str
) -> None:
    """Validate the entire selection before settling any derivatives result.

    Given: A valid derivatives result and a second entry with an ineligible type or state.
    When: The administrator selects both IDs in one operation.
    Then: The operation refuses and neither historical entry acquires another revision.
    """
    case = wallet_case
    await case.observation("0")
    allowed = _pending_result(case, "a-derivatives")
    excluded = _pending_result(case, "b-other")
    excluded.entry_type, excluded.state = kind, state
    async with case.primary.session() as session:
        session.add_all((allowed, excluded))
        await session.commit()
    before = await _status(case)
    assert before.anchor is not None
    with pytest.raises(LiveHaltRequestError) as refused:
        await _reclassify(case, before.anchor.anchor_id, [allowed.ledger_id, excluded.ledger_id])
    assert refused.value.code == "live_loss_funding_not_derivatives_result"
    async with case.primary.session() as session:
        rows = (await session.scalars(select(LiveLossFunding).order_by(LiveLossFunding.id))).all()
    assert [row.state for row in rows] == ["pending", state]
    assert (await _status(case)).anchor == before.anchor


async def test_reclassification_requires_exact_unique_ids_on_the_reviewed_wallet_and_account(
    wallet_case: WalletCase,
) -> None:
    """Keep the reviewed wallet and Kraken account bound to the selected rows.

    Given: Eligible derivatives rows on the current wallet, another wallet and another account.
    When: An operator omits IDs or includes a duplicate, unknown or out-of-scope ID.
    Then: Every invalid selection refuses without changing the account's rows.
    """
    case = wallet_case
    await case.observation("0")
    current = _pending_result(case, "current")
    foreign_wallet = _pending_result(case, "other-wallet")
    foreign_wallet.wallet_id = (await _add_wallet(case.primary, "other observer")).wallet_public_id
    foreign_account = _pending_result(case, "other-account")
    foreign_account.account_id = ACCOUNT_B
    async with case.primary.session() as session:
        session.add_all((current, foreign_wallet, foreign_account))
        await session.commit()
    anchor = (await _status(case)).anchor
    assert anchor is not None
    for ids in (
        [],
        [current.ledger_id, current.ledger_id],
        [current.ledger_id, "absent"],
        [current.ledger_id, foreign_wallet.ledger_id],
        [current.ledger_id, foreign_account.ledger_id],
    ):
        with pytest.raises(LiveHaltRequestError) as refused:
            await _reclassify(case, anchor.anchor_id, ids)
        assert refused.value.code == "live_loss_funding_unknown"
    async with case.primary.session() as session:
        states = (await session.scalars(select(LiveLossFunding.state))).all()
    assert states == ["pending"] * 3


async def test_reclassification_refuses_a_batch_with_a_future_revision(
    wallet_case: WalletCase,
) -> None:
    """Refuse the entire batch if one selected row fails the temporal check.

    Given: Two admissible derivatives entries, with one version stamped ahead of this host.
    When: The administrator requests a correction for both entries.
    Then: The check refuses without changing any revisions or recording a correction audit.
    """
    case = wallet_case
    await case.observation("0")
    writable = _pending_result(case, "a-ordinary-clock")
    ahead = _pending_result(case, "b-ahead-clock")
    ahead.timestamp += timedelta(minutes=1)
    async with case.primary.session() as session:
        session.add_all((writable, ahead))
        await session.commit()
    anchor = (await _status(case)).anchor
    assert anchor is not None
    with pytest.raises(LiveLossClockError):
        await _reclassify(case, anchor.anchor_id, [writable.ledger_id, ahead.ledger_id])
    async with case.primary.session() as session:
        states = (await session.scalars(select(LiveLossFunding.state))).all()
        assert await session.scalar(select(func.count()).select_from(Control)) == 0
    assert states == ["pending", "pending"]


@pytest.mark.parametrize(
    "snapshot",
    ["missing", "stale", "different-account", "rotated-credential", "pre-rotation-snapshot"],
)
async def test_reclassification_requires_a_fresh_snapshot_of_the_same_account(
    wallet_case: WalletCase, snapshot: str
) -> None:
    """Require current wallet evidence before releasing a pending result.

    Given: A valid pending result and unusable wallet evidence.
    When: The operator attempts reclassification using the current anchor.
    Then: The command refuses and the entry remains pending.
    """
    case = wallet_case
    await case.observation("0")
    result = _pending_result(case, "candidate")
    async with case.primary.session() as session:
        session.add(result)
        if snapshot == "missing":
            await session.execute(delete(LiveWalletObservation))
        elif snapshot == "stale":
            await session.execute(
                update(LiveWalletObservation).values(
                    observed_at=datetime.now(UTC) - timedelta(minutes=5)
                )
            )
        elif snapshot == "different-account":
            await session.execute(update(LiveWalletObservation).values(account_id=ACCOUNT_B))
        await session.commit()
    if snapshot == "rotated-credential":
        await case.primary.rotate_wallet_credential(
            case.credential.public_id, "rotated fixture", None, str(uuid7()), 1, datetime.now(UTC)
        )
    elif snapshot == "pre-rotation-snapshot":
        await _rotate_credential(case)
    before = await _status(case)
    assert before.anchor is not None
    with pytest.raises(LiveHaltRequestError) as refused:
        await _reclassify(case, before.anchor.anchor_id, [result.ledger_id])
    assert refused.value.code == "live_loss_sample_unusable"
    after = await _status(case)
    assert after.anchor == before.anchor
    assert [row.ledger_id for row in after.pending_funding] == [result.ledger_id]


async def test_reclassification_refuses_pre_rotation_snapshot_after_fresh_sample(
    wallet_case: WalletCase,
) -> None:
    """Refuse a pre-rotation wallet snapshot even when a newer sample passes the pin check.

    Given: A verified observation, a pending derivatives result, and a rotated credential.
    When: A fresh sample postdates the rotation while the wallet snapshot predates it.
    Then: Reclassification refuses with live_loss_sample_unusable and leaves the result pending.
    """
    case = wallet_case
    await case.observation("0")
    result = _pending_result(case, "candidate")
    async with case.primary.session() as session:
        session.add(result)
        await session.commit()
    rotated = await _rotate_credential(case)
    fresh = loss_sample(case.credential.wallet_public_id)
    fresh.requested_at = rotated.timestamp + CLOCK_SKEW + timedelta(seconds=1)
    async with case.primary.session() as session:
        session.add(fresh)
        await session.commit()
    before = await _status(case)
    assert before.anchor is not None
    with pytest.raises(LiveHaltRequestError) as refused:
        await _reclassify(case, before.anchor.anchor_id, [result.ledger_id])
    assert refused.value.code == "live_loss_sample_unusable"
    assert "snapshot does not postdate" in str(refused.value)
    assert "Restart the executor" in str(refused.value)
    after = await _status(case)
    assert after.anchor == before.anchor
    assert [row.ledger_id for row in after.pending_funding] == [result.ledger_id]


async def test_reclassification_refuses_snapshot_at_exact_credential_timestamp(
    wallet_case: WalletCase,
) -> None:
    """Require the wallet snapshot to strictly postdate the current credential revision.

    Given: A fresh sample after rotation and a wallet snapshot at the exact credential timestamp.
    When: An administrator attempts to reclassify a pending derivatives result.
    Then: Reclassification refuses with live_loss_sample_unusable and advises restarting.
    """
    case = wallet_case
    await case.observation("0")
    result = _pending_result(case, "candidate")
    async with case.primary.session() as session:
        session.add(result)
        await session.commit()
    rotated = await _rotate_credential(case)
    async with case.primary.session() as session:
        observed_at = await session.scalar(
            select(LiveWalletObservation.observed_at)
            .order_by(LiveWalletObservation.id.desc())
            .limit(1)
        )
        assert isinstance(observed_at, datetime)
        await session.execute(
            update(WalletCredential)
            .where(WalletCredential.public_id == rotated.public_id)
            .values(timestamp=observed_at)
        )
        fresh = loss_sample(case.credential.wallet_public_id)
        fresh.requested_at = observed_at + CLOCK_SKEW + timedelta(seconds=1)
        session.add(fresh)
        await session.commit()
    before = await _status(case)
    assert before.anchor is not None
    with pytest.raises(LiveHaltRequestError) as refused:
        await _reclassify(case, before.anchor.anchor_id, [result.ledger_id])
    assert refused.value.code == "live_loss_sample_unusable"
    assert "Restart the executor" in str(refused.value)
    assert [row.ledger_id for row in (await _status(case)).pending_funding] == [result.ledger_id]


@pytest.mark.parametrize("action", ["seal", "re-anchor", "confirm-funding"])
async def test_admin_actions_refuse_sample_at_exact_credential_timestamp(
    wallet_case: WalletCase, action: str
) -> None:
    """Refuse equal sample and credential timestamps because equality proves no order.

    Given: A halted wallet whose newest sample shares the exact credential timestamp.
    When: The owner calls seal, re-anchor, or confirm-funding.
    Then: The action refuses with live_loss_sample_unusable and instructs restarting the executor.
    """
    case = wallet_case
    target = await _prepare_admin_action(case, action, need_fresh_sample=True)
    async with case.primary.session() as session:
        await session.execute(update(LiveLossSample).values(requested_at=case.credential.timestamp))
        await session.commit()
    before = await _snapshot_admin_state(case)
    with pytest.raises(LiveHaltRequestError) as refused:
        await commit_live_halt_write(
            case.primary, partial(_run_admin_action, case=case, action=action, target=target)
        )
    assert refused.value.code == "live_loss_sample_unusable"
    assert "Restart the executor" in str(refused.value)
    assert await _snapshot_admin_state(case) == before


@pytest.mark.parametrize("action", ["seal", "re-anchor", "confirm-funding"])
@pytest.mark.parametrize(
    ("offset", "allowed"),
    [
        (timedelta(seconds=3), False),
        (CLOCK_SKEW, False),
        (CLOCK_SKEW + timedelta(seconds=1), True),
    ],
)
async def test_admin_actions_enforce_clock_skew_after_rotation(
    wallet_case: WalletCase, action: str, offset: timedelta, allowed: bool
) -> None:
    """Exclude the full five-second clock-skew window after a credential revision starts.

    Given: A halted wallet whose current credential started ten seconds ago.
    When: The newest sample is stamped 3s, 5s, or 6s after the credential timestamp and the owner
        invokes seal, re-anchor, or confirm-funding.
    Then: Samples at or inside the 5s skew window refuse with live_loss_sample_unusable while the
        sample beyond 5s succeeds.
    """
    case = wallet_case
    target = await _prepare_admin_action(case, action, need_fresh_sample=True)
    credential_at = datetime.now(UTC) - timedelta(seconds=10)
    sample_at = credential_at + offset
    async with case.primary.session() as session:
        await session.execute(
            update(WalletCredential)
            .where(WalletCredential.public_id == case.credential.public_id)
            .values(timestamp=credential_at)
        )
        newest_id = await session.scalar(
            select(LiveLossSample.id).order_by(LiveLossSample.id.desc()).limit(1)
        )
        await session.execute(
            update(LiveLossSample)
            .where(LiveLossSample.id == newest_id)
            .values(requested_at=sample_at, timestamp=sample_at)
        )
        if action == "confirm-funding":
            await session.execute(
                update(LiveLossFunding).values(detected_at=sample_at - timedelta(seconds=1))
            )
        await session.commit()
    before = await _snapshot_admin_state(case)
    if allowed:
        result = await commit_live_halt_write(
            case.primary, partial(_run_admin_action, case=case, action=action, target=target)
        )
        assert result.anchor is not None
        assert await _snapshot_admin_state(case) != before
    else:
        with pytest.raises(LiveHaltRequestError) as refused:
            await commit_live_halt_write(
                case.primary, partial(_run_admin_action, case=case, action=action, target=target)
            )
        assert refused.value.code == "live_loss_sample_unusable"
        assert "clock skew" in str(refused.value)
        assert "Restart the executor" in str(refused.value)
        assert await _snapshot_admin_state(case) == before


@pytest.mark.parametrize(
    ("offset", "allowed"),
    [
        (timedelta(seconds=3), False),
        (CLOCK_SKEW, False),
        (CLOCK_SKEW + timedelta(seconds=1), True),
    ],
)
async def test_reclassification_enforces_snapshot_clock_skew_window(
    wallet_case: WalletCase, offset: timedelta, allowed: bool
) -> None:
    """Exclude the full five-second clock-skew window for reclassification wallet snapshots.

    Given: A pending derivatives result and a fresh sample strictly beyond the credential skew
        window, paired with a wallet snapshot stamped 3s, 5s, or 6s after the credential timestamp.
    When: An administrator attempts to reclassify the pending result.
    Then: Snapshots at or inside the 5s window refuse with live_loss_sample_unusable while the
        snapshot beyond 5s releases the result.
    """
    case = wallet_case
    await case.observation("0")
    result = _pending_result(case, "candidate")
    async with case.primary.session() as session:
        session.add(result)
        await session.commit()
        observed_at = await session.scalar(
            select(LiveWalletObservation.observed_at)
            .order_by(LiveWalletObservation.id.desc())
            .limit(1)
        )
        assert isinstance(observed_at, datetime)
        credential_at = observed_at - offset
        await session.execute(
            update(WalletCredential)
            .where(WalletCredential.public_id == case.credential.public_id)
            .values(timestamp=credential_at)
        )
        fresh = loss_sample(case.credential.wallet_public_id)
        fresh.requested_at = credential_at + CLOCK_SKEW + timedelta(seconds=1)
        session.add(fresh)
        await session.commit()
    before = await _status(case)
    assert before.anchor is not None
    if allowed:
        after = await _reclassify(case, before.anchor.anchor_id, [result.ledger_id])
        assert not after.pending_funding
    else:
        with pytest.raises(LiveHaltRequestError) as refused:
            await _reclassify(case, before.anchor.anchor_id, [result.ledger_id])
        assert refused.value.code == "live_loss_sample_unusable"
        assert "clock skew" in str(refused.value)
        assert "Restart the executor" in str(refused.value)
        assert [row.ledger_id for row in (await _status(case)).pending_funding] == [
            result.ledger_id
        ]


async def _prepare_admin_action(
    case: WalletCase, action: str, *, need_fresh_sample: bool = False
) -> tuple[str | None, str | None]:
    """Prepare wallet rows for seal, re-anchor, or confirm-funding."""
    await case.set_value("live_trading_mode", "halted")
    await case.observation("0")
    if action == "seal":
        await _unseal(case)
        return None, None
    deposit_id: str | None = None
    async with case.primary.session() as session:
        if action == "confirm-funding":
            deposit = loss_funding(case.credential.wallet_public_id)
            deposit_id = deposit.ledger_id
            session.add(deposit)
        elif need_fresh_sample:
            session.add(loss_sample(case.credential.wallet_public_id))
        await session.commit()
    anchor = (await _status(case)).anchor
    assert anchor is not None
    return anchor.anchor_id, deposit_id


async def _run_admin_action(
    session: AsyncSession,
    case: WalletCase,
    action: str,
    target: tuple[str | None, str | None],
) -> LiveLossStatus:
    """Dispatch one live-loss admin action inside the caller's session."""
    anchor_id, deposit_id = target
    request = _request(case)
    if action == "seal":
        return await seal_anchor(session, request)
    assert anchor_id is not None
    if action == "re-anchor":
        return await re_anchor(session, request, anchor_id=anchor_id)
    assert deposit_id is not None
    return await confirm_funding(session, request, [deposit_id], anchor_id=anchor_id)


async def _backdate_samples_and_rotate(case: WalletCase) -> str:
    """Ensure existing samples predate a real credential rotation without future clocks."""
    async with case.primary.session() as session:
        await session.execute(
            update(LiveLossSample).values(requested_at=datetime.now(UTC) - timedelta(seconds=2))
        )
        await session.commit()
    rotated = await case.primary.rotate_wallet_credential(
        case.credential.public_id, "rotated fixture", None, str(uuid7()), 1, datetime.now(UTC)
    )
    return rotated["public_id"]


async def _snapshot_admin_state(
    case: WalletCase,
) -> tuple[list[tuple[str, str]], list[tuple[str, str]], str | None, bool]:
    """Capture anchors, funding rows, live trading mode, and latch status."""
    async with case.primary.session() as session:
        anchors = [
            (row.anchor_id, row.equity_eur)
            for row in (await session.scalars(select(LiveLossAnchor).order_by(LiveLossAnchor.id)))
        ]
        funding = [
            (row.ledger_id, row.state)
            for row in (await session.scalars(select(LiveLossFunding).order_by(LiveLossFunding.id)))
        ]
        mode = await session.scalar(
            select(Setting.value).where(*where_open_setting("live_trading_mode"))
        )
    return anchors, funding, mode, (await _state(case.primary)).latched


@pytest.mark.parametrize("action", ["seal", "re-anchor", "confirm-funding"])
async def test_admin_actions_refuse_missing_credential(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    """Refuse every admin action when no active Kraken credential can be pinned.

    Given: A halted wallet ready for the requested admin action.
    When: Pinning the current credential reports WalletCredentialChangedError.
    Then: The action refuses with live_loss_sample_unusable, writes no change, and audits funding.
    """
    case = wallet_case
    target = await _prepare_admin_action(case, action, need_fresh_sample=True)
    before = await _snapshot_admin_state(case)
    pin = AsyncMock(side_effect=WalletCredentialChangedError("Credential is gone"))
    monkeypatch.setattr(LiveWalletStore, "pin_current_credential", pin)
    expected = LiveHaltAuditedRefusalError if action == "confirm-funding" else LiveHaltRequestError
    with pytest.raises(expected) as refused:
        await commit_live_halt_write(
            case.primary, partial(_run_admin_action, case=case, action=action, target=target)
        )
    assert refused.value.code == "live_loss_sample_unusable"
    pin.assert_awaited_once()
    assert await _snapshot_admin_state(case) == before
    assert await _refusals(case) == (
        ["live_loss_sample_unusable"] if action == "confirm-funding" else []
    )


@pytest.mark.parametrize("action", ["seal", "re-anchor", "confirm-funding"])
async def test_server_refuses_sample_predating_rotated_credential(
    wallet_case: WalletCase, action: str
) -> None:
    """Refuse HTTP admin actions when the newest sample predates a rotated credential.

    Given: A halted and latched wallet whose sample predates a credential rotation.
    When: The owner calls the REST endpoint for seal, re-anchor, or confirm-funding.
    Then: The endpoint returns 409 live_loss_sample_unusable and leaves state and halt intact.
    """
    case = wallet_case
    anchor_id, deposit_id = await _prepare_admin_action(case, action, need_fresh_sample=True)
    await _latch(case.primary)
    await _backdate_samples_and_rotate(case)
    before = await _snapshot_admin_state(case)
    body: dict[str, object] = {
        "wallet_public_id": case.credential.wallet_public_id,
        "reason": "Reviewed balances",
    }
    if action == "seal":
        body["confirm_no_pending_withdrawals"] = True
    elif action == "re-anchor":
        body.update(
            {
                "anchor_id": anchor_id,
                "confirm_no_pending_withdrawals": True,
                "confirm_new_budget": True,
            }
        )
    else:
        body.update({"anchor_id": anchor_id, "ledger_ids": [deposit_id]})
    async with _client(case.primary, _OWNER) as client:
        response = await client.post(action, json=body)
    assert response.status_code == 409, response.text
    assert response.json()["detail"]["error_code"] == "live_loss_sample_unusable"
    assert await _snapshot_admin_state(case) == before
    assert before[2] == "halted" and before[3] is True
    assert await _refusals(case) == (
        ["live_loss_sample_unusable"] if action == "confirm-funding" else []
    )


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("action", ["seal", "re-anchor", "confirm-funding"])
async def test_pg_rotation_before_admin_action_refuses(
    monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    """Refuse an admin action on PostgreSQL after a rotation overtakes its sample.

    Given: A halted and latched PostgreSQL wallet whose sample predates a committed rotation.
    When: A competing repository invokes seal, re-anchor, or confirm-funding.
    Then: The action refuses with live_loss_sample_unusable and preserves anchors, funding, and halt.
    """
    async with _postgresql_case(monkeypatch) as case:
        target = await _prepare_admin_action(case, action, need_fresh_sample=True)
        await _latch(case.primary)
        await _backdate_samples_and_rotate(case)
        before = await _snapshot_admin_state(case)
        with pytest.raises(LiveHaltRequestError) as refused:
            await commit_live_halt_write(
                case.rival, partial(_run_admin_action, case=case, action=action, target=target)
            )
        assert refused.value.code == "live_loss_sample_unusable"
        assert await _snapshot_admin_state(case) == before
        assert before[2] == "halted" and before[3] is True
        assert await _refusals(case) == (
            ["live_loss_sample_unusable"] if action == "confirm-funding" else []
        )


async def _wait_for_blocked_pid(session: AsyncSession, holder: int) -> int:
    """Wait until PostgreSQL reports any lock wait blocked by holder."""
    async with asyncio.timeout(5):
        while True:
            waiting = await session.scalar(
                text(
                    "SELECT pid FROM pg_locks WHERE NOT granted "
                    "AND :pid = ANY(pg_blocking_pids(pid)) LIMIT 1"
                ),
                {"pid": holder},
            )
            if isinstance(waiting, int):
                return waiting
            await asyncio.sleep(0.01)


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
@pytest.mark.parametrize("action", ["seal", "re-anchor", "confirm-funding"])
async def test_pg_admin_action_pins_credential_until_commit_blocking_rotation(
    monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    """Hold the credential share lock across every admin write until commit.

    Given: A halted PostgreSQL wallet ready for seal, re-anchor, or confirm-funding.
    When: The action runs without committing and a concurrent credential rotation starts.
    Then: Rotation waits on the writer's lock until commit, after which both finish cleanly.
    """
    async with _postgresql_case(monkeypatch) as case:
        target = await _prepare_admin_action(case, action, need_fresh_sample=True)
        before_anchor_id = target[0]
        async with case.primary.session() as writer, case.primary.session() as observer:
            writer_pid = await writer.scalar(text("SELECT pg_backend_pid()"))
            assert isinstance(writer_pid, int)
            updated = await _run_admin_action(writer, case, action, target)
            assert updated.anchor is not None
            rotation = asyncio.create_task(
                case.rival.rotate_wallet_credential(
                    case.credential.public_id,
                    "rotated fixture",
                    "test",
                    str(uuid7()),
                    1,
                    datetime.now(UTC),
                )
            )
            try:
                await _wait_for_blocked_pid(observer, writer_pid)
                assert not rotation.done()
                await writer.commit()
                async with asyncio.timeout(5):
                    rotated = await rotation
            finally:
                if not rotation.done():
                    rotation.cancel()
                    await asyncio.gather(rotation, return_exceptions=True)
        assert rotated["public_id"] != case.credential.public_id
        after = await _status(case)
        assert after.anchor is not None
        if action == "confirm-funding":
            assert after.anchor.anchor_id != before_anchor_id and not after.pending_funding
        else:
            assert after.anchor.anchor_id != before_anchor_id


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_rotation_waiting_on_lock_rejects_old_key_sample_after_request_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Prevent an old-key sample recorded during rotation lock wait from passing as proof.

    Given: A PostgreSQL wallet where rotation starts and pauses before acquiring the wallet fence.
    When: The old-key executor records a sample after the rotation request timestamp and rotation
        then acquires the lock and commits.
    Then: Rotation stamps a post-lock timestamp strictly past the old-key sample and every admin
        action refuses with live_loss_sample_unusable and advises restarting the executor.
    """
    async with _postgresql_case(monkeypatch) as case:
        anchor_id, deposit_id = await _prepare_admin_action(
            case, "confirm-funding", need_fresh_sample=True
        )
        assert anchor_id is not None and deposit_id is not None
        await _latch(case.primary)
        old = case.credential
        request_ts = datetime.now(UTC)
        parked = asyncio.Event()
        resume = asyncio.Event()

        async def park_first(session: AsyncSession, dialect: str, wallet_public_id: str) -> None:
            """Pause the rotation before acquiring the wallet fence."""
            assert wallet_public_id == old.wallet_public_id
            if not parked.is_set():
                parked.set()
                await resume.wait()
            await lock_wallet_fence(session, dialect, wallet_public_id)

        monkeypatch.setattr(repository_module, "lock_wallet_fence", park_first)
        async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
            rotation = tasks.create_task(
                case.rival.rotate_wallet_credential(
                    old.public_id, "rotated fixture", "test", str(uuid7()), 1, request_ts
                )
            )
            await parked.wait()
            await asyncio.sleep(0.02)
            assert await _record(case.primary, _seen("100"), old) == "valid"
            async with case.primary.session() as session:
                old_sample_at = await session.scalar(
                    select(LiveLossSample.requested_at)
                    .order_by(LiveLossSample.requested_at.desc())
                    .limit(1)
                )
            assert isinstance(old_sample_at, datetime) and old_sample_at > request_ts
            resume.set()
        rotated = rotation.result()
        assert rotated["timestamp"] > old_sample_at
        before = await _snapshot_admin_state(case)
        for action, target in (
            ("confirm-funding", (anchor_id, deposit_id)),
            ("re-anchor", (anchor_id, None)),
        ):
            with pytest.raises(LiveHaltRequestError) as refused:
                await commit_live_halt_write(
                    case.rival, partial(_run_admin_action, case=case, action=action, target=target)
                )
            assert refused.value.code == "live_loss_sample_unusable"
            assert "Restart the executor" in str(refused.value)
        assert await _snapshot_admin_state(case) == before
        assert before[2] == "halted" and before[3] is True
        async with case.primary.session() as session:
            await session.execute(delete(LiveLossAnchor))
            await session.commit()
        with pytest.raises(LiveHaltRequestError) as seal_refused:
            await commit_live_halt_write(
                case.rival,
                partial(_run_admin_action, case=case, action="seal", target=(None, None)),
            )
        assert seal_refused.value.code == "live_loss_sample_unusable"
        assert "Restart the executor" in str(seal_refused.value)


async def test_reclassification_refuses_if_the_credential_cannot_be_pinned(
    wallet_case: WalletCase, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep the pending result if the credential disappears after the wallet check.

    Given: A verified observation and a pending derivatives result.
    When: The credential pin finds no current revision after the initial wallet read.
    Then: The correction refuses without settling the result or creating an audit.
    """
    case = wallet_case
    await case.observation("0")
    result = _pending_result(case, "candidate")
    async with case.primary.session() as session:
        session.add(result)
        await session.commit()
    before = await _status(case)
    assert before.anchor is not None
    pin = AsyncMock(side_effect=WalletCredentialChangedError("Credential is gone"))
    monkeypatch.setattr(LiveWalletStore, "pin_current_credential", pin)
    with pytest.raises(LiveHaltRequestError) as refused:
        await _reclassify(case, before.anchor.anchor_id, [result.ledger_id])
    assert refused.value.code == "live_loss_sample_unusable"
    pin.assert_awaited_once()
    assert (await _status(case)).pending_funding == before.pending_funding
    async with case.primary.session() as session:
        assert await session.scalar(select(func.count()).select_from(Control)) == 0


async def test_reclassification_requires_a_human_actor_and_the_current_anchor(
    wallet_case: WalletCase,
) -> None:
    """Reuse human authorization and compare the reviewed anchor under the writer.

    Given: A pending derivatives result on a fresh wallet.
    When: An automated actor or an administrator with another anchor requests reclassification.
    Then: Both operations refuse and the row remains pending.
    """
    case = wallet_case
    await case.observation("0")
    result = _pending_result(case, "candidate")
    async with case.primary.session() as session:
        session.add(result)
        await session.commit()
    before = await _status(case)
    assert before.anchor is not None
    with pytest.raises(LiveHaltRequestError) as actor_refused:
        await _reclassify(
            case,
            before.anchor.anchor_id,
            [result.ledger_id],
            request=replace(_request(case), actor=SYSTEM_ACTOR),
        )
    assert actor_refused.value.code == "live_loss_human_only"
    with pytest.raises(LiveHaltRequestError) as anchor_refused:
        await _reclassify(case, str(uuid7()), [result.ledger_id])
    assert anchor_refused.value.code == "live_loss_anchor_mismatch"
    assert (await _status(case)).pending_funding == before.pending_funding


async def test_reclassification_refuses_an_anchor_ahead_of_the_admin_clock(
    wallet_case: WalletCase,
) -> None:
    """Keep the funding gate closed if the correction would predate its anchor.

    Given: A pending derivatives result and a reviewed anchor stamped a minute ahead.
    When: An administrator attempts to reclassify the result.
    Then: The pending version, exposure block and audit remain intact.
    """
    case = wallet_case
    await case.observation("0")
    result = _pending_result(case, "candidate")
    revisions = select(
        LiveLossFunding.id,
        LiveLossFunding.state,
        LiveLossFunding.timestamp,
        LiveLossFunding.known_to,
    ).where(LiveLossFunding.ledger_id == result.ledger_id)
    async with case.primary.session() as session:
        session.add(result)
        await session.execute(
            update(LiveLossAnchor).values(timestamp=datetime.now(UTC) + timedelta(minutes=1))
        )
        await session.commit()
        original_revision = (await session.execute(revisions)).one()
    before = await _status(case)
    assert before.anchor is not None
    assert before.exposure_block == "live_loss_funding_unconfirmed"
    with pytest.raises(LiveLossClockError):
        await _reclassify(case, before.anchor.anchor_id, [result.ledger_id])
    after = await _status(case)
    assert after.anchor == before.anchor and after.pending_funding == before.pending_funding
    assert after.exposure_block == before.exposure_block
    async with case.primary.session() as session:
        assert (await session.execute(revisions)).one() == original_revision
        assert await session.scalar(select(func.count()).select_from(Control)) == 0


@pytest.mark.skipif(_WITNESS_URL is None, reason=_SKIP_REASON)
async def test_pg_reclassification_pins_the_credential_until_commit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep the observation's credential current while committing the correction.

    Given: A verified account observation and a pending derivatives result.
    When: An administrator reclassifies the result before committing that transaction.
    Then: Another reader can share the credential, and rotation must wait for the commit.
    """
    async with _postgresql_case(monkeypatch) as case:
        await case.observation("0")
        result = _pending_result(case, "candidate")
        async with case.primary.session() as session:
            session.add(result)
            await session.commit()
        before = await _status(case)
        assert before.anchor is not None
        credential_id = case.credential.public_id
        query = select(WalletCredential.public_id).where(
            WalletCredential.public_id == credential_id
        )
        exclusive = query.with_for_update(nowait=True)
        async with case.primary.session() as writer:
            corrected = await reclassify_futures_results(
                writer, _request(case), [result.ledger_id], anchor_id=before.anchor.anchor_id
            )
            assert not corrected.pending_funding
            async with case.rival.session() as other:
                assert (
                    await other.scalar(query.with_for_update(read=True, nowait=True))
                    == credential_id
                )
                with pytest.raises(DBAPIError) as blocked:
                    await other.scalar(exclusive)
                assert getattr(blocked.value.orig, "sqlstate", None) == "55P03"
            await writer.commit()
        async with case.rival.session() as other:
            assert await other.scalar(exclusive) == credential_id
        after = await _status(case)
        assert after.anchor == before.anchor and not after.pending_funding


async def test_lagging_admin_clock_is_unavailable(wallet_case: WalletCase) -> None:
    """Refuse to version an anchor that this host's clock places in the future.

    Given an anchor stamped a minute ahead of the API host,
    When the owner confirms a deposit,
    Then the route answers 503 and the anchor stays.
    """
    case = wallet_case
    status = await _status(case)
    assert status.anchor
    deposit = loss_funding(status.wallet_public_id, "10")
    async with case.primary.session() as session:
        session.add(deposit)
        await session.execute(
            update(LiveLossAnchor).values(timestamp=datetime.now(UTC) + timedelta(minutes=1))
        )
        await session.commit()
    body = {
        "wallet_public_id": status.wallet_public_id,
        "anchor_id": status.anchor.anchor_id,
        "ledger_ids": [deposit.ledger_id],
        "reason": "Verified deposit",
    }
    async with _client(case.primary, _OWNER) as client:
        response = await client.post("confirm-funding", json=body)
    assert response.status_code == 503, response.text
    after = (await _status(case)).anchor
    assert after and (after.anchor_id, after.equity_eur) == (
        status.anchor.anchor_id,
        status.anchor.equity_eur,
    )
