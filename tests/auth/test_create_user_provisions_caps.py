"""``create_user`` mints the trading-caps row the enforcer requires.

``TradingCapsEnforcer`` refuses a submit from a principal with no active
``user_trading_caps`` row: absence of configuration is not a configuration of
absence. Only AI-delegate minting ever wrote that table, so a registered user
was created already unable to trade, and the failure surfaced at the first
submit rather than at creation.

These tests assert on what is STAGED in the session rather than on a return
value, because the property that matters is that the account and its caps row
are committed together — a user without caps is a principal that cannot trade
and whose repair needs a second writer.
"""

from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from snapper.auth.domain.roles import UserRole
from snapper.auth.user_service import UserService
from snapper.data.models import User
from snapper.data.models import UserTradingCaps


@pytest.fixture
def service() -> UserService:
    """Build a UserService bound to a mocked repository.

    Returns:
        A service whose repository is a bare MagicMock.
    """
    with patch("snapper.auth.user_service.get_repository") as get_repository:
        get_repository.return_value = MagicMock()
        return UserService()


def _bind_session(service: UserService) -> AsyncMock:
    """Attach a mock session that records everything staged on it.

    Args:
        service: Service whose repository is rebound.

    Returns:
        The mock session the service will use.
    """
    session = AsyncMock()
    session.add = MagicMock()
    result = MagicMock()
    result.scalar_one_or_none.return_value = None
    session.execute.return_value = result
    staged: list[object] = []
    session.add.side_effect = staged.append

    async def _flush() -> None:
        """Apply the column defaults a real flush applies.

        ``User.public_id`` carries a Python-side default, so after a real
        flush the attribute is populated and the caps row can be bound to it.
        A mock that leaves it None would let this test pass against code that
        binds the caps row to nothing.
        """
        for obj in staged:
            if isinstance(obj, User) and obj.public_id is None:
                obj.public_id = "fake-public-id"

    session.flush = AsyncMock(side_effect=_flush)

    def _refresh(obj: User) -> None:
        """Simulate refresh populating server-side defaults."""
        obj.public_id = obj.public_id or "fake-public-id"

    session.refresh = AsyncMock(side_effect=_refresh)
    service.repository.session = MagicMock()
    service.repository.session.return_value = AsyncMock()
    service.repository.session.return_value.__aenter__.return_value = session
    return session


def _staged_caps(session: AsyncMock) -> list[UserTradingCaps]:
    """Collect the caps rows staged on a session.

    Args:
        session: Mock session to inspect.

    Returns:
        Every ``UserTradingCaps`` passed to ``session.add``.
    """
    return [
        call.args[0]
        for call in session.add.call_args_list
        if isinstance(call.args[0], UserTradingCaps)
    ]


@pytest.mark.asyncio
async def test_a_new_operator_is_given_an_explicitly_unbounded_row(service: UserService) -> None:
    """Unbounded has to be written down, not inferred from silence.

    Given: no user with the name exists,
    When: an operator is created,
    Then: one caps row is staged with every cap column NULL.
    """
    session = _bind_session(service)
    with patch.object(service, "hash_password", return_value="hash"):
        await service.create_user("op", "password", role=UserRole.OPERATOR)
    caps = _staged_caps(session)
    assert len(caps) == 1
    assert caps[0].max_order_quantity_per_instrument is None
    assert caps[0].max_open_orders is None
    assert caps[0].max_daily_notional_usd is None
    assert caps[0].max_cancels_per_minute is None


@pytest.mark.asyncio
async def test_the_caps_row_is_bound_to_the_user_it_accompanies(service: UserService) -> None:
    """A row against the wrong principal is worse than no row.

    Given: a user creation that flushes before staging caps,
    When: the caps row is inspected,
    Then: its ``user_public_id`` is the created user's public_id.
    """
    session = _bind_session(service)
    with patch.object(service, "hash_password", return_value="hash"):
        await service.create_user("op", "password", role=UserRole.OPERATOR)
    staged_users = [
        call.args[0] for call in session.add.call_args_list if isinstance(call.args[0], User)
    ]
    assert _staged_caps(session)[0].user_public_id == staged_users[0].public_id


@pytest.mark.asyncio
async def test_both_rows_are_committed_in_one_transaction(service: UserService) -> None:
    """Atomicity is the point, not tidiness.

    Given: a user creation,
    When: it completes,
    Then: exactly one commit follows the flush that made the public_id
        available, so a partial write cannot mint a capless account.
    """
    session = _bind_session(service)
    with patch.object(service, "hash_password", return_value="hash"):
        await service.create_user("op", "password", role=UserRole.OPERATOR)
    assert session.flush.await_count == 1
    assert session.commit.await_count == 1


@pytest.mark.asyncio
async def test_a_viewer_is_provisioned_because_it_can_be_promoted(service: UserService) -> None:
    """A viewer cannot trade today, but promotion does not touch caps.

    Given: a viewer is created,
    When: the session is inspected,
    Then: it received a caps row, so ``update_user`` promoting it to operator
        cannot produce a principal refused on its first submit.
    """
    session = _bind_session(service)
    with patch.object(service, "hash_password", return_value="hash"):
        await service.create_user("v", "password", role=UserRole.VIEWER)
    assert len(_staged_caps(session)) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "role",
    [
        UserRole.ADMIN,
        UserRole.OPERATOR,
        UserRole.VIEWER,
        UserRole.AI_RESEARCHER,
        UserRole.AI_REVIEWER,
    ],
)
async def test_every_role_is_provisioned_uniformly(service: UserService, role: UserRole) -> None:
    """Provisioning must not branch on the role, and here that is measured.

    Given: an account created under each role the service can mint,
    When: the session is inspected,
    Then: every one of them received exactly one caps row.

    A first attempt carved out the research and review identities, on the
    reasoning that leaving them capless kept the enforcer as a second line if
    authorization regressed. ``tests/contract/test_permission_gating_source``
    refused that carve-out as a capability decision branching on a role, and it
    was right: a caps row grants nothing by itself, because whether a principal
    may submit at all is settled earlier by ``ROLE_PERMISSIONS``. This
    parametrisation exists so that reintroducing the carve-out fails here
    rather than being discovered as a stranded account.
    """
    session = _bind_session(service)
    with patch.object(service, "hash_password", return_value="hash"):
        await service.create_user("ai", "password", role=role)
    assert len(_staged_caps(session)) == 1


@pytest.mark.asyncio
async def test_a_rejected_duplicate_stages_nothing(service: UserService) -> None:
    """The guard runs before anything is written.

    Given: the username already exists,
    When: create_user is called,
    Then: it raises and no caps row is staged.
    """
    session = _bind_session(service)
    cast(MagicMock, session.execute.return_value).scalar_one_or_none.return_value = User(
        username="op", email=None, password_hash="h", role="operator", is_active=True
    )
    with pytest.raises(ValueError, match="already exists"):
        await service.create_user("op", "password", role=UserRole.OPERATOR)
    assert _staged_caps(session) == []
