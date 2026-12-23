"""Tests for the read-only MCP tools that show earlier AI reviews."""

import json
from collections.abc import Generator
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import NamedTuple
from typing import cast
from uuid import uuid7

import pytest
from mcp.server import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import CallToolResult
from mcp.types import TextContent
from sqlalchemy import update

from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.tokens import TokenClaims
from snapper.auth.scope_grant_service import ScopeGrantService
from snapper.auth.scope_grant_service import get_scope_grant_service
from snapper.auth.tokens import PERMISSION_SCOPE_VERSION
from snapper.core.json_types import JsonObject
from snapper.core.types import TERMINAL_AI_REVIEW_STATUSES
from snapper.core.types import AiReviewStatusEnum
from snapper.data.models import AiDelegate
from snapper.data.models import AiReview
from snapper.data.models import Instrument
from snapper.data.models import InstrumentUnderlyingMapping
from snapper.data.models import Symbol
from snapper.data.models import UserOperatorMembership
from snapper.data.models import WalletOperatorScopeGrant
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.mcp.history_tools import AiReviewFilters
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import permissions_for_oauth_scopes
from snapper.mcp.tools import register_mcp_tools
from tests.mcp.raw_dispatch import call_raw_tool

_REVIEWS = "list_ai_reviews"
_AFTERMATH = "get_ai_review_aftermath"
_START = datetime(2026, 12, 1, 12, tzinfo=UTC)
_SEEDED = _START - timedelta(days=30)
_SECRET = "SECRET-TEXT"


class _Seed(NamedTuple):
    """One stored review, as far as the tests look at it."""

    public_id: str
    status: str
    decision: str | None
    created_at: datetime
    wallet: str
    exchange: str
    instrument: str
    strategy: str


class _World(NamedTuple):
    """Catalog, two delegates with different grants, and the reviews."""

    repo: SQLAlchemyRepository
    assistant: str
    stranger: str
    direct_wallet: str
    underlying_wallet: str
    foreign_wallet: str
    instruments: dict[tuple[str, str], str]


def _uuid() -> str:
    """Return a new UUID7 as text."""
    return str(uuid7())


def _decision(status: str) -> str | None:
    """Return the decision that belongs to a stored status."""
    return {"resolved_approved": "approve", "resolved_rejected": "reject"}.get(status)


def _review_row(seed: _Seed, instrument_public_id: str) -> AiReview:
    """Build a stored review whose private fields all contain the secret text.

    Args:
        seed: Values that the test chooses.
        instrument_public_id: Catalog ID of the instrument.

    Returns:
        Row that meets the constraints of its status.
    """
    is_open = seed.status in {"pending", "fanout_dispatched"}
    modes = {"timeout": "timeout_no_response", "superseded": "superseded_by_strategy"}
    return AiReview(
        public_id=seed.public_id,
        session_id=_uuid(),
        sequence_id=1,
        user_public_id=_uuid(),
        operator_public_id=_uuid(),
        wallet_public_id=seed.wallet,
        instrument_public_id=instrument_public_id,
        strategy_public_id=seed.strategy,
        selected_delegate_public_id=_uuid(),
        responding_delegate_public_id=_uuid() if seed.decision is not None else None,
        resolution_mode=None if is_open else modes.get(seed.status, "pick_one_primary"),
        status=seed.status,
        signal_envelope={"side": "buy", "thesis": _SECRET},
        signal_snapshot_hash=_SECRET,
        instrument_metadata={"note": _SECRET},
        deadline=seed.created_at + timedelta(minutes=5),
        fanout_after=seed.created_at + timedelta(seconds=30),
        decision=seed.decision,
        rationale=_SECRET,
        dispatch_version=0,
        counter_decremented_at=None,
        created_at=seed.created_at,
        updated_at=seed.created_at,
        resolved_at=None if is_open else seed.created_at + timedelta(minutes=1),
    )


async def _store(world: _World, seeds: Sequence[_Seed]) -> None:
    """Store reviews one after the other, so later ones get higher row numbers."""
    async with world.repo.session() as session:
        for seed in seeds:
            session.add(
                _review_row(seed, world.instruments[(seed.exchange, seed.instrument)]),
            )
            await session.flush()
        await session.commit()


def _seed(world: _World, minute: int = 0, status: str = "resolved_approved") -> _Seed:
    """Describe a review that the assistant may open.

    Args:
        world: Seeded world.
        minute: Minutes between the start of the test period and the creation.
        status: Stored status.

    Returns:
        Review of BTC-USD on the wallet with a direct grant.
    """
    return _Seed(
        public_id=_uuid(),
        status=status,
        decision=_decision(status),
        created_at=_START + timedelta(minutes=minute),
        wallet=world.direct_wallet,
        exchange="kraken",
        instrument="BTC-USD",
        strategy=_uuid(),
    )


def _catalog_rows(exchange: str, symbol: str, instrument: str) -> list[Symbol | Instrument]:
    """Build the catalog entry of one instrument."""
    symbol_public_id = _uuid()
    return [
        Symbol(
            public_id=symbol_public_id,
            native_symbol=symbol,
            base=symbol[:3],
            quote="USD",
            asset_type="crypto",
            created_at=_SEEDED,
            session_id=_uuid(),
            sequence_id=1,
            timestamp=_SEEDED,
        ),
        Instrument(
            public_id=instrument,
            symbol_public_id=symbol_public_id,
            exchange=exchange,
            source_exchange=None,
            requires_ai_review=True,
            session_id=_uuid(),
            sequence_id=2,
            timestamp=_SEEDED,
        ),
    ]


def _login_rows(user: str, operator: str) -> list[AiDelegate | UserOperatorMembership]:
    """Build a delegate whose user belongs to one operator."""
    return [
        AiDelegate(user_public_id=user, created_at=_SEEDED, updated_at=_SEEDED),
        UserOperatorMembership(
            user_public_id=user,
            operator_public_id=operator,
            is_primary=True,
            timestamp=_SEEDED,
            session_id=_uuid(),
            sequence_id=3,
        ),
    ]


def _grant(
    operator: str, wallet: str, *, instrument: str | None = None, underlying: str | None = None
) -> WalletOperatorScopeGrant:
    """Build a grant for one instrument, or for everything on one underlying."""
    return WalletOperatorScopeGrant(
        operator_public_id=operator,
        wallet_public_id=wallet,
        granted_by_user_public_id=_uuid(),
        scope_kind="underlying" if instrument is None else "instrument",
        instrument_public_id=instrument,
        underlying_public_id=underlying,
        timestamp=_SEEDED,
        session_id=_uuid(),
        sequence_id=4,
    )


@pytest.fixture
async def world(tmp_path: Path) -> _World:
    """Seed three wallets, three instruments and two delegates.

    The assistant holds a grant for BTC-USD on the first wallet and a grant for
    everything on Bitcoin on the second. The stranger holds one for ETH-USD on
    the third wallet.
    """
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'history.db').as_posix()}")
    await repo.create_all()
    instruments = {
        ("kraken", "BTC-USD"): _uuid(),
        ("kraken_futures", "PF_XBTUSD"): _uuid(),
        ("kraken", "ETH-USD"): _uuid(),
    }
    seeded = _World(
        repo=repo,
        assistant=_uuid(),
        stranger=_uuid(),
        direct_wallet=_uuid(),
        underlying_wallet=_uuid(),
        foreign_wallet=_uuid(),
        instruments=instruments,
    )
    operator, other_operator, bitcoin = _uuid(), _uuid(), _uuid()
    bitcoin_markets = (("kraken", "BTC-USD"), ("kraken_futures", "PF_XBTUSD"))
    async with repo.session() as session:
        for (exchange, symbol), public_id in instruments.items():
            session.add_all(_catalog_rows(exchange, symbol, public_id))
        session.add_all(_login_rows(seeded.assistant, operator))
        session.add_all(_login_rows(seeded.stranger, other_operator))
        session.add_all(
            [
                *(
                    InstrumentUnderlyingMapping(
                        instrument_public_id=instruments[market],
                        underlying_public_id=bitcoin,
                        relationship_type="exact",
                        contract_family=None,
                        timestamp=_SEEDED,
                        session_id=_uuid(),
                        sequence_id=5,
                    )
                    for market in bitcoin_markets
                ),
                _grant(operator, seeded.direct_wallet, instrument=instruments[bitcoin_markets[0]]),
                _grant(operator, seeded.underlying_wallet, underlying=bitcoin),
                _grant(
                    other_operator,
                    seeded.foreign_wallet,
                    instrument=instruments[("kraken", "ETH-USD")],
                ),
            ]
        )
        await session.commit()
    return seeded


@pytest.fixture(autouse=True)
def _clear_scope_grant_service() -> Generator[None]:
    """Give every test its own grant service, which the aftermath tool uses."""
    ScopeGrantService.clear_instance()
    yield
    ScopeGrantService.clear_instance()


def _claims(user: str, role: UserRole = UserRole.AI_DELEGATE, *, full: bool = False) -> TokenClaims:
    """Build the claims of a login.

    Args:
        user: User of the login.
        role: Role of that user.
        full: Whether the login has every permission of the role. Otherwise it
            has what the OAuth scope ``snapper.read`` gives an assistant.

    Returns:
        Claims that are valid for one hour.
    """
    now = int(datetime.now(UTC).timestamp())
    read = sorted(permission.value for permission in permissions_for_oauth_scopes([SNAPPER_READ]))
    return TokenClaims(
        sub=user,
        username="assistant",
        role=role,
        permissions=None if full else read,
        permission_scope_version=PERMISSION_SCOPE_VERSION,
        exp=now + 3600,
        iat=now,
        jti="jti",
        sid="sid",
        user_public_id=user,
    )


def _server(repo: Repository | None, claims: TokenClaims) -> MCPServer[None]:
    """Register all production tools for one login."""
    server: MCPServer[None] = MCPServer("history-test")
    register_mcp_tools(
        server,
        repository_getter=lambda: repo,
        caps_enforcer_getter=lambda: None,
        claims_getter=lambda: claims,
    )
    return server


async def _call(server: MCPServer[None], name: str, arguments: JsonObject) -> JsonObject:
    """Call a tool the way a client does and read the envelope."""
    result = await call_raw_tool(server, name, arguments)
    assert isinstance(result, CallToolResult)
    content = result.content[0]
    assert isinstance(content, TextContent)
    return cast(JsonObject, json.loads(content.text))


async def _list(world: _World, arguments: JsonObject | None = None) -> JsonObject:
    """List reviews as the assistant and return the details of the answer."""
    server = _server(world.repo, _claims(world.assistant))
    envelope = await _call(server, _REVIEWS, arguments or {})
    assert envelope["success"] is True, envelope
    return cast(JsonObject, envelope["details"])


def _ids(details: JsonObject) -> list[str]:
    """Return the IDs of a page in their order."""
    reviews = cast(list[JsonObject], details["reviews"])
    return [cast(str, review["review_public_id"]) for review in reviews]


async def _opened_by_aftermath(server: MCPServer[None], seeds: Sequence[_Seed]) -> set[str]:
    """Return the reviews that the aftermath tool opens for the same login."""
    opened = set()
    for seed in seeds:
        envelope = await _call(server, _AFTERMATH, {"review_public_id": seed.public_id})
        if envelope["success"] is True:
            opened.add(seed.public_id)
    return opened


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("closed", "expected"),
    [
        (None, 12),
        (UserOperatorMembership, 0),
        (WalletOperatorScopeGrant, 0),
        (InstrumentUnderlyingMapping, 4),
    ],
)
async def test_list_has_exactly_the_reviews_that_aftermath_opens(
    world: _World,
    closed: (
        type[UserOperatorMembership | WalletOperatorScopeGrant | InstrumentUnderlyingMapping] | None
    ),
    expected: int,
) -> None:
    """The list and the aftermath tool agree on every review.

    Given: Reviews in every status, on every wallet and every instrument. In
        three cases a server whose clock runs ahead has closed all memberships,
        grants or underlying mappings.
    When: The assistant lists them and opens each one with the aftermath tool.
    Then: Both show the same reviews, and the total count doesn't tell that
        there are more.
    """
    wallets = (world.direct_wallet, world.underlying_wallet, world.foreign_wallet)
    seeds = [
        _seed(world, status=status.value)._replace(
            wallet=wallet, exchange=exchange, instrument=symbol
        )
        for status in AiReviewStatusEnum
        for wallet in wallets
        for exchange, symbol in world.instruments
    ]
    await _store(world, seeds)
    if closed is not None:
        async with world.repo.session() as session:
            closed_at = datetime.now(UTC) + timedelta(hours=1)
            await session.execute(update(closed).values(known_to=closed_at))
            await session.commit()
    server = _server(world.repo, _claims(world.assistant))
    get_scope_grant_service().repository = world.repo

    envelope = await _call(server, _REVIEWS, {"limit": 100})
    details = cast(JsonObject, envelope["details"])

    listed = _ids(details)
    assert len(listed) == len(set(listed)) == expected
    assert set(listed) == await _opened_by_aftermath(server, seeds)
    assert details["total_count"] == expected
    assert envelope["message"] == f"Returned {expected} of {expected} finished AI reviews."


@pytest.mark.asyncio
async def test_review_without_a_grant_changes_neither_page_nor_count(world: _World) -> None:
    """Nobody can tell from the list that a hidden review exists.

    Given: Three reviews that the assistant may open.
    When: Newer, older and equally old reviews arrive that no grant covers: on
        another wallet, and on another instrument of a wallet that it may see.
    Then: Every page and the whole answer stay the same, byte for byte.
    """
    await _store(world, [_seed(world, minute) for minute in (1, 2, 3)])
    until = "2026-12-02T00:00:00Z"
    requests: list[JsonObject] = [
        {"until": until},
        {"until": until, "limit": 2},
        {"until": until, "limit": 2, "offset": 2},
        {"until": until, "filters": {"instrument": "ETH-USD"}},
    ]
    before = [await _list(world, request) for request in requests]

    hidden = [
        _seed(world, minute)._replace(wallet=wallet, instrument=instrument)
        for minute in (0, 2, 4)
        for wallet, instrument in (
            (world.foreign_wallet, "BTC-USD"),
            (world.foreign_wallet, "ETH-USD"),
            (world.direct_wallet, "ETH-USD"),
        )
    ]
    await _store(world, hidden)

    assert [details["total_count"] for details in before] == [3, 3, 3, 0]
    assert [await _list(world, request) for request in requests] == before


@pytest.mark.asyncio
async def test_reviews_leave_the_list_when_their_grant_is_closed_later(world: _World) -> None:
    """A closed grant hides old reviews at once, like it closes the aftermath.

    Given: One review on each of two wallets, and the assistant sees both.
    When: The grant of one wallet is closed after the reviews have finished.
    Then: Only the review of the other wallet is left, on the page and in the count.
    """
    kept = _seed(world, 1)
    lost = _seed(world, 2)._replace(wallet=world.underlying_wallet)
    await _store(world, [kept, lost])
    before = await _list(world)
    assert (_ids(before), before["total_count"]) == ([lost.public_id, kept.public_id], 2)

    async with world.repo.session() as session:
        await session.execute(
            update(WalletOperatorScopeGrant)
            .where(WalletOperatorScopeGrant.wallet_public_id == world.underlying_wallet)
            .values(known_to=datetime.now(UTC))
        )
        await session.commit()

    after = await _list(world)
    assert (_ids(after), after["total_count"]) == ([kept.public_id], 1)


def test_status_filter_offers_every_final_status() -> None:
    """A new final status can't be forgotten in the filter.

    Given: The final statuses of a review, which the list and the aftermath share.
    When: The filter model describes its statuses.
    Then: It offers exactly these, and the rest of the enum is still open.
    """
    schema = AiReviewFilters.model_json_schema()["properties"]["status"]
    offered = {value for option in schema["anyOf"] for value in option.get("enum", [])}

    assert offered == TERMINAL_AI_REVIEW_STATUSES
    assert {status.value for status in AiReviewStatusEnum} - offered == {
        "pending",
        "fanout_dispatched",
    }


@pytest.mark.asyncio
async def test_two_delegates_never_see_each_others_reviews(world: _World) -> None:
    """Every login gets the reviews of its own grants.

    Given: One review for the assistant and one for the stranger.
    When: Both list, and the assistant also asks for the foreign wallet.
    Then: Each sees one review. The foreign wallet gives the same answer as a
        wallet that doesn't exist.
    """
    own = _seed(world)
    foreign = _seed(world)._replace(wallet=world.foreign_wallet, instrument="ETH-USD")
    await _store(world, [own, foreign])

    assert _ids(await _list(world)) == [own.public_id]
    stranger = await _call(_server(world.repo, _claims(world.stranger)), _REVIEWS, {})
    assert _ids(cast(JsonObject, stranger["details"])) == [foreign.public_id]
    until = "2026-12-02T00:00:00+00:00"
    answers = [
        await _list(world, {"until": until, "filters": {"wallet_public_id": wallet}})
        for wallet in (world.foreign_wallet, _uuid())
    ]
    assert answers[0] == answers[1] == {"reviews": [], "total_count": 0, "until": until}


@pytest.mark.asyncio
async def test_review_has_its_facts_but_no_prompt_and_no_signal(world: _World) -> None:
    """A review shows IDs, times, status, decision, wallet, market and strategy.

    Given: A finished review whose private fields all contain a secret text.
    When: The assistant lists it.
    Then: The answer has exactly the public fields and never the secret text.
    """
    seed = _seed(world, status="resolved_rejected")
    await _store(world, [seed])

    details = await _list(world)

    assert details["reviews"] == [
        {
            "review_public_id": seed.public_id,
            "status": "resolved_rejected",
            "decision": "reject",
            "created_at": "2026-12-01T12:00:00+00:00",
            "deadline": "2026-12-01T12:05:00+00:00",
            "resolved_at": "2026-12-01T12:01:00+00:00",
            "wallet_public_id": world.direct_wallet,
            "exchange": "kraken",
            "instrument": "BTC-USD",
            "instrument_public_id": world.instruments[("kraken", "BTC-USD")],
            "strategy_public_id": seed.strategy,
        }
    ]
    assert _SECRET not in json.dumps(details)


@pytest.mark.asyncio
async def test_review_stays_in_the_list_when_its_instrument_leaves_the_catalog(
    world: _World,
) -> None:
    """A retired instrument doesn't hide a review.

    Given: A review whose instrument has no active version any more.
    When: The assistant lists it.
    Then: The review is there with the instrument ID, but without a market name.
    """
    seed = _seed(world)
    await _store(world, [seed])
    async with world.repo.session() as session:
        await session.execute(update(Instrument).values(known_to=_START))
        await session.commit()

    reviews = cast(list[JsonObject], (await _list(world))["reviews"])

    assert [review["review_public_id"] for review in reviews] == [seed.public_id]
    assert reviews[0]["exchange"] is reviews[0]["instrument"] is None
    assert reviews[0]["instrument_public_id"] == world.instruments[("kraken", "BTC-USD")]


@pytest.mark.asyncio
async def test_each_filter_keeps_only_its_reviews(world: _World) -> None:
    """Every filter works alone, and several filters must all match.

    Given: Four reviews that differ in wallet, market, strategy, status and decision.
    When: The assistant uses each filter alone and then two of them together.
    Then: Page and total count contain exactly the matching reviews.
    """
    approved = _seed(world, 1)
    rejected = _seed(world, 2, "resolved_rejected")
    future = _seed(world, 3, "timeout")._replace(
        wallet=world.underlying_wallet, exchange="kraken_futures", instrument="PF_XBTUSD"
    )
    replaced = _seed(world, 4, "superseded")._replace(wallet=world.underlying_wallet)
    await _store(world, [approved, rejected, future, replaced])
    cases: list[tuple[JsonObject, list[_Seed]]] = [
        ({}, [replaced, future, rejected, approved]),
        ({"wallet_public_id": world.underlying_wallet}, [replaced, future]),
        ({"exchange": "kraken_futures"}, [future]),
        ({"instrument": "BTC-USD"}, [replaced, rejected, approved]),
        ({"strategy_public_id": rejected.strategy}, [rejected]),
        ({"status": "timeout"}, [future]),
        ({"decision": "approve"}, [approved]),
        ({"decision": "reject"}, [rejected]),
        ({"wallet_public_id": world.underlying_wallet, "instrument": "BTC-USD"}, [replaced]),
        ({"decision": "approve", "status": "timeout"}, []),
        ({"wallet_public_id": "null", "status": " null ", "decision": "approve"}, [approved]),
    ]

    for filters, expected in cases:
        details = await _list(world, {"filters": filters})
        assert _ids(details) == [seed.public_id for seed in expected], filters
        assert details["total_count"] == len(expected), filters


@pytest.mark.asyncio
async def test_time_range_has_its_start_but_not_its_end(world: _World) -> None:
    """Neighbouring ranges share no review and lose none.

    Given: Reviews at 12:00, 12:01 and 12:02 UTC.
    When: The assistant lists from 12:00 to 12:01 and from 12:01 on, once with
        a time in another zone.
    Then: The review of 12:01 is only in the second range.
    """
    seeds = [_seed(world, minute) for minute in range(3)]
    await _store(world, seeds)
    first, second, third = (seed.public_id for seed in seeds)

    early = await _list(world, {"since": "2026-12-01T12:00:00Z", "until": "2026-12-01T12:01:00Z"})
    late = await _list(world, {"since": "2026-12-01T13:01:00+01:00"})

    assert _ids(early) == [first]
    assert (early["total_count"], early["until"]) == (1, "2026-12-01T12:01:00+00:00")
    assert _ids(late) == [third, second]


@pytest.mark.asyncio
async def test_pages_are_newest_first_and_stay_in_place(world: _World) -> None:
    """The pages together are the whole list, also while new reviews arrive.

    Given: Five reviews, two of them created at the same time.
    When: The assistant reads pages of two, and a new review arrives after the
        first page.
    Then: No review is missing or repeated, the later of the two twins comes
        first, and a page after the end is empty but keeps the total count.
    """
    seeds = [_seed(world, minute) for minute in (0, 1, 1, 2, 3)]
    await _store(world, seeds)
    newest_first = [seed.public_id for seed in reversed(seeds)]

    page = await _list(world, {"limit": 2})
    seen = _ids(page)
    created_later = _seed(world)._replace(created_at=datetime.now(UTC))
    await _store(world, [created_later])
    for offset in (2, 4, 6):
        page = await _list(world, {"limit": 2, "offset": offset, "until": page["until"]})
        assert page["total_count"] == 5
        seen += _ids(page)

    assert seen == newest_first
    assert _ids(page) == []
    assert _ids(await _list(world, {"limit": 1})) == [created_later.public_id]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["since", "until"])
@pytest.mark.parametrize(
    "value", ["yesterday", "", "1745000000", "2026-12-01T00:00:00", "0001-01-01T00:00:00+14:00"]
)
async def test_unreadable_time_is_refused(world: _World, name: str, value: str) -> None:
    """A time that can't be read never becomes a list without a range.

    Given: A text, an empty text, a number, a time without a zone, or a time
        that has no UTC form.
    When: The assistant sends it as the start or the end of the range.
    Then: The answer is ``invalid_argument`` and names the value.
    """
    envelope = await _call(_server(world.repo, _claims(world.assistant)), _REVIEWS, {name: value})

    assert (envelope["success"], envelope["error_code"]) == (False, "invalid_argument")
    assert cast(JsonObject, envelope["details"])[name] == value


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "arguments",
    [
        {"limit": 0},
        {"limit": 101},
        {"limit": "20"},
        {"offset": -1},
        {"offset": 10_001},
        {"filters": {"wallet": "typo"}},
        {"filters": {"wallet_public_id": "no-uuid"}},
        {"filters": {"strategy_public_id": "no-uuid"}},
        {"filters": {"exchange": ""}},
        {"filters": {"status": "pending"}},
        {"filters": {"decision": "maybe"}},
    ],
)
async def test_argument_outside_the_contract_is_refused(
    world: _World, arguments: JsonObject
) -> None:
    """A wrong argument gives an error and never a wrong list.

    Given: A number outside its bounds, an unknown filter or an impossible value.
    When: The assistant calls the tool with it.
    Then: The call fails before any review is read.
    """
    with pytest.raises(ToolError, match="validation error"):
        await _call(_server(world.repo, _claims(world.assistant)), _REVIEWS, arguments)


@pytest.mark.asyncio
@pytest.mark.parametrize("filters", ["null", '{"status": "timeout"}'])
async def test_filters_may_arrive_as_text(world: _World, filters: str) -> None:
    """Clients that write objects as text get the same list.

    Given: One review that timed out.
    When: The filters arrive as the text ``null`` or as a JSON text.
    Then: The review is in the list.
    """
    seed = _seed(world, status="timeout")
    await _store(world, [seed])

    assert _ids(await _list(world, {"filters": filters})) == [seed.public_id]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", [_REVIEWS])
@pytest.mark.parametrize(
    "role", [UserRole.AI_REVIEWER, UserRole.AI_RESEARCHER, UserRole.AI_DELEGATE]
)
async def test_agents_that_write_cannot_call_the_history(
    world: _World, name: str, role: UserRole
) -> None:
    """The agents for reviews and research keep the tools of their own job.

    Given: A login with every permission of an agent's role.
    When: It calls a history tool by its name.
    Then: The answer is ``permission_denied``.
    """
    server = _server(world.repo, _claims(world.assistant, role, full=True))

    envelope = await _call(server, name, {})

    assert (envelope["success"], envelope["error_code"]) == (False, "permission_denied")
    assert envelope["details"] == {}


@pytest.mark.asyncio
async def test_login_without_a_delegate_gets_no_reviews(world: _World) -> None:
    """The list needs a registered delegate, like the aftermath tool.

    Given: A person with the role VIEWER, who isn't a delegate.
    When: The person calls the list.
    Then: The answer is ``not_a_delegate``.
    """
    server = _server(world.repo, _claims(_uuid(), UserRole.VIEWER))

    envelope = await _call(server, _REVIEWS, {})

    assert (envelope["success"], envelope["error_code"]) == (False, "not_a_delegate")


@pytest.mark.asyncio
@pytest.mark.parametrize("name", [_REVIEWS])
async def test_history_is_unavailable_before_startup(name: str) -> None:
    """A call before the server is ready gets a clear answer.

    Given: No repository yet.
    When: The assistant calls a history tool.
    Then: The answer is ``service_unavailable``.
    """
    envelope = await _call(_server(None, _claims("user")), name, {})

    assert (envelope["success"], envelope["error_code"]) == (False, "service_unavailable")
