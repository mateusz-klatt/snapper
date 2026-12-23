"""Tests for the read-only MCP tools that show earlier AI reviews and market views."""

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

from snapper.auth.domain.permissions import Permission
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
from snapper.data.repository_types import MarketViewInsertRow
from snapper.data.repository_types import MarketViewRow
from snapper.data.repository_types import MarketViewSourceInsertRow
from snapper.mcp.history_tools import AiReviewFilters
from snapper.mcp.history_tools import _market_view_status
from snapper.mcp.oauth.scopes import SNAPPER_READ
from snapper.mcp.oauth.scopes import permissions_for_oauth_scopes
from snapper.mcp.tools import register_mcp_tools
from tests.mcp.raw_dispatch import call_raw_tool

_REVIEWS = "list_ai_reviews"
_AFTERMATH = "get_ai_review_aftermath"
_VIEWS = "list_market_views"
_VIEW = "get_market_view"
_ROUNDS = "list_research_rounds"
_LATEST = "get_latest_research"
_HISTORY_CALLS: tuple[tuple[str, JsonObject], ...] = (
    (_REVIEWS, {}),
    (_VIEWS, {}),
    (_VIEW, {"market_view_public_id": "019b0000-0000-7000-8000-000000000001"}),
    (_ROUNDS, {}),
)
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
@pytest.mark.parametrize(("name", "arguments"), _HISTORY_CALLS)
@pytest.mark.parametrize(
    "role", [UserRole.AI_REVIEWER, UserRole.AI_RESEARCHER, UserRole.AI_DELEGATE]
)
async def test_agents_that_write_cannot_call_the_history(
    world: _World, name: str, arguments: JsonObject, role: UserRole
) -> None:
    """The agents for reviews and research keep the tools of their own job.

    Given: A login with every permission of an agent's role.
    When: It calls a history tool by its name.
    Then: The answer is ``permission_denied``.
    """
    server = _server(world.repo, _claims(world.assistant, role, full=True))

    envelope = await _call(server, name, arguments)

    assert (envelope["success"], envelope["error_code"]) == (False, "permission_denied")
    assert envelope["details"] == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("missing", "refused"),
    [
        (Permission.READ_SIGNALS, {_REVIEWS}),
        (Permission.READ_MARKET_VIEWS, {_VIEWS, _VIEW, _ROUNDS}),
    ],
)
async def test_login_needs_the_read_permission_of_each_tool(
    world: _World, missing: Permission, refused: set[str]
) -> None:
    """A narrower token loses exactly the tools that need the missing permission.

    Given: The token of an assistant without one of its read permissions.
    When: It calls every history tool.
    Then: Only the tools that need this permission answer ``permission_denied``.
    """
    claims = _claims(world.assistant)
    narrow = [value for value in claims.permissions or [] if value != missing.value]
    server = _server(world.repo, claims.model_copy(update={"permissions": narrow}))

    codes = {name: (await _call(server, name, call))["error_code"] for name, call in _HISTORY_CALLS}

    assert {name for name, code in codes.items() if code == "permission_denied"} == refused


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
@pytest.mark.parametrize(("name", "arguments"), _HISTORY_CALLS)
async def test_history_is_unavailable_before_startup(name: str, arguments: JsonObject) -> None:
    """A call before the server is ready gets a clear answer.

    Given: No repository yet.
    When: The assistant calls a history tool.
    Then: The answer is ``service_unavailable``.
    """
    envelope = await _call(_server(None, _claims("user")), name, arguments)

    assert (envelope["success"], envelope["error_code"]) == (False, "service_unavailable")


def _view(round_public_id: str, now: datetime, start: int, end: int) -> MarketViewInsertRow:
    """Build a market view that is valid between two hours relative to now."""
    return {
        "research_round_public_id": round_public_id,
        "as_of": now + timedelta(hours=start),
        "valid_until": now + timedelta(hours=end),
        "regime": "neutral",
        "bias": "longs_ok",
        "confidence": 0.75,
        "horizon_hours": 12,
        "key_risks": ["Inflation"],
        "next_events": [
            {"when_utc": now + timedelta(hours=3), "name": "CPI release", "severity": "high"}
        ],
        "rationale": f"Reasons for {start} to {end}",
    }


async def _store_view(
    repo: SQLAlchemyRepository, now: datetime, start: int, end: int, submitted: int
) -> str:
    """Finish a new research round with one market view.

    Args:
        repo: Repository of the test.
        now: Time to which the hours refer.
        start: Hour at which the view starts.
        end: Hour at which the view ends.
        submitted: Hour at which the agent sent the view.

    Returns:
        ID of the market view.
    """
    sent_at = now + timedelta(hours=submitted)
    round_public_id = await repo.create_ai_research_round(
        {"trigger": "periodic", "created_at": sent_at}
    )
    sources: list[MarketViewSourceInsertRow] = [
        {"url": f"https://example.com/{name}", "title": name, "retrieved_at": sent_at}
        for name in ("second", "first")
    ]
    return await repo.insert_market_view(
        _view(round_public_id, now, start, end), sources, submitted_at=sent_at
    )


@pytest.mark.asyncio
async def test_market_views_say_whether_they_count_now(world: _World) -> None:
    """Exactly one view is current, and it is the one of ``get_latest_research``.

    Given: A view that is over, one that a newer view replaced, the newest valid
        view, and one that starts in an hour.
    When: The assistant lists the views and opens each one by its ID.
    Then: List and detail give the same status, the newest view comes first, and
        only the view of ``get_latest_research`` is current.
    """
    now = datetime.now(UTC)
    expired = await _store_view(world.repo, now, -10, -2, submitted=-10)
    replaced = await _store_view(world.repo, now, -5, 5, submitted=-5)
    current = await _store_view(world.repo, now, -2, 5, submitted=-2)
    upcoming = await _store_view(world.repo, now, 1, 5, submitted=-1)
    server = _server(world.repo, _claims(world.assistant))

    details = cast(JsonObject, (await _call(server, _VIEWS, {}))["details"])
    views = cast(list[JsonObject], details["market_views"])

    expected = {
        upcoming: "upcoming",
        current: "current",
        replaced: "replaced",
        expired: "expired",
    }
    assert [(view["public_id"], view["status"]) for view in views] == list(expected.items())
    for public_id, status in expected.items():
        envelope = await _call(server, _VIEW, {"market_view_public_id": public_id})
        opened = cast(JsonObject, cast(JsonObject, envelope["details"])["market_view"])
        assert (opened["public_id"], opened["status"]) == (public_id, status)
        assert envelope["message"] == f"Returned a market view with the status {status}."
    latest = cast(JsonObject, (await _call(server, _LATEST, {}))["details"])
    assert cast(JsonObject, latest["market_view"])["public_id"] == current


@pytest.mark.asyncio
async def test_expired_view_is_never_shown_as_valid(world: _World) -> None:
    """Without a valid view, no tool calls the last one current.

    Given: Only one view, and it ended an hour ago.
    When: The assistant lists it, opens it and asks for the latest research.
    Then: The status is ``expired`` twice, and there is no latest research.
    """
    public_id = await _store_view(world.repo, datetime.now(UTC), -10, -1, submitted=-10)
    server = _server(world.repo, _claims(world.assistant))

    listed = cast(JsonObject, (await _call(server, _VIEWS, {}))["details"])
    opened = await _call(server, _VIEW, {"market_view_public_id": public_id})
    latest = cast(JsonObject, (await _call(server, _LATEST, {}))["details"])

    assert [view["status"] for view in cast(list[JsonObject], listed["market_views"])] == [
        "expired"
    ]
    detail = cast(JsonObject, cast(JsonObject, opened["details"])["market_view"])
    assert detail["status"] == "expired"
    assert latest["market_view"] is None


@pytest.mark.parametrize(
    ("valid_until", "as_of", "submitted_at", "status"),
    [
        (0, -2, -2, "expired"),
        (1, -2, -2, "replaced"),
        (1, 0, 0, "replaced"),
        (2, 1, -2, "upcoming"),
        (2, -2, 1, "upcoming"),
        (-1, 1, 1, "expired"),
    ],
)
def test_view_that_is_not_current_has_the_right_reason(
    valid_until: int, as_of: int, submitted_at: int, status: str
) -> None:
    """The limits are those of ``get_latest_research``, to the second.

    Given: A view that isn't current, with times in seconds relative to now.
    When: Its status is worked out.
    Then: A view that ends now is over, and one that starts now has started.
    """
    now = _START
    row = cast(
        MarketViewRow,
        {
            "public_id": "view",
            "valid_until": now + timedelta(seconds=valid_until),
            "as_of": now + timedelta(seconds=as_of),
            "submitted_at": now + timedelta(seconds=submitted_at),
        },
    )

    assert _market_view_status(row, "another", now) == status
    assert _market_view_status(row, None, now) == status


@pytest.mark.asyncio
async def test_list_is_short_and_detail_is_complete(world: _World) -> None:
    """The list has sources and times, the detail also has the reasons.

    Given: One valid market view with two sources.
    When: The assistant lists it and opens it.
    Then: The list leaves out the reasons, the risks and the events. The detail
        has the same fields as the latest research. The sources keep their order.
    """
    now = datetime.now(UTC)
    public_id = await _store_view(world.repo, now, -2, 5, submitted=-2)
    server = _server(world.repo, _claims(world.assistant))

    listed = cast(JsonObject, (await _call(server, _VIEWS, {"limit": 1}))["details"])
    opened = cast(
        JsonObject, (await _call(server, _VIEW, {"market_view_public_id": public_id}))["details"]
    )
    latest = cast(JsonObject, (await _call(server, _LATEST, {}))["details"])

    short = cast(list[JsonObject], listed["market_views"])[0]
    full = cast(JsonObject, opened["market_view"])
    assert set(full) - set(short) == {"rationale", "key_risks", "next_events"}
    assert {name: full[name] for name in short} == short
    assert {**full, "status": "completed"} == latest["market_view"]
    assert full["rationale"] == "Reasons for -2 to 5"
    sources = cast(list[JsonObject], short["sources"])
    assert [source["title"] for source in sources] == ["second", "first"]
    assert datetime.fromisoformat(cast(str, listed["checked_at"])) >= now


@pytest.mark.asyncio
@pytest.mark.parametrize("public_id", ["019b0000-0000-7000-8000-000000000001", "no-id", "null"])
async def test_unknown_market_view_is_not_found(world: _World, public_id: str) -> None:
    """An ID that doesn't exist and a text that is no ID get the same answer.

    Given: One stored market view.
    When: The assistant asks for another ID.
    Then: The answer is ``market_view_not_found`` with the ID that was sent.
    """
    await _store_view(world.repo, datetime.now(UTC), -2, 5, submitted=-2)
    server = _server(world.repo, _claims(world.assistant))

    envelope = await _call(server, _VIEW, {"market_view_public_id": public_id})

    assert envelope == {
        "success": False,
        "error_code": "market_view_not_found",
        "message": "There is no market view with this ID.",
        "details": {"market_view_public_id": public_id},
    }


@pytest.mark.asyncio
async def test_rounds_say_what_became_of_them(world: _World) -> None:
    """The rounds come newest first with a status in plain words.

    Given: A round that a newer one replaced, one that got its view, one that
        nobody answered, and one that still waits.
    When: The assistant lists all rounds, and then only the newest two.
    Then: Every round has its status, and the finished one leads to its view.
    """
    now = datetime.now(UTC)
    repo = world.repo
    replaced = await repo.create_ai_research_round(
        {"trigger": "event", "created_at": now - timedelta(hours=9)}
    )
    await _store_view(repo, now, -8, 5, submitted=-8)
    unanswered = await repo.create_ai_research_round(
        {"trigger": "periodic", "created_at": now - timedelta(hours=4)}
    )
    ended = now - timedelta(hours=3)
    assert await repo.transition_ai_research_round_status(
        unanswered, expected_status="pending", new_status="expired", transitioned_at=ended
    )
    waiting = await repo.create_ai_research_round({"trigger": "manual", "created_at": now})
    server = _server(repo, _claims(world.assistant))

    details = cast(JsonObject, (await _call(server, _ROUNDS, {}))["details"])
    rounds = cast(list[JsonObject], details["rounds"])
    newest = cast(JsonObject, (await _call(server, _ROUNDS, {"limit": 2}))["details"])
    views = cast(JsonObject, (await _call(server, _VIEWS, {}))["details"])

    finished = cast(list[JsonObject], views["market_views"])[0]["research_round_public_id"]
    assert [(item["research_round_public_id"], item["status"]) for item in rounds] == [
        (waiting, "waiting"),
        (unanswered, "expired"),
        (finished, "finished"),
        (replaced, "replaced"),
    ]
    assert rounds[0] == {
        "research_round_public_id": waiting,
        "trigger": "manual",
        "status": "waiting",
        "created_at": now.isoformat(),
        "resolved_at": None,
    }
    assert rounds[1]["resolved_at"] == ended.isoformat()
    assert newest["rounds"] == rounds[:2]


@pytest.mark.asyncio
@pytest.mark.parametrize("name", [_VIEWS, _ROUNDS])
@pytest.mark.parametrize("limit", [0, 101, "10"])
async def test_history_limit_has_bounds(world: _World, name: str, limit: int | str) -> None:
    """The lists refuse a limit outside of 1 to 100.

    Given: A limit that is too small, too large or a text.
    When: The assistant sends it.
    Then: The call fails before anything is read.
    """
    with pytest.raises(ToolError, match="limit"):
        await _call(_server(world.repo, _claims(world.assistant)), name, {"limit": limit})
