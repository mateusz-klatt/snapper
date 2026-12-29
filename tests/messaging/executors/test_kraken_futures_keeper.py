"""Verify that the futures executor runs the loop of the futures target keeper."""

import asyncio
from collections.abc import AsyncIterator
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from uuid import uuid7

import pytest

from snapper.application.futures_keeper.loop import FuturesTargetKeeper
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_SWITCH
from snapper.application.futures_keeper.settings import FUTURES_KEEPER_TARGETS
from snapper.config.credentials import CredentialVersion
from snapper.core.execution_route_authority import ExecutionClientSelection
from snapper.core.futures_keeper_requests import KeeperCredential
from snapper.core.futures_keeper_requests import KeeperRequestEnvironment
from snapper.core.futures_target_keeper import ACCEPTED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import KeeperPosition
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.types import TradeSideEnum
from snapper.data.futures_target_keeper_store import load_records
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderStatusEnum
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import ExecutionUpdate
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.prepared_private_key import PreparedKeyProofReference
from snapper.infrastructure.network.egress_context import EgressIdentity
from snapper.infrastructure.network.egress_context import current_egress_identity
from snapper.infrastructure.network.egress_context import executor_egress_scope
from snapper.messaging.executors import kraken_futures as module
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.executors.kraken_futures import KrakenFuturesOrderExecutor
from tests.application.futures_keeper.fakes import CREDENTIAL
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import WALLET
from tests.application.futures_keeper.fakes import FakeClock
from tests.application.futures_keeper.fakes import FakeKraken
from tests.application.futures_keeper.fakes import FakeSettings
from tests.application.futures_keeper.fakes import FakeTables
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import default_live_binding

KEY, SECRET = "a key", "a secret"


class _Kraken(FakeKraken):
    """The connection of the loop, with everything that the executor does to it."""

    def __init__(self, clock: FakeClock) -> None:
        """Start without a request."""
        super().__init__(FakeTables(), clock)
        self.identities: set[EgressIdentity | None] = set()
        self.made_with: list[tuple[str, str, bool]] = []
        self.closings = 0

    def connect(self, key: str, secret: str, *, sandbox: bool) -> _Kraken:
        """Stand in for the class of the real connection."""
        self.made_with.append((key, secret, sandbox))
        return self

    async def read_position(self, instrument: str) -> KeeperPosition:
        """Remember who asked."""
        self.identities.add(current_egress_identity())
        return await super().read_position(instrument)

    def close(self) -> None:
        """Count the calls."""
        self.closings += 1


class _Desk:
    """A futures executor with a real database, whose other loops don't run."""

    def __init__(self, repository: SQLAlchemyRepository) -> None:
        """Prepare everything that ``start()`` prepares before it starts the loops."""
        self.clock = FakeClock(at("09:03"))
        self.kraken = _Kraken(self.clock)
        self.repository = repository
        self.settings = FakeSettings()
        self.settings.values = {FUTURES_KEEPER_SWITCH: "off", FUTURES_KEEPER_TARGETS: {ETH: TARGET}}
        self.executor = KrakenFuturesOrderExecutor(wallet_public_id=WALLET)
        self.executor.running = True
        self.executor.repository = repository
        self.executor._settings_service = self.settings
        self.executor._credentials = {"api_key": KEY, "api_secret": SECRET}

    @property
    def keeper(self) -> FuturesTargetKeeper:
        """Return the loop that the executor has made."""
        assert self.executor._futures_keeper is not None
        return self.executor._futures_keeper

    async def run_until(self, is_done: Callable[[], bool]) -> None:
        """Run the executor's loops inside its identity until something is true."""
        with executor_egress_scope(
            exchange="kraken_futures", operation="client_lifecycle", prefer_vpn=False
        ):
            tasks = self.executor._create_supervised_tasks(True)
        try:
            async with asyncio.timeout(20):
                while not is_done():
                    await asyncio.sleep(0.01)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)


@pytest.fixture
async def desk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[_Desk]:
    """Provide the executor. No test may end with an order at Kraken."""
    repository = SQLAlchemyRepository(f"sqlite+aiosqlite:///{(tmp_path / 'desk.db').as_posix()}")
    await repository.create_all()
    created = _Desk(repository)
    monkeypatch.setattr(module, "KrakenFuturesKeeperVenue", created.kraken.connect)
    monkeypatch.setattr(module, "_our_clock", created.clock)
    monkeypatch.setattr(
        ExchangeExecutorService, "_create_supervised_tasks", MagicMock(side_effect=lambda _: [])
    )
    try:
        yield created
        assert created.kraken.sent == []
    finally:
        await repository.engine.dispose()


async def test_executor_rehearses_what_the_strategy_wants(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Connect the loop to the executor's account, database, settings and route.

    Given: The switch on ``dry_run`` and a strategy that wants a position.
    When: The executor runs its loops until the loop has made a pass, and stops.
    Then: The rehearsed order is in the database, and Kraken got none. Every request ran
        inside the private identity of the executor, and the connection is closed.
    """
    desk.settings.values[FUTURES_KEEPER_SWITCH] = "dry_run"
    wish = KeeperWish(TradeSideEnum.BUY, at("09:02"), "the strategy wants a position")
    monkeypatch.setattr(module.KeeperTables, "read_wish", AsyncMock(return_value=wish))
    await desk.run_until(lambda: bool(desk.keeper.statuses))
    [records] = (await load_records(desk.repository, "dry_run")).values()
    assert [(record.event, record.order.scope.wallet_public_id) for record in records] == [
        (SENT, WALLET),
        (ACCEPTED, WALLET),
    ]
    assert desk.kraken.identities == {
        EgressIdentity("kraken_futures", "private", "executor", "client_lifecycle")
    }
    assert desk.kraken.made_with == [(KEY, SECRET, False)]
    assert desk.kraken.closings == 1


async def test_nothing_reaches_kraken_while_the_switch_is_off(desk: _Desk) -> None:
    """Ask the database only, as long as nobody has turned the loop on.

    Given: The switch off and nothing open.
    When: The executor runs its loops until the loop has made a pass.
    Then: Kraken got no request, and the heartbeat has nothing to say.
    """
    desk.executor._credentials = {"api_key": KEY, "api_secret": SECRET, "environment": "demo"}

    def has_passed() -> bool:
        """Move the clock, and report whether a pass has ended since."""
        desk.clock.move_to("09:04")
        return desk.keeper.passed_at == at("09:04")

    await desk.run_until(has_passed)
    assert desk.kraken.identities == set()
    assert desk.kraken.made_with == [(KEY, SECRET, True)]
    assert desk.executor._heartbeat_warning_reasons(0.0, 0.0, {}) == []


@pytest.mark.parametrize("environment", ["production", "demo"])
async def test_loop_knows_with_which_key_it_signs(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch, environment: KeeperRequestEnvironment
) -> None:
    """Tell the loop the exact revision of the key that the executor has loaded.

    Given: An executor that has loaded a revision of its key at the start, or doesn't know it.
    When: It creates its loops.
    Then: The loop gets exactly this revision and its environment, or nothing. It never gets
        the newest one of the database instead.
    """
    keeper = MagicMock()
    monkeypatch.setattr(module, "FuturesTargetKeeper", keeper)
    monkeypatch.setattr(desk.executor, "_keep_futures", AsyncMock())
    desk.executor._credentials = {
        "api_key": KEY,
        "api_secret": SECRET,
        "environment": environment,
    }
    loaded = CredentialVersion(CREDENTIAL, WALLET, "kraken_futures", "api_key_secret", at("08:00"))
    for version in (None, loaded):
        desk.executor._credential_version = version
        [task] = desk.executor._create_supervised_tasks(True)
        await task
    assert [call.kwargs for call in keeper.call_args_list] == [
        {"credential": None},
        {"credential": KeeperCredential(environment, CREDENTIAL, at("08:00"))},
    ]


@pytest.mark.parametrize("missing", ["wallet", "credentials", "database", "settings"])
def test_executor_without_an_account_has_no_loop(desk: _Desk, missing: str) -> None:
    """Start the loop only if the executor belongs to a wallet and can read its switch.

    Given: An executor without a wallet, a key, a database or settings.
    When: It creates its loops.
    Then: The futures loop isn't among them, and nobody has made a connection for it.
    """
    executor = desk.executor
    if missing == "wallet":
        executor.wallet_public_id = ""
    elif missing == "credentials":
        executor._credentials = None
    elif missing == "database":
        executor.repository = None
    else:
        executor._settings_service = None
    assert executor._create_supervised_tasks(True) == []
    assert executor._futures_keeper is None
    assert desk.kraken.made_with == []


async def test_the_same_loop_goes_on_after_an_error(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep what the loop remembers when it is started again.

    Given: A loop whose first pass ends with an unknown error.
    When: The executor starts it again.
    Then: The same object makes the next pass with the same connection.
    """
    passes: list[FuturesTargetKeeper] = []

    async def make_pass(keeper: FuturesTargetKeeper) -> bool:
        """Fail once."""
        passes.append(keeper)
        if len(passes) == 1:
            raise RuntimeError("a mistake in the loop")
        return False

    monkeypatch.setattr(FuturesTargetKeeper, "make_pass", make_pass)
    monkeypatch.setattr(desk.executor, "_sleep_with_jitter", AsyncMock())
    await desk.run_until(lambda: len(passes) == 2)
    assert passes == [desk.keeper, desk.keeper]
    assert desk.executor._task_restarts == {"futures_keeper": 1}
    assert len(desk.kraken.made_with) == desk.kraken.closings == 1


async def test_stopped_executor_ends_its_loop_without_a_cancelled_task(desk: _Desk) -> None:
    """End the loop also when the launcher can't cancel the executor's task any more.

    Given: An executor whose loop runs.
    When: Only ``stop()`` is called.
    Then: The task of the loop ends by itself, and the connection is closed.
    """
    [task] = desk.executor._create_supervised_tasks(True)
    await asyncio.sleep(0)
    await desk.executor.stop()
    async with asyncio.timeout(20):
        await task
    assert desk.kraken.closings == 1


async def test_executor_without_a_loop_stops_as_well(desk: _Desk) -> None:
    """Stop an executor that never made a futures loop.

    Given: An executor that hasn't created its loops.
    When: ``stop()`` is called.
    Then: It's no longer running, and nobody made a connection for a loop.
    """
    await desk.executor.stop()
    assert desk.executor.running is False
    assert desk.kraken.made_with == []


async def test_heartbeat_shows_what_keeps_the_loop_from_its_work(desk: _Desk) -> None:
    """Warn about every trouble of the last pass, and about a loop that stands still.

    Given: A loop whose last pass ended with a trouble in one contract.
    When: The heartbeat is built right away, after five minutes less a second, and after five.
    Then: It always names the trouble, and in the last case the age of the pass as well.
    """
    await desk.run_until(lambda: True)
    desk.keeper.problems = ("ETH-USD-PERP (live): records_unsaved",)
    desk.keeper.passed_at = at("09:03")

    def reasons(clock: str) -> list[str]:
        """Return what the heartbeat says about the loop at a time."""
        desk.clock.move_to(clock)
        found = desk.executor._heartbeat_warning_reasons(0.0, 0.0, {})
        return [reason for reason in found if reason.startswith("futures keeper")]

    trouble = "futures keeper: ETH-USD-PERP (live): records_unsaved"
    assert reasons("09:03") == reasons("09:07:59") == [trouble]
    assert reasons("09:08") == ["futures keeper: last pass 300s ago", trouble]
    desk.executor._futures_keeper = None
    assert reasons("09:08") == []


@pytest.mark.parametrize(
    ("ours", "is_running", "left"),
    [
        (("own",), True, []),
        (("own", "foreign", None), True, ["foreign", None]),
        (("own", "foreign"), False, ["own", "foreign"]),
    ],
    ids=["own", "mixed", "no-loop"],
)
def test_fill_of_the_loop_is_no_unknown_order(
    desk: _Desk,
    monkeypatch: pytest.MonkeyPatch,
    ours: tuple[str | None, ...],
    is_running: bool,
    left: list[str | None],
) -> None:
    """Alert the owners about foreign orders only.

    Given: Dropped fills of an order of the loop, of a foreign one, and of one without an ID.
    When: The executor decides whom to tell.
    Then: The fills of the loop's own order are left out. Without a loop nothing is left out.
    """
    page = MagicMock()
    monkeypatch.setattr(ExchangeExecutorService, "_schedule_unmatched_fill_page", page)
    keeper = MagicMock(spec=FuturesTargetKeeper)
    keeper.knows.side_effect = lambda name: name == "own"
    desk.executor._futures_keeper = keeper if is_running else None
    reports = [
        ExecutionUpdate(
            order_id="an order",
            exec_type="trade",
            symbol=ETH,
            side=OrderSideEnum.BUY,
            order_type=ExchangeOrderTypeEnum.MARKET,
            order_status=ExchangeOrderStatusEnum.OPEN,
            timestamp=at("09:03"),
            last_qty=0.015,
            cl_ord_id=name,
        )
        for name in ours
    ]
    desk.executor._schedule_unmatched_fill_page("an order", reports)
    [call] = page.call_args_list
    assert [report.cl_ord_id for report in call.args[1]] == left


def test_clock_is_the_real_one_with_a_zone() -> None:
    """Use the current time outside of tests.

    Given: Two looks at the computer's clock.
    When: The module's clock is read between them.
    Then: Its time lies between them, in UTC.
    """
    before = datetime.now(UTC)
    assert before <= module._our_clock() <= datetime.now(UTC)


async def test_resolve_credentials_captures_and_hands_over_keeper_binding(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Capture the loaded key's verified binding at startup and hand it to the keeper.

    Given: An executor whose ``_resolve_credentials`` resolves a loaded key with (1) a
        verified binding, (2) a failing proof lookup, and (3) no loaded credential revision.
    When: ``_resolve_credentials`` and ``_create_supervised_tasks`` run in each case.
    Then: The verified binding is handed over via ``binding=``, a lookup failure degrades
        cleanly to ``binding=None`` without failing startup, and missing credentials skip
        binding lookup cleanly.
    """
    binding = default_live_binding()
    loaded = CredentialVersion(
        CREDENTIAL, WALLET, "kraken_futures", "api_key_secret", binding.credential_timestamp
    )

    async def fake_base_resolve(self: KrakenFuturesOrderExecutor, _exchange: object) -> None:
        """Populate loaded credentials without hitting wallet_credentials."""
        self._credentials = {"api_key": KEY, "api_secret": SECRET, "environment": "production"}
        self._credential_version = loaded

    monkeypatch.setattr(ExchangeExecutorService, "_resolve_credentials", fake_base_resolve)
    monkeypatch.setattr(module, "resolve_credential_binding", AsyncMock(return_value=binding))
    await desk.executor._resolve_credentials("kraken_futures")
    assert desk.executor._keeper_binding == binding
    keeper = MagicMock()
    monkeypatch.setattr(module, "FuturesTargetKeeper", keeper)
    monkeypatch.setattr(desk.executor, "_keep_futures", AsyncMock())
    [task] = desk.executor._create_supervised_tasks(True)
    await task
    assert keeper.call_args.kwargs["credential"] == binding

    monkeypatch.setattr(
        module, "resolve_credential_binding", AsyncMock(side_effect=RuntimeError("proof down"))
    )
    await desk.executor._resolve_credentials("kraken_futures")
    assert desk.executor._keeper_binding is None

    async def stall_binding(*_args: object, **_kwargs: object) -> object:
        """Stall indefinitely to verify the startup lookup timeout."""
        await asyncio.Event().wait()
        return binding

    monkeypatch.setattr(module, "DATABASE_PATIENCE", 0.05)
    monkeypatch.setattr(module, "resolve_credential_binding", stall_binding)
    async with asyncio.timeout(5) as patience:
        await desk.executor._resolve_credentials("kraken_futures")
    assert not patience.expired()
    assert desk.executor._keeper_binding is None

    async def fake_empty_resolve(self: KrakenFuturesOrderExecutor, _exchange: object) -> None:
        """Simulate startup with no loaded credential version."""
        self._credentials = None
        self._credential_version = None

    monkeypatch.setattr(ExchangeExecutorService, "_resolve_credentials", fake_empty_resolve)
    await desk.executor._resolve_credentials("kraken_futures")
    assert desk.executor._keeper_binding is None


async def test_prepared_private_owner_proof_handover_and_fallback_edges(
    desk: _Desk, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Hand over a startup-prepared key proof to the keeper and fail closed on incomplete proofs.

    Given: A Kraken Futures executor whose exchange client exposes a complete, incomplete, or
        absent ``prepared_private_owner_proof()``, plus an invalid credential environment.
    When: ``_create_supervised_tasks``, ``_prepared_keeper_binding``, ``_binding_from_proof_reference``,
        and ``KrakenFuturesExchangeClient.prepared_private_owner_proof`` run.
    Then: A complete proof hands over a verified binding, incomplete or missing proofs return None,
        invalid environments raise ``ValueError``, and clearing the prepared owner clears the proof.
    """
    binding = default_live_binding()
    loaded = CredentialVersion(
        CREDENTIAL, WALLET, "kraken_futures", "api_key_secret", binding.credential_timestamp
    )
    desk.executor._credential_version = loaded
    desk.executor._credentials = {"api_key": KEY, "api_secret": SECRET, "environment": "production"}
    selection = ExecutionClientSelection(
        exchange="kraken_futures",
        environment="production",
        mode="live",
        wallet_public_id=WALLET,
        credential_public_id=CREDENTIAL,
        credential_timestamp=binding.credential_timestamp,
        public_api_origin="https://futures.kraken.com",
    )
    proof_ref = PreparedKeyProofReference(
        public_id=binding.identity_proof_public_id,
        content_digest=binding.identity_proof_digest,
        read_attempt_public_id=str(uuid7()),
        account_uid=binding.native_account_id,
        client_selection=selection,
        key_owner_root_public_id=binding.identity_proof_public_id,
        key_owner_root_content_digest=binding.identity_proof_digest,
        observed_at=binding.credential_timestamp,
        recorded_at=binding.credential_timestamp,
    )
    fake_client = MagicMock(spec=module.KrakenFuturesExchangeClient)
    fake_client.prepared_private_owner_proof.return_value = proof_ref
    desk.executor.exchange_client = fake_client
    keeper_prepared = MagicMock()
    monkeypatch.setattr(module, "FuturesTargetKeeper", keeper_prepared)
    monkeypatch.setattr(desk.executor, "_keep_futures", AsyncMock())
    [task] = desk.executor._create_supervised_tasks(True)
    await task
    assert keeper_prepared.call_args.kwargs["credential"] == binding

    with pytest.raises(ValueError, match="production or demo"):
        module._credential_environment({"environment": "staging"})
    incomplete_selection = ExecutionClientSelection.model_construct(
        exchange="kraken_futures",
        environment="production",
        mode="live",
        wallet_public_id=WALLET,
        credential_public_id=None,
        credential_timestamp=None,
        public_api_origin="https://futures.kraken.com",
    )
    incomplete_ref = PreparedKeyProofReference.model_construct(
        public_id=binding.identity_proof_public_id,
        content_digest=binding.identity_proof_digest,
        read_attempt_public_id=str(uuid7()),
        account_uid=binding.native_account_id,
        client_selection=incomplete_selection,
        key_owner_root_public_id=binding.identity_proof_public_id,
        key_owner_root_content_digest=binding.identity_proof_digest,
        observed_at=binding.credential_timestamp,
        recorded_at=binding.credential_timestamp,
    )
    assert module._binding_from_proof_reference(incomplete_ref) is None
    fake_client.prepared_private_owner_proof.return_value = incomplete_ref
    assert desk.executor._prepared_keeper_binding(WALLET, binding.credential) is None
    fake_client.prepared_private_owner_proof.return_value = None
    assert desk.executor._prepared_keeper_binding(WALLET, binding.credential) is None

    real_client = module.KrakenFuturesExchangeClient(
        api_key=KEY, api_secret=SECRET, repository=desk.repository, sandbox=True
    )
    assert real_client.prepared_private_owner_proof() is None
    real_client._prepared_private_owner_proof = proof_ref
    assert real_client.prepared_private_owner_proof() == proof_ref
    real_client._clear_prepared_private_owner()
    assert real_client.prepared_private_owner_proof() is None
