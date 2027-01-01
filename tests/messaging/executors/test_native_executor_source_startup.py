"""Exercise real executor startup through native signed source preparation and client cleanup."""

import asyncio
import re
from collections.abc import Callable
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from urllib.parse import urlsplit

import pytest
from requests.exceptions import ConnectionError as BrokenConnection
from requests.exceptions import ReadTimeout
from sqlalchemy import select
from sqlalchemy.pool import QueuePool

from snapper.core.types import OrderExchange
from snapper.data.database_outage import DatabaseUnavailableError
from snapper.data.models import FuturesInventoryReadAttempt
from snapper.data.models import FuturesInventoryReadOutcome
from snapper.data.models import NativeAccountIdentityProof
from snapper.data.models import NativeAccountReadOutcome
from snapper.infrastructure.exchanges.errors import VenueUnavailableError
from snapper.infrastructure.exchanges.prepared_private_key import PreparedKeyToken
from snapper.infrastructure.exchanges.prepared_private_key import PreparedKeyTokenError
from snapper.messaging.executors import patient_start
from snapper.messaging.schemas.data import HeartbeatData
from tests.helpers.local_futures_executor import LocalFuturesExecutor
from tests.helpers.local_futures_executor import no_public_markets
from tests.helpers.native_account_authority import NativeAuthorityScenario
from tests.helpers.native_account_authority import VenueAnswer
from tests.helpers.native_account_authority import database_lost_after_the_key_check
from tests.helpers.native_account_authority import native_authority_scenario

_KEY_CHECK = "/api/auth/v1/api-keys/v3/check"
_ACCOUNTS = "/derivatives/api/v3/accounts"


class _ReachedRecoveryError(RuntimeError):
    """Stop at the actual recovery boundary before any order or private-stream task starts."""


class _SourceStartupExecutor(LocalFuturesExecutor):
    """Retain actual executor startup while supplying an isolated database and transport."""

    def __init__(self, scenario: NativeAuthorityScenario) -> None:
        """Select the same actual client and public credential version as the local HTTP fixture."""
        super().__init__(scenario)
        self.recovery_reached = False
        self.observed_token: PreparedKeyToken | None = None

    async def _recover_pending_orders(self, exchange_name: OrderExchange) -> None:
        """Observe committed preparation at the actual startup boundary, then prevent task creation."""
        self.recovery_reached = True
        client = self._require_exchange_client()
        assert exchange_name == "kraken_futures"
        assert self.running
        assert self._client_context_active
        assert client._market_client is not None
        assert client._private_ws_client is None
        assert client._private_frame_sink_factory is not None
        self.observed_token = client._prepared_private_source_token
        assert self.observed_token is not None
        proof = self.observed_token.require_proof_reference()
        async with self.scenario.repository.session() as session:
            identities = (
                await session.scalars(
                    select(NativeAccountIdentityProof).order_by(
                        NativeAccountIdentityProof.sequence_id
                    )
                )
            ).all()
            outcomes = (
                await session.scalars(
                    select(NativeAccountReadOutcome).order_by(NativeAccountReadOutcome.sequence_id)
                )
            ).all()
            inventory_attempts = (
                await session.scalars(
                    select(FuturesInventoryReadAttempt).order_by(
                        FuturesInventoryReadAttempt.purpose
                    )
                )
            ).all()
            inventory_outcomes = (await session.scalars(select(FuturesInventoryReadOutcome))).all()
        tries = sum(
            (request.url or "").endswith(_ACCOUNTS) for request in self.scenario.adapter.calls
        )
        assert len(identities) == len(outcomes) == tries
        assert identities[-1].public_id == proof.public_id
        assert [outcome.result_kind for outcome in outcomes] == ["failed"] * (tries - 1) + [
            "captured"
        ]
        assert [(row.purpose, row.key_proof_public_id) for row in inventory_attempts] == [
            ("kraken_futures.open_orders", proof.public_id),
            ("kraken_futures.open_positions", proof.public_id),
        ]
        assert {
            (row.purpose, row.attempt_public_id, row.result_kind) for row in inventory_outcomes
        } == {(row.purpose, row.public_id, "captured") for row in inventory_attempts}
        raise _ReachedRecoveryError("Actual recovery boundary reached")


class _StoppedEarlyExecutor(LocalFuturesExecutor):
    """Get the stop while the start reads its settings, so before there are any sockets."""

    def __init__(self, scenario: NativeAuthorityScenario) -> None:
        """Keep the sockets that the start opens after the stop."""
        super().__init__(scenario)
        self.opened = MagicMock()

    async def _initialize_settings(self) -> None:
        """Read the settings, and be stopped meanwhile."""
        await super()._initialize_settings()
        await self.stop()

    def _setup_zmq_sockets(self, exchange_name: OrderExchange) -> None:
        """Open the sockets as usual."""
        super()._setup_zmq_sockets(exchange_name)
        self.context = self.opened


def _at_accounts(
    *answers: Exception | VenueAnswer | None,
) -> Callable[[str], Exception | VenueAnswer | None]:
    """Answer the accounts reads like this one after the other. The last answer repeats."""
    left = list(answers)

    def trouble(url: str) -> Exception | VenueAnswer | None:
        """Take the next answer, and leave every other request alone."""
        if not url.endswith(_ACCOUNTS):
            return None
        return left.pop(0) if len(left) > 1 else left[0]

    return trouble


def _without_waiting(
    executor: LocalFuturesExecutor,
    monkeypatch: pytest.MonkeyPatch,
    look: Callable[[], None] = lambda: None,
) -> list[float]:
    """Record the pauses between the tries, and look around instead of waiting."""
    pauses: list[float] = []
    actual_wait = executor._patient_start.wait

    async def wait(seconds: float) -> bool:
        """Shorten every wait but the one for the first report."""
        if seconds == patient_start.START_GRACE_S:
            return await actual_wait(seconds)
        pauses.append(seconds)
        look()
        return await actual_wait(0)

    monkeypatch.setattr(executor._patient_start, "wait", wait)
    return pauses


@pytest.mark.asyncio
async def test_actual_start_commits_owner_before_recovery_and_closes_on_unwind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Given a real selected client, when startup reaches recovery, then ownership already committed.

    Given:
        Actual native HTTP producers and an isolated SQL repository behind the real executor lifecycle.
    When:
        Startup connects the client and reaches recovery before creating any loop tasks.
    Then:
        Safe account/key evidence and the installed frame sink exist, and unwind closes the token.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        monkeypatch.setattr(scenario.client._ccxt_client, "load_markets", no_public_markets)
        executor = _SourceStartupExecutor(scenario)
        try:
            with pytest.raises(_ReachedRecoveryError, match="Actual recovery boundary reached"):
                await executor.start()
            assert executor.recovery_reached
            assert [urlsplit(request.url or "").path for request in scenario.adapter.calls] == [
                "/api/auth/v1/api-keys/v3/check",
                "/derivatives/api/v3/accounts",
                "/derivatives/api/v3/openorders",
                "/derivatives/api/v3/openpositions",
            ]
            assert scenario.adapter.proofs_at_accounts_send == [1]
            assert scenario.client._private_ws_client is None
            assert scenario.client._prepared_private_source_token is None
            assert not executor._client_context_active
            assert executor.observed_token is not None
            with pytest.raises(PreparedKeyTokenError, match="prepared_key_token_closed"):
                executor.observed_token.require_proof_reference()
        finally:
            await executor.stop()


@pytest.mark.asyncio
async def test_actual_start_failed_accounts_never_reaches_recovery_or_private_tasks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Given a refused actual accounts read, when startup prepares ownership, then recovery never starts.

    Given:
        A successful signed key proof followed by a real local HTTP refusal of the accounts read.
    When:
        The actual connected executor attempts to install its native private source owner.
    Then:
        The start ends at once, because waiting doesn't help. The read failure is retained,
        running remains false, and private sockets are never created.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        scenario.adapter.trouble = _at_accounts(VenueAnswer(401))
        monkeypatch.setattr(scenario.client._ccxt_client, "load_markets", no_public_markets)
        executor = _SourceStartupExecutor(scenario)
        pauses = _without_waiting(executor, monkeypatch)
        try:
            with pytest.raises(ValueError, match="private_owner_preparation_unsuccessful") as ended:
                await executor.start()
            assert not isinstance(ended.value, VenueUnavailableError)
            assert pauses == []
            assert not executor.recovery_reached
            assert not executor.running
            assert not executor._client_context_active
            assert scenario.client._private_ws_client is None
            assert scenario.client._prepared_private_source_token is None
            assert len(scenario.adapter.calls) == 2
            assert [urlsplit(request.url or "").path for request in scenario.adapter.calls] == [
                "/api/auth/v1/api-keys/v3/check",
                "/derivatives/api/v3/accounts",
            ]
            async with scenario.repository.session() as session:
                identities = (await session.scalars(select(NativeAccountIdentityProof))).all()
                outcomes = (await session.scalars(select(NativeAccountReadOutcome))).all()
            assert len(identities) == len(outcomes) == 1
            assert outcomes[0].result_kind == "failed"
        finally:
            await executor.stop()


async def test_actual_start_waits_for_a_venue_that_is_away(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Go on with the start as soon as the venue answers again.

    Given: An accounts read that loses its connection, then meets a venue that asks for 40
        seconds, and then one that is busy.
    When: The venue answers the fourth try.
    Then: The start reaches recovery. During every pause nothing is open that could do harm:
        the executor isn't ready, and there is no key token, no private stream and no
        database connection.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        scenario.adapter.trouble = _at_accounts(
            BrokenConnection(),
            VenueAnswer(503, headers={"Retry-After": "40"}),
            VenueAnswer(200, b'{"result":"error","error":"apiLimitExceeded"}'),
            None,
        )
        monkeypatch.setattr(scenario.client._ccxt_client, "load_markets", no_public_markets)
        executor = _SourceStartupExecutor(scenario)
        pool = scenario.repository.engine.pool
        assert isinstance(pool, QueuePool)
        open_connections: list[int] = []

        def look() -> None:
            """Check what the start keeps open while it waits."""
            open_connections.append(pool.checkedout())
            assert not executor.running and not executor.recovery_reached
            assert scenario.client._prepared_private_source_token is None
            assert scenario.client._private_frame_sink_factory is None
            assert scenario.client._private_ws_client is None

        pauses = _without_waiting(executor, monkeypatch, look)
        try:
            with pytest.raises(_ReachedRecoveryError):
                await executor.start()
        finally:
            await executor.stop()
        assert executor.recovery_reached
        assert pauses == [5.0, 40.0, 20.0]
        assert open_connections == [0, 0, 0]
        assert [urlsplit(request.url or "").path for request in scenario.adapter.calls][:8] == [
            _KEY_CHECK,
            _ACCOUNTS,
        ] * 4


async def test_a_lost_database_ends_the_actual_start_under_its_own_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Let the launcher see that the database is the problem, and not the executor.

    Given: A start that publishes its credential, or that prepares its account.
    When: The database refuses the connection.
    Then: Both steps end with the named outage, which costs no restart.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        executor = LocalFuturesExecutor(scenario)
        await executor._initialize_execution_client("kraken_futures")
        refuse = MagicMock(side_effect=ConnectionRefusedError("down"))
        monkeypatch.setattr(scenario.repository, "session", refuse)
        with pytest.raises(DatabaseUnavailableError):
            await executor._publish_loaded_credential()
        with pytest.raises(DatabaseUnavailableError):
            await executor._prepare_connected_execution_source("kraken_futures")
        assert scenario.adapter.calls == []


@pytest.mark.parametrize("for_good", [False, True], ids=["one-connection", "for-good"])
async def test_a_database_lost_after_the_key_check_ends_the_actual_start_too(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, for_good: bool
) -> None:
    """Keep the name of the outage, even if the database is back a moment later.

    Given: A venue that has just confirmed the key.
    When: The database refuses the next connection, or every one from then on.
    Then: The start ends with the named outage, which costs no restart. The account isn't
        read, and a database that is back keeps the failed attempt.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        monkeypatch.setattr(scenario.client._ccxt_client, "load_markets", no_public_markets)
        executor = _SourceStartupExecutor(scenario)
        try:
            with (
                database_lost_after_the_key_check(scenario, monkeypatch, for_good=for_good),
                pytest.raises(DatabaseUnavailableError),
            ):
                await executor.start()
        finally:
            await executor.stop()
        assert not executor.recovery_reached
        assert [urlsplit(request.url or "").path for request in scenario.adapter.calls] == [
            _KEY_CHECK
        ]
        async with scenario.repository.session() as session:
            kinds = (await session.scalars(select(NativeAccountReadOutcome.result_kind))).all()
        assert kinds == ([] if for_good else ["failed"])


@pytest.mark.parametrize("ending", ["stop", "cancel"])
async def test_a_waiting_actual_start_ends_at_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ending: str
) -> None:
    """Don't keep a restart of the server waiting for the venue.

    Given: A start in its first pause, five seconds long.
    When: The executor is stopped, or its task is cancelled as the launcher does it.
    Then: The start ends within a second, and its client is closed.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        scenario.adapter.trouble = _at_accounts(ReadTimeout())
        monkeypatch.setattr(scenario.client._ccxt_client, "load_markets", no_public_markets)
        executor = _SourceStartupExecutor(scenario)
        is_waiting = asyncio.Event()
        actual_wait = executor._patient_start.wait

        async def wait(seconds: float) -> bool:
            """Tell when the pause begins, and wait as long as the start wants."""
            if seconds != patient_start.START_GRACE_S:
                is_waiting.set()
            return await actual_wait(seconds)

        monkeypatch.setattr(executor._patient_start, "wait", wait)
        start = asyncio.create_task(executor.start())
        await asyncio.wait_for(is_waiting.wait(), 20)
        assert executor._client_context_active
        async with asyncio.timeout(1):
            if ending == "stop":
                await executor.stop()
                await start
            else:
                start.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await start
        assert not executor.running and not executor.recovery_reached
        assert not executor._client_context_active
        assert scenario.client._private_ws_client is None
        await executor.stop()


async def test_a_stop_before_the_sockets_exist_leaves_none_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close what the start opens after its stop, because nobody else will.

    Given: An executor that is stopped while its start still reads the settings.
    When: The start goes on, opens its sockets and comes to its venue.
    Then: It asks the venue nothing, ends without an error and closes the sockets.
    """
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        monkeypatch.setattr(scenario.client._ccxt_client, "load_markets", no_public_markets)
        executor = _StoppedEarlyExecutor(scenario)
        await executor.start()
        executor.opened.destroy.assert_called_once_with(linger=0)
        assert executor.context is None
        assert not executor.running and not executor._client_context_active
        assert scenario.adapter.calls == []


async def test_an_overdue_actual_start_reports_until_it_goes_on(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Tell everybody that the executor isn't there yet.

    Given: A start that counts as overdue after 10 milliseconds, and a venue that is away.
    When: The venue answers after the second report.
    Then: Every report is an error that asks for a halt and names the reason, and the
        executor says the same when the launcher asks it. Both end with the start.
    """
    monkeypatch.setattr(patient_start, "START_GRACE_S", 0.01)
    monkeypatch.setattr(patient_start, "_PAUSES_S", (0.01,))
    async with native_authority_scenario(tmp_path, monkeypatch) as scenario:
        monkeypatch.setattr(scenario.client._ccxt_client, "load_markets", no_public_markets)
        executor = _SourceStartupExecutor(scenario)
        monkeypatch.setattr(executor.settings, "zmq_heartbeat_interval_ms", 1)
        reports: list[HeartbeatData] = []
        health: list[str] = []

        async def send(_topic: str, message: HeartbeatData) -> None:
            """Keep the report, and ask the executor at the same moment."""
            reports.append(message)
            health.append(executor.get_health())

        def away_until_reported(url: str) -> Exception | None:
            """Answer the accounts read only after two reports with a reason."""
            told = sum("timeout" in str(report.meta["degraded_reason"]) for report in reports)
            return ReadTimeout() if url.endswith(_ACCOUNTS) and told < 2 else None

        scenario.adapter.trouble = away_until_reported
        executor.msg_publisher = MagicMock(send=AsyncMock(side_effect=send))
        assert executor.get_health() == "healthy"
        try:
            with pytest.raises(_ReachedRecoveryError):
                await asyncio.wait_for(executor.start(), 30)
            count = len(reports)
            assert executor.get_health() == "healthy"
        finally:
            await executor.stop()
        assert count == len(reports) >= 2
        assert set(health) == {"error"}
        assert {report.status for report in reports} == {"error"}
        assert [report.sequence for report in reports] == list(range(1, count + 1))
        meta = reports[-1].meta
        reason = r"start not finished after \d+s, venue away or busy \(timeout\)"
        assert re.fullmatch(reason, str(meta["degraded_reason"]))
        assert meta["status_reasons"] == [meta["degraded_reason"]]
        expected = {
            "running": False,
            "degraded_code": "start_unfinished",
            "venue_rest_reachable": False,
            "venue_health_halt_recommended": True,
            "venue_health_recovered": False,
        }
        assert {key: meta[key] for key in expected} == expected
