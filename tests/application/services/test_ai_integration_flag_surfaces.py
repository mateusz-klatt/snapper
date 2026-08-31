"""Real-database battery for the ``ai_integration_enabled`` gate.

Drives ALL THREE gate surfaces — the ``/api/mcp``
:class:`~snapper.mcp.server.FeatureFlagMiddleware`, the
``/api/ai-delegates/*`` dependency
:func:`~snapper.server.ai_delegate_routes.require_ai_integration_enabled`,
and the real ``GET /api/settings/features`` router — against a real
SQLite database holding a real ``settings`` row, through real HTTP.
Nothing here calls the predicate directly: every verdict is the status
code (or payload) a client would actually receive.

Three properties are pinned:

    1. **Canonical enable, end to end.** Writing the flag through the
       real Settings API route stores a specific raw string, and that
       exact string is what opens all three gates. If the write path's
       serialization or the predicate's constant ever drift apart, the
       enable stops working and this test fails — the constant can never
       silently diverge from what operators actually store.
    2. **Everything else is CLOSED.** A table of near-misses that the
       permissive ``_parse_value`` path used to accept — ``' true '``
       (``json.loads`` tolerates whitespace) and ``'TRUE'`` (the
       lower-casing fallback) both became the boolean ``True`` and
       opened the gate on all three surfaces — plus ``'True'``, ``'1'``,
       ``'yes'``, ``''``, ``'false'``, junk, an absent row, and an
       encrypted row.
    3. **A broken database is CLOSED, with 503 and a bounded wait.** A
       settings read that raises or hangs must never surface as a 500 or
       as an open gate; this is the live P0 shape (PostgreSQL restart
       under traffic).
"""

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC
from datetime import datetime
from pathlib import Path
from typing import Annotated
from typing import Any
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
from fastapi import Depends
from fastapi import FastAPI
from fastapi.testclient import TestClient

from snapper.api.schemas.settings import SettingUpdate
from snapper.api.schemas.settings import SettingUpdateBody
from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_ENABLED_RAW
from snapper.application.services.ai_integration_flag import AI_INTEGRATION_FLAG_KEY
from snapper.application.services.ai_integration_flag import AiIntegrationDisabledError
from snapper.application.services.settings import SettingsService
from snapper.auth.domain.roles import UserRole
from snapper.auth.schemas.principal import AuthPrincipal
from snapper.config.settings_routes import router as settings_router
from snapper.config.settings_routes import set_setting
from snapper.data.models import Setting
from snapper.data.repository import SQLAlchemyRepository
from snapper.mcp.server import build_mcp_app
from snapper.messaging.infrastructure.publisher import SequenceTracker
from snapper.server.ai_delegate_routes import ai_integration_disabled_handler
from snapper.server.ai_delegate_routes import require_ai_integration_enabled
from snapper.server.ai_delegate_routes import router as delegate_router

_TEST_XSUB = "inproc://ai-integration-flag-surfaces"

_CLOSED_RAW_VALUES = [
    " true ",
    "true ",
    " true",
    "TRUE",
    "True",
    '"true"',
    "1",
    "yes",
    "on",
    "",
    " ",
    "false",
    "False",
    "0",
    "null",
    "definitely-not-a-flag",
]
"""Raw stored strings that must leave every surface CLOSED."""


class _StubAppSettings:
    """Minimal stand-in for ``AppSettings`` in the settings routes."""

    def __init__(self, db_url: str) -> None:
        """Initialize with the temp database under test."""
        self.db_url = db_url
        self.zmq_broker_xsub = _TEST_XSUB


@pytest_asyncio.fixture
async def flag_db(tmp_path: Path) -> AsyncIterator[str]:
    """Create an empty real SQLite database with the settings schema."""
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'ai_integration_flag.db'}"
    repository = SQLAlchemyRepository(db_url)
    await repository.create_all()
    yield db_url
    await repository.engine.dispose()


@pytest_asyncio.fixture
async def settings_service(flag_db: str) -> AsyncIterator[SettingsService]:
    """Return a real :class:`SettingsService` bound to the temp database.

    ``_loaded`` is set directly instead of awaiting ``initialize()``:
    the gate path never touches the cache, and skipping initialization
    avoids opening a ZMQ publisher the test has no broker for. The
    singleton is reset around the fixture so the process-wide instance
    cannot leak between tests.
    """
    SettingsService.clear_instance()
    service = SettingsService(flag_db, _TEST_XSUB)
    service._loaded = True
    yield service
    SettingsService.clear_instance()


async def _seed_raw_flag(db_url: str, raw: str, *, is_encrypted: bool = False) -> None:
    """Insert an active ``ai_integration_enabled`` row holding ``raw``."""
    repository = SQLAlchemyRepository(db_url)
    async with repository.session() as session:
        session.add(
            Setting(
                key=AI_INTEGRATION_FLAG_KEY,
                value=raw,
                category="system",
                description="gate under test",
                is_encrypted=is_encrypted,
                updated_by="tester",
                timestamp=datetime.now(UTC),
                session_id="test-session",
                sequence_id=1,
            )
        )
        await session.commit()


def _mcp_client(service: SettingsService | None) -> TestClient:
    """Build the real MCP sub-app with its real middleware stack."""
    app = build_mcp_app(
        settings_service_getter=lambda: service,
        repository_getter=lambda: MagicMock(),
    )
    return TestClient(app)


def _delegate_client(service: SettingsService | None) -> TestClient:
    """Mount the real delegate gate dependency + real 503 handler.

    The probe route carries exactly the dependency the delegate routes
    declare (``_flag: Depends(require_ai_integration_enabled)``) and the
    app registers exactly the handler ``create_app`` registers, so the
    status code and body are the real ones. A probe route is used rather
    than a delegate route because the delegate routes resolve their
    permission dependency first, which would answer 401 before the gate
    ran and hide the verdict under test.
    """
    app = FastAPI()
    app.add_exception_handler(AiIntegrationDisabledError, ai_integration_disabled_handler)
    app.state.settings_service = service

    @app.get("/probe")
    async def _probe(
        _flag: Annotated[None, Depends(require_ai_integration_enabled)] = None,
    ) -> dict[str, bool]:
        """Return a body only reachable when the gate admits."""
        return {"admitted": True}

    return TestClient(app)


def _features_client(service: SettingsService | None) -> TestClient:
    """Mount the REAL settings router for ``GET /api/settings/features``."""
    app = FastAPI()
    app.add_exception_handler(AiIntegrationDisabledError, ai_integration_disabled_handler)
    app.include_router(settings_router, prefix="/api")
    app.state.settings_service = service
    app.state.rest_tracker = SequenceTracker()
    return TestClient(app)


def _mcp_gate_open(service: SettingsService | None) -> bool:
    """True when the MCP middleware admits the request downstream.

    An admitted request falls through to ``BearerAuthMiddleware``, which
    answers 401 for the token-less probe. So 503 means the flag gate
    rejected, and 401 means it admitted — a clean, real discriminator
    that does not require minting a JWT.
    """
    with _mcp_client(service) as client:
        response = client.post("/mcp", json={})
    assert response.status_code in (401, 503), response.status_code
    return response.status_code != 503


def _delegate_gate_open(service: SettingsService | None) -> bool:
    """True when the delegate dependency admits the request."""
    with _delegate_client(service) as client:
        response = client.get("/probe")
    assert response.status_code in (200, 503), response.status_code
    return response.status_code == 200


def _features_gate_open(service: SettingsService | None) -> bool:
    """True when the public projection reports the surface enabled."""
    with _features_client(service) as client:
        response = client.get("/api/settings/features")
    assert response.status_code == 200, response.text
    enabled: bool = response.json()["payload"]["ai_integration_enabled"]
    return enabled


class TestCanonicalEnableEndToEnd:
    """The write path and the gate agree on one representation."""

    @pytest.mark.asyncio
    async def test_enable_through_the_settings_api_opens_all_three_surfaces(
        self,
        flag_db: str,
        settings_service: SettingsService,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Enable via the real route → OPEN on MCP, delegates, features.

        This is the pin that keeps
        :data:`AI_INTEGRATION_FLAG_ENABLED_RAW` honest. The value is
        written through ``set_setting`` — the real
        ``POST /api/settings/{key}/set`` handler, with the real
        ``SettingUpdate`` body and the real
        ``SettingsService.update_setting`` serialization — and never
        constructed by the test. If ``_serialize_value`` ever stored a
        different byte sequence for a canonical enable, all three
        assertions below would flip to closed.
        """
        monkeypatch.setattr(
            "snapper.config.settings_routes.get_settings",
            lambda: _StubAppSettings(flag_db),
        )
        http_request = MagicMock()
        http_request.app.state.rest_tracker = SequenceTracker()
        await set_setting(
            http_request=http_request,
            key=AI_INTEGRATION_FLAG_KEY,
            user=AuthPrincipal(
                username="admin_user",
                email="admin@example.com",
                role=UserRole.ADMIN,
                is_active=True,
            ),
            _csrf=None,
            body=SettingUpdate(
                public_id="pid-enable",
                timestamp=datetime.now(UTC),
                session_id="sid-enable",
                sequence_id=1,
                payload=SettingUpdateBody(value="true", category="system"),
            ),
        )
        stored = await settings_service.get_setting_raw_fresh(AI_INTEGRATION_FLAG_KEY)
        assert stored == AI_INTEGRATION_FLAG_ENABLED_RAW
        assert _mcp_gate_open(settings_service) is True
        assert _delegate_gate_open(settings_service) is True
        assert _features_gate_open(settings_service) is True

    @pytest.mark.asyncio
    async def test_seeded_canonical_row_opens_all_three_surfaces(
        self,
        flag_db: str,
        settings_service: SettingsService,
    ) -> None:
        """A directly-seeded canonical row also opens every surface.

        Complements the end-to-end write: proves the OPEN verdict comes
        from the stored bytes, not from anything the write path leaves
        behind in memory.
        """
        await _seed_raw_flag(flag_db, AI_INTEGRATION_FLAG_ENABLED_RAW)
        assert _mcp_gate_open(settings_service) is True
        assert _delegate_gate_open(settings_service) is True
        assert _features_gate_open(settings_service) is True


class TestNonCanonicalValuesFailClosed:
    """Every non-canonical stored representation is OFF everywhere."""

    @pytest.mark.parametrize("raw", _CLOSED_RAW_VALUES)
    @pytest.mark.asyncio
    async def test_mcp_middleware_stays_closed(
        self,
        flag_db: str,
        settings_service: SettingsService,
        raw: str,
    ) -> None:
        """``/api/mcp`` answers 503 for every non-canonical row."""
        await _seed_raw_flag(flag_db, raw)
        assert _mcp_gate_open(settings_service) is False

    @pytest.mark.parametrize("raw", _CLOSED_RAW_VALUES)
    @pytest.mark.asyncio
    async def test_delegate_dependency_stays_closed(
        self,
        flag_db: str,
        settings_service: SettingsService,
        raw: str,
    ) -> None:
        """``/api/ai-delegates/*`` answers 503 for every non-canonical row."""
        await _seed_raw_flag(flag_db, raw)
        assert _delegate_gate_open(settings_service) is False

    @pytest.mark.parametrize("raw", _CLOSED_RAW_VALUES)
    @pytest.mark.asyncio
    async def test_public_feature_projection_stays_closed(
        self,
        flag_db: str,
        settings_service: SettingsService,
        raw: str,
    ) -> None:
        """``GET /api/settings/features`` reports False for every one."""
        await _seed_raw_flag(flag_db, raw)
        assert _features_gate_open(settings_service) is False

    @pytest.mark.asyncio
    async def test_absent_row_closes_all_three_surfaces(
        self,
        settings_service: SettingsService,
    ) -> None:
        """A fresh install with no settings row is CLOSED everywhere."""
        assert _mcp_gate_open(settings_service) is False
        assert _delegate_gate_open(settings_service) is False
        assert _features_gate_open(settings_service) is False

    @pytest.mark.asyncio
    async def test_encrypted_row_closes_all_three_surfaces(
        self,
        flag_db: str,
        settings_service: SettingsService,
    ) -> None:
        """An ``is_encrypted`` row is CLOSED without being decrypted.

        An interlock flag has no legitimate reason to be encrypted. The
        raw read refuses to serve such a row at all, so a ciphertext
        that happened to decrypt to the canonical marker still cannot
        open the gate.
        """
        await _seed_raw_flag(flag_db, AI_INTEGRATION_FLAG_ENABLED_RAW, is_encrypted=True)
        assert _mcp_gate_open(settings_service) is False
        assert _delegate_gate_open(settings_service) is False
        assert _features_gate_open(settings_service) is False

    @pytest.mark.asyncio
    async def test_unwired_settings_service_closes_all_three_surfaces(self) -> None:
        """Lifespan not finished → CLOSED, not an exception."""
        assert _mcp_gate_open(None) is False
        assert _delegate_gate_open(None) is False
        assert _features_gate_open(None) is False

    @pytest.mark.asyncio
    async def test_disabling_after_an_enable_closes_on_the_next_request(
        self,
        flag_db: str,
        settings_service: SettingsService,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """An operator disable is honoured on the very next request.

        No restart, no broadcast, no cache coherency: the gates re-read
        the committed row every time.
        """
        await _seed_raw_flag(flag_db, AI_INTEGRATION_FLAG_ENABLED_RAW)
        assert _mcp_gate_open(settings_service) is True
        monkeypatch.setattr(
            "snapper.config.settings_routes.get_settings",
            lambda: _StubAppSettings(flag_db),
        )
        await settings_service.update_setting(
            key=AI_INTEGRATION_FLAG_KEY,
            value="false",
            category="system",
        )
        assert _mcp_gate_open(settings_service) is False
        assert _delegate_gate_open(settings_service) is False
        assert _features_gate_open(settings_service) is False


class TestDatabaseFailureFailsClosed:
    """A broken or hanging settings read is a 503, never a 500."""

    @staticmethod
    def _raising_service(exc: Exception) -> SettingsService:
        """Return a settings service whose raw read always raises."""
        service = MagicMock(spec=SettingsService)

        async def _boom(_key: str) -> str:
            raise exc

        service.get_setting_raw_fresh = _boom
        return service

    @staticmethod
    def _hanging_service() -> SettingsService:
        """Return a settings service whose raw read never completes."""
        service = MagicMock(spec=SettingsService)

        async def _hang(_key: str) -> str:
            await asyncio.sleep(30)
            return AI_INTEGRATION_FLAG_ENABLED_RAW

        service.get_setting_raw_fresh = _hang
        return service

    def test_mcp_middleware_returns_503_when_the_database_raises(self) -> None:
        """PostgreSQL down → ``/api/mcp`` 503 ``feature_disabled``."""
        with _mcp_client(self._raising_service(OSError("connection refused"))) as client:
            response = client.post("/mcp", json={})
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"

    def test_delegate_dependency_returns_503_when_the_database_raises(self) -> None:
        """PostgreSQL down → delegate surface 503, MCP-parity envelope."""
        with _delegate_client(self._raising_service(OSError("connection refused"))) as client:
            response = client.get("/probe")
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"

    def test_feature_projection_returns_503_when_the_database_raises(self) -> None:
        """PostgreSQL down → the projection 503s instead of claiming False.

        Reporting ``ai_integration_enabled: false`` on an unreadable
        database would let a client conclude the operator had turned the
        feature off. All three surfaces answer the same way instead.
        """
        with _features_client(self._raising_service(OSError("connection refused"))) as client:
            response = client.get("/api/settings/features")
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"

    def test_mcp_middleware_returns_503_when_the_read_hangs(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A wedged read is bounded by the timeout, then fails closed."""
        monkeypatch.setattr(
            "snapper.application.services.ai_integration_flag."
            "AI_INTEGRATION_FLAG_READ_TIMEOUT_S",
            0.05,
        )
        with _mcp_client(self._hanging_service()) as client:
            response = client.post("/mcp", json={})
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"

    def test_delegate_dependency_returns_503_when_the_read_hangs(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A wedged read cannot pin the delegate surface open or busy."""
        monkeypatch.setattr(
            "snapper.application.services.ai_integration_flag."
            "AI_INTEGRATION_FLAG_READ_TIMEOUT_S",
            0.05,
        )
        with _delegate_client(self._hanging_service()) as client:
            response = client.get("/probe")
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"

    def test_feature_projection_returns_503_when_the_read_hangs(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """A wedged read bounds the public projection too."""
        monkeypatch.setattr(
            "snapper.application.services.ai_integration_flag."
            "AI_INTEGRATION_FLAG_READ_TIMEOUT_S",
            0.05,
        )
        with _features_client(self._hanging_service()) as client:
            response = client.get("/api/settings/features")
        assert response.status_code == 503
        assert response.json()["error_code"] == "feature_disabled"

    def test_all_three_surfaces_emit_the_identical_failure_envelope(self) -> None:
        """The three 503 bodies agree on ``error_code``.

        Clients branch on ``error_code``; a database outage must not
        look like three different failures depending on which surface
        the client happened to call.
        """
        exc: Exception = RuntimeError("pool exhausted")
        codes: list[Any] = []
        with _mcp_client(self._raising_service(exc)) as client:
            codes.append(client.post("/mcp", json={}).json()["error_code"])
        with _delegate_client(self._raising_service(exc)) as client:
            codes.append(client.get("/probe").json()["error_code"])
        with _features_client(self._raising_service(exc)) as client:
            codes.append(client.get("/api/settings/features").json()["error_code"])
        assert codes == ["feature_disabled", "feature_disabled", "feature_disabled"]


class TestGateReadsRawNotParsed:
    """The gate never consults the permissive parsed read."""

    @pytest.mark.asyncio
    async def test_parsed_read_would_open_where_the_raw_read_closes(
        self,
        flag_db: str,
        settings_service: SettingsService,
    ) -> None:
        """Counter-example pin for the reproduced regression.

        ``' true '`` parses to the boolean ``True`` through
        ``_parse_value`` — which is exactly why the previous
        ``value is True`` predicate opened the gate on it. The raw read
        returns the untouched string, so the gate closes. Asserting BOTH
        halves keeps the test meaningful: if ``_parse_value`` were ever
        tightened, the first assertion fails and this test stops silently
        guarding nothing.
        """
        await _seed_raw_flag(flag_db, " true ")
        assert await settings_service.get_setting_fresh(AI_INTEGRATION_FLAG_KEY) is True
        assert await settings_service.get_setting_raw_fresh(AI_INTEGRATION_FLAG_KEY) == " true "
        assert _mcp_gate_open(settings_service) is False
        assert _delegate_gate_open(settings_service) is False
        assert _features_gate_open(settings_service) is False

    @pytest.mark.asyncio
    async def test_uppercase_true_also_parses_open_but_reads_closed(
        self,
        flag_db: str,
        settings_service: SettingsService,
    ) -> None:
        """``'TRUE'`` is the second reproduced parse-path opening.

        It reaches ``True`` through ``_parse_value``'s lower-casing
        fallback rather than through ``json.loads``, so it is a distinct
        path from ``' true '`` and is pinned separately.
        """
        await _seed_raw_flag(flag_db, "TRUE")
        assert await settings_service.get_setting_fresh(AI_INTEGRATION_FLAG_KEY) is True
        assert await settings_service.get_setting_raw_fresh(AI_INTEGRATION_FLAG_KEY) == "TRUE"
        assert _mcp_gate_open(settings_service) is False
        assert _delegate_gate_open(settings_service) is False
        assert _features_gate_open(settings_service) is False


class TestDelegateRoutesDeclareTheGate:
    """Every delegate route actually carries the gate dependency."""

    def test_all_delegate_routes_depend_on_the_flag_gate(self) -> None:
        """No delegate route may serve without the gate.

        The probe-route harness above proves the dependency behaves; this
        proves the real routes still declare it, so a newly added route
        cannot quietly bypass the interlock.
        """
        for route in delegate_router.routes:
            dependencies = getattr(route, "dependant", None)
            assert dependencies is not None
            calls = [dep.call for dep in dependencies.dependencies]
            assert require_ai_integration_enabled in calls, getattr(route, "path", route)
