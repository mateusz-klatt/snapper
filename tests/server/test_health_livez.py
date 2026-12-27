"""Verify dependency-free HTTP liveness endpoint ``GET /api/livez``."""

from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import httpx

from snapper.server.app import create_app


async def test_livez_returns_200_without_database_or_launcher_health() -> None:
    """Serve ``GET /api/livez`` even when core health or database reads fail.

    Given: A FastAPI application whose ``process_factory.get_core_health`` raises
        an exception simulating a database outage.
    When: An unauthenticated client requests ``GET /api/livez``.
    Then: The endpoint returns HTTP 200 with ``payload.type == 'liveness'`` and
        ``payload.status == 'alive'`` without calling ``get_core_health``.
    """
    app = create_app()
    failing_factory = MagicMock()
    failing_factory.get_core_health = AsyncMock(side_effect=RuntimeError("database unavailable"))
    app.state.process_factory = failing_factory

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get("/api/livez")

    assert response.status_code == 200
    body = response.json()
    assert body["type"] == "liveness_response"
    assert body["payload"]["type"] == "liveness"
    assert body["payload"]["status"] == "alive"
    failing_factory.get_core_health.assert_not_called()
    spec = app.openapi()
    assert "/api/livez" not in spec["paths"]
    assert not any("Liveness" in name for name in spec.get("components", {}).get("schemas", {}))
