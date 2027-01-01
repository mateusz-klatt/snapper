"""Compose contract for the non-root Caddy dashboard service."""

import os
import shutil
import socket
import subprocess
import time
from http.client import HTTPConnection
from pathlib import Path
from typing import Final

import pytest
import yaml

_REPO_ROOT: Final[Path] = Path(__file__).resolve().parent.parent.parent
_COMPOSE_FILE: Final[Path] = _REPO_ROOT / "docker-compose.yml"


def _web_service() -> dict[str, object]:
    """Return the parsed ``snapper-web`` service mapping."""
    document = yaml.safe_load(_COMPOSE_FILE.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    services = document.get("services")
    assert isinstance(services, dict)
    service = services.get("snapper-web")
    assert isinstance(service, dict)
    return service


def test_caddy_uses_service_local_writable_xdg_directories() -> None:
    """Caddy state uses ephemeral writable paths without a shared image home.

    Given: The non-root dashboard service in the Compose contract,
    When: Its XDG environment is inspected,
    Then: Caddy state is directed to exact service-local writable paths.
    """
    service = _web_service()
    environment = service.get("environment")

    assert environment == {
        "XDG_CONFIG_HOME": "/tmp/caddy-config",
        "XDG_DATA_HOME": "/tmp/caddy-data",
    }


def test_caddy_does_not_override_the_non_root_image_user() -> None:
    """The web service inherits the runtime image's ``USER snapper`` contract.

    Given: The dashboard service built from the shared non-root image,
    When: Its Compose user configuration is inspected,
    Then: No service-level user override weakens the image contract.
    """
    assert "user" not in _web_service()


_CADDY_FILE: Final[Path] = _REPO_ROOT / "docker" / "web" / "Caddyfile"
_REDACTED_QUERY_KEYS: Final[tuple[str, ...]] = (
    "state",
    "code",
    "code_challenge",
    "code_verifier",
    "request",
    "client_secret",
    "token",
    "refresh_token",
    "access_token",
    "oauth_request",
)


def _log_filter_blocks() -> list[str]:
    """Return every ``format filter`` block of the real Caddyfile."""
    text = _CADDY_FILE.read_text(encoding="utf-8")
    blocks: list[str] = []
    start = text.find("format filter {")
    while start != -1:
        depth = 0
        for index in range(start, len(text)):
            depth += {"{": 1, "}": -1}.get(text[index], 0)
            if depth == 0 and text[index] == "}":
                blocks.append(text[start : index + 1])
                break
        start = text.find("format filter {", start + 1)
    return blocks


def test_caddy_redacts_sensitive_values_in_access_and_error_logs() -> None:
    """Keep OAuth credentials and Android preview keys out of both proxy logs.

    Given: The real Caddyfile, verified against caddy:2-alpine v2.11.9 with sentinels,
    When: Its log filter blocks are inspected,
    Then: The global default log and the :8000 access log both replace every
        credential-bearing query key, delete the consent capability and preview key
        headers, and drop the response Location with the consent capability fragment.
    """
    blocks = _log_filter_blocks()

    assert len(blocks) == 2
    for block in blocks:
        for key in _REDACTED_QUERY_KEYS:
            assert f"replace {key} REDACTED" in block
        assert "request>headers>X-Mcp-Oauth-Request delete" in block
        assert "request>headers>X-Snapper-Android-Preview-Key delete" in block
        assert "resp_headers>Location delete" in block


def test_caddy_skips_public_access_logs_for_agent_usage() -> None:
    """Keep telemetry URLs out of Caddy access logs.

    Given: The public Caddy site with access logging enabled,
    When: Its logging matcher is inspected,
    Then: The exact usage route and its subpaths skip access logging.
    """
    public = _CADDY_FILE.read_text(encoding="utf-8").split(":8300 {", 1)[0].split(":8000 {", 1)[1]
    matcher = next(line for line in public.splitlines() if "@agent_usage_private path" in line)

    assert matcher.split() == [
        "@agent_usage_private",
        "path",
        "/api/ai-reviews/agent-usage",
        "/api/ai-reviews/agent-usage/*",
    ]
    assert "log_skip @agent_usage_private" in public.split("\n\troute {", 1)[0]
    assert "\n\tlog {" in public


def test_caddy_spa_fallback_serves_the_consent_route() -> None:
    """The catch-all serves index.html, so ``/oauth/authorize`` reaches the SPA.

    Given: The :8000 site of the real Caddyfile,
    When: Its routes are inspected,
    Then: No handle claims ``/oauth`` and the catch-all falls back to ``/index.html``.
    """
    text = _CADDY_FILE.read_text(encoding="utf-8")

    assert "handle /oauth" not in text
    assert "try_files {path} /index.html" in text


def test_caddy_limits_immutable_caching_to_successful_asset_responses() -> None:
    """Keep the cache policy enforced on hosts without a Caddy binary.

    Given: The public site configuration.
    When: A browser requests an asset or the SPA entry.
    Then: Only successful assets get long lifetimes and old entry validators are ignored.
    """
    text = _CADDY_FILE.read_text(encoding="utf-8")
    assets, entry = text.split("handle /assets/* {", 1)[1].split("handle {", 1)
    assert 'header Cache-Control "no-store"' in assets
    assert 'header Cache-Control "public' not in assets
    assert 'Cache-Control "public, max-age=31536000, immutable"' in assets
    assert "match status 200 206 304" in assets
    assert entry.index("route {") < entry.index("try_files") < entry.index("request_header @entry")
    assert "@entry path / /index.html" in entry
    assert "request_header @entry -If-Modified-Since" in entry
    assert "request_header @entry -If-None-Match" in entry
    override = entry.index('header @entry Cache-Control "no-store"')
    assert entry.index("try_files") < entry.index('header Cache-Control "no-cache"') < override


def _read_site(
    port: int, path: str, headers: dict[str, str] | None = None
) -> tuple[int, str | None, bytes]:
    """Read a response from the disposable loopback site."""
    client = HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        client.request("GET", path, headers=headers or {})
        response = client.getresponse()
        return response.status, response.getheader("Cache-Control"), response.read()
    finally:
        client.close()


@pytest.mark.skipif(shutil.which("caddy") is None, reason="Requires the Caddy server binary")
def test_caddy_revalidates_older_build_and_never_caches_a_missing_chunk(tmp_path: Path) -> None:
    """Exercise the shipped routes with reversed build timestamps.

    Given: A running dashboard and an asset that has not been published yet.
    When: A replacement index has the same size and an earlier timestamp.
    Then: The client gets the new index, a missing chunk stays uncached and hits are immutable.
    """
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    root = tmp_path / "dist"
    assets = root / "assets"
    assets.mkdir(parents=True)
    index = root / "index.html"
    index.write_bytes(b"old")
    text = _CADDY_FILE.read_text(encoding="utf-8").split(":8300 {", 1)[0]
    text = text.replace(":8000 {", f"http://127.0.0.1:{port} {{")
    config = tmp_path / "Caddyfile"
    config.write_text(text.replace("/srv/dist", "./dist"), encoding="utf-8")
    env = {**os.environ, "XDG_DATA_HOME": str(tmp_path), "XDG_CONFIG_HOME": str(tmp_path)}
    with subprocess.Popen(
        ["caddy", "run", "--config", "Caddyfile"], cwd=tmp_path, env=env
    ) as server:
        try:
            deadline = time.monotonic() + 5
            while True:
                try:
                    first = _read_site(port, "/")
                    break
                except ConnectionRefusedError:
                    if server.poll() is not None or time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
            assert first == (200, "no-store", b"old")
            (root / "favicon.ico").write_bytes(b"icon")
            assert _read_site(port, "/favicon.ico") == (200, "no-cache", b"icon")
            assert _read_site(port, "/assets/orders-abc.js")[:2] == (404, "no-store")
            index.write_bytes(b"new")
            os.utime(index, (1_500_000_000, 1_500_000_000))
            validators = {"If-Modified-Since": "Wed, 01 Jan 2025 00:00:00 GMT"}
            for path in ("/", "/index.html", "/oauth/authorize"):
                assert _read_site(port, path, validators) == (200, "no-store", b"new")
                assert _read_site(port, path, {"If-None-Match": "*"}) == (200, "no-store", b"new")
            (assets / "orders-abc.js").write_bytes(b"script")
            immutable = "public, max-age=31536000, immutable"
            assert _read_site(port, "/assets/orders-abc.js") == (200, immutable, b"script")
            cached = _read_site(port, "/assets/orders-abc.js", {"If-None-Match": "*"})
            assert cached == (304, immutable, b"")
            partial = _read_site(port, "/assets/orders-abc.js", {"Range": "bytes=0-1"})
            assert partial == (206, immutable, b"sc")
        finally:
            server.terminate()
