"""Tests for the public Docker image first-start smoke test script."""

import email.message
import io
import subprocess
import urllib.error
from datetime import UTC
from datetime import datetime
from http.cookiejar import Cookie
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from scripts.public_image import first_start


def _cookie(name: str, value: str) -> Cookie:
    """Build an in-memory HTTP cookie for the client cookie jar."""
    return Cookie(
        version=0,
        name=name,
        value=value,
        port=None,
        port_specified=False,
        domain="localhost.local",
        domain_specified=False,
        domain_initial_dot=False,
        path="/",
        path_specified=True,
        secure=False,
        expires=None,
        discard=True,
        comment=None,
        comment_url=None,
        rest={},
    )


class _FakeProcess:
    """Context-managed Popen double with configurable poll state."""

    def __init__(self, *, still_running: bool = False) -> None:
        """Store whether poll() reports a running child at exit."""
        self._still_running = still_running
        self.killed = False

    def __enter__(self) -> _FakeProcess:
        """Enter the context manager."""
        return self

    def __exit__(self, *_args: object) -> None:
        """Exit the context manager."""
        return None

    def wait(self, timeout: int) -> int:
        """Return exit code zero."""
        assert timeout == 5
        return 0

    def poll(self) -> int | None:
        """Report None while running, or 0 once terminated."""
        return None if self._still_running else 0

    def kill(self) -> None:
        """Mark that the child was terminated in finally."""
        self.killed = True


class _Resp:
    """Minimal HTTP response context manager."""

    def __init__(self, status: int, body: bytes) -> None:
        """Store response status and raw bytes."""
        self.status = status
        self._body = body

    def __enter__(self) -> _Resp:
        """Enter response context."""
        return self

    def __exit__(self, *_args: object) -> None:
        """Exit response context."""
        return None

    def read(self) -> bytes:
        """Return buffered payload."""
        return self._body


class _FakeClient:
    """Deterministic API client double covering all smoke endpoints."""

    def __init__(self) -> None:
        """Initialize order, fill, and timeline state."""
        self.jar = [_cookie("session", "cookie-leak")]
        self._fills: list[dict[str, object]] = []
        self._orders: list[dict[str, object]] = []
        self._timeline_calls = 0

    def ready(self) -> bool:
        """Report server healthy immediately."""
        return True

    def login(self, password: str) -> int:
        """Reject shared demo password and accept generated password."""
        return 401 if password == "change-me-after-first-login" else 200

    def request(
        self, path: str, kind: str | None = None, payload: dict[str, object] | None = None
    ) -> tuple[int, bytes]:
        """Serve root page, auth checks, and order submissions."""
        if path == "/":
            return 200, b"<html>Snapper</html>"
        if path == "/api/wallets":
            return 401, b""
        if path == "/api/auth/me":
            return 200, b"{}"
        if path == "/api/orders" and kind == "create_order_command" and payload is not None:
            self._orders.append(payload)
            self._fills.append(
                {
                    "side": payload["side"],
                    "size": payload["quantity"],
                    "price": payload["price"],
                }
            )
            return 200, b"{}"
        return 404, b""

    def get(self, path: str) -> object:
        """Serve wallets, catalog, executions, orders, and evolving P&L timeline."""
        if path == "/api/wallets":
            return [{"public_id": "wal-paper-1", "is_paper": True}]
        if path == "/api/exchanges/kraken/instruments/detail":
            return [
                {
                    "symbol": "BTC-USD",
                    "can_trade": True,
                    "instrument_resolved": True,
                    "instrument_public_id": "inst-btc-usd",
                }
            ]
        if path.startswith("/api/executions"):
            return list(self._fills)
        if path.startswith("/api/orders"):
            return list(self._orders)
        if path.startswith("/api/portfolio/pnl/timeline"):
            self._timeline_calls += 1
            if self._timeline_calls <= 2:
                return {"points": []}
            return {
                "points": [
                    {
                        "timestamp": datetime.now(UTC).isoformat(),
                        "realized_pnl": "0.10",
                        "fee_pnl": "-0.0808",
                        "net_pnl": "0.0192",
                    }
                ]
            }
        return {}


class _ScriptedOpener:
    """HTTP opener double returning fixed responses for Client unit tests."""

    def __init__(self) -> None:
        """Initialize header log and health toggle."""
        self.seen_headers: list[dict[str, str]] = []
        self.health_fail = True

    def open(self, req: object, timeout: int = 20) -> _Resp:
        """Inspect request headers and return scripted responses."""
        assert timeout == 20
        self.seen_headers.append(dict(getattr(req, "headers", {})))
        url = str(getattr(req, "full_url", ""))
        if url.endswith("/api/auth/login"):
            return _Resp(200, b'{"payload": {}}')
        if url.endswith("/api/ok"):
            return _Resp(200, b'{"payload": {"v": 1}}')
        if "/api/fail" in url:
            raise urllib.error.HTTPError(
                url, 403, "Forbidden", email.message.Message(), io.BytesIO(b"denied")
            )
        if url.endswith("/api/health"):
            if self.health_fail:
                raise OSError("refused")
            return _Resp(200, b"ok")
        return _Resp(200, b"<html></html>")


def test_docker_require_wait_for_and_image_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify helper bounds, polling, timeouts, and strict image validation.

    Given: Mocked subprocess and sleep helpers alongside valid and invalid image names.
    When: docker(), require(), wait_for(), and main() run.
    Then: Helpers enforce conditions, bound polling, and reject unsafe image arguments.
    """
    seen: list[tuple[str, ...]] = []

    def _run(cmd: tuple[str, ...], **_kwargs: object) -> subprocess.CompletedProcess[str]:
        """Record the Docker command tuple."""
        seen.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="ok", stderr="")

    monkeypatch.setattr(first_start.subprocess, "run", _run)
    assert first_start.docker("info").stdout == "ok"
    assert seen == [("docker", "info")]

    first_start.require(True, "ok")
    with pytest.raises(RuntimeError, match="failed"):
        first_start.require(False, "failed")

    attempts = [False, True]
    monkeypatch.setattr(first_start.time, "sleep", lambda _secs: None)
    first_start.wait_for(lambda: attempts.pop(0), "eventually ready", timeout=10)

    clock = [0.0]

    def _monotonic() -> float:
        """Advance the simulated clock past the timeout on the second check."""
        current = clock[0]
        clock[0] += 5.0
        return current

    with monkeypatch.context() as patch:
        patch.setattr(first_start.time, "monotonic", _monotonic)
        with pytest.raises(TimeoutError, match="never ready"):
            first_start.wait_for(lambda: False, "never ready", timeout=1)

    with pytest.raises(ValueError, match="explicit image reference"):
        first_start.main(["--", "--privileged"])
    with pytest.raises(ValueError, match="explicit image reference"):
        first_start.main(["bad image"])


def test_init_paper_answers_prompts_and_handles_eof_oserror_and_kill(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify PTY prompt handling, secret redaction, EOF, OSError, and cleanup kill.

    Given: Synthetic PTY descriptors and Popen processes covering normal, EOF, OSError, and hung runs.
    When: init_paper() executes each scenario.
    Then: Password prompts are answered twice, redacted from output, and hung processes are killed.
    """
    closed: list[int] = []
    written: list[bytes] = []

    def _record_write(_fd: int, data: bytes) -> int:
        """Capture written PTY bytes and return the byte count."""
        written.append(data)
        return len(data)

    monkeypatch.setattr(first_start.os, "close", lambda fd: closed.append(fd))
    monkeypatch.setattr(first_start.os, "write", _record_write)
    monkeypatch.setattr(
        first_start.importlib,
        "import_module",
        lambda _name: SimpleNamespace(openpty=lambda: (10, 11)),
    )

    select_steps: list[tuple[list[int], list[int], list[int]]] = [
        ([10], [], []),
        ([], [], []),
        ([10], [], []),
        ([], [], []),
        ([], [], []),
        ([10], [], []),
    ]
    reads = [b"Password:", b"Confirm secret-pass:", b""]
    monkeypatch.setattr(first_start.select, "select", lambda *_a: select_steps.pop(0))
    monkeypatch.setattr(first_start.os, "read", lambda _fd, _n: reads.pop(0))
    proc_eof = _FakeProcess(still_running=False)
    monkeypatch.setattr(first_start.subprocess, "Popen", lambda *_a, **_kw: proc_eof)

    status, output = first_start.init_paper("snapper:test", ("--rm",), "init-1", "secret-pass")
    assert status == 0
    assert written == [b"secret-pass\n", b"secret-pass\n"]
    assert "secret-pass" not in output
    assert "<redacted>" in output
    assert proc_eof.killed is False

    monkeypatch.setattr(first_start.select, "select", lambda *_a: ([10], [], []))
    monkeypatch.setattr(first_start.os, "read", MagicMock(side_effect=OSError("closed")))
    proc_hung = _FakeProcess(still_running=True)
    monkeypatch.setattr(first_start.subprocess, "Popen", lambda *_a, **_kw: proc_hung)
    status_err, _ = first_start.init_paper("snapper:test", (), "init-2", "secret-pass")
    assert status_err == 0
    assert proc_hung.killed is True

    clock = iter((0.0, 200.0))
    proc_timeout = _FakeProcess(still_running=False)
    monkeypatch.setattr(first_start.subprocess, "Popen", lambda *_a, **_kw: proc_timeout)
    with monkeypatch.context() as patch:
        patch.setattr(first_start.time, "monotonic", lambda: next(clock, 200.0))
        status_to, _ = first_start.init_paper("snapper:test", (), "init-3", "secret-pass")
    assert status_to == 0


def test_client_requests_cookies_errors_and_readiness() -> None:
    """Verify Client GET/POST envelopes, CSRF headers, HTTP errors, and readiness checks.

    Given: A Client instance with mocked HTTP opener and cookies.
    When: request(), get(), login(), and ready() run across success and error responses.
    Then: CSRF headers are attached only for csrf_token, HTTPError returns status, and ready() catches OSError.
    """
    client = first_start.Client()
    client.jar.set_cookie(_cookie("other", "ignored"))
    client.jar.set_cookie(_cookie("csrf_token", "tok-123"))
    opener = _ScriptedOpener()
    client.opener = opener

    assert client.login("pw") == 200
    assert opener.seen_headers[0]["X-csrf-token"] == "tok-123"
    assert client.get("/api/ok") == {"v": 1}
    with pytest.raises(RuntimeError, match="returned HTTP 403"):
        client.get("/api/fail?x=1")
    assert client.ready() is False
    opener.health_fail = False
    assert client.ready() is True


def test_smoke_success_and_failure_reporting(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Exercise full smoke flow, P&L verification, and redacted failure logs.

    Given: Stubbed Docker, PTY init, and API client responses.
    When: main() succeeds and then smoke() fails during server health check.
    Then: Happy path verifies orders, P&L, and restart; failure redacts secrets from logs.
    """
    monkeypatch.setattr(first_start.time, "sleep", lambda _secs: None)

    def _fake_docker(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
        """Simulate Docker lifecycle commands and log output containing secrets."""
        if args and args[0] == "logs":
            return subprocess.CompletedProcess(
                ("docker", *args), 0, stdout="secret-key-leak", stderr="cookie-leak"
            )
        return subprocess.CompletedProcess(("docker", *args), 0, stdout="", stderr="")

    monkeypatch.setattr(first_start, "docker", _fake_docker)

    init_results = [(0, "Live trading is halted"), (1, "requires a fresh database")]
    monkeypatch.setattr(first_start, "init_paper", lambda *_args: init_results.pop(0))
    monkeypatch.setattr(first_start, "Client", _FakeClient)

    assert first_start.main(["snapper:public-image-check"]) == 0
    assert "PASS paper P&L is 0.1000 USD realized" in capsys.readouterr().out

    monkeypatch.setattr(first_start.secrets, "token_hex", lambda _n: "secret-key-leak")
    monkeypatch.setattr(first_start, "init_paper", MagicMock(side_effect=RuntimeError("boom")))
    with pytest.raises(RuntimeError, match="boom"):
        first_start.smoke("snapper:public-image-check")
    err_log = capsys.readouterr().out
    assert "secret-key-leak" not in err_log
    assert "cookie-leak" not in err_log
    assert "<redacted>" in err_log

    first_start.report_failure("missing", (None, "x"))
    monkeypatch.setattr(
        first_start,
        "docker",
        lambda *_a, **_kw: subprocess.CompletedProcess(("docker",), 1, stdout="", stderr=""),
    )
    first_start.report_failure("non-zero", ("x",))
    monkeypatch.setattr(first_start, "docker", MagicMock(side_effect=OSError("no docker")))
    first_start.report_failure("os-error", ("x",))
