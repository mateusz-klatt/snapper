"""Exercise the documented first start against a disposable, native Docker image."""

import argparse
import importlib
import json
import os
import re
import secrets
import select
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from http.cookiejar import CookieJar
from pathlib import Path
from typing import Any

_BASE_URL = "http://localhost:8000"
_QUANTITY = Decimal("0.0001")


def docker(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    """Run Docker with a bound on each setup or cleanup call.

    Args:
        *args: Arguments passed to the ``docker`` CLI.
        check: Whether non-zero exit codes raise ``CalledProcessError``.

    Returns:
        Completed process result capturing stdout and stderr.
    """
    return subprocess.run(
        ("docker", *args), check=check, capture_output=True, text=True, timeout=240
    )


def require(condition: bool, name: str) -> None:
    """Report an assertion without printing passwords, cookies or HTTP response bodies.

    Args:
        condition: Boolean smoke assertion that must succeed.
        name: Human-readable label logged on pass or raised on failure.
    """
    if not condition:
        raise RuntimeError(name)
    print(f"PASS {name}")


def wait_for(condition: Callable[[], bool], description: str, timeout: int = 180) -> None:
    """Wait for the health endpoint, fill projection, or a completed P&L bucket.

    Args:
        condition: Zero-argument predicate polled until it returns True.
        description: Failure message raised if the deadline expires.
        timeout: Maximum seconds to wait before timing out.
    """
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if condition():
            return
        time.sleep(2)
    raise TimeoutError(description)


def init_paper(image: str, args: tuple[str, ...], name: str, password: str) -> tuple[int, str]:
    """Answer the two hidden password prompts and keep their input out of the report.

    Args:
        image: Validated OCI image reference to run.
        args: Common Docker run options for env file and data volume.
        name: Container name assigned to the disposable init run.
        password: Admin password entered at both interactive prompts.

    Returns:
        Tuple of process exit code and password-redacted PTY output.
    """
    pty_module = importlib.import_module("pty")
    main_fd, tty_fd = pty_module.openpty()
    command = ("docker", "run", "--rm", "-it", "--name", name, *args, image, "init-paper")
    with subprocess.Popen(command, stdin=tty_fd, stdout=tty_fd, stderr=tty_fd) as process:
        os.close(tty_fd)
        seen = bytearray()
        answered = sent = 0
        deadline = time.monotonic() + 180
        try:
            while time.monotonic() < deadline:
                ready, _, _ = select.select([main_fd], [], [], 1.5)
                if ready:
                    try:
                        chunk = os.read(main_fd, 4096)
                    except OSError:
                        break
                    if not chunk:
                        break
                    seen.extend(chunk)
                elif sent < 2 and len(seen) > answered and seen.rstrip().endswith(b":"):
                    os.write(main_fd, password.encode() + b"\n")
                    sent += 1
                    answered = len(seen)
            status = process.wait(timeout=5)
        finally:
            if process.poll() is None:
                process.kill()
            os.close(main_fd)
    return status, seen.decode(errors="replace").replace(password, "<redacted>")


class Client:
    """Use the production API envelope and authenticated cookie flow."""

    def __init__(self) -> None:
        """Start a new API session with no cookies."""
        self.jar = CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.jar))
        self.sequence = 0
        self.session = str(uuid.uuid4())

    def request(
        self, path: str, kind: str | None = None, payload: dict[str, object] | None = None
    ) -> tuple[int, bytes]:
        """Send a GET or signed-in POST and return status and body.

        Args:
            path: Relative API endpoint path including optional query string.
            kind: Command envelope type for POST requests, or None for GET.
            payload: Optional command payload body for POST requests.

        Returns:
            Tuple of HTTP status code and raw response body bytes.
        """
        headers = {}
        data = None
        if kind is not None:
            self.sequence += 1
            raw = bytearray(int(time.time() * 1000).to_bytes(6, "big") + secrets.token_bytes(10))
            raw[6] = (raw[6] & 15) | 112
            raw[8] = (raw[8] & 63) | 128
            data = json.dumps(
                {
                    "type": kind,
                    "payload": payload,
                    "sequence_id": self.sequence,
                    "public_id": str(uuid.UUID(bytes=bytes(raw))),
                    "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds"),
                    "session_id": self.session,
                }
            ).encode()
            headers = {"Content-Type": "application/json", "Origin": _BASE_URL}
            for cookie in self.jar:
                if cookie.name == "csrf_token" and cookie.value:
                    headers["X-CSRF-Token"] = cookie.value
        request = urllib.request.Request(_BASE_URL + path, data=data, headers=headers)
        try:
            with self.opener.open(request, timeout=20) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as error:
            with error:
                return error.code, error.read()

    def get(self, path: str) -> Any:
        """Read a JSON payload from the public REST boundary.

        Args:
            path: Relative API endpoint path to fetch.

        Returns:
            Decoded ``payload`` field from the JSON envelope.
        """
        status, body = self.request(path)
        if status != 200:
            raise RuntimeError(f"GET {path.partition('?')[0]} returned HTTP {status}")
        return json.loads(body)["payload"]

    def login(self, password: str) -> int:
        """Authenticate the disposable admin without exposing its password.

        Args:
            password: Password submitted for the ``admin`` account.

        Returns:
            HTTP status code returned by ``/api/auth/login``.
        """
        status, _ = self.request(
            "/api/auth/login",
            "login_request",
            {
                "username": "admin",
                "password": password,
                "remember_me": False,
            },
        )
        return status

    def ready(self) -> bool:
        """Check readiness while the server is starting or restarting.

        Returns:
            True when ``/api/health`` responds with HTTP 200.
        """
        try:
            return self.request("/api/health")[0] == 200
        except OSError:
            return False


def paper_wallet(client: Client) -> str:
    """Refuse to exercise an installation with a non-paper or ambiguous wallet.

    Args:
        client: Authenticated API client for the running Snapper server.

    Returns:
        Public identifier of the sole paper wallet.
    """
    wallets = client.get("/api/wallets")
    require(len(wallets) == 1 and wallets[0]["is_paper"] is True, "exactly one paper wallet")
    return str(wallets[0]["public_id"])


def orders(client: Client, wallet: str, instrument: str) -> None:
    """Fill one buy and one sell at the documented synthetic prices.

    Args:
        client: Authenticated API client for submitting orders and reading fills.
        wallet: Paper wallet public identifier.
        instrument: Resolved ``BTC-USD`` instrument public identifier.
    """
    fills_path = "/api/executions?" + urllib.parse.urlencode({"wallet_public_id": wallet})
    for number, (side, price) in enumerate((("buy", 50_000), ("sell", 51_000)), 1):
        status, _ = client.request(
            "/api/orders",
            "create_order_command",
            {
                "instrument": "BTC-USD",
                "instrument_public_id": instrument,
                "wallet_public_id": wallet,
                "exchange": "kraken",
                "mode": "paper",
                "side": side,
                "order_type": "limit",
                "quantity": float(_QUANTITY),
                "price": price,
                "idempotency_key": str(uuid.uuid4()),
            },
        )
        require(status == 200, f"paper {side} was admitted (HTTP {status})")

        def has_expected_fills(expected: int = number) -> bool:
            """Return whether the fills endpoint reflects the expected order count."""
            return len(client.get(fills_path)) == expected

        wait_for(
            has_expected_fills,
            f"paper {side} fill did not settle",
        )
        candidates = [fill for fill in client.get(fills_path) if fill["side"] == side]
        (fill,) = candidates
        require(
            Decimal(str(fill["size"])) == _QUANTITY and Decimal(str(fill["price"])) == price,
            f"paper {side} filled in full at its synthetic limit",
        )
    history = client.get("/api/orders?" + urllib.parse.urlencode({"wallet_public_id": wallet}))
    require(len(history) == 2, "both paper orders appear in order history")


def correct_pnl(client: Client, timeline: str) -> bool:
    """Compare the closed-cycle USD economics to the two known fills.

    Args:
        client: Authenticated API client for querying the P&L timeline.
        timeline: Encoded ``/api/portfolio/pnl/timeline`` request path.

    Returns:
        True when the latest point matches expected realized, fee, and net P&L.
    """
    data = client.get(timeline)
    if not data["points"]:
        return False
    last = data["points"][-1]
    expected = {
        "realized_pnl": Decimal("0.10"),
        "fee_pnl": Decimal("-0.0808"),
        "net_pnl": Decimal("0.0192"),
    }
    return all(
        last[key] is not None and abs(Decimal(str(last[key])) - amount) < Decimal("0.00000001")
        for key, amount in expected.items()
    )


def report_failure(container: str, sensitive: tuple[str | None, ...]) -> None:
    """Share recent server diagnostics after redacting the generated credentials.

    Args:
        container: Docker container name whose logs should be printed.
        sensitive: Secret strings to strip from the log output.
    """
    with suppress(OSError, subprocess.SubprocessError):
        result = docker("logs", "--tail", "100", container, check=False)
        if result.returncode == 0:
            log = result.stdout + result.stderr
            for secret in sensitive:
                if secret:
                    log = log.replace(secret, "<redacted>")
            print(log)


def smoke(image: str) -> None:
    """Run setup, login, the paper round and restart in an isolated volume.

    Args:
        image: Validated OCI image reference to exercise end to end.
    """
    name = f"snapper-public-check-{secrets.token_hex(4)}"
    volume = f"{name}-data"
    password = secrets.token_urlsafe(24)
    master_key = secrets.token_hex(32)
    client = Client()
    with tempfile.TemporaryDirectory() as work:
        env_file = Path(work) / "snapper.env"
        env_file.touch(mode=0o600)
        env_file.write_text(f"MASTER_PASSWORD={master_key}\n", encoding="utf-8")
        args = ("--pull=never", "--env-file", str(env_file), "-v", f"{volume}:/app/data")
        docker("volume", "create", volume)
        try:
            db = docker("run", "--rm", "--network", "none", *args, image, "db-init", check=False)
            require(db.returncode == 0, "db-init on an empty volume")
            once, output = init_paper(image, args, f"{name}-init", password)
            require(
                once == 0 and "Live trading is halted" in output,
                "init-paper created a halted account",
            )
            twice, output = init_paper(image, args, f"{name}-init", password)
            require(
                twice != 0 and "requires a fresh database" in output,
                "init-paper refuses a second setup",
            )
            docker(
                "run",
                "-d",
                "--name",
                name,
                *args,
                "-p",
                "127.0.0.1:8000:8000",
                "-e",
                "PROCESS_AUTOSTART_PROFILE=local",
                image,
                "server",
            )
            wait_for(client.ready, "server did not become healthy")
            status, body = client.request("/")
            require(status == 200 and b"<html" in body.lower(), "dashboard is served")
            require(
                client.login("change-me-after-first-login") in (401, 403),
                "shared demo login is refused",
            )
            require(client.request("/api/wallets")[0] in (401, 403), "wallets require a session")
            require(client.login(password) == 200, "personal password logs in")
            require(client.request("/api/auth/me")[0] == 200, "session is valid")
            wallet = paper_wallet(client)
            catalog = client.get("/api/exchanges/kraken/instruments/detail")
            (instrument,) = [
                row
                for row in catalog
                if row["symbol"] == "BTC-USD" and row["can_trade"] and row["instrument_resolved"]
            ]
            now = datetime.now(UTC)
            timeline = "/api/portfolio/pnl/timeline?" + urllib.parse.urlencode(
                {
                    "wallet_public_id": wallet,
                    "mode": "paper",
                    "valuation_ccy": "USD",
                    "from": (now - timedelta(minutes=10)).isoformat(),
                }
            )
            client.get(timeline)
            orders(client, wallet, instrument["instrument_public_id"])
            wait_for(
                lambda: correct_pnl(client, timeline),
                "paper P&L did not reach the expected amounts",
            )
            print("PASS paper P&L is 0.1000 USD realized, -0.0808 fees, and 0.0192 net")
            docker("restart", name)
            wait_for(client.ready, "server did not become healthy after restart")
            require(client.request("/api/auth/me")[0] == 200, "session survives restart")
            require(paper_wallet(client) == wallet, "paper wallet identity survives restart")
            require(correct_pnl(client, timeline), "paper P&L survives restart")
        except Exception:
            report_failure(name, (master_key, password, *(cookie.value for cookie in client.jar)))
            raise
        finally:
            docker("rm", "-f", name, f"{name}-init", check=False)
            docker("volume", "rm", volume, check=False)


def _validated_image_reference(image: str) -> str:
    """Require a strict OCI image reference so CLI input cannot inject flags.

    Args:
        image: Caller-provided OCI image tag or digest string.

    Returns:
        Validated OCI image reference.
    """
    if not re.fullmatch(r"^[A-Za-z0-9][A-Za-z0-9._/:-]*(?:@sha256:[0-9a-fA-F]{64})?$", image):
        raise ValueError("image must be an explicit image reference")
    return image


def main(argv: list[str] | None = None) -> int:
    """Run the first-start exercise with a single local image tag.

    Args:
        argv: Optional CLI argument list; uses ``sys.argv`` when omitted.

    Returns:
        Zero exit status after all first-start assertions pass.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    image = _validated_image_reference(parser.parse_args(argv).image)
    smoke(image)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
