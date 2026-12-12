"""Tests for ``snapper live-wallet-release``.

The command is the owner's way out when Kraken's evidence cannot settle one
reservation. These tests pin who may run it, what it refuses, and that the
release and its audit row commit together.
"""

import asyncio
import json
from collections.abc import Callable
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid7

import pytest
from click.testing import Result
from sqlalchemy import select
from typer.testing import CliRunner

from snapper.application.trade import live_wallet_reconciliation
from snapper.auth.domain.roles import UserRole
from snapper.cli import live_wallet_release as release_module
from snapper.cli.app import app
from snapper.config.credentials import CredentialResolver
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.data.live_wallet_store import LiveWalletStore
from snapper.data.models import Control
from snapper.data.models import LiveWalletReservation
from snapper.data.models import LiveWalletReservationFact
from snapper.data.models import Setting
from snapper.data.models import User
from snapper.data.models import Wallet
from snapper.data.models import WalletCredential
from snapper.data.repository import SQLAlchemyRepository
from snapper.infrastructure.exchanges.contracts import ExchangeOrderRequest
from snapper.infrastructure.exchanges.contracts import ExchangeOrderTypeEnum
from snapper.infrastructure.exchanges.contracts import OrderSideEnum
from snapper.infrastructure.exchanges.implementations.kraken import KrakenExchangeClient
from snapper.infrastructure.security.encryption import get_encryption_service
from tests.helpers.kraken_account import ACCOUNT_A
from tests.helpers.kraken_account import ACCOUNT_B
from tests.helpers.kraken_account import KrakenAccount

WALLET = "00000000-0000-7000-8000-0000000000a1"
CLIENT_ID = "00000000-0000-7000-8000-0000000000c1"
SECRET = "release-secret-never-printed"


def _request() -> ExchangeOrderRequest:
    """Describe the stuck order."""
    return ExchangeOrderRequest(
        "BTC-EUR", OrderSideEnum.BUY, ExchangeOrderTypeEnum.LIMIT, 0.2, CLIENT_ID, price=100.0
    )


async def _seed(url: str, payload: dict[str, str]) -> None:
    """Create a wallet with one stuck reservation and one user of every role."""
    repository = SQLAlchemyRepository(url)
    now = datetime.now(UTC)
    clock = {"session_id": str(uuid7()), "sequence_id": 1, "timestamp": now}
    try:
        await repository.create_all()
        async with repository.session() as session:
            session.add_all(
                User(
                    username=name,
                    password_hash="unused",
                    role=role,
                    is_active=name != "inactive",
                    created_at=now,
                    **clock,
                )
                for name, role in (
                    *((role.value, role.value) for role in UserRole),
                    ("inactive", "admin"),
                    ("service", "strategy"),
                )
            )
            session.add_all(
                Setting(key=key, value=value, category="risk", **clock)
                for key, value in LIVE_WALLET_DEFAULTS.items()
            )
            session.add_all(
                (
                    Wallet(public_id=WALLET, label="live", is_paper=False, **clock),
                    WalletCredential(
                        wallet_public_id=WALLET,
                        exchange="kraken",
                        credential_type="api_key_secret",
                        encrypted_payload=get_encryption_service().encrypt(json.dumps(payload)),
                        **clock,
                    ),
                    LiveWalletReservation(
                        wallet_id=WALLET,
                        client_id=CLIENT_ID,
                        intent={
                            "instrument": "BTC-EUR",
                            "side": "buy",
                            "order_type": "limit",
                            "quantity": "0.2",
                            "price": "100",
                            "leverage": None,
                            "reduce_only": False,
                        },
                        upper_eur="20",
                    ),
                )
            )
            await session.flush()
            LiveWalletStore(session, WALLET).record_fact(
                CLIENT_ID,
                "started",
                {
                    "account_id": ACCOUNT_A,
                    "quantity": "0.2",
                    "deadline": (now - timedelta(minutes=10)).isoformat(),
                },
            )
            await session.commit()
    finally:
        await repository.engine.dispose()


async def _stored(url: str) -> tuple[set[str], list[Control]]:
    """Read the reservation's facts and every audit row."""
    repository = SQLAlchemyRepository(url)
    try:
        async with repository.session() as session:
            facts = set(await session.scalars(select(LiveWalletReservationFact.fact)))
            return facts, list(await session.scalars(select(Control)))
    finally:
        await repository.engine.dispose()


class _Case:
    """One database, one Kraken account and the command line."""

    def __init__(self, url: str, venue: KrakenAccount) -> None:
        """Keep the target database and the venue truth."""
        self.url = url
        self.venue = venue

    def run(self, **changes: str) -> Result:
        """Invoke the command with the given options replaced."""
        options = {
            "wallet": WALLET,
            "client-order-id": CLIENT_ID,
            "operator": "admin",
            "reason": "Kraken support confirmed the cancel",
        } | {key.replace("_", "-"): value for key, value in changes.items()}
        dry_run = options.pop("dry-run", "")
        account_lost = options.pop("account-lost", "")
        args = [part for key, value in options.items() for part in (f"--{key}", value)]
        extra = ["--dry-run"] if dry_run else []
        extra += ["--old-account-unreachable"] if account_lost else []
        return CliRunner().invoke(app, ["live-wallet-release", *args, *extra])

    def stored(self) -> tuple[set[str], list[Control]]:
        """Read what the command committed."""
        return asyncio.run(_stored(self.url))


type _Factory = Callable[[dict[str, str]], _Case]


@pytest.fixture
def make_case(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Factory:
    """Build a case whose Kraken client answers from memory."""

    def build(payload: dict[str, str]) -> _Case:
        """Seed the database and wire the adapter."""
        url = f"sqlite+aiosqlite:///{(tmp_path / 'release.db').as_posix()}"
        asyncio.run(_seed(url, payload))
        venue = KrakenAccount()

        def connect(api_key: str, api_secret: str) -> KrakenExchangeClient:
            """Check that the stored credential is used, without a network connection."""
            assert (api_key, api_secret) == ("key", SECRET)
            client = venue.client(monkeypatch)

            async def no_io() -> None:
                """Skip the market catalog and socket lifecycle."""

            monkeypatch.setattr(client, "connect", no_io)
            monkeypatch.setattr(client, "disconnect", no_io)
            return client

        monkeypatch.setattr(release_module, "KrakenExchangeClient", connect)
        monkeypatch.setattr(
            release_module, "get_bootstrap_settings", lambda: SimpleNamespace(db_url=url)
        )
        return _Case(url, venue)

    return build


@pytest.fixture
def case(make_case: _Factory) -> _Case:
    """Build the usual case with a complete credential."""
    return make_case({"api_key": "key", "api_secret": SECRET})


def test_admin_releases_with_evidence_and_audit(
    case: _Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Close the reservation and record who, why and what Kraken said.

    Given: An order Kraken lists as closed without an executed quantity.
    When: An administrator attempts release before and after the settlement delay.
    Then: The first attempt refuses; the closing fact and audit commit together later.
    """
    case.venue.accept(_request())
    case.venue.finish("O1", None)
    preview = case.run(dry_run="yes")
    assert preview.exit_code == 1 and "has not passed" in preview.output
    assert case.stored() == ({"started"}, [])
    refused = case.run()
    assert refused.exit_code == 1 and "has not passed" in refused.output
    assert case.stored() == ({"started", "accepted", "unusable_report"}, [])
    later = datetime.now(UTC) + timedelta(hours=1)
    monkeypatch.setattr(
        live_wallet_reconciliation, "datetime", SimpleNamespace(now=lambda _: later)
    )
    result = case.run()
    assert result.exit_code == 0, result.output
    assert "action=released" in result.output and SECRET not in result.output
    facts, controls = case.stored()
    assert facts == {"started", "accepted", "unusable_report", "closed"}
    (control,) = controls
    assert (control.transport, control.message_type, control.outcome) == (
        "cli",
        "live-wallet-release",
        "ok",
    )
    audit = json.loads(str(control.payload))
    assert audit["operator"] == "admin"
    assert audit["reason"] == "Kraken support confirmed the cancel"
    assert (audit["wallet_public_id"], audit["client_order_id"]) == (WALLET, CLIENT_ID)
    assert (audit["venue"], audit["exchange_id"], audit["filled"]) == ("terminal", "O1", None)
    assert "no such unreleased reservation" in case.run().output


def test_dry_run_writes_nothing(case: _Case) -> None:
    """Run every check without a write.

    Given: A releasable reservation.
    When: The command runs with --dry-run.
    Then: It prints Kraken's evidence, and neither a fact nor an audit row exists.
    """
    result = case.run(dry_run="yes")
    assert result.exit_code == 0, result.output
    assert "action=dry-run" in result.output and '"venue": "absent"' in result.output
    assert case.stored() == ({"started"}, [])


def test_release_records_its_first_terminal_report(case: _Case) -> None:
    """Make the first real release attempt durable without creating a release audit.

    Given: The order filled but no previous reader recorded its terminal report.
    When: An administrator previews and then attempts release.
    Then: Both refuse, and only the real attempt commits the terminal evidence.
    """
    case.venue.accept(_request())
    case.venue.finish("O1", "0.2")
    preview = case.run(dry_run="yes")
    assert preview.exit_code != 0 and "has not passed" in preview.output
    assert case.stored() == ({"started"}, [])
    result = case.run()
    assert result.exit_code != 0 and "has not passed" in result.output
    assert case.stored() == ({"started", "accepted", "terminal"}, [])


def test_release_refuses_credential_rotated_after_client_selection(
    case: _Case, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse the CLI if its credential rotates before it takes the wallet fence.

    Given: A command with a selected credential and a releasable reservation.
    When: The selected revision is replaced before the CLI reads Kraken.
    Then: The CLI refuses without a venue call or a release audit.
    """
    get_credentials = CredentialResolver.get_credentials

    async def get_then_rotate(
        resolver: CredentialResolver, *, exchange: str, wallet_public_id: str
    ) -> dict[str, str]:
        """Return the credential the CLI opened, after persisting its replacement."""
        loaded = await get_credentials(
            resolver, exchange=exchange, wallet_public_id=wallet_public_id
        )
        version = resolver.selected_version
        assert version is not None
        repository = SQLAlchemyRepository(case.url)
        try:
            await repository.rotate_wallet_credential(
                version.public_id, "fixture", None, str(uuid7()), 1, datetime.now(UTC)
            )
        finally:
            await repository.engine.dispose()
        return loaded

    monkeypatch.setattr(CredentialResolver, "get_credentials", get_then_rotate)
    result = case.run()
    assert result.exit_code != 0 and "Restart the executor" in result.output
    assert case.venue.calls == []
    assert case.stored() == ({"started"}, [])


@pytest.mark.parametrize(
    "operator",
    [
        "nobody",
        "inactive",
        "service",
        *(role.value for role in UserRole if role is not UserRole.ADMIN),
    ],
)
def test_only_an_active_administrator_may_release(case: _Case, operator: str) -> None:
    """Refuse every other principal before Kraken is read.

    Given: A releasable reservation.
    When: A missing, inactive, AI, delegate, service or ordinary user is named as operator.
    Then: The command refuses, reads nothing from Kraken and writes nothing.
    """
    result = case.run(operator=operator)
    assert result.exit_code == 1 and "refused:" in result.output
    assert case.venue.calls == []
    assert case.stored() == ({"started"}, [])


@pytest.mark.parametrize("state", ["open", "unreadable"])
def test_release_needs_a_dead_order(case: _Case, state: str) -> None:
    """Refuse while Kraken still works on the order or cannot be read.

    Given: An open order, or a Kraken endpoint that fails.
    When: An administrator asks for the release.
    Then: The command refuses and writes neither a fact nor an audit row.
    """
    if state == "open":
        case.venue.accept(_request())
    else:
        case.venue.failing = {"OpenOrders"}
    result = case.run()
    assert result.exit_code == 1 and "refused:" in result.output
    assert case.stored() == ({"started"}, [])


@pytest.mark.parametrize(
    "changes", [{"wallet": "main"}, {"client_order_id": " "}, {"operator": " "}, {"reason": " "}]
)
def test_arguments_must_be_complete(case: _Case, changes: dict[str, str]) -> None:
    """Require a wallet ID, an order, an operator and a reason.

    Given: An invocation with one unusable value.
    When: The command validates it.
    Then: It refuses before the database is opened.
    """
    result = case.run(**changes)
    assert result.exit_code == 1 and "refused: --" in result.output


def test_incomplete_credential_is_refused(make_case: _Factory) -> None:
    """Refuse when the wallet cannot authenticate at Kraken.

    Given: A credential envelope without a secret.
    When: An administrator asks for the release.
    Then: The command refuses and the reservation stays.
    """
    case = make_case({"api_key": "key"})
    result = case.run()
    assert result.exit_code == 1 and "no usable Kraken credential" in result.output
    assert case.stored() == ({"started"}, [])


def test_lost_account_needs_the_explicit_option(case: _Case) -> None:
    """Record the override that leaves an unreachable Kraken account.

    Given: A stuck order of the old account and a stored key that names a new one.
    When: An administrator releases it without and then with --old-account-unreachable.
    Then: The first refuses and writes nothing; the second commits and audits the override.
    """
    case.venue.iban = ACCOUNT_B
    refused = case.run()
    assert refused.exit_code == 1 and "another Kraken account" in refused.output
    assert case.stored() == ({"started"}, [])
    result = case.run(account_lost="yes")
    assert result.exit_code == 0, result.output
    facts, (control,) = case.stored()
    assert facts == {"started", "closed"}
    audit = json.loads(str(control.payload))
    assert audit["old_account_unreachable"] is True
    assert audit["venue"] == "account_unreachable"
    assert ACCOUNT_A not in str(control.payload) and ACCOUNT_A not in result.output


def test_unknown_or_missing_options_refuse() -> None:
    """Refuse a command line the parser does not accept.

    Given: An invocation without options and one with an unknown option.
    When: The command parses it.
    Then: It exits 1 with a refusal.
    """
    for args in ([], ["--force"]):
        result = CliRunner().invoke(app, ["live-wallet-release", *args])
        assert result.exit_code == 1 and "refused:" in result.output
