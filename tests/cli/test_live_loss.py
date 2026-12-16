"""Exercise the administrator CLI against an isolated SQLite wallet."""

import asyncio
import json
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid7

import pytest
from rich.text import Text
from sqlalchemy import select
from typer.testing import CliRunner

from snapper.application.trade.live_wallet_reconciliation import KrakenWalletAdmission
from snapper.cli import live_loss
from snapper.cli.app import app
from snapper.core.live_wallet_risk import LIVE_WALLET_DEFAULTS
from snapper.data.models import Control
from snapper.data.models import Setting
from snapper.data.models import User
from snapper.data.repository import SQLAlchemyRepository
from tests.application.trade.test_live_wallet_admission import _add_wallet
from tests.helpers.kraken_account import KrakenAccount
from tests.helpers.live_halt import HALT_WALLET
from tests.helpers.live_halt import set_live_mode
from tests.helpers.live_loss import loss_funding
from tests.helpers.live_loss import loss_sample


async def _prepare(url: str, monkeypatch: pytest.MonkeyPatch) -> str:
    """Create real admin and rejected identities, a wallet snapshot and fresh seal evidence."""
    repo = SQLAlchemyRepository(url)
    try:
        await repo.create_all()
        cred = await _add_wallet(repo, "loss")
        await set_live_mode(repo, "halted")
        now = datetime.now(UTC)
        async with repo.session() as session:
            for key, value in LIVE_WALLET_DEFAULTS.items():
                session.add(
                    Setting(
                        key=key,
                        value=value,
                        category="risk",
                        timestamp=now,
                        session_id=str(uuid7()),
                        sequence_id=1,
                    )
                )
            for role in ("admin", "ai_delegate", "service"):
                session.add(
                    User(
                        username=role,
                        password_hash="unused",
                        role=role,
                        created_at=now,
                        timestamp=now,
                        session_id=str(uuid7()),
                        sequence_id=1,
                    )
                )
            session.add(loss_sample(cred.wallet_public_id))
            await session.commit()
        await KrakenWalletAdmission(repo, KrakenAccount().client(monkeypatch), cred).refresh()
        return cred.wallet_public_id
    finally:
        await repo.engine.dispose()


async def _deposit(url: str, wallet: str) -> str:
    """Record funding after the seal, then a later sample."""
    repo = SQLAlchemyRepository(url)
    try:
        async with repo.session() as session:
            audit = (await session.scalars(select(Control))).one()
            assert audit.transport == "cli" and audit.message_type == "live-loss-seal"
            deposit = loss_funding(wallet)
            session.add_all((deposit, loss_sample(wallet, "115")))
            await session.commit()
            return deposit.ledger_id
    finally:
        await repo.engine.dispose()


def test_cli_round_trip(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Budget changes require a human admin.

    Given a halted wallet and active users,
    When the CLI reviews funding,
    Then budget changes require a human admin.
    """
    url = f"sqlite+aiosqlite:///{tmp_path / 'cli.db'}"
    wallet = asyncio.run(_prepare(url, monkeypatch))
    monkeypatch.setattr(live_loss, "get_bootstrap_settings", lambda: MagicMock(db_url=url))
    runner = CliRunner()
    args = ["--wallet", wallet, "--reason", "review", "--operator"]
    for actor in ("missing", "ai_delegate", "service"):
        refusal = runner.invoke(app, ["live-loss", "seal", *args, actor])
        assert refusal.exit_code == 1 and "live_loss_human_only" in refusal.output
    args.append("admin")
    review = "--confirm-no-pending-withdrawals"
    refusal = runner.invoke(app, ["live-loss", "seal", *args])
    assert refusal.exit_code == 1 and "pending withdrawals" in refusal.output
    assert review in refusal.output
    result = runner.invoke(app, ["live-loss", "seal", *args, review])
    assert result.exit_code == 0, result.output
    anchor = json.loads(result.stdout)[0]["anchor"]["anchor_id"]
    deposit = asyncio.run(_deposit(url, wallet))
    status = runner.invoke(app, ["live-loss", "status"])
    assert json.loads(status.stdout)[0]["loss_eur"] == "5"
    confirm = runner.invoke(
        app,
        ["live-loss", "confirm-funding", *args, "--anchor-id", anchor, "--ledger-id", deposit],
    )
    assert confirm.exit_code == 0, confirm.output
    confirmed = json.loads(confirm.stdout)[0]
    assert confirmed["loss_eur"] == "5"
    renew = ["live-loss", "re-anchor", *args, "--anchor-id", confirmed["anchor"]["anchor_id"]]
    assert runner.invoke(app, renew).exit_code == 1
    assert runner.invoke(app, [*renew, "--confirm-new-budget"]).exit_code == 1
    renewed = runner.invoke(app, [*renew, "--confirm-new-budget", review])
    assert renewed.exit_code == 0 and json.loads(renewed.stdout)[0]["loss_eur"] == "0"


@pytest.mark.parametrize("operator", ["ai_delegate", "missing"])
def test_non_admin_funding_refusal_is_audited(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, operator: str
) -> None:
    """Keep the CLI funding authorization decision in the audit history.

    Given a non-admin or unknown operator,
    When the operator attempts to confirm funding,
    Then the CLI refuses and commits the refusal audit.
    """
    url = f"sqlite+aiosqlite:///{tmp_path / 'refusal.db'}"
    wallet = asyncio.run(_prepare(url, monkeypatch))
    monkeypatch.setattr(live_loss, "get_bootstrap_settings", lambda: MagicMock(db_url=url))
    reviewed = str(uuid7())
    result = CliRunner().invoke(
        app,
        [
            "live-loss",
            "confirm-funding",
            "--wallet",
            wallet,
            "--reason",
            "review",
            "--operator",
            operator,
            "--anchor-id",
            reviewed,
            "--ledger-id",
            "deposit",
        ],
    )
    assert result.exit_code == 1 and "live_loss_human_only" in result.output

    async def verify() -> None:
        """Check the committed audit and its attribution."""
        repo = SQLAlchemyRepository(url)
        try:
            async with repo.session() as session:
                audit = (await session.scalars(select(Control))).one()
                user_id = await session.scalar(
                    select(User.public_id).where(User.username == operator)
                )
        finally:
            await repo.engine.dispose()
        assert audit.message_type == "live-loss-funding-refused"
        assert audit.transport == "cli" and audit.outcome == "error"
        payload = json.loads(audit.payload or "{}")
        assert payload["actor"] == (user_id or operator)
        assert payload["error"] == "live_loss_human_only"
        assert payload["reviewed_anchor_id"] == reviewed and payload["ledger_ids"] == ["deposit"]

    asyncio.run(verify())


def test_cli_rejects_operator_amount() -> None:
    """Reject the former amount option before opening a database.

    Given an operator providing a EUR amount,
    When the CLI parses the command,
    Then it refuses the option and requires a ledger ID.
    """
    args = [
        "live-loss",
        "confirm-funding",
        "--operator",
        "admin",
        "--wallet",
        HALT_WALLET,
        "--reason",
        "review",
        "--anchor-id",
        HALT_WALLET,
        "--amount",
        "d=20",
    ]
    result = CliRunner().invoke(app, args, env={"COLUMNS": "200", "NO_COLOR": "1", "TERM": "dumb"})
    rendered = " ".join(Text.from_ansi(result.output).plain.replace("│", "").split())
    assert result.exit_code == 2 and "No such option: --amount" in rendered


def test_bad_wallet_and_redacted_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Return nonzero without leaking credentials.

    Given an invalid id or a broken store,
    When invoked,
    Then return nonzero without leaking credentials.
    """
    bad = CliRunner().invoke(
        app, ["live-loss", "seal", "--wallet", "bad", "--operator", "admin", "--reason", "review"]
    )
    assert bad.exit_code == 1 and "public id" in bad.output
    monkeypatch.setattr(
        live_loss, "get_bootstrap_settings", MagicMock(side_effect=RuntimeError("secret"))
    )
    failure = CliRunner().invoke(app, ["live-loss", "status"])
    assert (
        failure.exit_code == 1
        and "RuntimeError" in failure.output
        and "secret" not in failure.output
    )


@pytest.mark.parametrize("action", ["seal", "re-anchor"])
def test_withdrawal_help_explains_required_review(action: str) -> None:
    """Make the settlement check discoverable.

    Given a human starting a budget,
    When asking for help,
    Then explain the required independent Kraken check.
    """
    help_text = CliRunner().invoke(
        app,
        ["live-loss", action, "--help"],
        env={"COLUMNS": "200", "NO_COLOR": "1", "TERM": "dumb"},
    )
    assert help_text.exit_code == 0
    rendered = " ".join(Text.from_ansi(help_text.output).plain.replace("│", "").split())
    assert "--confirm-no-pending-withdrawals" in rendered
    assert "Required after checking Kraken" in rendered
