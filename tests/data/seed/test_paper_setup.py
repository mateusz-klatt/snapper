"""Verify first-run paper setup against isolated, migrated SQLite databases."""

import json
from collections.abc import Iterator
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from io import StringIO
from pathlib import Path
from shutil import copy2
from unittest.mock import Mock
from uuid import uuid7

import bcrypt
import pytest
from alembic import command
from alembic.config import Config
from loguru import logger
from sqlalchemy import Connection
from sqlalchemy import create_engine
from sqlalchemy import insert
from sqlalchemy import select
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.pool import NullPool

from snapper.data.models import Base
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.seed.loader import _package_dir
from snapper.data.seed.loader import _require_fresh_database
from snapper.data.seed.loader import load_seed_profile
from snapper.data.seed.loader import run_paper_setup
from snapper.data.seed.loader import run_seed
from snapper.infrastructure.security.encryption import SettingsEncryptionService

_TABLES = (
    "users",
    "operators",
    "user_operator_memberships",
    "wallets",
    "wallet_credentials",
    "portfolio_reconciliation_method_configs",
    "settings",
    "symbols",
    "symbol_aliases",
    "symbol_exchange_capabilities",
    "instruments",
)


@pytest.fixture(scope="module")
def migrated_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Run the actual migrations once, without applying a seed profile."""
    path = tmp_path_factory.mktemp("paper-setup") / "template.db"
    config = Config(str(Path(__file__).resolve().parents[3] / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", f"sqlite:///{path}")
    command.upgrade(config, "head")
    return path


@pytest.fixture
def encryption(monkeypatch: pytest.MonkeyPatch) -> SettingsEncryptionService:
    """Use a test-only encryption key for both setup and credential verification."""
    service = SettingsEncryptionService("synthetic-paper-setup-key")
    monkeypatch.setattr("snapper.data.seed.loader.get_encryption_service", lambda: service)
    return service


@pytest.fixture
def setup_log() -> Iterator[StringIO]:
    """Capture setup messages without disturbing application logging sinks."""
    messages = StringIO()
    sink = logger.add(messages, level="TRACE", format="{message}")
    try:
        yield messages
    finally:
        logger.remove(sink)


@pytest.fixture
def paper_db(
    migrated_template: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    encryption: SettingsEncryptionService,
) -> Iterator[Connection]:
    """Point setup at a private copy and inspect it through a separate connection."""
    path = copy2(migrated_template, tmp_path / "paper.db")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DB_URL", f"sqlite+aiosqlite:///{path}")
    engine = create_engine(f"sqlite:///{path}", poolclass=NullPool)
    try:
        with engine.connect() as conn:
            yield conn
    finally:
        engine.dispose()


def _snapshot(conn: Connection) -> dict[str, list[tuple[object, ...]]]:
    """Capture complete seed rows, including hashes, ciphertext and provenance."""
    return {
        table: [tuple(row) for row in conn.execute(text(f"SELECT * FROM {table} ORDER BY id"))]
        for table in _TABLES
    }


@pytest.mark.parametrize("password", ["eight123", "é" * 36], ids=["eight-chars", "72-bytes"])
def test_paper_setup_uses_only_bundled_defaults(
    paper_db: Connection,
    tmp_path: Path,
    encryption: SettingsEncryptionService,
    password: str,
    setup_log: StringIO,
) -> None:
    """Bootstrap a single paper account at either password length boundary.

    Given: migration defaults and unusable local and proprietary dev profiles,
    When: paper setup runs with the operator's own password,
    Then: only the admin, default membership and paper wallet are created with live halted.
    """
    bundled = load_seed_profile("dev")
    defaults = _snapshot(paper_db)["settings"]
    assert defaults
    for folder in ("data/seed", "proprietary/data/seed"):
        directory = tmp_path / folder
        directory.mkdir(parents=True)
        (directory / "dev.toml").write_text("invalid TOML [", encoding="utf-8")

    run_paper_setup(password)

    assert password not in setup_log.getvalue()
    user = paper_db.execute(
        text("SELECT public_id, username, role, is_active, password_hash FROM users")
    ).one()
    assert (user.username, user.role, user.is_active) == ("admin", "admin", 1)
    assert bcrypt.checkpw(password.encode(), user.password_hash.encode())
    operator = paper_db.execute(text("SELECT public_id, label FROM operators")).one()
    assert operator.label == "default"
    membership = paper_db.execute(
        text("SELECT user_public_id, operator_public_id, is_primary FROM user_operator_memberships")
    ).one()
    assert membership == (user.public_id, operator.public_id, 1)
    wallet = paper_db.execute(text("SELECT public_id, label, is_paper FROM wallets")).one()
    assert (wallet.label, wallet.is_paper) == ("paper", 1)
    credential = paper_db.execute(
        text(
            "SELECT wallet_public_id, exchange, credential_type, encrypted_payload"
            " FROM wallet_credentials"
        )
    ).one()
    assert credential[:3] == (wallet.public_id, "paper", "paper")
    assert json.loads(encryption.decrypt(credential.encrypted_payload)) == {
        "initial_balance": "10000.0"
    }
    after = _snapshot(paper_db)
    assert not after["portfolio_reconciliation_method_configs"]
    assert all(row in after["settings"] for row in defaults)
    settings = {
        key: encryption.decrypt(value) if encrypted else value
        for key, value, encrypted in paper_db.execute(
            text("SELECT key, value, is_encrypted FROM settings")
        )
    }
    assert settings["live_trading_mode"] == "halted"
    assert {item.key: item.value for item in bundled.settings}.items() <= settings.items()


def test_paper_setup_resolves_only_seeded_kraken_spot_sources(paper_db: Connection) -> None:
    """Make the bundled spot symbols selectable without inventing trading evidence.

    Given the symbol catalog installed by migrations.
    When the first paper account is initialized.
    Then only Kraken cash identities appear, with no simulator mirrors, prices or grants.
    """
    before = _snapshot(paper_db)
    assert not before["instruments"]
    run_paper_setup("new-paper-account")

    after = _snapshot(paper_db)
    for table in ("symbols", "symbol_aliases", "symbol_exchange_capabilities"):
        assert after[table] == before[table]
    symbols = paper_db.execute(
        select(Symbol.native_symbol, Instrument.exchange, Instrument.source_exchange)
        .join(Instrument, Instrument.symbol_public_id == Symbol.public_id)
        .order_by(Symbol.native_symbol)
    ).all()
    expected = ["BTC-EUR", "BTC-USD", "ETH-BTC", "ETH-EUR", "ETH-USD", "EUR-USD"]
    assert symbols == [(name, "kraken", None) for name in expected]
    assert len(after["instruments"]) == len(expected)
    for table in (
        "instrument_specs",
        "candles",
        "ticks",
        "market_quote_funding_samples",
        "wallet_operator_scope_grants",
        "wallet_user_read_grants",
    ):
        assert paper_db.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one() == 0


def test_paper_setup_requires_current_seed_catalog(paper_db: Connection) -> None:
    """Exclude inactive, untradeable and externally curated identities.

    Given six seed products whose capability, alias or symbol disqualifies them.
    When setup reads the catalog.
    Then other aliases, other venues and historical evidence cannot qualify a product.
    """
    paper_db.execute(text("UPDATE symbols SET known_to=timestamp WHERE native_symbol='ETH-USD'"))
    paper_db.execute(text("UPDATE symbols SET asset_type='equity' WHERE native_symbol='ETH-EUR'"))
    paper_db.execute(
        text(
            "UPDATE symbol_aliases SET known_to=timestamp "
            "WHERE exchange='kraken' AND channel='rest' AND exchange_symbol='XXBTZUSD'"
        )
    )
    for name, change in (
        ("BTC-EUR", "source='updater'"),
        ("ETH-BTC", "can_trade=false"),
        ("EUR-USD", "known_to=timestamp"),
    ):
        paper_db.execute(
            text(
                f"UPDATE symbol_exchange_capabilities SET {change} WHERE exchange='kraken' "
                "AND symbol_public_id=(SELECT public_id FROM symbols WHERE native_symbol=:name)"
            ),
            {"name": name},
        )
    paper_db.commit()
    run_paper_setup("changed-paper-catalog")
    assert not _snapshot(paper_db)["instruments"]


def test_paper_setup_keeps_existing_and_retired_source_identities(paper_db: Connection) -> None:
    """Preserve both current curation and closed versions of an instrument.

    Given an active BTC-USD identity with mandatory review and a retired BTC-EUR identity.
    When the paper account is initialized.
    Then both records remain intact and neither key gets a new identity.
    """
    now = datetime.now(UTC)
    for name in ("BTC-USD", "BTC-EUR"):
        symbol = paper_db.scalar(select(Symbol.public_id).where(Symbol.native_symbol == name))
        existing = insert(Instrument).values(
            symbol_public_id=symbol,
            exchange="kraken",
            requires_ai_review=True,
            timestamp=now - timedelta(seconds=1),
            session_id=str(uuid7()),
            sequence_id=1,
        )
        if name == "BTC-EUR":
            existing = existing.values(known_to=now)
        paper_db.execute(existing)
    paper_db.commit()
    before = _snapshot(paper_db)["instruments"]
    run_paper_setup("preexisting-paper-catalog")
    after = _snapshot(paper_db)["instruments"]
    assert after[:2] == before
    assert len(after) == len(before) + 4
    assert len(set(paper_db.scalars(select(Instrument.symbol_public_id)))) == len(after)


def test_normal_seed_skips_source_instruments(paper_db: Connection) -> None:
    """Keep the one-time setup behavior out of ordinary profile seeding.

    Given the untouched migration catalog.
    When db-seed loads the packaged development profile.
    Then it leaves instrument creation to the regular catalog updater.
    """
    run_seed("dev")
    assert not _snapshot(paper_db)["instruments"]


@pytest.mark.parametrize("mode", ["enabled", "reduce_only"])
def test_unsafe_bundle_refuses_setup(
    paper_db: Connection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mode: str
) -> None:
    """Reject even the bundled profile if it permits live orders.

    Given: a package whose default trading mode is no longer halted,
    When: paper setup reads that package,
    Then: setup fails before changing the migrated database.
    """
    original = (_package_dir() / "dev.toml").read_text(encoding="utf-8")
    unsafe = original.replace('value = "halted"', f'value = "{mode}"')
    (tmp_path / "dev.toml").write_text(unsafe, encoding="utf-8")
    monkeypatch.setattr("snapper.data.seed.loader._package_dir", lambda: tmp_path)
    before = _snapshot(paper_db)
    with pytest.raises(ValueError, match="halted"):
        run_paper_setup("unsafe-bundle-password")
    assert _snapshot(paper_db) == before


def test_postgresql_locks_all_tables_before_checking_freshness() -> None:
    """Check that PostgreSQL first-use checks request a lock before reading any state.

    Given: a mock PostgreSQL connection reporting no live mode and no tenant rows,
    When: the setup transaction checks freshness,
    Then: its first statement locks all bootstrap tables against concurrent writes.
    """
    conn = Mock(spec=Connection)
    conn.dialect = Mock()
    conn.dialect.name = "postgresql"
    conn.execute.return_value.first.return_value = None
    conn.execute.return_value.scalar_one.return_value = 0

    _require_fresh_database(conn)

    conn.exec_driver_sql.assert_called_once()
    assert conn.method_calls[0][0] == "exec_driver_sql"
    statement = str(conn.exec_driver_sql.call_args.args[0])
    assert statement.startswith("LOCK TABLE ")
    assert statement.endswith(" IN SHARE ROW EXCLUSIVE MODE")
    tables = statement.removeprefix("LOCK TABLE ").removesuffix(" IN SHARE ROW EXCLUSIVE MODE")
    assert set(tables.split(", ")) == set(_TABLES)
    assert conn.execute.called


@pytest.mark.parametrize(
    "password",
    ["", "é" * 7, " \t" * 5, "x" * 73, "é" * 36 + "x", "change-me-after-first-login"],
    ids=["empty", "seven-chars", "whitespace", "73-ascii", "73-utf8", "demo"],
)
def test_invalid_password_leaves_no_changes(
    paper_db: Connection, password: str, setup_log: StringIO
) -> None:
    """Reject invalid inputs without disclosing the supplied password.

    Given: a database with migration defaults only,
    When: the password violates a length, content or demo-password rule,
    Then: setup fails without echoing the secret or persisting any rows.
    """
    before = _snapshot(paper_db)
    with pytest.raises(ValueError) as error:
        run_paper_setup(password)
    if password:
        assert password not in str(error.value)
        assert password not in setup_log.getvalue()
    assert _snapshot(paper_db) == before


@pytest.mark.parametrize(
    ("table", "fields"),
    [
        (
            "users",
            {
                "username": "other",
                "password_hash": "unused",
                "role": "viewer",
                "created_at": datetime.now(UTC),
            },
        ),
        ("operators", {"label": "other"}),
        ("wallets", {"label": "other", "is_paper": False}),
        (
            "user_operator_memberships",
            {"user_public_id": str(uuid7()), "operator_public_id": str(uuid7())},
        ),
        (
            "wallet_credentials",
            {
                "wallet_public_id": str(uuid7()),
                "exchange": "paper",
                "credential_type": "paper",
                "encrypted_payload": "unused",
            },
        ),
        (
            "portfolio_reconciliation_method_configs",
            {
                "wallet_public_id": str(uuid7()),
                "exchange": "kraken",
                "method": "spot_execution_replay",
            },
        ),
        ("settings", {"key": "live_trading_mode", "value": "enabled", "category": "risk"}),
        ("settings", {"key": "live_trading_mode", "value": "halted", "category": "risk"}),
    ],
)
def test_partial_database_refuses_setup(
    paper_db: Connection, table: str, fields: dict[str, object]
) -> None:
    """Protect an existing installation even when only one tenant row survives.

    Given: a single tenant record or explicitly configured live mode,
    When: an operator attempts paper setup,
    Then: no existing data is replaced and no additional accounts or defaults are inserted.
    """
    paper_db.execute(
        Base.metadata.tables[table]
        .insert()
        .values(session_id=str(uuid7()), sequence_id=1, timestamp=datetime.now(UTC), **fields)
    )
    paper_db.commit()
    before = _snapshot(paper_db)
    with pytest.raises(ValueError):
        run_paper_setup("new-admin-password")
    assert _snapshot(paper_db) == before


def test_retry_cannot_reset_admin(paper_db: Connection) -> None:
    """A second setup cannot reset the initial admin or rotate credentials.

    Given: a successfully initialized database,
    When: a second password is supplied,
    Then: setup refuses the retry and leaves every seeded value unchanged.
    """
    run_paper_setup("first-admin-password")
    before = _snapshot(paper_db)
    with pytest.raises(ValueError) as error:
        run_paper_setup("replacement-password")
    assert "replacement-password" not in str(error.value)
    assert _snapshot(paper_db) == before


@pytest.mark.parametrize("table", ["user_operator_memberships", "instruments"])
def test_setup_rolls_back_after_insert_failure(paper_db: Connection, table: str) -> None:
    """Roll back every prior insert when a membership or instrument fails.

    Given: a trigger rejecting an insert into the selected table,
    When: setup fails after inserting the admin,
    Then: all tenant, catalog and setting tables retain their original contents.
    """
    paper_db.execute(
        text(
            f"CREATE TRIGGER reject_insert AFTER INSERT ON {table} "
            "BEGIN SELECT RAISE(ABORT, 'insert failure'); END"
        )
    )
    paper_db.commit()
    before = _snapshot(paper_db)
    with pytest.raises(IntegrityError, match="insert failure") as error:
        run_paper_setup("rollback-password")
    assert "rollback-password" not in str(error.value)
    assert _snapshot(paper_db) == before
