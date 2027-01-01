"""Tests for partitioning fields on :class:`BootstrapSettingsLoader`.

Bootstrap fields verify env-var round-trip only. The parsing contract
for ``coordinator_outbox_max_scan_rows`` (``str | None`` on bootstrap →
``int | None`` on ``AppSettings``) lives in
``tests/config/test_app_settings.py``.
"""

from pathlib import Path
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.core.types import ProcessAutostartProfileEnum


def test_managed_worker_skips_file_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    """Load only the managed worker's supplied settings.

    Given: A managed worker environment with canonical database settings.
    When: Bootstrap validates its configuration.
    Then: The deployment file validator is bypassed and the worker retains its own database URL.

    Args:
        monkeypatch: Fixture for the worker environment and file-validation spy.
    """
    validate = Mock()
    monkeypatch.setattr("snapper.config.bootstrap.validate_env_file", validate)
    monkeypatch.setenv("SNAPPER_MANAGED_BACKTEST_WORKER", "1")
    monkeypatch.setenv("DB_URL", "sqlite+aiosqlite:///:memory:")
    settings = BootstrapSettingsLoader(_env_file=None)
    assert settings.db_url == "sqlite+aiosqlite:///:memory:"
    validate.assert_not_called()


class TestSnapperEnvironment:
    """``SNAPPER_ENV`` controls production secret hardening."""

    def test_default_is_development(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """The loader defaults to the development environment."""
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("SNAPPER_ENV", raising=False)
        loader = BootstrapSettingsLoader()
        assert loader.snapper_env == "development"
        assert loader.requires_explicit_secrets is False

    def test_env_normalizes_supported_value(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Supported values are normalized to lowercase."""
        monkeypatch.setenv("SNAPPER_ENV", "TEST")
        loader = BootstrapSettingsLoader()
        assert loader.snapper_env == "test"

    def test_invalid_env_value_rejected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Unknown environment labels fail validation."""
        monkeypatch.setenv("SNAPPER_ENV", "prd")
        with pytest.raises(ValidationError, match="SNAPPER_ENV"):
            BootstrapSettingsLoader()

    def test_production_rejects_default_master_password(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Production-like environments refuse the development master password."""
        monkeypatch.chdir(tmp_path)
        with pytest.raises(ValidationError, match="MASTER_PASSWORD"):
            BootstrapSettingsLoader(SNAPPER_ENV="production")

    def test_production_accepts_custom_master_password(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A custom master password satisfies the production secret gate."""
        monkeypatch.chdir(tmp_path)
        loader = BootstrapSettingsLoader(
            SNAPPER_ENV="production",
            MASTER_PASSWORD="custom-master-password",
        )
        assert loader.snapper_env == "production"
        assert loader.requires_explicit_secrets is True


class TestCoordinatorInstanceId:
    """``SNAPPER_COORDINATOR_INSTANCE_ID`` env round-trip."""

    def test_default_is_zero(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Default ``coordinator_instance_id`` is ``0`` (single-instance)."""
        monkeypatch.delenv("SNAPPER_COORDINATOR_INSTANCE_ID", raising=False)
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_instance_id == 0

    def test_env_overrides_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Setting the env var changes the loaded value."""
        monkeypatch.setenv("SNAPPER_COORDINATOR_INSTANCE_ID", "3")
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_instance_id == 3


class TestMCPOAuthBootstrap:
    """MCP OAuth bootstrap settings remain dark and canonical by default."""

    def test_defaults_keep_oauth_dark_with_local_canonical_urls(self, tmp_path: Path) -> None:
        """Verify safe local defaults do not expose OAuth.

        Given no environment file or explicit MCP OAuth variables,
        When bootstrap settings are loaded,
        Then OAuth is disabled and canonical local URLs and lifetimes are used.
        """
        loader = BootstrapSettingsLoader(_env_file=None)
        assert loader.mcp_oauth_enabled is False
        assert loader.mcp_oauth_account_discovery_client_id == ""
        assert loader.mcp_public_resource_url == "http://localhost:8000/api/mcp"
        assert loader.mcp_oauth_issuer == "http://localhost:8000/api/mcp"
        assert loader.mcp_oauth_access_token_ttl_seconds == 900
        assert loader.mcp_oauth_refresh_token_ttl_days == 90
        assert loader.mcp_oauth_code_ttl_seconds == 120
        assert loader.mcp_oauth_request_ttl_seconds == 300

    @pytest.mark.parametrize(
        "url",
        [
            "snapper.ch/api/mcp",
            "ftp://snapper.ch/api/mcp",
            "https://snapper.ch/api/mcp/",
            "https://snapper.ch/api/mcp?tenant=x",
            "https://snapper.ch/api/mcp#fragment",
        ],
    )
    def test_noncanonical_oauth_urls_are_rejected(self, url: str) -> None:
        """Verify exact issuer/resource comparison cannot be misconfigured.

        Given a relative, unsupported, slash-suffixed, queried, or fragmented URL,
        When it is supplied as the OAuth issuer,
        Then bootstrap validation rejects it before the server builds routes.
        """
        with pytest.raises(ValidationError, match="MCP OAuth URLs"):
            BootstrapSettingsLoader(_env_file=None, MCP_OAUTH_ISSUER=url)

    def test_explicit_oauth_values_round_trip(self) -> None:
        """Verify production-shaped OAuth bootstrap values survive parsing.

        Given exact HTTPS issuer/resource values and custom TTLs and hosts,
        When bootstrap settings are loaded,
        Then every value remains available without trailing-slash normalization.
        """
        loader = BootstrapSettingsLoader(
            _env_file=None,
            MCP_OAUTH_ENABLED=True,
            MCP_PUBLIC_RESOURCE_URL="https://snapper.ch/api/mcp",
            MCP_OAUTH_ISSUER="https://snapper.ch/api/mcp",
            MCP_OAUTH_ACCESS_TOKEN_TTL_SECONDS=600,
            MCP_OAUTH_REFRESH_TOKEN_TTL_DAYS=30,
            MCP_ALLOWED_HOSTS="snapper.ch,api.snapper.ch",
        )
        assert loader.mcp_oauth_enabled is True
        assert loader.mcp_public_resource_url == "https://snapper.ch/api/mcp"
        assert loader.mcp_oauth_access_token_ttl_seconds == 600
        assert loader.mcp_oauth_refresh_token_ttl_days == 30
        assert loader.mcp_allowed_hosts == "snapper.ch,api.snapper.ch"

    def test_dynamic_client_registration_flag_fails_startup(self) -> None:
        """Verify an unsupported DCR flag cannot silently publish a register endpoint.

        Given MCP_OAUTH_DCR_ENABLED=true while dynamic registration is unimplemented,
        When bootstrap settings are loaded,
        Then validation refuses to start instead of ignoring the flag.
        """
        with pytest.raises(ValidationError, match="MCP_OAUTH_DCR_ENABLED"):
            BootstrapSettingsLoader(_env_file=None, MCP_OAUTH_DCR_ENABLED=True)


class TestCoordinatorInstanceCount:
    """``SNAPPER_COORDINATOR_INSTANCE_COUNT`` env round-trip."""

    def test_default_is_one(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Default ``coordinator_instance_count`` is ``1``."""
        monkeypatch.delenv("SNAPPER_COORDINATOR_INSTANCE_COUNT", raising=False)
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_instance_count == 1

    def test_env_overrides_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Setting the env var changes the loaded value."""
        monkeypatch.setenv("SNAPPER_COORDINATOR_INSTANCE_COUNT", "4")
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_instance_count == 4


class TestCoordinatorOutboxMaxScanRowsRaw:
    """Raw ``str | None`` round-trip on the bootstrap field.

    Parsing to ``int | None`` + invalid-value ``ValueError`` lives on
    ``AppSettings.coordinator_outbox_max_scan_rows`` — see
    :mod:`tests.config.test_app_settings`.
    """

    def test_default_is_string_1000(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The bootstrap default is the string literal ``"1000"``."""
        monkeypatch.delenv("SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS", raising=False)
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_outbox_max_scan_rows == "1000"

    def test_env_passes_through_unbounded_sentinel(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``"unbounded"`` is accepted verbatim (parsed by AppSettings)."""
        monkeypatch.setenv("SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS", "unbounded")
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_outbox_max_scan_rows == "unbounded"

    def test_env_passes_through_empty_sentinel(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``""`` is accepted verbatim (parsed by AppSettings)."""
        monkeypatch.setenv("SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS", "")
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_outbox_max_scan_rows == ""

    def test_env_passes_through_none_sentinel(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``"none"`` is accepted verbatim (parsed by AppSettings)."""
        monkeypatch.setenv("SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS", "none")
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_outbox_max_scan_rows == "none"

    def test_env_passes_through_custom_int_string(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Custom numeric strings survive round-trip unchanged."""
        monkeypatch.setenv("SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS", "50")
        loader = BootstrapSettingsLoader()
        assert loader.coordinator_outbox_max_scan_rows == "50"


class TestProcessAutostartProfile:
    """``PROCESS_AUTOSTART_PROFILE`` env round-trip and validation."""

    def test_default_is_all(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Default profile is ``ALL`` (single-container / dev)."""
        monkeypatch.delenv("PROCESS_AUTOSTART_PROFILE", raising=False)
        loader = BootstrapSettingsLoader()
        assert loader.process_autostart_profile is ProcessAutostartProfileEnum.ALL

    def test_env_overrides_to_api(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``api`` selects the backend (publishers excluded) profile."""
        monkeypatch.setenv("PROCESS_AUTOSTART_PROFILE", "api")
        loader = BootstrapSettingsLoader()
        assert loader.process_autostart_profile is ProcessAutostartProfileEnum.API

    def test_local_is_explicit_opt_in(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Select local startup through the environment.

        Given: an explicit LOCAL profile in the environment,
        When: bootstrap settings are loaded,
        Then: the launcher receives the LOCAL enum member.
        """
        monkeypatch.setenv("PROCESS_AUTOSTART_PROFILE", "local")
        loader = BootstrapSettingsLoader()
        assert loader.process_autostart_profile is ProcessAutostartProfileEnum.LOCAL

    def test_env_overrides_to_feed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """``feed`` selects the publishers-only feed-container profile."""
        monkeypatch.setenv("PROCESS_AUTOSTART_PROFILE", "feed")
        loader = BootstrapSettingsLoader()
        assert loader.process_autostart_profile is ProcessAutostartProfileEnum.FEED

    def test_invalid_value_rejected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An unknown profile string fails validation at load time."""
        monkeypatch.setenv("PROCESS_AUTOSTART_PROFILE", "bogus")
        with pytest.raises(ValidationError):
            BootstrapSettingsLoader()


class TestZmqBrokerBindEndpoints:
    """``ZMQ_BROKER_BIND_X{SUB,PUB}`` env round-trip (default empty)."""

    def test_defaults_are_empty(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Both bind endpoints default to empty (fall back to connect)."""
        monkeypatch.delenv("ZMQ_BROKER_BIND_XSUB", raising=False)
        monkeypatch.delenv("ZMQ_BROKER_BIND_XPUB", raising=False)
        loader = BootstrapSettingsLoader()
        assert loader.zmq_broker_bind_xsub == ""
        assert loader.zmq_broker_bind_xpub == ""

    def test_env_overrides_bind_endpoints(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """The bind endpoints load from their env vars."""
        monkeypatch.setenv("ZMQ_BROKER_BIND_XSUB", "tcp://0.0.0.0:7500")
        monkeypatch.setenv("ZMQ_BROKER_BIND_XPUB", "tcp://0.0.0.0:7501")
        loader = BootstrapSettingsLoader()
        assert loader.zmq_broker_bind_xsub == "tcp://0.0.0.0:7500"
        assert loader.zmq_broker_bind_xpub == "tcp://0.0.0.0:7501"


class TestPairedExecutionTimeouts:
    """Paired-execution timeout env validation."""

    @pytest.mark.parametrize(
        "env_name",
        ["PAIRED_EXECUTION_ASSEMBLY_TIMEOUT_S", "PAIRED_EXECUTION_FILL_TIMEOUT_S"],
    )
    @pytest.mark.parametrize("value", ["nan", "inf", "-inf"])
    def test_non_finite_env_value_rejected(
        self, monkeypatch: pytest.MonkeyPatch, env_name: str, value: str
    ) -> None:
        """Non-finite paired-execution timeout strings fail bootstrap validation."""
        monkeypatch.setenv(env_name, value)
        with pytest.raises(ValidationError, match="finite"):
            BootstrapSettingsLoader()


class TestTradeCommandDispatchTtl:
    """``TRADE_COMMAND_DISPATCH_TTL_S`` env round-trip."""

    def test_default_is_thirty_seconds(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Default TTL is 30s — below the engine's 60s in-flight valve."""
        monkeypatch.delenv("TRADE_COMMAND_DISPATCH_TTL_S", raising=False)
        loader = BootstrapSettingsLoader()
        assert loader.trade_command_dispatch_ttl_s == pytest.approx(30.0)

    def test_env_overrides_default(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Setting the env var changes the loaded value."""
        monkeypatch.setenv("TRADE_COMMAND_DISPATCH_TTL_S", "12.5")
        loader = BootstrapSettingsLoader()
        assert loader.trade_command_dispatch_ttl_s == pytest.approx(12.5)

    @pytest.mark.parametrize("value", ["nan", "inf", "-inf"])
    def test_non_finite_env_value_rejected(
        self, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        """Non-finite TTL strings fail bootstrap validation."""
        monkeypatch.setenv("TRADE_COMMAND_DISPATCH_TTL_S", value)
        with pytest.raises(ValidationError, match="finite"):
            BootstrapSettingsLoader()

    @pytest.mark.parametrize("value", ["0", "-12.5"])
    def test_non_positive_env_value_remains_allowed(
        self, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        """Zero and negative finite values retain the documented disable policy."""
        monkeypatch.setenv("TRADE_COMMAND_DISPATCH_TTL_S", value)
        loader = BootstrapSettingsLoader()
        assert loader.trade_command_dispatch_ttl_s == pytest.approx(float(value))


class TestBootstrapValidationErrorRedaction:
    """``BootstrapSettingsLoader`` validation errors never expose input values or secrets."""

    def test_unknown_env_key_hides_input_values_and_secret_fragments(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep .env secrets out of ValidationError str() and repr() on unknown keys.

        Given: A .env file containing synthetic MASTER_PASSWORD and DB_URL credentials
            alongside an unrecognized key,
        When: BootstrapSettingsLoader loads the .env file and fails validation,
        Then: str(exc) and repr(exc) retain the unknown-key diagnostic while containing
            no input_value field and no fragment of either secret.
        """
        master_secret = "synthetic-master-secret-94821"
        db_secret = "synthetic-db-password-77319"
        env_file = tmp_path / ".env"
        env_file.write_text(
            f"MASTER_PASSWORD={master_secret}\n"
            f"DB_URL=postgresql+asyncpg://snapper:{db_secret}@db.internal:5432/snapper\n"
            "UNKNOWN_SETTINGS_KEY_636=bad-value\n",
            encoding="utf-8",
        )
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("MASTER_PASSWORD", raising=False)
        monkeypatch.delenv("DB_URL", raising=False)
        with pytest.raises(ValidationError) as exc_info:
            BootstrapSettingsLoader()
        rendered = f"{exc_info.value}\n{exc_info.value!r}"
        assert "UNKNOWN_SETTINGS_KEY_636" in rendered
        assert "input_value" not in rendered
        for fragment in (
            master_secret,
            "master-secret",
            "94821",
            db_secret,
            "db-password",
            "77319",
        ):
            assert fragment not in rendered

    def test_invalid_field_and_model_validator_hide_input_values(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep field and model-level ValidationErrors free of input_value and secrets.

        Given: .env files triggering a field parsing error (SERVER_PORT) and an after
            model-validator error (MCP_OAUTH_DCR_ENABLED=true) while holding synthetic
            MASTER_PASSWORD and DB_URL secrets,
        When: BootstrapSettingsLoader validates each file,
        Then: Field/error diagnostics stay intact while str(exc) and repr(exc) leak
            neither input_value nor any secret fragment.
        """
        master_secret = "synthetic-prod-master-61234"
        db_secret = "synthetic-prod-dbpass-51987"
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("MASTER_PASSWORD", raising=False)
        monkeypatch.delenv("DB_URL", raising=False)
        monkeypatch.delenv("SERVER_PORT", raising=False)
        monkeypatch.delenv("SNAPPER_ENV", raising=False)
        monkeypatch.delenv("MCP_OAUTH_DCR_ENABLED", raising=False)

        env_file = tmp_path / ".env"
        env_file.write_text(
            f"MASTER_PASSWORD={master_secret}\n"
            f"DB_URL=postgresql+asyncpg://snapper:{db_secret}@db.internal:5432/snapper\n"
            "SERVER_PORT=not-a-valid-port\n",
            encoding="utf-8",
        )
        with pytest.raises(ValidationError) as field_exc:
            BootstrapSettingsLoader()
        field_rendered = f"{field_exc.value}\n{field_exc.value!r}"
        assert "SERVER_PORT" in field_rendered
        assert "int_parsing" in field_rendered
        assert "input_value" not in field_rendered
        for fragment in (
            master_secret,
            "prod-master",
            db_secret,
            "prod-dbpass",
            "not-a-valid-port",
        ):
            assert fragment not in field_rendered

        env_file.write_text(
            "SNAPPER_ENV=production\n"
            f"MASTER_PASSWORD={master_secret}\n"
            f"DB_URL=postgresql+asyncpg://snapper:{db_secret}@db.internal:5432/snapper\n"
            "MCP_OAUTH_DCR_ENABLED=true\n",
            encoding="utf-8",
        )
        with pytest.raises(ValidationError) as model_exc:
            BootstrapSettingsLoader()
        model_rendered = f"{model_exc.value}\n{model_exc.value!r}"
        assert "MCP_OAUTH_DCR_ENABLED" in model_rendered
        assert "input_value" not in model_rendered
        for fragment in (master_secret, "prod-master", db_secret, "prod-dbpass"):
            assert fragment not in model_rendered

    def test_invalid_snapper_env_hides_rejected_value_and_keeps_choices(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Keep rejected SNAPPER_ENV input out of ValidationError text while retaining choices.

        Given: A .env file with an invalid SNAPPER_ENV value and synthetic credentials,
        When: BootstrapSettingsLoader validates the environment,
        Then: str(exc) and repr(exc) list the supported choices without echoing the rejected
            value, input_value, or any secret fragment.
        """
        rejected_value = "unexpected-env-token-84102"
        master_secret = "synthetic-env-master-33109"
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("SNAPPER_ENV", raising=False)
        monkeypatch.delenv("MASTER_PASSWORD", raising=False)
        (tmp_path / ".env").write_text(
            f"SNAPPER_ENV={rejected_value}\nMASTER_PASSWORD={master_secret}\n",
            encoding="utf-8",
        )
        with pytest.raises(ValidationError) as exc_info:
            BootstrapSettingsLoader()
        rendered = f"{exc_info.value}\n{exc_info.value!r}"
        assert "SNAPPER_ENV must be one of" in rendered
        assert "development" in rendered
        assert "production" in rendered
        assert "input_value" not in rendered
        for fragment in (rejected_value, "84102", master_secret, "33109"):
            assert fragment not in rendered

    @pytest.mark.parametrize("env_key", ["MCP_OAUTH_ISSUER", "MCP_PUBLIC_RESOURCE_URL"])
    @pytest.mark.parametrize(
        "malformed_url",
        [
            "https://oauth-user:synthetic-oauth-secret-91827@\u2100.example/api/mcp",
            "https://oauth-user:synthetic-oauth-secret-91827@[invalid/api/mcp",
        ],
    )
    def test_malformed_mcp_oauth_url_hides_authority_and_secrets(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        env_key: str,
        malformed_url: str,
    ) -> None:
        """Keep raw authority and credentials out of ValidationError on malformed OAuth URLs.

        Given: A .env file containing synthetic credentials and a malformed MCP OAuth URL
            whose authority causes urllib.parse.urlparse to raise ValueError,
        When: BootstrapSettingsLoader validates the environment,
        Then: str(exc) and repr(exc) return only the static URL validation message without
            echoing the raw authority, input_value, or any secret fragment.
        """
        master_secret = "synthetic-oauth-master-44218"
        monkeypatch.chdir(tmp_path)
        monkeypatch.delenv("MCP_OAUTH_ISSUER", raising=False)
        monkeypatch.delenv("MCP_PUBLIC_RESOURCE_URL", raising=False)
        monkeypatch.delenv("MASTER_PASSWORD", raising=False)
        (tmp_path / ".env").write_text(
            f"{env_key}={malformed_url}\nMASTER_PASSWORD={master_secret}\n",
            encoding="utf-8",
        )
        with pytest.raises(ValidationError) as exc_info:
            BootstrapSettingsLoader()
        rendered = f"{exc_info.value}\n{exc_info.value!r}"
        assert "MCP OAuth URLs must be absolute HTTP(S) URLs" in rendered
        assert "input_value" not in rendered
        for fragment in (
            "oauth-user",
            "synthetic-oauth-secret-91827",
            "91827",
            "NFKC",
            "IPv6",
            master_secret,
            "44218",
        ):
            assert fragment not in rendered
