"""Contracts for the plane-scoped candle retention policy configuration."""

from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta

import pytest

from snapper.application.retention.candle_policies import BATCH_ROWS_ENV_VAR
from snapper.application.retention.candle_policies import DEFAULT_FLAT_FOREX_RETAIN_DAYS
from snapper.application.retention.candle_policies import DEFAULT_FLAT_OTHER_RETAIN_DAYS
from snapper.application.retention.candle_policies import DEFAULT_MAX_LEAVES_PER_RUN
from snapper.application.retention.candle_policies import DEFAULT_MAX_ROWS_PER_RUN
from snapper.application.retention.candle_policies import DEFAULT_MIN_ROOT_FREE_GIB
from snapper.application.retention.candle_policies import DEFAULT_REAL_RETAIN_DAYS
from snapper.application.retention.candle_policies import DEFAULT_SWEEP_BATCH_ROWS
from snapper.application.retention.candle_policies import DISABLED_ENV_VAR
from snapper.application.retention.candle_policies import ENV_VARS
from snapper.application.retention.candle_policies import FLAT_FOREX_DAYS_ENV_VAR
from snapper.application.retention.candle_policies import FLAT_OTHER_DAYS_ENV_VAR
from snapper.application.retention.candle_policies import MAX_LEAVES_ENV_VAR
from snapper.application.retention.candle_policies import MAX_ROWS_ENV_VAR
from snapper.application.retention.candle_policies import MAX_SWEEP_BATCH_ROWS
from snapper.application.retention.candle_policies import MIN_ROOT_FREE_GIB_ENV_VAR
from snapper.application.retention.candle_policies import REAL_DAYS_ENV_VAR
from snapper.application.retention.candle_policies import CandlePlane
from snapper.application.retention.candle_policies import CandlePlanePolicy
from snapper.application.retention.candle_policies import CandleRetentionMechanism
from snapper.application.retention.candle_policies import build_candle_policies
from snapper.application.retention.candle_policies import load_candle_policies
from snapper.application.retention.candle_policies import require_present_anchor
from snapper.application.retention.candle_policies import resolve_disabled
from snapper.application.retention.candle_policies import resolve_positive_int
from snapper.application.retention.candle_policies import retention_cutoff
from snapper.application.retention.candle_policies import validate_candle_policies
from snapper.config.env_contract import KNOWN_ENV_KEYS


class TestResolvePositiveInt:
    """Coercion of an env-var string to a positive integer."""

    def test_unset_falls_back(self) -> None:
        """An unset value uses the default."""
        assert resolve_positive_int(None, 7) == 7

    def test_blank_falls_back(self) -> None:
        """A whitespace-only value uses the default."""
        assert resolve_positive_int("   ", 7) == 7

    def test_unparseable_falls_back(self) -> None:
        """A non-numeric value uses the default rather than raising."""
        assert resolve_positive_int("thirty", 7) == 7

    def test_zero_falls_back(self) -> None:
        """Zero is refused so a typo cannot disable a horizon."""
        assert resolve_positive_int("0", 7) == 7

    def test_negative_falls_back(self) -> None:
        """A negative value is refused."""
        assert resolve_positive_int("-3", 7) == 7

    def test_positive_wins(self) -> None:
        """A usable positive value overrides the default."""
        assert resolve_positive_int("31", 7) == 31


class TestResolveDisabled:
    """Parsing of the candle-retention kill switch."""

    @pytest.mark.parametrize("raw", ["1", "true", "TRUE", " yes "])
    def test_truthy_values(self, raw: str) -> None:
        """Every documented truthy spelling parks retention."""
        assert resolve_disabled(raw) is True

    @pytest.mark.parametrize("raw", [None, "", "no", "false", "off"])
    def test_falsy_values(self, raw: str | None) -> None:
        """Everything else leaves retention armed."""
        assert resolve_disabled(raw) is False


class TestBuildCandlePolicies:
    """Assembly and ordering of the three plane policies."""

    def test_covers_every_plane_in_execution_order(self) -> None:
        """FX flats run first so a spent row budget never starves them."""
        policies = build_candle_policies(
            flat_forex_days=120,
            flat_other_days=7,
            real_days=730,
        )
        assert [policy.plane for policy in policies] == [
            CandlePlane.FLAT_FOREX,
            CandlePlane.FLAT_OTHER,
            CandlePlane.REAL,
        ]

    def test_assigns_the_mechanism_each_plane_can_actually_use(self) -> None:
        """Flat planes delete rows; the real plane detaches leaves."""
        policies = build_candle_policies(
            flat_forex_days=120,
            flat_other_days=7,
            real_days=730,
        )
        mechanisms = {policy.plane: policy.mechanism for policy in policies}
        assert mechanisms[CandlePlane.FLAT_FOREX] is CandleRetentionMechanism.ROW_DELETE
        assert mechanisms[CandlePlane.FLAT_OTHER] is CandleRetentionMechanism.ROW_DELETE
        assert mechanisms[CandlePlane.REAL] is CandleRetentionMechanism.LEAF_DETACH

    def test_rejects_inverted_horizons_at_build_time(self) -> None:
        """A build that violates the ordering invariant refuses immediately."""
        with pytest.raises(ValueError, match="flat_other"):
            build_candle_policies(flat_forex_days=7, flat_other_days=120, real_days=730)


class TestValidateCandlePolicies:
    """The two orderings retention refuses to run without."""

    @staticmethod
    def _policies(
        flat_forex_days: int = 120,
        flat_other_days: int = 7,
        real_days: int = 730,
    ) -> tuple[CandlePlanePolicy, ...]:
        """Build a policy tuple without running validation twice."""
        return (
            CandlePlanePolicy(
                plane=CandlePlane.FLAT_FOREX,
                retain_days=flat_forex_days,
                mechanism=CandleRetentionMechanism.ROW_DELETE,
            ),
            CandlePlanePolicy(
                plane=CandlePlane.FLAT_OTHER,
                retain_days=flat_other_days,
                mechanism=CandleRetentionMechanism.ROW_DELETE,
            ),
            CandlePlanePolicy(
                plane=CandlePlane.REAL,
                retain_days=real_days,
                mechanism=CandleRetentionMechanism.LEAF_DETACH,
            ),
        )

    def test_accepts_the_shipped_defaults(self) -> None:
        """The documented defaults satisfy both orderings."""
        validate_candle_policies(
            self._policies(
                flat_forex_days=DEFAULT_FLAT_FOREX_RETAIN_DAYS,
                flat_other_days=DEFAULT_FLAT_OTHER_RETAIN_DAYS,
                real_days=DEFAULT_REAL_RETAIN_DAYS,
            )
        )

    def test_rejects_a_duplicated_plane(self) -> None:
        """Two rules for one plane make the run order undefined."""
        policies = self._policies()
        with pytest.raises(ValueError, match="exactly one policy per plane"):
            validate_candle_policies((policies[0], policies[0], policies[2]))

    def test_rejects_a_missing_plane(self) -> None:
        """A plane with no rule would silently never expire."""
        policies = self._policies()
        with pytest.raises(ValueError, match="exactly one policy per plane"):
            validate_candle_policies((policies[0], policies[1]))

    def test_rejects_a_non_positive_horizon(self) -> None:
        """A zero-day horizon would delete today's own bars."""
        policies = self._policies()
        broken = (replace(policies[0], retain_days=0), policies[1], policies[2])
        with pytest.raises(ValueError, match="positive number of days"):
            validate_candle_policies(broken)

    def test_rejects_generic_flats_outliving_forex_flats(self) -> None:
        """Inverting the flat planes deletes the conversion evidence."""
        with pytest.raises(ValueError, match="flat_other=120d above flat_forex=7d"):
            validate_candle_policies(self._policies(flat_forex_days=7, flat_other_days=120))

    def test_rejects_flats_outliving_the_leaf_that_holds_them(self) -> None:
        """A leaf detach removes flats too, so flat <= real is a hard bound."""
        with pytest.raises(ValueError, match="flat_forex=800d above real=730d"):
            validate_candle_policies(self._policies(flat_forex_days=800, flat_other_days=7))


class TestLoadCandlePolicies:
    """Reading the horizons out of the process environment."""

    def test_defaults_when_unset(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """An untouched environment yields the shipped defaults."""
        for name in (FLAT_FOREX_DAYS_ENV_VAR, FLAT_OTHER_DAYS_ENV_VAR, REAL_DAYS_ENV_VAR):
            monkeypatch.delenv(name, raising=False)
        policies = {policy.plane: policy.retain_days for policy in load_candle_policies()}
        assert policies[CandlePlane.FLAT_FOREX] == DEFAULT_FLAT_FOREX_RETAIN_DAYS
        assert policies[CandlePlane.FLAT_OTHER] == DEFAULT_FLAT_OTHER_RETAIN_DAYS
        assert policies[CandlePlane.REAL] == DEFAULT_REAL_RETAIN_DAYS

    def test_operator_overrides_are_honoured(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Every horizon is operator-controlled."""
        monkeypatch.setenv(FLAT_FOREX_DAYS_ENV_VAR, "200")
        monkeypatch.setenv(FLAT_OTHER_DAYS_ENV_VAR, "14")
        monkeypatch.setenv(REAL_DAYS_ENV_VAR, "1000")
        policies = {policy.plane: policy.retain_days for policy in load_candle_policies()}
        assert policies[CandlePlane.FLAT_FOREX] == 200
        assert policies[CandlePlane.FLAT_OTHER] == 14
        assert policies[CandlePlane.REAL] == 1000

    def test_inverted_overrides_refuse_loudly(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """A misconfigured .env fails at load, not mid-delete."""
        monkeypatch.setenv(FLAT_FOREX_DAYS_ENV_VAR, "3")
        monkeypatch.setenv(FLAT_OTHER_DAYS_ENV_VAR, "90")
        monkeypatch.setenv(REAL_DAYS_ENV_VAR, "730")
        with pytest.raises(ValueError, match="flat_other"):
            load_candle_policies()


class TestRetentionCutoff:
    """The exclusive eligibility boundary shared with the partition module."""

    def test_retains_the_whole_configured_window(self) -> None:
        """``today - retain_days`` is the first RETAINED day."""
        policy = CandlePlanePolicy(
            plane=CandlePlane.FLAT_OTHER,
            retain_days=7,
            mechanism=CandleRetentionMechanism.ROW_DELETE,
        )
        assert retention_cutoff(date(2026, 8, 27), policy) == date(2026, 8, 20)

    def test_one_day_horizon_keeps_yesterday(self) -> None:
        """A one-day horizon still keeps yesterday's bars."""
        policy = CandlePlanePolicy(
            plane=CandlePlane.FLAT_OTHER,
            retain_days=1,
            mechanism=CandleRetentionMechanism.ROW_DELETE,
        )
        assert retention_cutoff(date(2026, 8, 27), policy) == date(2026, 8, 26)


class TestRequirePresentAnchor:
    """The refusal that keeps an operator's date from outrunning the clock."""

    def test_today_is_accepted(self) -> None:
        """The honest anchor is the normal case and must pass."""
        require_present_anchor(datetime.now(UTC).date())

    def test_a_past_anchor_is_accepted(self) -> None:
        """Replaying an interrupted run can only ever retain more."""
        require_present_anchor(datetime.now(UTC).date() - timedelta(days=400))

    def test_tomorrow_is_refused(self) -> None:
        """One day ahead already shortens every horizon by a day."""
        with pytest.raises(ValueError, match="future anchor"):
            require_present_anchor(datetime.now(UTC).date() + timedelta(days=1))

    def test_the_refusal_names_both_dates(self) -> None:
        """An operator must see what they asked for and what the clock says."""
        future = datetime.now(UTC).date() + timedelta(days=365)
        with pytest.raises(ValueError, match=future.isoformat()):
            require_present_anchor(future)


class TestEnvContractRegistration:
    """Every env var this subsystem reads must be an allowlisted key."""

    def test_all_candle_retention_keys_are_known(self) -> None:
        """A key missing from the contract would fail .env validation."""
        assert ENV_VARS <= KNOWN_ENV_KEYS

    def test_contract_names_every_documented_knob(self) -> None:
        """The allowlist and the module's own constants cannot drift."""
        assert (
            frozenset(
                {
                    FLAT_FOREX_DAYS_ENV_VAR,
                    FLAT_OTHER_DAYS_ENV_VAR,
                    REAL_DAYS_ENV_VAR,
                    BATCH_ROWS_ENV_VAR,
                    MAX_ROWS_ENV_VAR,
                    MAX_LEAVES_ENV_VAR,
                    DISABLED_ENV_VAR,
                    MIN_ROOT_FREE_GIB_ENV_VAR,
                }
            )
            == ENV_VARS
        )

    def test_operational_defaults_are_bounded(self) -> None:
        """The batch, ceiling and free-space defaults stay positive."""
        assert DEFAULT_SWEEP_BATCH_ROWS > 0
        assert DEFAULT_MAX_ROWS_PER_RUN > DEFAULT_SWEEP_BATCH_ROWS
        assert DEFAULT_MAX_LEAVES_PER_RUN > 0
        assert DEFAULT_MIN_ROOT_FREE_GIB == 50

    def test_the_shipped_batch_default_is_within_its_own_ceiling(self) -> None:
        """A default the engine would refuse would break every unconfigured run.

        The batch size is the delete statement's bind-parameter count, so
        the ceiling exists to stay inside the backend's variable limit —
        999 on SQLite builds before 3.32. A default above it would fail
        on the first batch of any host with an older SQLite.
        """
        assert DEFAULT_SWEEP_BATCH_ROWS <= MAX_SWEEP_BATCH_ROWS
        assert MAX_SWEEP_BATCH_ROWS <= 999
