"""Tests for the minimum release age shared by every refresh step.

The window only protects us if every tool agrees on it. These tests pin the
cutoff arithmetic and the timestamp parsing, and check the constant against
the two places that repeat it in another syntax: Dependabot's cooldown and the
pip flag in the ``py-refresh`` recipe.
"""

import re
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from pathlib import Path
from typing import Final

import yaml

from scripts.release_age import MIN_RELEASE_AGE_DAYS
from scripts.release_age import npm_before
from scripts.release_age import parse_timestamp
from scripts.release_age import release_cutoff

_ROOT: Final = Path(__file__).resolve().parents[2]


class TestReleaseCutoff:
    """Cover the cutoff arithmetic."""

    def test_cutoff_is_the_window_before_the_reference(self) -> None:
        """The cutoff lies exactly the minimum age before the reference time.

        Given: A fixed reference instant,
        When: Computing the release cutoff,
        Then: It is MIN_RELEASE_AGE_DAYS earlier and keeps the UTC zone.
        """
        now = datetime(2026, 12, 15, 21, 30, tzinfo=UTC)
        assert release_cutoff(now) == now - timedelta(days=MIN_RELEASE_AGE_DAYS)

    def test_default_reference_is_now(self) -> None:
        """Without a reference the cutoff is computed from the current time.

        Given: No reference instant,
        When: Computing the release cutoff,
        Then: It falls between the window before the call and the window after.
        """
        before = datetime.now(tz=UTC) - timedelta(days=MIN_RELEASE_AGE_DAYS)
        cutoff = release_cutoff()
        after = datetime.now(tz=UTC) - timedelta(days=MIN_RELEASE_AGE_DAYS)
        assert before <= cutoff <= after


class TestNpmBefore:
    """Cover the cutoff written for npm's ``--before`` option."""

    def test_formats_the_cutoff_as_utc_seconds(self) -> None:
        """The cutoff is written as an ISO 8601 UTC instant npm accepts.

        Given: A fixed reference instant,
        When: Formatting npm's ``--before`` value,
        Then: It is the cutoff in whole seconds with a Z suffix.
        """
        now = datetime(2026, 12, 16, 8, 0, 30, 999, tzinfo=UTC)
        assert npm_before(now) == "2026-12-14T08:00:30Z"


class TestParseTimestamp:
    """Cover parsing of registry and GitHub timestamps."""

    def test_parses_a_zulu_timestamp(self) -> None:
        """A PyPI or GitHub timestamp with a trailing Z is read as UTC.

        Given: An ISO 8601 timestamp ending in Z,
        When: Parsing it,
        Then: The result is the same instant in UTC.
        """
        assert parse_timestamp("2026-12-15T19:35:02.123456Z") == datetime(
            2026, 12, 15, 19, 35, 2, 123456, tzinfo=UTC
        )

    def test_keeps_an_explicit_offset(self) -> None:
        """A timestamp with an offset keeps that offset.

        Given: An ISO 8601 timestamp with a +01:00 offset,
        When: Parsing it,
        Then: It compares equal to the matching UTC instant.
        """
        parsed = parse_timestamp("2026-12-15T20:00:00+01:00")
        assert parsed == datetime(2026, 12, 15, 19, 0, tzinfo=UTC)
        assert parsed is not None
        assert parsed.tzinfo == timezone(timedelta(hours=1))

    def test_reads_a_naive_timestamp_as_utc(self) -> None:
        """A timestamp without a zone is read as UTC so it stays comparable.

        Given: An ISO 8601 timestamp with no zone,
        When: Parsing it,
        Then: The result carries the UTC zone.
        """
        assert parse_timestamp("2026-12-15T19:00:00") == datetime(2026, 12, 15, 19, 0, tzinfo=UTC)

    def test_rejects_text_that_is_not_a_timestamp(self) -> None:
        """Unparseable text yields None instead of raising.

        Given: Text that is not an ISO 8601 timestamp,
        When: Parsing it,
        Then: None is returned.
        """
        assert parse_timestamp("yesterday") is None


class TestWindowAgreement:
    """Check that every place repeating the window agrees with the constant."""

    def test_every_dependabot_update_uses_the_same_cooldown(self) -> None:
        """Dependabot's cooldown equals the refresh window for every ecosystem.

        Given: The repository's Dependabot configuration,
        When: Reading each update entry's cooldown,
        Then: Every entry defaults to MIN_RELEASE_AGE_DAYS days.
        """
        config = yaml.safe_load((_ROOT / ".github" / "dependabot.yml").read_text(encoding="utf-8"))
        updates = config["updates"]
        assert updates
        assert {entry["cooldown"]["default-days"] for entry in updates} == {MIN_RELEASE_AGE_DAYS}

    def test_py_refresh_bootstraps_poetry_with_the_same_window(self) -> None:
        """The pip upgrade of Poetry in py-refresh uses the same window in days.

        Given: The Makefile's py-refresh recipe,
        When: Reading its pip upgrade of Poetry,
        Then: It passes --uploaded-prior-to P<MIN_RELEASE_AGE_DAYS>D.
        """
        makefile = (_ROOT / "Makefile").read_text(encoding="utf-8")
        recipe = re.search(r"^py-refresh:\n(?P<body>(?:\t.*\n)+)", makefile, re.MULTILINE)
        assert recipe is not None
        assert f"--uploaded-prior-to P{MIN_RELEASE_AGE_DAYS}D poetry" in recipe.group("body")
