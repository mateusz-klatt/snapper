"""Minimum release age shared by every ``make refresh`` step.

A refresh never adopts a release younger than ``MIN_RELEASE_AGE_DAYS``. The
same window already applies elsewhere:

- Dependabot: ``cooldown.default-days: 2`` in ``.github/dependabot.yml``.
- Frontend installs: ``minimumReleaseAge: 2880`` minutes in the frontend's
  ``pnpm-workspace.yaml``.

So a local refresh, a Dependabot pull request and a frontend install all agree
on which versions are eligible. A compromised release is usually caught and
yanked within hours, so the two-day wait keeps it out of the lock files.

The window is counted in whole days, the unit every tool takes:

- Poetry's ``solver.min-release-age`` (environment variable
  ``POETRY_SOLVER_MIN_RELEASE_AGE``);
- pip's ``--uploaded-prior-to P<n>D``;
- npm-check-updates' ``--cooldown <n>``.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import Final

MIN_RELEASE_AGE_DAYS: Final = 2


def release_cutoff(now: datetime | None = None) -> datetime:
    """Return the latest upload time a release may have and still be adopted.

    Args:
        now: Reference instant. Defaults to the current UTC time.

    Returns:
        The timezone-aware instant ``MIN_RELEASE_AGE_DAYS`` before ``now``.
    """
    reference = now if now is not None else datetime.now(tz=UTC)
    return reference - timedelta(days=MIN_RELEASE_AGE_DAYS)


def npm_before(now: datetime | None = None) -> str:
    """Return the cutoff as the ISO 8601 UTC instant npm's ``--before`` takes.

    Args:
        now: Reference instant. Defaults to the current UTC time.

    Returns:
        The cutoff in whole seconds, such as ``2026-12-14T08:00:30Z``.
    """
    return release_cutoff(now).astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_timestamp(text: str) -> datetime | None:
    """Parse an ISO 8601 timestamp, as written by PyPI and the GitHub API.

    A trailing ``Z`` is accepted. A value without a zone is read as UTC, so a
    naive timestamp can still be compared with the cutoff.

    Args:
        text: The timestamp text.

    Returns:
        A timezone-aware datetime, or ``None`` when the text is not a timestamp.
    """
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed
