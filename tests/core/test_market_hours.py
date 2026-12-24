"""Tests for :mod:`snapper.core.market_hours`.

Pins the shared CME closure calendar against the production candle
baseline. The schedule is Chicago wall time (16:00-17:00 CT daily
break, Friday 16:00 CT to Sunday 17:00 CT weekend), so the UTC
windows shift with US DST: 21:00-22:00 UTC in summer (CDT), one
hour later in winter (CST) — the original UTC-anchored helper got
winter wrong. Reference week: 2026-06-29 (Monday) through
2026-07-05 (Sunday), which includes the Independence Day observance
(July 3 halt at 12:00 CT = 17:00 UTC) that produced the 2026-07-03
false-positive watchdog warnings this calendar now suppresses.
"""

from datetime import UTC
from datetime import datetime
from datetime import timedelta
from datetime import timezone

import pytest

from snapper.core.market_hours import CME_HOLIDAY_CLOSURES
from snapper.core.market_hours import cme_closed_since
from snapper.core.market_hours import is_cme_closed
from snapper.core.market_hours import is_cme_group_contract
from snapper.core.market_hours import last_cme_reopen
from snapper.core.market_hours import next_cme_open


class TestIsCmeClosed:
    """Closure windows across the week, both boundary sides."""

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 6, 29, 20, 59, tzinfo=UTC), False),
            (datetime(2026, 6, 29, 21, 0, tzinfo=UTC), True),
            (datetime(2026, 6, 29, 21, 59, tzinfo=UTC), True),
            (datetime(2026, 6, 29, 22, 0, tzinfo=UTC), False),
            (datetime(2026, 7, 1, 12, 0, tzinfo=UTC), False),
            (datetime(2026, 7, 3, 16, 59, tzinfo=UTC), False),
            (datetime(2026, 7, 3, 17, 0, tzinfo=UTC), True),
            (datetime(2026, 7, 3, 20, 59, tzinfo=UTC), True),
            (datetime(2026, 7, 3, 21, 30, tzinfo=UTC), True),
            (datetime(2026, 7, 3, 22, 1, tzinfo=UTC), True),
            (datetime(2026, 7, 4, 12, 0, tzinfo=UTC), True),
            (datetime(2026, 7, 5, 21, 59, tzinfo=UTC), True),
            (datetime(2026, 7, 5, 22, 0, tzinfo=UTC), False),
        ],
    )
    def test_closure_windows_across_the_week(self, now_utc: datetime, expected: bool) -> None:
        """Closure verdict matches the venue schedule at each boundary.

        Given: Instants around the daily break, the Friday July 3
            early-close observance (halt 12:00 CT = 17:00 UTC), the
            Saturday full closure, and the Sunday reopen,
        When: ``is_cme_closed`` is evaluated,
        Then: It reports closed exactly inside the scheduled windows.
        """
        assert is_cme_closed(now_utc) is expected

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 1, 14, 21, 30, tzinfo=UTC), False),
            (datetime(2026, 1, 14, 22, 0, tzinfo=UTC), True),
            (datetime(2026, 1, 14, 22, 59, tzinfo=UTC), True),
            (datetime(2026, 1, 14, 23, 0, tzinfo=UTC), False),
        ],
    )
    def test_winter_break_is_one_utc_hour_later(self, now_utc: datetime, expected: bool) -> None:
        """Under CST the 16:00-17:00 CT break is 22:00-23:00 UTC.

        Given: Instants around the daily break on a winter Wednesday
            (2026-01-14, CST = UTC-6),
        When: ``is_cme_closed`` is evaluated,
        Then: The break lands one UTC hour later than in summer — the
            regression the old UTC-anchored 21:00-22:00 window carried.
        """
        assert is_cme_closed(now_utc) is expected

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 1, 19, 17, 59, tzinfo=UTC), False),
            (datetime(2026, 1, 19, 18, 0, tzinfo=UTC), True),
            (datetime(2026, 1, 19, 22, 59, tzinfo=UTC), True),
            (datetime(2026, 1, 19, 23, 0, tzinfo=UTC), False),
            (datetime(2026, 4, 3, 13, 14, tzinfo=UTC), False),
            (datetime(2026, 4, 3, 13, 15, tzinfo=UTC), True),
            (datetime(2026, 4, 4, 12, 0, tzinfo=UTC), True),
            (datetime(2026, 4, 5, 22, 0, tzinfo=UTC), False),
            (datetime(2026, 12, 24, 18, 14, tzinfo=UTC), False),
            (datetime(2026, 12, 24, 18, 15, tzinfo=UTC), True),
            (datetime(2026, 12, 24, 23, 30, tzinfo=UTC), True),
            (datetime(2026, 12, 25, 12, 0, tzinfo=UTC), True),
            (datetime(2026, 12, 27, 23, 0, tzinfo=UTC), False),
        ],
    )
    def test_holiday_closures(self, now_utc: datetime, expected: bool) -> None:
        """Holiday intervals overlay the weekly schedule.

        Given: MLK Monday (halt 12:00 CST = 18:00 UTC, same-day reopen
            17:00 CST = 23:00 UTC), Good Friday 2026 (abbreviated NFP
            session halting 08:15 CDT = 13:15 UTC, closed through the
            weekend), and Christmas Eve (halt 12:15 CST = 18:15 UTC
            with NO evening session, closed until Sunday 23:00 UTC),
        When: ``is_cme_closed`` is evaluated,
        Then: The curated closure intervals report exactly the venue's
            published windows.
        """
        assert is_cme_closed(now_utc) is expected

    def test_naive_datetime_is_assumed_utc(self) -> None:
        """A naive instant is interpreted as UTC wall time.

        Given: A naive Wednesday 21:30 (inside the daily break in UTC),
        When: ``is_cme_closed`` is evaluated,
        Then: The window verdict matches the aware-UTC equivalent.
        """
        assert is_cme_closed(datetime(2026, 7, 1, 21, 30)) is True

    def test_non_utc_timezone_is_converted(self) -> None:
        """An aware non-UTC instant is converted before window checks.

        Given: Wednesday 23:30 at UTC+2 (= 21:30 UTC, inside the break),
        When: ``is_cme_closed`` is evaluated,
        Then: It reports closed.
        """
        plus_two = timezone(timedelta(hours=2))
        assert is_cme_closed(datetime(2026, 7, 1, 23, 30, tzinfo=plus_two)) is True


class TestCmeClosedSince:
    """Start of the scheduled closure that contains the instant."""

    @pytest.mark.parametrize(
        "now_utc",
        [
            datetime(2026, 12, 18, 21, 59, 59, tzinfo=UTC),
            datetime(2026, 12, 20, 23, 0, tzinfo=UTC),
            datetime(2026, 12, 24, 18, 14, tzinfo=UTC),
        ],
    )
    def test_open_venue_has_no_closure(self, now_utc: datetime) -> None:
        """An open instant resolves to ``None``.

        Given: The last second before a Friday close, the Sunday reopen and the
            last minute before the Christmas Eve halt,
        When: ``cme_closed_since`` is evaluated,
        Then: There is no closure to report.
        """
        assert cme_closed_since(now_utc) is None

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 7, 1, 21, 0, tzinfo=UTC), datetime(2026, 7, 1, 21, 0, tzinfo=UTC)),
            (datetime(2026, 7, 1, 21, 59, tzinfo=UTC), datetime(2026, 7, 1, 21, 0, tzinfo=UTC)),
            (datetime(2026, 12, 22, 22, 40, tzinfo=UTC), datetime(2026, 12, 22, 22, tzinfo=UTC)),
            (datetime(2026, 12, 19, 12, 0, tzinfo=UTC), datetime(2026, 12, 18, 22, tzinfo=UTC)),
            (datetime(2026, 12, 20, 22, 59, tzinfo=UTC), datetime(2026, 12, 18, 22, tzinfo=UTC)),
            (datetime(2026, 1, 19, 22, 30, tzinfo=UTC), datetime(2026, 1, 19, 18, tzinfo=UTC)),
            (
                datetime(2026, 12, 24, 18, 20, tzinfo=UTC),
                datetime(2026, 12, 24, 18, 15, tzinfo=UTC),
            ),
            (datetime(2026, 12, 26, 9, 0, tzinfo=UTC), datetime(2026, 12, 24, 18, 15, tzinfo=UTC)),
        ],
    )
    def test_closure_resolves_to_its_start(self, now_utc: datetime, expected: datetime) -> None:
        """Every instant of a closure resolves to the halt that opened it.

        Given: Instants in the summer and winter daily breaks, in a weekend, in
            the MLK halt that runs into the daily break and in the Christmas
            closure that runs into the weekend,
        When: ``cme_closed_since`` is evaluated,
        Then: Touching and overlapping closures resolve to their first halt.
        """
        assert cme_closed_since(now_utc) == expected

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 11, 1, 12, 0, tzinfo=UTC), datetime(2026, 10, 30, 21, tzinfo=UTC)),
            (datetime(2026, 3, 8, 12, 0, tzinfo=UTC), datetime(2026, 3, 6, 22, tzinfo=UTC)),
        ],
    )
    def test_weekend_with_a_clock_change(self, now_utc: datetime, expected: datetime) -> None:
        """The halt keeps the UTC offset that was in force when it happened.

        Given: Sundays on which Chicago leaves and enters daylight saving time,
        When: ``cme_closed_since`` is evaluated,
        Then: The Friday 16:00 CT halt is converted with Friday's offset.
        """
        assert cme_closed_since(now_utc) == expected

    def test_every_holiday_halt_is_on_a_quarter_hour(self) -> None:
        """The curated table satisfies the grid that the lookup steps on.

        Given: The curated holiday closures,
        When: Each start is looked up at the instant it takes effect,
        Then: It lies on a quarter hour, so no start can be stepped over.
        """
        assert {start.minute % 15 for start, _end in CME_HOLIDAY_CLOSURES} == {0}

    def test_naive_datetime_is_assumed_utc(self) -> None:
        """A naive instant is interpreted as UTC wall time.

        Given: A naive Wednesday 21:30, inside the summer daily break,
        When: ``cme_closed_since`` is evaluated,
        Then: The start matches the aware-UTC equivalent.
        """
        assert cme_closed_since(datetime(2026, 7, 1, 21, 30)) == datetime(
            2026, 7, 1, 21, tzinfo=UTC
        )


class TestIsCmeGroupContract:
    """Contracts listed on a venue of the CME group."""

    @pytest.mark.parametrize(
        ("native_symbol", "expected"),
        [
            ("ESH7-CME", True),
            ("MBTZ6-CME", True),
            ("ZRH7-CBOT", True),
            ("CLG7-NYMEX", True),
            ("GCG7-COMEX", True),
            ("PBTCURZ0-BTNL", False),
            ("BTC-USD", False),
            ("", False),
        ],
    )
    def test_venue_suffix_decides(self, native_symbol: str, expected: bool) -> None:
        """Only the venue suffix counts, whatever hours the contract keeps.

        Given: Contracts of the four CME-group venues, one of them a crypto future
            that trades through weekends, a Bitnomial contract and names without a
            known venue,
        When: ``is_cme_group_contract`` is evaluated,
        Then: Everything outside the CME group is reported as not belonging to it.
        """
        assert is_cme_group_contract(native_symbol) is expected


class TestLastCmeReopen:
    """Most recent closed-to-open transition at or before the instant."""

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 7, 1, 12, 0, tzinfo=UTC), datetime(2026, 6, 30, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 1, 22, 0, tzinfo=UTC), datetime(2026, 7, 1, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 1, 23, 30, tzinfo=UTC), datetime(2026, 7, 1, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 3, 23, 0, tzinfo=UTC), datetime(2026, 7, 2, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 4, 12, 0, tzinfo=UTC), datetime(2026, 7, 2, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 5, 21, 0, tzinfo=UTC), datetime(2026, 7, 2, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 5, 22, 30, tzinfo=UTC), datetime(2026, 7, 5, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 6, 8, 0, tzinfo=UTC), datetime(2026, 7, 5, 22, 0, tzinfo=UTC)),
        ],
    )
    def test_reopen_boundaries(self, now_utc: datetime, expected: datetime) -> None:
        """Reopen resolution skips Friday and Saturday 22:00 boundaries.

        Given: Instants midweek, right at a reopen, during the weekend
            closure, and after the Sunday reopen,
        When: ``last_cme_reopen`` is evaluated,
        Then: It returns the most recent true closed-to-open 22:00 UTC
            boundary — Friday and Saturday 22:00 stay closed and are
            skipped back to Thursday.
        """
        assert last_cme_reopen(now_utc) == expected

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 7, 6, 8, 0, tzinfo=UTC), datetime(2026, 7, 5, 22, 0, tzinfo=UTC)),
            (datetime(2026, 1, 19, 19, 0, tzinfo=UTC), datetime(2026, 1, 18, 23, 0, tzinfo=UTC)),
            (datetime(2026, 1, 20, 8, 0, tzinfo=UTC), datetime(2026, 1, 19, 23, 0, tzinfo=UTC)),
            (datetime(2026, 12, 28, 12, 0, tzinfo=UTC), datetime(2026, 12, 27, 23, 0, tzinfo=UTC)),
            (datetime(2026, 4, 6, 8, 0, tzinfo=UTC), datetime(2026, 4, 5, 22, 0, tzinfo=UTC)),
            (datetime(2026, 1, 15, 8, 0, tzinfo=UTC), datetime(2026, 1, 14, 23, 0, tzinfo=UTC)),
        ],
    )
    def test_reopen_skips_holiday_closures_and_tracks_dst(
        self, now_utc: datetime, expected: datetime
    ) -> None:
        """Reopens resolve to 17:00 CT boundaries that actually open.

        Given: Instants after the July 3 observance, during and after
            MLK Monday (whose 23:00 UTC boundary IS a reopen), after the
            Christmas cluster (Thursday-Saturday evenings all closed),
            after Good Friday weekend, and on a plain winter morning,
        When: ``last_cme_reopen`` is evaluated,
        Then: The clamp lands on the venue's true reopen — 22:00 UTC in
            summer, 23:00 UTC in winter — skipping every 17:00 CT
            boundary swallowed by a holiday interval.
        """
        assert last_cme_reopen(now_utc) == expected

    def test_naive_datetime_is_assumed_utc(self) -> None:
        """A naive instant resolves the same reopen as its UTC twin.

        Given: A naive Monday 08:00 (after the Sunday reopen),
        When: ``last_cme_reopen`` is evaluated,
        Then: Sunday 22:00 UTC is returned as an aware datetime.
        """
        result = last_cme_reopen(datetime(2026, 7, 6, 8, 0))
        assert result == datetime(2026, 7, 5, 22, 0, tzinfo=UTC)
        assert result.tzinfo is not None


class TestNextCmeOpen:
    """Next closed-to-open transition at or after the instant."""

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 7, 1, 12, 0, tzinfo=UTC), datetime(2026, 7, 1, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 1, 21, 30, tzinfo=UTC), datetime(2026, 7, 1, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 1, 22, 0, tzinfo=UTC), datetime(2026, 7, 1, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 1, 22, 30, tzinfo=UTC), datetime(2026, 7, 2, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 4, 12, 0, tzinfo=UTC), datetime(2026, 7, 5, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 5, 21, 0, tzinfo=UTC), datetime(2026, 7, 5, 22, 0, tzinfo=UTC)),
            (datetime(2026, 7, 3, 18, 0, tzinfo=UTC), datetime(2026, 7, 5, 22, 0, tzinfo=UTC)),
        ],
    )
    def test_next_open_boundaries(self, now_utc: datetime, expected: datetime) -> None:
        """Next-open resolution steps forward over closed 22:00 boundaries.

        Given: Instants mid-session, inside the daily break, exactly at a
            reopen, just after a reopen (rolling to the next trading
            evening), during the Saturday full closure, on the Sunday
            before the reopen, and inside the Friday July 3 observance,
        When: ``next_cme_open`` is evaluated,
        Then: It returns the next true closed-to-open 22:00 UTC boundary —
            skipping Friday and Saturday 22:00 forward to the Sunday
            reopen, and treating an in-break instant as opening at the end
            of the same break.
        """
        assert next_cme_open(now_utc) == expected

    @pytest.mark.parametrize(
        ("now_utc", "expected"),
        [
            (datetime(2026, 1, 14, 22, 30, tzinfo=UTC), datetime(2026, 1, 14, 23, 0, tzinfo=UTC)),
            (datetime(2026, 1, 19, 19, 0, tzinfo=UTC), datetime(2026, 1, 19, 23, 0, tzinfo=UTC)),
            (datetime(2026, 12, 25, 12, 0, tzinfo=UTC), datetime(2026, 12, 27, 23, 0, tzinfo=UTC)),
        ],
    )
    def test_next_open_tracks_dst_and_holidays(self, now_utc: datetime, expected: datetime) -> None:
        """Next-open lands on 17:00 CT boundaries that actually open.

        Given: A winter daily-break instant (reopen 23:00 UTC = 17:00
            CST), the MLK Monday halt whose same-day 23:00 UTC boundary IS
            the reopen, and Christmas Day inside the multi-day cluster
            whose next open is the Sunday 23:00 UTC reopen,
        When: ``next_cme_open`` is evaluated,
        Then: It returns the venue's true next reopen — 23:00 UTC in
            winter — stepping past every 17:00 CT boundary swallowed by a
            holiday interval or the weekend.
        """
        assert next_cme_open(now_utc) == expected

    def test_naive_datetime_is_assumed_utc(self) -> None:
        """A naive instant resolves the same next-open as its UTC twin.

        Given: A naive Wednesday 21:30 (inside the summer daily break),
        When: ``next_cme_open`` is evaluated,
        Then: Wednesday 22:00 UTC is returned as an aware datetime.
        """
        result = next_cme_open(datetime(2026, 7, 1, 21, 30))
        assert result == datetime(2026, 7, 1, 22, 0, tzinfo=UTC)
        assert result.tzinfo is not None
