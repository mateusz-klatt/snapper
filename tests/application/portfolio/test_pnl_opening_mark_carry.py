"""Bounded carry of the opening mark when an activation anchor is minted.

An anchor is minted at the minute of a scope's first read. A session-traded
instrument has no bar closing at that minute overnight, over a weekend or on a
market holiday, so the mint reaches back for its newest earlier close inside a
fixed bound. These tests pin the reach, the bound, the refusals that must stay,
the disclosure in the persisted anchor, and that a carried anchor reads the same
through anchor replay and checkpoint resume.
"""

import json
import math
from collections.abc import Sequence
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from typing import cast

import pytest

from snapper.application.portfolio import pnl_timeline_service as service
from snapper.application.portfolio.fx_rates import FX_CARRY_BOUND
from snapper.application.portfolio.pnl_carry import OPENING_MARK_CARRY_BOUND
from snapper.application.portfolio.pnl_carry import OPENING_MARK_READ_STEPS
from snapper.application.portfolio.pnl_fx_diagnostics import observe_pnl_fx_diagnostics
from snapper.application.portfolio.pnl_fx_diagnostics import pnl_fx_diagnostics_text
from snapper.application.portfolio.pnl_timeline_service import PnlAnchorEvidenceError
from snapper.application.portfolio.pnl_timeline_service import PnlSeriesReadPolicy
from snapper.application.portfolio.pnl_timeline_service import build_wallet_pnl_series
from snapper.application.portfolio.pnl_timeline_service import ensure_wallet_pnl_anchor
from snapper.core.json_types import JsonObject
from snapper.data.repository_types import InstrumentSymbolRefRow
from snapper.data.repository_types import PnlFxRateRow
from snapper.data.repository_types import PnlTimelineCandleRow
from snapper.data.repository_types import PortfolioPnlAnchorRow
from tests.application.portfolio import test_pnl_opening_checkpoint as checkpoint_fixtures
from tests.application.portfolio import test_pnl_opening_checkpoint_capture as capture_fixtures
from tests.application.portfolio import test_pnl_opening_checkpoint_resume as resume_fixtures
from tests.application.portfolio import test_pnl_timeline_service as fixtures

_T0 = fixtures._m(0)
_FRIDAY_CLOSE = datetime(2026, 7, 17, 20, 0, tzinfo=UTC)
_ONE_MINUTE = timedelta(minutes=1)
_SOURCE_KEY = "t0_mark_source_minute"


class _WindowedRepo(fixtures.FakeRepo):
    """Service fake whose candle read honours its inclusive candle-open bounds."""

    async def get_pnl_timeline_candles(
        self,
        refs: Sequence[InstrumentSymbolRefRow],
        start: datetime,
        end: datetime,
        as_of: datetime,
    ) -> list[PnlTimelineCandleRow]:
        """Return only the requested instruments' bars opening inside the window.

        Args:
            refs: Instruments to read.
            start: Inclusive lower candle-open bound.
            end: Inclusive upper candle-open bound.
            as_of: Knowledge horizon.

        Returns:
            The canned rows the production range query would return.
        """
        rows = await super().get_pnl_timeline_candles(refs, start, end, as_of)
        return [row for row in rows if start <= row["open_at"] <= end]


def _bar(
    close_minute: datetime, close: float | None, instrument: str = fixtures._I1
) -> PnlTimelineCandleRow:
    """Build one bar by the minute it closes, which is the minute it can mark.

    Args:
        close_minute: Minute the bar closes.
        close: Close in the instrument's quote currency.
        instrument: Requesting instrument identity.

    Returns:
        One row as the batched candle read returns it.
    """
    return fixtures._candle(close_minute - _ONE_MINUTE, close, instrument)


def _equity_ref(instrument: str = fixtures._I1, quote: str = "USD") -> InstrumentSymbolRefRow:
    """Build a trusted reference valid since long before the activation minute.

    Args:
        instrument: Instrument identity.
        quote: Quote currency of the mark series.

    Returns:
        One symbol reference row.
    """
    return fixtures._ref(
        instrument,
        f"AAPL-{quote}",
        quote,
        valid_from=_T0 - timedelta(days=30),
    )


def _held_equity_repo(
    candles: Sequence[PnlTimelineCandleRow],
    *,
    quote: str = "USD",
    fx_rows: Sequence[PnlFxRateRow] = (),
) -> _WindowedRepo:
    """Build an unanchored scope that bought one share days before ``_T0``.

    Args:
        candles: Mark bars the repository holds.
        quote: Quote currency of the held instrument.
        fx_rows: Conversion bars the repository holds.

    Returns:
        A windowed fake with one surviving opening pool.
    """
    return _WindowedRepo(
        executions=[
            fixtures._exec_row(
                fixtures._I1,
                1,
                -5 * 24 * 60,
                "buy",
                1.0,
                100.0,
                0.0,
                quote,
                shard_key="shard-a",
            )
        ],
        refs=[_equity_ref(quote=quote)],
        candles=candles,
        fx_rows=fx_rows,
        has_anchor=False,
    )


async def _mint(repo: fixtures.FakeRepo, mode: str = "paper") -> PortfolioPnlAnchorRow:
    """Mint or load the scope's anchor at ``_T0`` with no later knowledge.

    Args:
        repo: Repository fake holding the scope's evidence.
        mode: Portfolio execution mode.

    Returns:
        The validated persisted anchor row.
    """
    return await ensure_wallet_pnl_anchor(repo, fixtures._W1, mode, "USD", _T0, _T0)


def _pools(row: PortfolioPnlAnchorRow) -> list[JsonObject]:
    """Decode the persisted opening pools of one anchor row.

    Args:
        row: A persisted anchor row.

    Returns:
        Its opening pools as stored.
    """
    payload = cast(JsonObject, json.loads(row["opening_basket_json"] or ""))
    return cast(list[JsonObject], payload["pools"])


def _with_pools(row: PortfolioPnlAnchorRow, pools: list[JsonObject]) -> PortfolioPnlAnchorRow:
    """Return a copy of an anchor row whose opening pools were rewritten.

    Args:
        row: A persisted anchor row.
        pools: Replacement opening pools.

    Returns:
        A row carrying the rewritten pools in canonical JSON.
    """
    payload = cast(JsonObject, json.loads(row["opening_basket_json"] or ""))
    payload["pools"] = cast(list[object], pools)
    rewritten = row.copy()
    rewritten["opening_basket_json"] = fixtures._canonical_test_json(payload)
    return rewritten


def test_opening_mark_bound_is_the_fx_weekend_bound() -> None:
    """The opening carry shares one bound with the FX carry it mirrors.

    Given: The FX carry bound that spans a weekend plus one missing day.
    When: The opening-mark bound and its read plan are inspected.
    Then: Both end at that same bound, and the read plan only widens.
    """
    assert OPENING_MARK_CARRY_BOUND == FX_CARRY_BOUND == timedelta(hours=96)
    assert OPENING_MARK_READ_STEPS[-1] == OPENING_MARK_CARRY_BOUND
    assert list(OPENING_MARK_READ_STEPS) == sorted(OPENING_MARK_READ_STEPS)


async def test_equity_held_off_session_mints_its_anchor_from_the_last_close() -> None:
    """A paper equity position opens at its last close when no bar closes at t0.

    Given: One share held since last week, and a first read on Monday at 10:00Z,
        62 hours after the instrument's last bar closed on Friday at 20:00Z.
    When: The scope's activation anchor is minted at that minute.
    Then: The anchor is recorded with the Friday close as its opening mark, it
        names that close minute, its row still states the activation minute as
        its mark time, and a second read parses the persisted row unchanged.
    """
    repo = _held_equity_repo([_bar(_FRIDAY_CLOSE - _ONE_MINUTE, 108.0), _bar(_FRIDAY_CLOSE, 110.0)])

    row = await _mint(repo)

    assert _pools(row) == [
        {
            "exchange": "kraken",
            "historical_entry_price": 100.0,
            "instrument_public_id": fixtures._I1,
            "opening_unrealized_value": 10.0,
            "position_qty": 1.0,
            "shard_key": "shard-a",
            "t0_mark": 110.0,
            _SOURCE_KEY: "2026-07-17T20:00:00Z",
        }
    ]
    assert row["unrealized_pnl"] == 10.0
    assert row["point_time"] == row["mark_time"] == _T0
    assert row["calc_version"] == service.PNL_ANCHOR_CALC_VERSION
    assert [(start, end) for _, start, end, _ in repo.candle_calls] == [
        (_T0 - _ONE_MINUTE, _T0),
        (_T0 - timedelta(hours=1, minutes=1), _T0 - timedelta(minutes=2)),
        (_T0 - timedelta(hours=6, minutes=1), _T0 - timedelta(hours=1, minutes=2)),
        (_T0 - timedelta(hours=24, minutes=1), _T0 - timedelta(hours=6, minutes=2)),
        (_T0 - timedelta(hours=96, minutes=1), _T0 - timedelta(hours=24, minutes=2)),
    ]
    assert await _mint(repo) == row
    assert len(repo.anchor_record_calls) == 1


@pytest.mark.parametrize(
    ("age", "minted"),
    [
        pytest.param(OPENING_MARK_CARRY_BOUND, True, id="at-the-bound"),
        pytest.param(OPENING_MARK_CARRY_BOUND + _ONE_MINUTE, False, id="one-minute-beyond"),
    ],
)
async def test_opening_mark_carry_stops_at_its_bound(age: timedelta, minted: bool) -> None:
    """A close older than the bound cannot open a held pool.

    Given: A held instrument whose only bar closed ``age`` before activation.
    When: The scope's activation anchor is minted.
    Then: A close exactly at the bound is carried, and one a minute older leaves
        the evidence incomplete after every bounded read, with nothing recorded.

    Args:
        age: Time between the bar's close and the activation minute.
        minted: Whether the anchor must be recorded.
    """
    repo = _held_equity_repo([_bar(_T0 - age, 110.0)])

    if minted:
        row = await _mint(repo)
        assert _pools(row)[0]["t0_mark"] == 110.0
        return
    with pytest.raises(PnlAnchorEvidenceError, match="opening mark evidence is incomplete"):
        await _mint(repo)
    assert len(repo.candle_calls) == 1 + len(OPENING_MARK_READ_STEPS)
    assert repo.anchor_record_calls == []


async def test_exact_bar_keeps_one_read_and_the_persisted_bytes() -> None:
    """A bar closing at activation derives the same anchor bytes as before.

    Given: A held instrument with earlier bars, a bar closing at the activation
        minute and a bar closing after it.
    When: The scope's activation anchor is minted.
    Then: The bar closing at activation marks the pool from a single candle read,
        and the stored pool has no source-minute key at all.
    """
    repo = _held_equity_repo(
        [_bar(_FRIDAY_CLOSE, 90.0), _bar(_T0, 110.0), _bar(_T0 + _ONE_MINUTE, 500.0)]
    )

    row = await _mint(repo)

    assert len(repo.candle_calls) == 1
    assert row["opening_basket_json"] == fixtures._canonical_test_json(
        {
            "schema_version": 3,
            "annulments": [],
            "native_basket": {fixtures._I1: 1.0},
            "pools": [fixtures._test_anchor_pool()],
        }
    )


async def test_only_instruments_without_an_exact_bar_reach_back() -> None:
    """The reach-back asks only for the instruments still missing a mark.

    Given: Two held instruments, one with a bar closing at activation and one
        whose newest bar closed half an hour earlier.
    When: The scope's activation anchor is minted.
    Then: One extra read is made, for the second instrument alone, and only that
        instrument's pool names a source minute.
    """
    repo = _held_equity_repo(
        [_bar(_T0, 110.0), _bar(_T0 - timedelta(minutes=30), 55.0, fixtures._I2)]
    )
    repo._executions.append(
        fixtures._exec_row(fixtures._I2, 2, -60, "buy", 2.0, 50.0, 0.0, "USD", shard_key="shard-b")
    )
    repo._refs.append(_equity_ref(fixtures._I2))

    row = await _mint(repo)

    requested = [[ref["instrument_public_id"] for ref in refs] for refs, *_ in repo.candle_calls]
    assert requested == [[fixtures._I1, fixtures._I2], [fixtures._I2]]
    first, second = _pools(row)
    assert _SOURCE_KEY not in first
    assert second[_SOURCE_KEY] == "2026-07-20T09:30:00Z"
    assert second["t0_mark"] == 55.0


def test_newest_bar_at_or_before_activation_is_chosen_in_any_row_order() -> None:
    """The chosen bar depends on close minutes, never on the order rows arrive in.

    Given: Bars for a held instrument before, at the edge of and after the bound,
        a bar closing after activation, and a bar of an instrument not held.
    When: The opening source is chosen from the rows in both orders.
    Then: Both orders choose the newest bar inside the bound, and an older
        duplicate does not matter once a newer bar is chosen.
    """
    newest = _bar(_T0 - timedelta(hours=3), 110.0)
    rows = [
        _bar(_T0 - OPENING_MARK_CARRY_BOUND - _ONE_MINUTE, 1.0),
        _bar(_T0 - timedelta(hours=9), 90.0),
        _bar(_T0 - timedelta(hours=9), 91.0),
        newest,
        _bar(_T0 + _ONE_MINUTE, 500.0),
        _bar(_T0, 77.0, fixtures._I2),
    ]

    for ordered in (rows, rows[::-1]):
        sources = service._opening_mark_sources(ordered, {fixtures._I1}, _T0)
        assert sources == {fixtures._I1: newest}
        assert service._carried_opening_mark_minutes(sources, _T0) == {
            fixtures._I1: _T0 - timedelta(hours=3)
        }
        assert service._opening_marks_from_candles(
            ordered, {fixtures._I1}, {fixtures._I1: "USD"}, "USD", {}, {}, _T0
        ) == {fixtures._I1: 110.0}


@pytest.mark.parametrize(
    "close_minute",
    [
        pytest.param(_T0, id="exact-minute"),
        pytest.param(_T0 - timedelta(hours=3), id="carried-minute"),
    ],
)
async def test_two_bars_at_the_chosen_minute_refuse_the_anchor(close_minute: datetime) -> None:
    """Two candidate bars at the chosen minute are contradictory evidence.

    Given: A held instrument with an older valid bar and two bars at its newest
        minute, whether that minute is the activation minute or an earlier one.
    When: The scope's activation anchor is minted.
    Then: The mint refuses the duplicated evidence and records nothing.

    Args:
        close_minute: The newest minute, which holds two bars.
    """
    repo = _held_equity_repo(
        [
            _bar(_T0 - timedelta(hours=5), 100.0),
            _bar(close_minute, 110.0),
            _bar(close_minute, 110.0),
        ]
    )

    with pytest.raises(PnlAnchorEvidenceError, match="opening mark evidence is duplicated"):
        await _mint(repo)
    assert repo.anchor_record_calls == []


@pytest.mark.parametrize(
    "close",
    [
        pytest.param(math.nan, id="nan"),
        pytest.param(math.inf, id="infinite"),
        pytest.param(0.0, id="zero"),
        pytest.param(-1.0, id="negative"),
        pytest.param(None, id="missing"),
    ],
)
async def test_unusable_newest_close_is_refused_not_skipped(close: float | None) -> None:
    """A bad newest close stops the mint even when an older close is usable.

    Given: A held instrument whose newest earlier bar has an unusable close and
        whose bar before that is valid.
    When: The scope's activation anchor is minted.
    Then: No FX is requested for the unusable close, the mint refuses it instead
        of reaching past it, and nothing is recorded.

    Args:
        close: The unusable close of the newest bar.
    """
    candles = [_bar(_T0 - timedelta(hours=5), 100.0), _bar(_T0 - timedelta(hours=3), close)]
    repo = _held_equity_repo(candles)

    assert (
        service._opening_mark_requirements(
            candles, {fixtures._I1}, {fixtures._I1: "EUR"}, "USD", _T0
        )
        == {}
    )
    with pytest.raises(PnlAnchorEvidenceError, match="not positive and finite"):
        await _mint(repo)
    assert repo.anchor_record_calls == []


async def test_carried_close_converts_at_the_activation_minute_rate() -> None:
    """A carried close is converted at t0, where an exact close is converted.

    Given: A EUR-quoted holding whose last bar closed on Friday, with one
        EUR-USD rate at that close and a different one at the activation minute.
    When: The scope's USD anchor is minted.
    Then: The opening mark is the Friday close at the activation minute's rate.
    """
    friday_minute = int((_FRIDAY_CLOSE - _T0) / _ONE_MINUTE)
    repo = _held_equity_repo(
        [_bar(_FRIDAY_CLOSE, 110.0)],
        quote="EUR",
        fx_rows=[
            fixtures._fx_row("EUR", "USD", friday_minute, 3.0),
            fixtures._fx_row("EUR", "USD", -5 * 24 * 60, 2.0),
            fixtures._fx_row("EUR", "USD", 0, 2.0),
        ],
    )

    row = await _mint(repo)

    pool = _pools(row)[0]
    assert pool["t0_mark"] == 220.0
    assert pool[_SOURCE_KEY] == "2026-07-17T20:00:00Z"


def test_carried_close_without_activation_fx_keeps_the_fx_refusal() -> None:
    """A carried close with no rate at t0 fails as an exact one does.

    Given: A EUR-quoted holding with a usable earlier close and no pinned plane.
    When: The opening mark is resolved for a USD anchor.
    Then: The FX refusal is raised and the diagnostics name the activation minute.
    """
    with (
        observe_pnl_fx_diagnostics() as diagnostics,
        pytest.raises(PnlAnchorEvidenceError, match="opening mark or FX evidence is unavailable"),
    ):
        service._opening_marks_from_candles(
            [_bar(_FRIDAY_CLOSE, 110.0)], {fixtures._I1}, {fixtures._I1: "EUR"}, "USD", {}, {}, _T0
        )
    summary = cast(JsonObject, json.loads(pnl_fx_diagnostics_text(diagnostics).split("=", 1)[1]))
    failure = cast(JsonObject, summary["first_failure"])
    assert failure["role"] == "mark"
    assert failure["event_time"] == _T0.isoformat()


async def _two_pool_carried_anchor() -> PortfolioPnlAnchorRow:
    """Mint an anchor whose instrument has two pools sharing one carried mark.

    Returns:
        The persisted anchor row.
    """
    repo = _held_equity_repo([_bar(_FRIDAY_CLOSE, 110.0)])
    repo._executions.append(
        fixtures._exec_row(
            fixtures._I1, 2, -60, "sell", 1.0, 120.0, 0.0, "USD", shard_key="shard-b"
        )
    )
    return await _mint(repo)


@pytest.mark.parametrize(
    ("sources", "message"),
    [
        pytest.param(
            ("2026-07-20T10:00:00Z", "2026-07-20T10:00:00Z"),
            "carried mark source is outside its bound",
            id="not-earlier-than-activation",
        ),
        pytest.param(
            ("2026-07-16T09:59:00Z", "2026-07-16T09:59:00Z"),
            "carried mark source is outside its bound",
            id="older-than-the-bound",
        ),
        pytest.param(
            ("2026-07-17T20:00:00Z", "2026-07-17T19:59:00Z"),
            "conflicting t0 mark sources",
            id="two-sources-for-one-instrument",
        ),
        pytest.param(
            ("2026-07-17T20:00:00Z", None),
            "conflicting t0 mark sources",
            id="carried-and-exact-for-one-instrument",
        ),
        pytest.param(
            ("2026-07-17T20:00:30Z", "2026-07-17T20:00:30Z"),
            "anchor payload validation failed",
            id="not-a-whole-minute",
        ),
        pytest.param(
            ("2026-07-17T22:00:00+02:00", "2026-07-17T22:00:00+02:00"),
            "anchor payload validation failed",
            id="not-utc",
        ),
    ],
)
async def test_persisted_carried_mark_source_is_validated_on_every_read(
    sources: tuple[str | None, str | None],
    message: str,
) -> None:
    """A persisted anchor cannot claim a source the derivation could not produce.

    Given: A valid anchor whose instrument has two pools carried from one close.
    When: The stored source minutes are rewritten and the row is parsed again.
    Then: The untouched row parses, and every impossible rewrite is refused.

    Args:
        sources: Replacement source minutes for the two pools, ``None`` to drop.
        message: The refusal the parser must raise.
    """
    row = await _two_pool_carried_anchor()
    pools = _pools(row)
    assert [pool[_SOURCE_KEY] for pool in pools] == ["2026-07-17T20:00:00Z"] * 2
    assert service._parse_anchor(row).marks == {(fixtures._I1, _T0): 110.0}

    for pool, source in zip(pools, sources, strict=True):
        if source is None:
            del pool[_SOURCE_KEY]
        else:
            pool[_SOURCE_KEY] = source

    with pytest.raises(PnlAnchorEvidenceError, match=message):
        service._parse_anchor(_with_pools(row, pools))


def _carried_resume_repo() -> resume_fixtures._ResumeRepo:
    """Build the resume constellation with no bar closing at its activation minute.

    The first instrument is bought one minute before ``m(2)`` and its newest bar
    at that minute closed five hours earlier; from ``m(3)`` on it prints every
    minute like the second instrument.

    Returns:
        An unanchored resume fake whose prefixes are cut by execution time.
    """
    repo = resume_fixtures._ResumeRepo()
    repo._candles = [
        _bar(fixtures._m(2) - timedelta(hours=5), 97.0),
        *(fixtures._candle(fixtures._m(minute), 101.0) for minute in range(2, 9)),
        *(fixtures._candle(fixtures._m(minute), 101.0, fixtures._I2) for minute in range(9)),
    ]
    repo._has_anchor = False
    repo._execution_watermarks = None
    return repo


async def _lazily_minted_carried_anchor() -> PortfolioPnlAnchorRow:
    """Mint the carried anchor the way a first chart read does.

    Returns:
        The anchor row the cold read persisted at ``m(2)``.
    """
    repo = _carried_resume_repo()
    await build_wallet_pnl_series(
        repo,
        fixtures._W1,
        "live",
        fixtures._m(2),
        fixtures._m(2),
        "1m",
        fixtures._m(2),
        "USD",
        policy=PnlSeriesReadPolicy(allow_anchor_creation=True),
    )
    assert len(repo.anchor_record_calls) == 1
    return repo.anchor_record_calls[0]


def _anchored(row: PortfolioPnlAnchorRow) -> resume_fixtures._ResumeRepo:
    """Build the resume constellation with one persisted carried anchor.

    Args:
        row: The persisted anchor row.

    Returns:
        A resume fake that serves the row and never mints.
    """
    repo = _carried_resume_repo()
    repo._has_anchor = True
    repo._anchor = row
    repo._execution_watermarks = {"kraken": 3}
    return repo


def _derived_content(
    row: PortfolioPnlAnchorRow,
) -> tuple[str | None, str | None, str | None, float]:
    """Project the anchor fields a derivation decides, leaving out its session id.

    Args:
        row: A persisted anchor row.

    Returns:
        Opening audit, contributions, watermarks and raw opening unrealized value.
    """
    return (
        row["opening_basket_json"],
        row["contributions_json"],
        row["watermarks_json"],
        row["unrealized_pnl"],
    )


async def test_cold_read_and_checkpoint_resume_share_one_carried_anchor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A carried opening mark reads the same through anchor replay and resume.

    Given: A scope whose first chart read mints its anchor from a close five
        hours old, and the same scope minted explicitly from the same evidence.
    When: A later window is read by anchor replay and by checkpoint resume.
    Then: Both mints derive identical anchor content, both reads rebuild the
        same frozen carried mark, resume does not fall back, and every point
        matches bit for bit. The sale at 105 realizes 8 against the carried
        opening basis of 97, so the points depend on the carried mark.

    Args:
        monkeypatch: Pytest monkeypatch fixture.
    """
    row = await _lazily_minted_carried_anchor()
    explicit = await ensure_wallet_pnl_anchor(
        _carried_resume_repo(), fixtures._W1, "live", "USD", fixtures._m(2), fixtures._m(2)
    )
    assert _derived_content(row) == _derived_content(explicit)
    assert _pools(row)[0][_SOURCE_KEY] == "2026-07-20T05:02:00Z"
    assert service._parse_anchor(row).marks == {(fixtures._I1, fixtures._m(2)): 97.0}

    def carried_anchor() -> PortfolioPnlAnchorRow:
        """Bind the capture certificate and resume scope to the carried anchor."""
        return row

    monkeypatch.setattr(capture_fixtures, "_anchor", carried_anchor)
    resumed_repo = _anchored(row)
    resume = await resume_fixtures._verified_resume(monkeypatch, resumed_repo)
    resumed = await resume_fixtures._read_window(resumed_repo, resume)
    cold = await resume_fixtures._read_window(_anchored(row), None)

    assert resumed.checkpoint_resume_fallback is None
    resumed_repo._assert_no_prefix_read()
    assert resumed_repo.anchor_record_calls == []
    assert cold.points[0].realized_pnl == 8.0
    checkpoint_fixtures._assert_points_bit_identical(cold.points, resumed.points)
