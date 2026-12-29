"""Verify how the futures target keeper reads its settings, and whom it listens to."""

import json
from dataclasses import replace
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import time
from datetime import timedelta
from decimal import Decimal

import pytest

from snapper.application.futures_keeper.settings import KeeperInstructions
from snapper.application.futures_keeper.settings import KeeperRequest
from snapper.application.futures_keeper.settings import KeeperSwitch
from snapper.application.futures_keeper.settings import KeeperTarget
from snapper.application.futures_keeper.settings import LiveExitIntent
from snapper.application.futures_keeper.settings import choose_wish
from snapper.application.futures_keeper.settings import read_live_exit
from snapper.application.futures_keeper.settings import read_request
from snapper.application.futures_keeper.settings import read_switch
from snapper.application.futures_keeper.settings import read_target
from snapper.core.futures_target_keeper import FINISHED
from snapper.core.futures_target_keeper import SENT
from snapper.core.futures_target_keeper import TEST_PATIENCE
from snapper.core.futures_target_keeper import KeeperMode
from snapper.core.futures_target_keeper import KeeperOrder
from snapper.core.futures_target_keeper import KeeperPlan
from snapper.core.futures_target_keeper import KeeperRecord
from snapper.core.futures_target_keeper import KeeperRound
from snapper.core.futures_target_keeper import KeeperWish
from snapper.core.futures_target_keeper import read_rounds
from snapper.core.json_types import JsonObject
from snapper.core.json_types import JsonValue
from snapper.core.types import TradeSideEnum
from tests.application.futures_keeper.fakes import BTC
from tests.application.futures_keeper.fakes import ETH
from tests.application.futures_keeper.fakes import LOT
from tests.application.futures_keeper.fakes import TARGET
from tests.application.futures_keeper.fakes import ZONE
from tests.application.futures_keeper.fakes import at
from tests.application.futures_keeper.fakes import scope_of

BUY, SELL = TradeSideEnum.BUY, TradeSideEnum.SELL
SECOND = timedelta(seconds=1)
DAY = date(2026, 12, 16)
REQUEST: JsonObject = {
    "instrument": ETH,
    "mode": "live",
    "side": "buy",
    "size": "0.001",
    "asked_at": "2026-12-16T09:05:07+01:00",
    "asked_by": "somebody",
}
STRATEGY = KeeperWish(SELL, at("9:02"), "signal of the strategy")


@pytest.mark.parametrize(
    ("raw", "switch"),
    [
        ("on", "on"),
        ("dry_run", "dry_run"),
        ("off", "off"),
        (None, "off"),
        ("ON", "off"),
        (" on", "off"),
        (True, "off"),
        (1, "off"),
        ({"on": "on"}, "off"),
        (["on"], "off"),
    ],
)
def test_everything_unknown_is_off(raw: JsonValue, switch: KeeperSwitch) -> None:
    """Switch the keeper on only with the exact word.

    Given: A value that somebody or something wrote into the setting.
    When: It is read.
    Then: Only the two known words do anything.
    """
    assert read_switch(raw) == switch


def test_target_is_read_exactly() -> None:
    """Turn the setting of one contract into its plan.

    Given: A setting with targets for both contracts.
    When: The one for BTC is read.
    Then: Name, amounts, zone and times are those of the setting, without rounding.
    """
    btc: JsonObject = {**TARGET, "strategy_name": "another", "value_usd": "12.50"}
    target = read_target({ETH: TARGET, BTC: btc}, scope_of(BTC))
    assert target == KeeperTarget(
        "another",
        KeeperPlan(
            scope_of(BTC),
            Decimal("12.50"),
            ZONE,
            time(9),
            time(10),
            time(15),
            Decimal(50),
            Decimal(20),
        ),
    )


@pytest.mark.parametrize("raw", [None, {}, {BTC: TARGET}, {ETH: None}])
def test_contract_without_target(raw: JsonValue) -> None:
    """Leave a contract alone that no setting names.

    Given: No setting, an empty one, one for another contract, or an entry that was emptied.
    When: The target of ETH is read.
    Then: There is none, and that isn't an error.
    """
    assert read_target(raw, scope_of()) is None


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        ("everything", "must be an object with one entry per contract"),
        ([TARGET], "must be an object with one entry per contract"),
        ({ETH: "25 USD"}, "KeeperTargetSetting"),
        ({ETH: {**TARGET, "leverage": "2"}}, "leverage"),
        ({ETH: {key: value for key, value in TARGET.items() if key != "close_at"}}, "close_at"),
        ({ETH: {**TARGET, "strategy_name": ""}}, "strategy_name"),
        ({ETH: {**TARGET, "strategy_name": "x" * 65}}, "strategy_name"),
        ({ETH: {**TARGET, "value_usd": "NaN"}}, "value_usd"),
        ({ETH: {**TARGET, "value_usd": "25.01"}}, "value_usd"),
        ({ETH: {**TARGET, "equity_floor_usd": "49"}}, "equity_floor_usd"),
        ({ETH: {**TARGET, "loss_limit_usd": "0"}}, "loss_limit_usd"),
        ({ETH: {**TARGET, "open_until": "09:00"}}, "must follow each other"),
        ({ETH: {**TARGET, "close_at": "15:00+01:00"}}, "zone of their own"),
        ({ETH: {**TARGET, "zone": "Europe/Atlantis"}}, "is not a time zone"),
        ({ETH: {**TARGET, "zone": "../../etc/passwd"}}, "ZoneInfo keys"),
        ({ETH: {**TARGET, "zone": "Europe"}}, "is not a time zone"),
        ({ETH: {**TARGET, "zone": ""}}, "at least 1 character"),
        ({ETH: {**TARGET, "zone": "x" * 65}}, "at most 64 characters"),
    ],
)
def test_wrong_target_is_refused(raw: JsonValue, message: str) -> None:
    """Refuse a target that is wrong in any part.

    The loop reports every ValueError and opens nothing.

    Given: A setting with one mistake.
    When: The target is read.
    Then: A ValueError names the mistake.
    """
    with pytest.raises(ValueError, match=message):
        read_target(raw, scope_of())


def test_error_does_not_quote_the_setting() -> None:
    """Name the field, but keep its value out of the text.

    The loop writes these errors into its log.

    Given: A target with a wrong value in one field.
    When: It is read.
    Then: The error names the field and not the value.
    """
    with pytest.raises(ValueError, match="value_usd") as caught:
        read_target({ETH: {**TARGET, "value_usd": "private words"}}, scope_of())
    assert "private words" not in str(caught.value)


def test_request_is_read_exactly() -> None:
    """Read a test by hand.

    Given: A request for a test in the contract, in the same mode.
    When: It is read.
    Then: It says what was asked, its round has the second of the day as number, and its
        reason names the person.
    """
    request = read_request(REQUEST, scope_of())
    assert request is not None
    assert (request.side, request.size) == (BUY, Decimal("0.001"))
    assert request.asked_at == at("9:05:07")
    assert request.round_number == 1 + 9 * 3600 + 5 * 60 + 7
    assert request.reason == "somebody asked for a test"


def test_request_to_close() -> None:
    """Read a request for no position, asked in the first second of a day.

    Given: A request without side and size, at midnight.
    When: It is read.
    Then: Its number isn't the one of the strategy, and its reason says what was asked.
    """
    raw: JsonObject = {**REQUEST, "side": None, "size": None, "asked_at": "2026-12-16T00:00:00Z"}
    request = read_request(raw, scope_of())
    assert request is not None
    assert request.round_number == 1
    assert request.reason == "somebody asked for no position"


@pytest.mark.parametrize(
    ("instrument", "mode"), [(BTC, "live"), (ETH, "dry_run"), (BTC, "dry_run")]
)
def test_request_for_something_else(instrument: str, mode: KeeperMode) -> None:
    """Keep a request away from everything that it doesn't name.

    Given: A live request for ETH.
    When: Another contract or mode reads it.
    Then: There is no request.
    """
    assert read_request(REQUEST, scope_of(instrument, mode)) is None
    assert read_request(None, scope_of()) is None


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"instrument": "SOL-USD-PERP"}, "not a contract of the target keeper"),
        ({"mode": "paper"}, "mode"),
        ({"side": "hold"}, "side"),
        ({"size": None}, "needs a side and a size"),
        ({"side": None}, "needs a side and a size"),
        ({"size": "0"}, "size"),
        ({"size": "-0.001"}, "size"),
        ({"size": "Infinity"}, "size"),
        ({"asked_at": "2026-12-16T09:05:07"}, "asked_at"),
        ({"asked_by": ""}, "asked_by"),
        ({"asked_by": "x" * 65}, "asked_by"),
        ({"price": "1600"}, "price"),
    ],
)
def test_wrong_request_is_refused(change: JsonObject, message: str) -> None:
    """Refuse a request that is wrong in any part.

    Given: A request with one mistake.
    When: It is read.
    Then: A ValueError names the mistake.
    """
    with pytest.raises(ValueError, match=message):
        read_request({**REQUEST, **change}, scope_of())


@pytest.mark.parametrize(
    ("switch", "obstacle", "live", "dry_run"),
    [
        ("off", None, "the switch is off", "the switch is off"),
        ("on", None, None, "the switch is off"),
        ("on", "the stop is set", "the stop is set", "the switch is off"),
        ("dry_run", None, "the switch is off", None),
        ("dry_run", "the stop is set", "the switch is off", None),
    ],
)
def test_obstacles(
    switch: KeeperSwitch, obstacle: str | None, live: str | None, dry_run: str | None
) -> None:
    """Open positions only in the mode of the switch, and live only without a stop.

    Given: A position of the switch, with and without an obstacle of the platform.
    When: Both modes ask what speaks against an opening order.
    Then: The other mode is off. The obstacle counts for live orders only.
    """
    instructions = KeeperInstructions(switch, None, None, obstacle)
    assert instructions.obstacle_for("live") == live
    assert instructions.obstacle_for("dry_run") == dry_run


def _round(sent_at: datetime, number: int = 0, finished_at: datetime | None = None) -> KeeperRound:
    """Return a long round whose first order left at this time."""
    order = KeeperOrder(scope_of(), DAY, number, "open", 1)
    sent = KeeperRecord(order, SENT, BUY, LOT, sent_at, ends_at=at("15:00"))
    records = [sent]
    if finished_at is not None:
        records.append(KeeperRecord(order, FINISHED, BUY, Decimal(0), finished_at))
    [item] = read_rounds(records)
    return item


def _asked(asked_at: datetime, side: TradeSideEnum | None = None) -> KeeperRequest:
    """Return a request for a test, or for no position."""
    return KeeperRequest(
        instrument=ETH,
        mode="live",
        side=side,
        size=None if side is None else Decimal("0.001"),
        asked_at=asked_at,
        asked_by="somebody",
    )


def test_test_by_hand_starts_a_round_of_its_own() -> None:
    """Listen to an operator who asks for a test while nothing is open.

    Given: A request for a test, the signal of the strategy, and a round of the strategy
        that was opened and closed before the request.
    When: The next pass looks.
    Then: The wish is the test, with its own round and size, although the strategy wants
        something else.
    """
    request = _asked(at("9:30"), BUY)
    earlier = _round(at("9:03"), finished_at=at("9:20"))
    for rounds in ((), (earlier,)):
        wish = choose_wish(rounds, request, STRATEGY, at("9:31"))
        assert wish == KeeperWish(
            BUY,
            at("9:30"),
            "somebody asked for a test",
            request.round_number,
            Decimal("0.001"),
        )


@pytest.mark.parametrize("sent_at", [at("9:30"), at("9:30:05")])
def test_test_by_hand_runs_once(sent_at: datetime) -> None:
    """Don't repeat a test that has had its round.

    Given: A test that was opened in the moment of the request or later, and is over.
    When: The next pass looks, still within the patience for a test.
    Then: The strategy is heard again.
    """
    request = _asked(at("9:30"), BUY)
    done = _round(sent_at, request.round_number, finished_at=at("9:31"))
    assert choose_wish((done,), request, STRATEGY, at("9:32")) is STRATEGY


def test_old_test_is_forgotten() -> None:
    """Forget a test that could not start in time.

    Given: A request for a test and nothing open.
    When: A pass looks right before and right after the end of its patience.
    Then: First the test is wanted, then the strategy is heard.
    """
    request = _asked(at("9:30"), BUY)
    end = at("9:30") + TEST_PATIENCE
    before = choose_wish((), request, STRATEGY, end - SECOND)
    assert before is not None
    assert before.round_number == request.round_number
    assert choose_wish((), request, STRATEGY, end) is STRATEGY


@pytest.mark.parametrize("number", [0, 34_201])
@pytest.mark.parametrize("asked_at", [at("9:30"), at("9:45")])
def test_request_to_close_ends_the_open_round(number: int, asked_at: datetime) -> None:
    """Close whatever is open when an operator asks for it, however long ago.

    Given: An open round of the strategy or of a test, and a request to close it.
    When: A pass looks hours later.
    Then: The wish is no position, for exactly this round.
    """
    current = _round(at("9:30"), number)
    wish = choose_wish((current,), _asked(asked_at), STRATEGY, at("14:00"))
    assert wish == KeeperWish(None, asked_at, "somebody asked for no position", number)


def test_request_to_close_spares_a_later_round() -> None:
    """Don't close a round that was wanted after the request.

    Given: A request to close from the time before the round.
    When: A pass looks.
    Then: The strategy keeps its own round if it decided after the request, and nobody
        decides about the round of a test. A round on an older decision ends.
    """
    request, newer = _asked(at("9:29:59")), replace(STRATEGY, decided_at=at("9:30"))
    assert choose_wish((_round(at("9:30")),), request, newer, at("9:31")) is newer
    assert choose_wish((_round(at("9:30"), 5),), request, STRATEGY, at("9:31")) is None
    closing = KeeperWish(None, at("9:29:59"), "somebody asked for no position")
    assert choose_wish((_round(at("9:30")),), request, STRATEGY, at("9:31")) == closing


def test_open_round_is_not_disturbed() -> None:
    """Leave an open round to those who opened it.

    Given: A request for a test while a round is open.
    When: A pass looks.
    Then: The strategy decides about its own round. The round of a test ends by itself, so
        the strategy isn't heard.
    """
    request = _asked(at("9:40"), SELL)
    for asked in (None, request):
        assert choose_wish((_round(at("9:30")),), asked, STRATEGY, at("9:41")) is STRATEGY
        assert choose_wish((_round(at("9:30"), 5),), asked, STRATEGY, at("9:41")) is None


def test_open_round_counts_also_behind_a_finished_one() -> None:
    """Find the open round among finished ones.

    Given: A finished round of a test, then the open one of the strategy, and a request to
        close from after both.
    When: A pass looks.
    Then: The request closes the round of the strategy.
    """
    rounds = (_round(at("8:10"), 29_401, finished_at=at("8:20")), _round(at("9:03")))
    wish = choose_wish(rounds, _asked(at("9:50")), None, at("9:51"))
    assert wish is not None
    assert (wish.side, wish.round_number) == (None, 0)


def test_nothing_open_and_nothing_asked() -> None:
    """Listen to the strategy when no operator has asked for a test.

    Given: Nothing open, and no request, or one to close from before or after the signal.
    When: A pass looks.
    Then: The strategy decides, also when it wants nothing. Only a request to close that is
        as new as the signal keeps it from opening.
    """
    for request in (None, _asked(at("9:01"))):
        assert choose_wish((), request, STRATEGY, at("9:31")) is STRATEGY
        assert choose_wish((), request, None, at("9:31")) is None
    for clock in ("9:02", "9:30"):
        wish = choose_wish((), _asked(at(clock)), STRATEGY, at("9:31"))
        assert wish == KeeperWish(None, at(clock), "somebody asked for no position")


def test_settings_survive_the_database() -> None:
    """Read a setting that was written as text and decoded again.

    Given: Targets and a request, as the settings service gives them back.
    When: They are read.
    Then: Nothing is lost on the way.
    """
    targets = json.loads(json.dumps({ETH: TARGET}))
    assert read_target(targets, scope_of()) == read_target({ETH: TARGET}, scope_of())
    request = _asked(at("9:30").astimezone(UTC), BUY)
    stored = json.loads(request.model_dump_json())
    assert read_request(stored, scope_of()) == request
    assert read_request(stored, replace(scope_of(), mode="dry_run")) is None


def test_end_of_a_test_leaves_the_strategy_alone() -> None:
    """Close exactly one test, and hear the strategy as if nobody had asked.

    Given: A request to end the test with a number.
    When: That test is open, is over, or a later round has the same number, or the round
        of the strategy is open.
    Then: Only the open test gets the wish for no position. In all other cases the strategy
        counts, also with a decision from before the request.
    """
    number = 34_201
    request = _asked(at("9:40")).model_copy(update={"ends_round": number})
    wish = KeeperWish(None, at("9:40"), "somebody asked for no position", number)
    now = at("9:41")
    assert choose_wish((_round(at("9:30"), number),), request, STRATEGY, now) == wish
    over = _round(at("9:30"), number, finished_at=at("9:41"))
    assert choose_wish((over,), request, STRATEGY, now) is STRATEGY
    assert choose_wish((), request, STRATEGY, now) is STRATEGY
    assert choose_wish((_round(at("9:35")),), request, STRATEGY, now) is STRATEGY
    assert choose_wish((_round(at("9:41"), number),), request, STRATEGY, now) is None


def test_only_the_end_of_a_test_has_a_new_field() -> None:
    """Keep the requests of an operator readable for an older version.

    Given: A request to close everything, and one that ends a single test.
    When: Both are stored, and somebody asks to end one test and start another at once.
    Then: Only the second has the number of the round. Both can be read again, and the
        mixed request is refused.
    """
    everything = _asked(at("9:40"))
    single = everything.model_copy(update={"ends_round": 7})
    assert "ends_round" not in everything.document
    assert single.document["ends_round"] == 7
    for request in (everything, single):
        assert read_request(request.document, scope_of()) == request
    mixed = {**_asked(at("9:40"), BUY).document, "ends_round": 7}
    with pytest.raises(ValueError, match="can't end one test and start another"):
        read_request(mixed, scope_of())


def test_each_mode_sees_only_its_own_request() -> None:
    """Ignore the retired live request setting while keeping rehearsals separate.

    Given: Instructions carrying both a retired ``request`` value and a ``rehearsal`` value.
    When: Live and dry-run modes read their setting-backed request.
    Then: Live mode ignores the retired setting, while dry-run reads only its rehearsal.
    """
    before = KeeperInstructions("on", None, "real", None, "played")
    assert (before.request_for("live"), before.request_for("dry_run")) == (None, "played")
    played, real = replace(before, rehearsal="new"), replace(before, request="new")
    assert played.seen_by("live") == before.seen_by("live")
    assert played.seen_by("dry_run") != before.seen_by("dry_run")
    assert real.seen_by("dry_run") == before.seen_by("dry_run")
    assert real.seen_by("live") == before.seen_by("live")


def test_rehearsal_of_an_older_version_still_counts() -> None:
    """Keep an operator's rehearsal over the update that split the settings.

    Given: A rehearsal that an older version stored in the place for real money.
    When: Each mode looks, before and after a new rehearsal is stored.
    Then: The rehearsal counts until the new one, and it never counts as real money.
    """
    old = _asked(at("9:30")).model_copy(update={"mode": "dry_run"}).document
    before = KeeperInstructions("dry_run", None, old, None)
    assert before.request_for("dry_run") == old
    assert before.seen_by("dry_run").rehearsal == old
    assert read_request(before.request_for("live"), scope_of()) is None
    assert replace(before, rehearsal={"new": True}).request_for("dry_run") == {"new": True}
    real = KeeperInstructions("dry_run", None, _asked(at("9:30")).document, None)
    assert real.request_for("dry_run") is None


def test_live_exit_intent_validation_and_legacy_live_close_carryover() -> None:
    """Validate account-bound live exit intents and carry legacy close-only live requests.

    Given: Valid and malformed ``futures_keeper_live_exit`` payloads, plus a legacy live
        close-only ``futures_keeper_request`` alongside a legacy live open.
    When: ``read_live_exit``, ``LiveExitIntent.matches_round``, and ``KeeperInstructions``
        read them.
    Then: Valid live exits match only their exact wallet/contract/round, unknown contracts or
        non-dict mappings raise ValueError, dry-run ignores live exits, and only legacy
        close-only live requests carry through ``request_for('live')``.
    """
    scope = scope_of()
    intent = LiveExitIntent(
        wallet_public_id=scope.wallet_public_id,
        native_account_id="acc-1",
        environment="production",
        instrument=ETH,
        trading_day=DAY,
        round_number=0,
        first_sent_client_order_id="cid-0",
        asked_at=at("10:00"),
        asked_by="operator",
    )
    assert intent.reason == "operator asked for no position"
    raw: JsonObject = {ETH: intent.document}
    assert read_live_exit(raw, scope) == intent
    assert read_live_exit(raw, scope_of(BTC, "live")) is None
    assert read_live_exit(raw, scope_of(ETH, "dry_run")) is None
    assert read_live_exit(None, scope) is None
    other_wallet = replace(scope, wallet_public_id="01975a8b-3c7d-7000-8000-000000000000")
    assert read_live_exit(raw, other_wallet) is None
    with pytest.raises(ValueError, match="must be an object"):
        read_live_exit("bad", scope)
    with pytest.raises(ValueError, match="not a contract of the target keeper"):
        LiveExitIntent(
            wallet_public_id=scope.wallet_public_id,
            native_account_id="acc-1",
            environment="production",
            instrument="SOL-USD-PERP",
            trading_day=DAY,
            round_number=0,
            first_sent_client_order_id="cid-0",
            asked_at=at("10:00"),
            asked_by="operator",
        )
    legacy_close = _asked(at("9:30")).document
    legacy_open = _asked(at("9:30"), BUY).document
    legacy_missing_side = {k: v for k, v in legacy_close.items() if k != "side"}
    assert KeeperInstructions("on", None, legacy_close, None).request_for("live") == legacy_close
    assert KeeperInstructions("on", None, legacy_open, None).request_for("live") is None
    assert KeeperInstructions("on", None, legacy_missing_side, None).request_for("live") is None

    cutoff = LiveExitIntent(
        wallet_public_id=scope.wallet_public_id,
        native_account_id="acc-1",
        environment="production",
        instrument=ETH,
        asked_at=at("9:40"),
        asked_by="operator",
    )
    assert cutoff.matches_round(scope, _round(at("9:30"))) is True
    assert cutoff.matches_round(scope, _round(at("9:45"))) is False
    with pytest.raises(ValueError, match="specify all round fields"):
        LiveExitIntent(
            wallet_public_id=scope.wallet_public_id,
            native_account_id="acc-1",
            environment="production",
            instrument=ETH,
            trading_day=DAY,
            asked_at=at("9:40"),
            asked_by="operator",
        )
