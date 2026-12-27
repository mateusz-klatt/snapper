"""Allow wallet-proved Kraken Spot live cash sells through recovery refusal (#763 1b)."""

from datetime import UTC
from datetime import datetime
from typing import TypedDict
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.engine.service import compute_shard_key
from snapper.application.engine.trader import TraderCoordinator
from snapper.application.trade.command_request import parse_shard_key
from snapper.core.live_wallet_risk import RecoveryOrderTerms
from snapper.core.live_wallet_risk import is_wallet_proved_cash_spot_sell
from snapper.core.types import ExecutionMode
from snapper.core.types import OrderExchange
from snapper.data.repository_types import TradeCommandRow
from snapper.messaging.schemas.data import OrderRequestData
from snapper.messaging.schemas.data import SignalData
from tests.application.engine import test_manual_fill_owner as fixtures


class _CommandOverrides(TypedDict, total=False):
    """Typed keyword overrides for refused-command test cases."""

    exchange: OrderExchange
    mode: ExecutionMode
    instrument: str
    side: str
    command_type: str
    leverage: int | None
    reduce_only: bool
    wallet: str | None
    shard_key: str | None


coordinator = fixtures.coordinator


def _live_command(overrides: _CommandOverrides | None = None) -> TradeCommandRow:
    """Build a trade command row with explicit recovery-exception fields."""
    opts: _CommandOverrides = overrides or {}
    exchange = opts.get("exchange", "kraken")
    mode = opts.get("mode", "live")
    instrument = opts.get("instrument", "BTC-USD")
    wallet = opts.get("wallet", fixtures.WALLET)
    cmd = fixtures._command(
        instrument=instrument,
        exchange=exchange,
        wallet=wallet or "",
    )
    cmd["command_type"] = opts.get("command_type", "create")
    cmd["mode"] = mode
    cmd["side"] = opts.get("side", "sell")
    cmd["leverage"] = opts.get("leverage")
    cmd["reduce_only"] = opts.get("reduce_only", False)
    cmd["wallet_public_id"] = wallet
    shard_key = opts.get("shard_key")
    cmd["shard_key"] = (
        shard_key
        if shard_key is not None
        else compute_shard_key(
            instrument=instrument,
            exchange=exchange,
            mode=mode,
            wallet_public_id=wallet or "",
            strategy_tag=None,
        )
    )
    return cmd


def _arm_refusal(coord: TraderCoordinator, cmd: TradeCommandRow, scope: str) -> None:
    """Activate one of the three recovery refusal states on ``coord``."""
    coord._lifetime.workers = [MagicMock()]
    if scope == "global":
        coord._recovery_certification_failed = True
    elif scope == "fill":
        coord._unowned_fill_scopes.add((cmd["exchange"], cmd["instrument"]))
    else:
        parsed = parse_shard_key(cmd["shard_key"])
        assert parsed is not None
        coord._failed_recovery_shard_prefixes.add(parsed[:4])


@pytest.mark.parametrize("command_type", ["create", "submit"])
@pytest.mark.parametrize("instrument", ["BTC-USD", "BTC-EUR", "XRP/EUR"])
async def test_cash_spot_sell_passes_global_recovery_refusal_without_clearing_latch(
    coordinator: tuple[TraderCoordinator, MagicMock],
    command_type: str,
    instrument: str,
) -> None:
    """Publish a Kraken Spot live cash sell while global recovery refusal stays latched.

    Given: A trader coordinator whose global recovery certification failed.
    When: The outbox publishes a Kraken Spot live cash sell for a non-EUR base asset.
    Then: ``_command_refusal`` returns None, ``_outbox_publish`` emits an
        ``OrderRequestData`` to the Kraken submit topic, and the global latch stays set.
    """
    coord, publisher = coordinator
    cmd = _live_command({"instrument": instrument, "command_type": command_type})
    _arm_refusal(coord, cmd, "global")

    assert coord._command_refusal(cmd) is None

    await coord._outbox_publish(cmd)

    publisher.send.assert_awaited_once()
    topic, payload = publisher.send.await_args.args
    assert topic == f"orders.commands.kraken.{instrument}.submit"
    assert isinstance(payload, OrderRequestData)
    assert payload.side == "sell"
    assert payload.leverage is None
    assert payload.reduce_only is False
    assert coord._recovery_certification_failed is True


@pytest.mark.parametrize("scope", ["fill", "shard"])
@pytest.mark.parametrize("global_latched", [False, True])
async def test_scoped_refusals_still_block_cash_spot_sell(
    coordinator: tuple[TraderCoordinator, MagicMock],
    scope: str,
    global_latched: bool,
) -> None:
    """Preserve scoped unowned-fill and failed-shard refusals even for cash Spot sells.

    Given: A trader coordinator with a scoped unowned-fill or failed-shard refusal,
        either alone or alongside the global recovery latch.
    When: A Kraken Spot live cash sell for that refused market or shard is checked
        and dispatched through ``_outbox_publish``.
    Then: Both ``_command_refusal`` and ``_outbox_publish`` keep refusing the sell
        with the scoped refusal cause and publish nothing.
    """
    coord, publisher = coordinator
    cmd = _live_command({"instrument": "BTC-EUR"})
    _arm_refusal(coord, cmd, scope)
    if global_latched:
        coord._recovery_certification_failed = True

    cause = coord._command_refusal(cmd)
    assert cause is not None
    expected_phrase = (
        "could not be assigned" if scope == "fill" else "recorded position on this market"
    )
    assert expected_phrase in cause
    expected_error = "unowned fill" if scope == "fill" else "shard recovery uncertified"
    with pytest.raises(RuntimeError, match=expected_error):
        await coord._outbox_publish(cmd)
    publisher.send.assert_not_awaited()


@pytest.mark.parametrize("scope", ["global", "fill", "shard"])
@pytest.mark.parametrize(
    ("overrides", "description"),
    [
        ({"side": "buy"}, "kraken spot cash buy"),
        ({"instrument": "EUR-USD"}, "settlement currency base hyphen"),
        ({"instrument": "EUR/USD"}, "settlement currency base slash"),
        ({"instrument": "eur-usd"}, "settlement currency base lowercase"),
        ({"instrument": "BTC"}, "missing quote asset"),
        ({"leverage": 2, "reduce_only": True}, "kraken margin reduce-only sell"),
        ({"leverage": 2, "reduce_only": False}, "kraken margin sell"),
        ({"leverage": None, "reduce_only": True}, "kraken spot cash sell with reduce_only"),
        (
            {"exchange": "kraken_futures", "reduce_only": True},
            "kraken futures reduce-only sell",
        ),
        (
            {"exchange": "kraken_futures", "reduce_only": False},
            "kraken futures sell",
        ),
        ({"exchange": "paper", "mode": "paper"}, "paper sell"),
        ({"mode": "paper"}, "kraken paper mode sell"),
        ({"wallet": None}, "walletless kraken spot sell"),
        ({"command_type": "replace"}, "non-submit command verb"),
    ],
)
async def test_non_cash_spot_sell_commands_remain_refused(
    coordinator: tuple[TraderCoordinator, MagicMock],
    scope: str,
    overrides: _CommandOverrides,
    description: str,
) -> None:
    """Keep buys, EUR-base sells, margin, futures, paper, and reduce-only orders refused.

    Given: A trader coordinator in any of the three recovery refusal states.
    When: A non-qualifying command is checked via ``_command_refusal`` and ``_outbox_publish``.
    Then: Both report a refusal, raise ``RuntimeError``, and publish nothing.
    """
    coord, publisher = coordinator
    cmd = _live_command(overrides)
    _arm_refusal(coord, cmd, scope)

    assert coord._command_refusal(cmd) is not None, description
    with pytest.raises(RuntimeError, match="order execution refused"):
        await coord._outbox_publish(cmd)
    publisher.send.assert_not_awaited()


async def test_mismatched_shard_key_cash_spot_sell_remains_refused(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Refuse a cash spot sell whose shard key disagrees with its wallet or mode.

    Given: A trader coordinator whose global recovery certification failed.
    When: A Kraken Spot live cash sell carries a malformed, paper, or foreign-wallet shard key.
    Then: Both ``_command_refusal`` and ``_outbox_publish`` continue refusing it.
    """
    coord, publisher = coordinator
    coord._recovery_certification_failed = True
    bad_shards = [
        "not-a-valid-shard",
        compute_shard_key(
            instrument="BTC-USD",
            exchange="kraken",
            mode="paper",
            wallet_public_id=fixtures.WALLET,
            strategy_tag=None,
        ),
        compute_shard_key(
            instrument="BTC-USD",
            exchange="kraken",
            mode="live",
            wallet_public_id=fixtures.OTHER_WALLET,
            strategy_tag=None,
        ),
    ]
    for shard_key in bad_shards:
        cmd = _live_command({"shard_key": shard_key})
        assert coord._command_refusal(cmd) is not None
        with pytest.raises(RuntimeError, match="order execution refused"):
            await coord._outbox_publish(cmd)
    publisher.send.assert_not_awaited()


async def test_strategy_sell_signal_still_refused_under_recovery_failure(
    coordinator: tuple[TraderCoordinator, MagicMock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Keep strategy sell signals refused because they size from the uncertified engine.

    Given: A trader coordinator whose global recovery certification failed.
    When: A live Kraken Spot SELL strategy signal arrives at ``_route_signal``.
    Then: The signal is refused with ``recovery-uncertified`` and nothing is published.
    """
    coord, publisher = coordinator
    coord._recovery_certification_failed = True
    refuse_mock = AsyncMock()
    monkeypatch.setattr(coord, "_refuse_signal", refuse_mock)
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    signal = SignalData(
        public_id="sig-spot-sell-1",
        timestamp=now,
        session_id="signal-session",
        sequence_id=1,
        fired_at=now,
        strategy_name="sma50",
        exchange="kraken",
        instrument="BTC-EUR",
        side="sell",
        strength=1.0,
        reason="recovery refusal control",
        price=50000.0,
        wallet_public_id=fixtures.WALLET,
    )

    await coord._route_signal(signal)

    refuse_mock.assert_awaited_once_with(signal, "recovery-uncertified")
    publisher.send.assert_not_awaited()


@pytest.mark.parametrize(
    ("terms", "expected"),
    [
        (
            RecoveryOrderTerms(
                exchange="kraken",
                mode="live",
                instrument="BTC-EUR",
                side="sell",
                leverage=None,
                reduce_only=False,
                wallet_public_id=fixtures.WALLET,
                command_type="create",
            ),
            True,
        ),
        (
            RecoveryOrderTerms(
                exchange="kraken",
                mode="live",
                instrument="BTC/USD",
                side="sell",
                leverage=None,
                reduce_only=False,
                wallet_public_id=fixtures.WALLET,
                command_type="submit",
            ),
            True,
        ),
        (
            RecoveryOrderTerms(
                exchange="kraken",
                mode="live",
                instrument="EUR-USD",
                side="sell",
                leverage=None,
                reduce_only=False,
                wallet_public_id=fixtures.WALLET,
            ),
            False,
        ),
        (
            RecoveryOrderTerms(
                exchange="kraken",
                mode="live",
                instrument=" -EUR",
                side="sell",
                leverage=None,
                reduce_only=False,
                wallet_public_id=fixtures.WALLET,
            ),
            False,
        ),
        (
            RecoveryOrderTerms(
                exchange="kraken",
                mode="live",
                instrument="BTC- ",
                side="sell",
                leverage=None,
                reduce_only=False,
                wallet_public_id=fixtures.WALLET,
            ),
            False,
        ),
        (
            RecoveryOrderTerms(
                exchange="kraken",
                mode="live",
                instrument="BTC-EUR",
                side="sell",
                leverage=None,
                reduce_only=False,
                wallet_public_id="",
            ),
            False,
        ),
        (
            RecoveryOrderTerms(
                exchange="kraken",
                mode="live",
                instrument="BTC-EUR",
                side="sell",
                leverage=None,
                reduce_only=False,
                wallet_public_id=fixtures.WALLET,
                command_type="cancel",
            ),
            False,
        ),
    ],
)
def test_is_wallet_proved_cash_spot_sell_predicate(
    terms: RecoveryOrderTerms,
    expected: bool,
) -> None:
    """Validate every branch of the wallet-proved cash-spot-sell predicate.

    Given: Explicit ``RecoveryOrderTerms`` covering valid and boundary inputs.
    When: ``is_wallet_proved_cash_spot_sell`` evaluates each candidate.
    Then: Only live Kraken unlevered non-reduce-only non-EUR-base sells with a
        wallet and create/submit command verb return True.
    """
    assert is_wallet_proved_cash_spot_sell(terms) is expected


def test_order_refusal_reason_guards_order_scope_agreement(
    coordinator: tuple[TraderCoordinator, MagicMock],
) -> None:
    """Reject order terms that disagree with the queried exchange, instrument, or shard.

    Given: A refusing coordinator with started workers.
    When: ``order_refusal_reason`` is queried with None, mismatched exchange/instrument,
        mismatched shard key, and matching Kraken Spot live cash sell terms.
    Then: Only the matching cash-spot-sell query returns None; every mismatch fails closed.
    """
    coord, _publisher = coordinator
    coord._lifetime.workers = [MagicMock()]
    coord._recovery_certification_failed = True
    shard = compute_shard_key(
        instrument="BTC-EUR",
        exchange="kraken",
        mode="live",
        wallet_public_id=fixtures.WALLET,
        strategy_tag=None,
    )
    valid = RecoveryOrderTerms(
        exchange="kraken",
        mode="live",
        instrument="BTC-EUR",
        side="sell",
        leverage=None,
        reduce_only=False,
        wallet_public_id=fixtures.WALLET,
    )
    wrong_instrument = RecoveryOrderTerms(
        exchange="kraken",
        mode="live",
        instrument="ETH-EUR",
        side="sell",
        leverage=None,
        reduce_only=False,
        wallet_public_id=fixtures.WALLET,
    )
    assert coord.order_refusal_reason(exchange="kraken", instrument="BTC-EUR", shard_key=shard)
    assert coord.order_refusal_reason(
        exchange="kraken",
        instrument="BTC-EUR",
        shard_key=shard,
        order=wrong_instrument,
    )
    assert coord.order_refusal_reason(
        exchange="paper",
        instrument="BTC-EUR",
        shard_key=shard,
        order=valid,
    )
    assert (
        coord.order_refusal_reason(
            exchange="kraken",
            instrument="BTC-EUR",
            shard_key=shard,
            order=valid,
        )
        is None
    )
