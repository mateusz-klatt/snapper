"""Tests for ``OrderUnknownRule`` (ambiguous submit and cancel alerts)."""

from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest

from snapper.application.notify.rules.order_rejected import OrderRejectedRule
from snapper.application.notify.rules.order_unknown import OrderUnknownRule
from snapper.core.types import ORDER_STATUS_REASON_ROW_CONFLICT
from snapper.core.types import ORDER_STATUS_REASON_VENUE_LOOKUP
from snapper.core.types import OrderEventType
from snapper.i18n.catalog import resolve_alert_strings
from snapper.messaging.schemas.data import ExecutionData
from snapper.messaging.schemas.data import OrderData
from snapper.messaging.schemas.data import OrderEventData


def _now() -> datetime:
    """Fixed timestamp for deterministic dedup checks."""
    return datetime(2026, 6, 10, 1, 0, 0, tzinfo=UTC)


def _order(
    error: str | None = "timeout after send",
    user: str | None = "user-1",
    status: OrderEventType = "unknown",
    reason: str | None = None,
) -> bytes:
    """Build an OrderData JSON payload for the unknown.* topic family."""
    data = OrderData(
        session_id="s1",
        sequence_id=1,
        public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
        timestamp=_now(),
        client_order_id="coid-unk",
        instrument="BTC-USD",
        exchange="kraken",
        side="buy",
        status=status,
        order_type="market",
        size=0.2,
        filled_size=0.0,
        reason=reason,
        error=error,
        created_at=_now(),
        wallet_public_id="wallet-1",
        operator_public_id=None,
        user_public_id=user,
    )
    return data.to_json().encode("utf-8")


def _cancel_event(
    *,
    event: OrderEventType = "unknown",
    reason: str | None = "redirect; read-back failed: timeout",
    user: str | None = "user-1",
    client_order_id: str = "coid-unk",
    exchange_order_id: str = "ex-cancel-1",
) -> bytes:
    """Build an OrderEventData JSON payload for cancel unknown alerts."""
    data = OrderEventData(
        session_id="s1",
        sequence_id=2,
        public_id="019dbb34-f439-77bd-afa8-ee5321d60308",
        timestamp=_now(),
        exchange_order_id=exchange_order_id,
        client_order_id=client_order_id,
        exchange="walutomat",
        instrument="EUR-PLN",
        event=event,
        reason=reason,
        wallet_public_id="wallet-1" if user is not None else "",
        operator_public_id="op-1" if user is not None else None,
        user_public_id=user,
    )
    return data.to_json().encode("utf-8")


class TestOrderUnknownRule:
    """Fires on every unknown event; safety-critical; warns against assuming flat."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("reason", "alerts"), [(ORDER_STATUS_REASON_VENUE_LOOKUP, 0), ("something-new", 1)]
    )
    async def test_stays_quiet_only_while_the_lookup_runs(self, reason: str, alerts: int) -> None:
        """The early event of a running lookup alerts nobody, any other reason does.

        Given: An unknown order with the marker of a running lookup or another reason.
        When: The rule evaluates the event.
        Then: Only the marker keeps it quiet.
        """
        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        rows = await OrderUnknownRule().evaluate(
            "orders.events.kraken.BTC-USD.unknown", _order(reason=reason), repo, _now()
        )
        assert len(rows) == alerts

    async def test_row_conflict_does_not_promise_a_lookup(self) -> None:
        """An order that Snapper refuses to manage asks for a manual check.

        Given: An unknown order that our own record contradicts.
        When: The rule evaluates the event.
        Then: The text names the exchange and the manual check, has no localized
            body that says something else, and is still safety-critical.
        """
        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])
        [row] = await OrderUnknownRule().evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(reason=ORDER_STATUS_REASON_ROW_CONFLICT),
            repo,
            _now(),
        )
        assert row["title"] == "Order needs a manual check"
        assert "Check the order at the exchange" in row["body"]
        assert "verification pending" not in row["body"]
        payload = row["payload"]
        assert payload is not None
        assert payload["title_loc_key"] == "alerts.title.order_manual_check"
        assert payload["body_loc_key"] == "alerts.body.order_manual_check"
        assert payload["body_loc_args"] == ["BUY", "0.2", "BTC-USD", "kraken"]
        assert resolve_alert_strings(
            payload=payload,
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="en",
        ) == (row["title"], row["body"])
        pl_title, pl_body = resolve_alert_strings(
            payload=payload,
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="pl",
        )
        assert pl_title == "Zlecenie wymaga ręcznego sprawdzenia"
        assert "Sprawdź zlecenie bezpośrednio na giełdzie." in pl_body
        assert "weryfikac" not in pl_body.casefold()
        assert row["is_safety_critical"] is True
        assert row["dedup_key"] == "order_unknown.row_conflict.coid-unk"

    @pytest.mark.asyncio
    async def test_row_conflict_dedup_key_is_independent_of_generic_unknown(self) -> None:
        """Generic UNKNOWN and ROW_CONFLICT both fire within 300s without suppressing each other.

        Given: An in-memory dedup store tracking emitted keys within the 300s window.
        When: A generic ``UNKNOWN`` and a ``ROW_CONFLICT`` arrive in either order,
            followed by a repeat of each.
        Then: Both distinct alerts emit once and only same-kind repeats are suppressed.
        """
        rule = OrderUnknownRule()
        repo = MagicMock()
        seen: dict[str, list[dict[str, datetime]]] = {}
        now = _now()

        async def _fake_dedup(
            *,
            user_public_id: str,
            dedup_key: str,
            since: datetime,
        ) -> list[dict[str, datetime]]:
            assert user_public_id == "user-1"
            assert since <= now
            return list(seen.get(dedup_key, []))

        repo.list_alert_events_with_dedup_key = AsyncMock(side_effect=_fake_dedup)
        topic = "orders.events.kraken.BTC-USD.unknown"

        for event in (_order(), _order(reason=ORDER_STATUS_REASON_ROW_CONFLICT)):
            emitted = await rule.evaluate(topic, event, repo, now)
            assert len(emitted) == 1
            seen.setdefault(emitted[0]["dedup_key"], []).append({"created_at": now})

        assert set(seen) == {"order_unknown.coid-unk", "order_unknown.row_conflict.coid-unk"}
        assert await rule.evaluate(topic, _order(), repo, now) == []
        assert (
            await rule.evaluate(topic, _order(reason=ORDER_STATUS_REASON_ROW_CONFLICT), repo, now)
            == []
        )

        seen.clear()
        for event in (_order(reason=ORDER_STATUS_REASON_ROW_CONFLICT), _order()):
            emitted = await rule.evaluate(topic, event, repo, now)
            assert len(emitted) == 1
            seen.setdefault(emitted[0]["dedup_key"], []).append({"created_at": now})

        assert set(seen) == {"order_unknown.coid-unk", "order_unknown.row_conflict.coid-unk"}

    @pytest.mark.asyncio
    async def test_fires_on_unknown(self) -> None:
        """An unknown event emits one safety-critical high-priority alert."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(),
            repo,
            _now(),
        )

        assert len(rows) == 1
        assert rows[0]["is_safety_critical"] is True
        assert rows[0]["priority"] == "high"
        assert "do not assume the position is closed" in rows[0]["body"]
        payload = rows[0]["payload"]
        assert payload is not None
        assert payload["title_loc_key"] == "alerts.title.order_unknown"
        assert payload["body_loc_key"] == "alerts.body.order_unknown_unresolved"
        assert payload["body_loc_args"] == [
            "BUY",
            "0.2",
            "BTC-USD",
            "timeout after send",
        ]

    @pytest.mark.asyncio
    async def test_ignores_other_suffixes(self) -> None:
        """Non-unknown topics are ignored by this rule."""
        rule = OrderUnknownRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.rejected",
            _order(),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_rejected_rule_does_not_fire_on_unknown(self) -> None:
        """OrderRejectedRule stays silent on the unknown suffix.

        The whole point of UNKNOWN is that the order was NOT rejected —
        a rejection alert here would tell the operator the opposite of
        the truth.
        """
        rule = OrderRejectedRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_strategy_order_fans_out_to_admins(self) -> None:
        """Events without user scope fan out to the admin set.

        Strategy orders have no user_public_id; silencing their alert
        would hide exactly the unknowns nobody is watching, so they go
        to every admin with read:system_status (one row each).
        """
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1", "admin-2"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(user=None),
            repo,
            _now(),
        )

        assert [r["user_public_id"] for r in rows] == ["admin-1", "admin-2"]
        repo.list_users_with_permission.assert_awaited_once_with("read:system_status")

    @pytest.mark.asyncio
    async def test_strategy_order_with_no_admins_drops(self) -> None:
        """No user scope and no admins leaves nothing to deliver."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=[])

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(user=None),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_malformed_payload_returns_empty(self) -> None:
        """Unparseable payload bytes produce no alert."""
        rule = OrderUnknownRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            b"not json",
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_non_order_payload_returns_empty(self) -> None:
        """A valid message of a different type produces no alert."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        fill = ExecutionData(
            session_id="s1",
            sequence_id=1,
            public_id="019dbb34-f439-77bd-afa8-ee5321d60307",
            timestamp=_now(),
            trade_id="t-1",
            exchange_order_id="ex-1",
            client_order_id="coid-unk",
            instrument="BTC-USD",
            exchange="kraken",
            side="buy",
            size=0.2,
            price=50000.0,
            last_size=0.2,
            last_price=50000.0,
            fee=0.1,
            fee_asset="USD",
            status="filled",
            executed_at=_now(),
        )

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            fill.to_json().encode("utf-8"),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_dedup_window_suppresses_repeat(self) -> None:
        """A second unknown alert within the window is suppressed."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[{"created_at": _now()}])

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_default_reason_when_error_missing(self) -> None:
        """A missing error falls back to the generic ambiguous text."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(error=None),
            repo,
            _now(),
        )

        assert len(rows) == 1
        assert "ambiguous venue response" in rows[0]["body"]

    @pytest.mark.asyncio
    async def test_mismatched_order_data_status_returns_empty(self) -> None:
        """An OrderData with non-unknown status on an unknown topic is ignored."""
        rule = OrderUnknownRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(status="rejected"),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_fires_on_cancel_unknown_order_event_data(self) -> None:
        """An ambiguous cancel OrderEventData emits a safety-critical order_unknown alert."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])

        rows = await rule.evaluate(
            "orders.events.walutomat.EUR-PLN.unknown",
            _cancel_event(),
            repo,
            _now(),
        )

        assert len(rows) == 1
        row = rows[0]
        assert row["alert_type"] == "order_unknown"
        assert row["is_safety_critical"] is True
        assert row["priority"] == "high"
        assert row["user_public_id"] == "user-1"
        assert row["operator_public_id"] == "op-1"
        assert row["wallet_public_id"] == "wallet-1"
        assert row["title"] == "Order cancel state unknown"
        assert "EUR-PLN" in row["body"]
        assert "ex-cancel-1" in row["body"]
        assert "redirect; read-back failed: timeout" in row["body"]
        assert "do not assume the order is cancelled" in row["body"]
        assert row["dedup_key"] == "order_unknown.cancel.coid-unk"
        assert row["thread_key"] == "snapper.order.coid-unk"
        assert row["source_topic"] == "orders.events.walutomat.EUR-PLN.unknown"
        payload = row["payload"]
        assert payload is not None
        assert payload["deep_link_path"] == "/orders/coid-unk"
        assert payload["client_order_id"] == "coid-unk"
        assert payload["exchange_order_id"] == "ex-cancel-1"
        assert payload["reason"] == "redirect; read-back failed: timeout"
        assert payload["error"] is None
        assert payload["body_suppressed"] is False
        assert payload["title_loc_key"] == "alerts.title.order_cancel_unknown"
        assert payload["body_loc_key"] == "alerts.body.order_cancel_unknown"
        assert payload["body_loc_args"] == [
            "EUR-PLN",
            "ex-cancel-1",
            "redirect; read-back failed: timeout",
        ]
        en_title, en_body = resolve_alert_strings(
            payload=payload,
            fallback_title="Fallback unused",
            fallback_body="Fallback unused",
            user_language="en",
        )
        assert en_title == row["title"]
        assert en_body.casefold() == row["body"].casefold()
        title, body = resolve_alert_strings(
            payload=payload,
            fallback_title=row["title"],
            fallback_body=row["body"],
            user_language="pl",
        )
        assert title == "Stan anulowania zlecenia nieznany"
        assert "EUR-PLN" in body
        assert "ex-cancel-1" in body
        assert "redirect; read-back failed: timeout" in body

    @pytest.mark.asyncio
    async def test_cancel_unknown_fans_out_to_admins_when_unscoped(self) -> None:
        """Unscoped cancel unknown events fan out to admins with distinct payload dicts."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=["admin-1", "admin-2"])
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])

        rows = await rule.evaluate(
            "orders.events.walutomat.EUR-PLN.unknown",
            _cancel_event(user=None),
            repo,
            _now(),
        )

        assert [r["user_public_id"] for r in rows] == ["admin-1", "admin-2"]
        assert rows[0]["wallet_public_id"] is None
        assert rows[0]["operator_public_id"] is None
        assert rows[0]["payload"] is not rows[1]["payload"]
        repo.list_users_with_permission.assert_awaited_once_with("read:system_status")

    @pytest.mark.asyncio
    async def test_cancel_unknown_without_admins_drops(self) -> None:
        """Unscoped cancel unknown with no admins returns an empty list."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_users_with_permission = AsyncMock(return_value=[])

        rows = await rule.evaluate(
            "orders.events.walutomat.EUR-PLN.unknown",
            _cancel_event(user=None),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_cancel_unknown_dedup_key_is_independent_of_submit_unknown(self) -> None:
        """A recent submit-unknown page does not suppress a cancel-unknown on the same order."""
        rule = OrderUnknownRule()
        repo = MagicMock()

        async def _fake_dedup(
            *,
            user_public_id: str,
            dedup_key: str,
            since: datetime,
        ) -> list[dict[str, datetime]]:
            assert user_public_id == "user-1"
            assert since <= _now()
            if dedup_key == "order_unknown.coid-unk":
                return [{"created_at": _now()}]
            return []

        repo.list_alert_events_with_dedup_key = AsyncMock(side_effect=_fake_dedup)

        submit_rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _order(),
            repo,
            _now(),
        )
        cancel_rows = await rule.evaluate(
            "orders.events.kraken.BTC-USD.unknown",
            _cancel_event(),
            repo,
            _now(),
        )

        assert submit_rows == []
        assert len(cancel_rows) == 1
        assert cancel_rows[0]["dedup_key"] == "order_unknown.cancel.coid-unk"

    @pytest.mark.asyncio
    async def test_cancel_unknown_dedup_suppresses_repeat_cancel(self) -> None:
        """A repeat cancel-unknown within the window is suppressed."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[{"created_at": _now()}])

        rows = await rule.evaluate(
            "orders.events.walutomat.EUR-PLN.unknown",
            _cancel_event(),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_cancel_unknown_default_reason_and_exchange_order_id_fallback(self) -> None:
        """Missing reason and empty client_order_id fall back cleanly."""
        rule = OrderUnknownRule()
        repo = MagicMock()
        repo.list_alert_events_with_dedup_key = AsyncMock(return_value=[])

        rows = await rule.evaluate(
            "orders.events.walutomat.EUR-PLN.unknown",
            _cancel_event(reason=None, client_order_id="", exchange_order_id="ex-only-9"),
            repo,
            _now(),
        )

        assert len(rows) == 1
        assert "ambiguous venue response" in rows[0]["body"]
        assert rows[0]["dedup_key"] == "order_unknown.cancel.ex-only-9"
        assert rows[0]["thread_key"] == "snapper.order.ex-only-9"
        payload = rows[0]["payload"]
        assert payload is not None
        assert payload["deep_link_path"] == "/orders/ex-only-9"

    @pytest.mark.asyncio
    async def test_mismatched_order_event_data_event_returns_empty(self) -> None:
        """An OrderEventData whose event is not unknown is ignored on .unknown topics."""
        rule = OrderUnknownRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "orders.events.walutomat.EUR-PLN.unknown",
            _cancel_event(event="cancelled"),
            repo,
            _now(),
        )

        assert rows == []

    @pytest.mark.asyncio
    async def test_rejected_rule_ignores_cancel_unknown_event(self) -> None:
        """OrderRejectedRule stays silent on a cancel unknown OrderEventData."""
        rule = OrderRejectedRule()
        repo = MagicMock()

        rows = await rule.evaluate(
            "orders.events.walutomat.EUR-PLN.unknown",
            _cancel_event(),
            repo,
            _now(),
        )

        assert rows == []
