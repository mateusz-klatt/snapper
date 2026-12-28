"""Shared pytest fixtures for notification paging tests."""

import pytest

from snapper.application.notify import live_halt_paging
from snapper.application.trade.live_halt_protection import read_halt_protection
from snapper.application.trade.live_halt_protection import read_kept_halt_orders
from tests.helpers.live_halt import relax_timeout_defaults


@pytest.fixture(autouse=True)
def relax_halt_paging_read_bounds(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep slow fixture database reads from obscuring paging behavior under test.

    Tests that explicitly verify production detail-read or pass budgets opt out
    with ``@pytest.mark.halt_read_bound``.
    """
    if request.node.get_closest_marker("halt_read_bound") is not None:
        return
    relax_timeout_defaults(
        monkeypatch,
        module_attrs=((live_halt_paging, "_PROTECTION_DETAIL_TIMEOUT_SECONDS"),),
        kwarg_defaults=(
            (read_halt_protection, "detail_timeout_seconds"),
            (read_kept_halt_orders, "detail_timeout_seconds"),
        ),
    )
