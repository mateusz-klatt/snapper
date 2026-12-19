"""Frozen wall clock for async tests whose event loop must keep running."""

import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from unittest.mock import patch

from freezegun import freeze_time
from freezegun.api import FrozenDateTimeFactory


@contextmanager
def freeze_time_around_running_loop(moment: datetime) -> Iterator[FrozenDateTimeFactory]:
    """Freeze the time that code reads, but not the clock of the running event loop.

    ``freeze_time(real_asyncio=True)`` keeps the real clock only for the class that
    ``asyncio.new_event_loop()`` returns. On Windows that is the proactor loop, while
    the tests run on a selector loop, so every sleep and timeout would wait forever.
    Here freezegun sees the class of the running loop instead.

    Args:
        moment: The time at which the clock stands still.

    Yields:
        The frozen clock, which a test can move with ``tick`` or ``move_to``.
    """
    freezer = freeze_time(moment, real_asyncio=True)
    with patch.object(asyncio, "new_event_loop", type(asyncio.get_running_loop())):
        clock = freezer.start()
    try:
        assert isinstance(clock, FrozenDateTimeFactory)
        yield clock
    finally:
        freezer.stop()
