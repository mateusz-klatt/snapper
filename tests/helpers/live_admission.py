"""Admission doubles for tests focused on separate order flow behavior."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from unittest.mock import MagicMock
from uuid import uuid7

from snapper.application.trade.caps_enforcer import Guard
from snapper.application.trade.caps_enforcer import TradingCapsEnforcer
from snapper.application.trade.submission import TradeCommandSubmission


@asynccontextmanager
async def _admit(submission: TradeCommandSubmission) -> AsyncIterator[Guard]:
    """Provide an admitted command with its existing attribution."""
    yield Guard(submission, str(uuid7()))


def admitting_caps_enforcer() -> TradingCapsEnforcer:
    """Supply a passing guard when a test isolates another part of order flow.

    Returns:
        An enforcer double that yields an admitted submission.
    """
    return MagicMock(
        spec=TradingCapsEnforcer,
        guard=_admit,
        guard_service_principal=_admit,
    )
