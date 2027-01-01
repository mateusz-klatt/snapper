"""Choose which of an executor's waiting commands goes next.

An executor handles one command after another. A submit may leave only within the
dispatch limit after its signal, while a cancel stays valid for as long as it waits.
After a stop, many cancels can arrive just before the owner closes a position. In the
order of arrival the exit could then wait until its limit is over, and the position
would stay open.

So an exit goes before the cancels that wait in front of it. Cancels in the exit's own
asset still go first. Their orders can hold the quantity that the exit needs, and a venue
can refuse an order that would trade with another order of the same account. Nothing
passes another submit, a replace or a settings change.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from snapper.api.schemas.base import StrictDataSchema


@dataclass(frozen=True, slots=True)
class WaitingCommand:
    """One received frame that the executor hasn't handled yet.

    Attributes:
        topic: Topic on which the frame arrived.
        payload: Decoded content of the frame.
        message: Parsed content, or None if it can't be parsed.
        passable: Whether an exit may go before this frame.
        canceled_assets: Assets of the pair whose order the frame cancels.
        exit_asset: Asset of the position that the frame closes, or an empty string.
    """

    topic: str
    payload: str
    message: StrictDataSchema[Any] | None = None
    passable: bool = False
    canceled_assets: frozenset[str] = frozenset()
    exit_asset: str = ""


def next_waiting_command(commands: Sequence[WaitingCommand]) -> int:
    """Return the position of the command that goes next.

    The first exit that only passable frames precede goes next, or the first cancel in
    its asset if there is one. Without such an exit the oldest command goes next.

    Args:
        commands: Waiting commands, the oldest first. There is at least one.

    Returns:
        Index into ``commands``.
    """
    for position, command in enumerate(commands):
        if command.exit_asset:
            return next(
                (
                    earlier
                    for earlier, cancel in enumerate(commands[:position])
                    if command.exit_asset in cancel.canceled_assets
                ),
                position,
            )
        if not command.passable:
            break
    return 0
