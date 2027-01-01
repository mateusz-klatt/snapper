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

Two limits keep everything else moving. An executor reads only so many commands ahead,
so a busy socket can't keep it from carrying one out. And only so many commands in a row
go before an older one, so a series of exits can't hold up a cancel for good.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any
from typing import Final

from snapper.api.schemas.base import StrictDataSchema

READ_AHEAD_LIMIT: Final = 100
"""Most commands that an executor keeps. Parsing one takes about 0.1 ms or less."""

OVERTAKING_LIMIT: Final = 4
"""Most commands in a row that go before an older one.

An exit on Kraken Spot reads the account first, which costs three points. The call counter
of Kraken's lowest level has room for four such readings. So a fifth exit in a row would
have to wait anyway, while a cancel doesn't wait for the counter.
"""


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


class WaitingCommands:
    """The commands that an executor has received and not carried out yet."""

    def __init__(self) -> None:
        """Start without any command."""
        self._commands: list[WaitingCommand] = []
        self._overtaking = 0

    def __len__(self) -> int:
        """Return how many commands wait."""
        return len(self._commands)

    @property
    def room(self) -> int:
        """Return how many more commands may be read ahead.

        Returns:
            Commands that still fit below the limit.
        """
        return READ_AHEAD_LIMIT - len(self._commands)

    def add(self, command: WaitingCommand) -> None:
        """Put a command behind all others.

        Args:
            command: The command that arrived last.
        """
        self._commands.append(command)

    def take_next(self) -> WaitingCommand:
        """Remove the command that goes next.

        After :data:`OVERTAKING_LIMIT` commands in a row that went before an older one, the
        oldest one goes, whatever waits behind it.

        Returns:
            The command to carry out. At least one has to wait.
        """
        is_turn_of_oldest = self._overtaking == OVERTAKING_LIMIT
        position = 0 if is_turn_of_oldest else next_waiting_command(self._commands)
        self._overtaking = self._overtaking + 1 if position else 0
        return self._commands.pop(position)

    def clear(self) -> None:
        """Forget all commands."""
        self._commands.clear()
        self._overtaking = 0
