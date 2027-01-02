"""Feed order commands to an executor through a scripted socket."""

import asyncio

from snapper.infrastructure.exchanges.base import ExchangeClientBase
from snapper.messaging.executors.base import ExchangeExecutorService
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.schemas.data import OrderCancelData
from snapper.messaging.schemas.data import OrderReplaceData
from snapper.messaging.schemas.data import OrderRequestData

type OrderCommand = OrderRequestData | OrderCancelData | OrderReplaceData
type CommandFrame = tuple[str, bytes]


def command_frame(command: OrderCommand) -> CommandFrame:
    """Encode one command as the coordinator publishes it.

    Args:
        command: Submit, cancel or replace.

    Returns:
        Topic and payload.
    """
    suffix = {
        "order_request": "submit",
        "order_cancel": "cancel",
        "order_replace": "replace",
    }[command.type]
    topic = f"orders.commands.{command.exchange}.{command.instrument}.{suffix}"
    return topic, command.to_json().encode()


class CommandSocket(ValidatedSubscriber):
    """Command socket whose frames arrive when the test says so.

    Attributes:
        frames: Frames that wait in the socket. An exception stands for a frame that
            can't be received.
        idle: Set when the executor has handled everything and waits for more.
    """

    def __init__(self, *frames: CommandFrame | Exception) -> None:
        """Start with some waiting frames, and without a real socket behind them.

        Args:
            frames: Frames that have arrived, the oldest first.
        """
        self.frames = list(frames)
        self.idle = asyncio.Event()

    def has_pending(self) -> bool:
        """Report whether a frame waits in the socket.

        Returns:
            True if the next receive gets one at once.
        """
        return bool(self.frames)

    async def recv_multipart(self, flags: int = 0) -> CommandFrame:
        """Return the oldest frame, or wait until the handler is stopped.

        Args:
            flags: Not used.

        Returns:
            Topic and payload.

        Raises:
            Exception: If the script has an error in this place.
        """
        del flags
        if not self.frames:
            self.idle.set()
            await asyncio.Event().wait()
        frame = self.frames.pop(0)
        if isinstance(frame, Exception):
            raise frame
        return frame


async def handle_commands[ClientT: ExchangeClientBase](
    executor: ExchangeExecutorService[ClientT], socket: CommandSocket
) -> None:
    """Run the command handler until it has handled everything and waits for more.

    Args:
        executor: Executor under test.
        socket: Its command socket.

    Raises:
        Exception: If the handler ends with an error.
    """
    executor.running = True
    executor.subscriber = socket
    handler = asyncio.create_task(executor._order_handler())
    idle = asyncio.create_task(socket.idle.wait())
    await asyncio.wait({handler, idle}, return_when=asyncio.FIRST_COMPLETED)
    ended = handler.done()
    idle.cancel()
    handler.cancel()
    await asyncio.gather(idle, handler, return_exceptions=True)
    if ended:
        await handler
