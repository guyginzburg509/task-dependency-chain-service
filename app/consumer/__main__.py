"""Entry point: ``python -m app.consumer``."""

import asyncio
import signal

from app.config import Settings
from app.config import settings as default_settings
from app.consumer.worker import run_worker
from app.logging_config import configure_logging


async def serve(settings: Settings) -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    def request_stop(*_args) -> None:
        loop.call_soon_threadsafe(stop_event.set)

    # signal.signal works on every platform; the handler only wakes the loop.
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, request_stop)
    await run_worker(settings, stop_event)


def main(settings: Settings = default_settings) -> None:
    configure_logging(settings.log_level)
    asyncio.run(serve(settings))


if __name__ == "__main__":
    main()
