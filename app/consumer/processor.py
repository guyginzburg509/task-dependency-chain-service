"""Turns a batch of Kafka records into stored tasks. No Kafka client here, so
the whole write path can be tested with plain objects."""

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Protocol, TypeVar

from pydantic import ValidationError
from pymongo.errors import PyMongoError

from app.cache import ChainCache
from app.db import is_transient
from app.models import TaskEvent
from app.repository import TaskRepository, WriteResult

logger = logging.getLogger(__name__)

T = TypeVar("T")


class Record(Protocol):
    """The parts of an aiokafka ``ConsumerRecord`` that we use."""

    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None


class DeadLetterSink(Protocol):
    async def send(self, record: Record, reason: str) -> None: ...


REJECTED_REASON = "rejected by the task store"


class ShutdownRequested(Exception):
    """Raised when a shutdown arrives while waiting to retry. Nothing is committed."""


@dataclass
class BatchStats:
    applied: int = 0
    duplicate: int = 0
    stale: int = 0
    invalid: int = 0
    rejected: int = 0


class Retry:
    """Retries transient MongoDB errors forever, with capped exponential backoff
    and jitter. The partition pauses instead of dropping or reordering events.
    A shutdown interrupts the wait."""

    def __init__(
        self,
        base_seconds: float,
        max_seconds: float,
        stop_event: asyncio.Event,
        jitter: Callable[[], float] = random.random,
    ):
        self._base = base_seconds
        self._max = max_seconds
        self._stop = stop_event
        self._jitter = jitter

    async def run(self, operation: Callable[[], Awaitable[T]]) -> T:
        attempt = 0
        while True:
            try:
                return await operation()
            except PyMongoError as error:
                if not is_transient(error):
                    raise
                attempt += 1
                delay = min(self._max, self._base * 2 ** (attempt - 1)) * (0.5 + self._jitter() / 2)
                logger.warning(
                    "task store unavailable, retrying",
                    extra={"attempt": attempt, "backoff_s": round(delay, 3), "error": repr(error)},
                )
                await self._wait(delay)

    async def _wait(self, delay: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=delay)
        except TimeoutError:
            return
        raise ShutdownRequested()


def describe(error: ValidationError) -> str:
    """A short reason without the input values, which may hold customer content."""
    return "; ".join(
        f"{'.'.join(str(part) for part in item['loc']) or 'event'}: {item['msg']}"
        for item in error.errors(include_url=False, include_input=False)
    )


class EventProcessor:
    def __init__(
        self,
        repository: TaskRepository,
        cache: ChainCache,
        dead_letters: DeadLetterSink,
        retry: Retry,
    ):
        self._repository = repository
        self._cache = cache
        self._dead_letters = dead_letters
        self._retry = retry

    async def process(self, records: Sequence[Record]) -> BatchStats:
        stats = BatchStats()
        events: list[TaskEvent] = []
        sources: list[Record] = []
        for record in records:
            try:
                event = TaskEvent.model_validate_json(record.value or b"")
            except ValidationError as error:
                reason = describe(error)
                stats.invalid += 1
                logger.warning(
                    "invalid event sent to dead-letter topic",
                    extra={"partition": record.partition, "offset": record.offset, "error": reason},
                )
                await self._dead_letters.send(record, reason)
                continue
            if record.key is not None and record.key != event.id.encode():
                # Accepted, but ordering per task relies on keying by task id.
                logger.warning(
                    "message key does not match task id",
                    extra={
                        "task_id": event.id,
                        "partition": record.partition,
                        "offset": record.offset,
                    },
                )
            events.append(event)
            sources.append(record)

        if not events:
            return stats

        results = await self._retry.run(lambda: self._repository.apply_events(events))
        changed: set[str] = set()
        for event, record, result in zip(events, sources, results, strict=True):
            setattr(stats, result.value, getattr(stats, result.value) + 1)
            if result is WriteResult.APPLIED:
                changed.add(event.id)
            elif result is WriteResult.REJECTED:
                await self._dead_letters.send(record, REJECTED_REASON)
            logger.debug(
                "event processed",
                extra={
                    "task_id": event.id,
                    "partition": record.partition,
                    "offset": record.offset,
                    "result": result.value,
                },
            )

        await self._cache.invalidate(changed)
        return stats
