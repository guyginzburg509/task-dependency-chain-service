"""Redis cache for complete dependency chains, with precise invalidation.

Redis is optional on every path: each error is absorbed here, counted by a
circuit breaker, and the caller falls back to MongoDB. Keys:

- ``chain:{T}``   the serialized complete chain of task T (TTL)
- ``members:{A}`` the tasks whose cached chain contains A (same TTL)
"""

import logging
import time
from collections.abc import Callable, Iterable
from enum import StrEnum

import redis.asyncio as redis
from pydantic import ValidationError
from redis.exceptions import RedisError

from app.models import DependencyChain

logger = logging.getLogger(__name__)

CACHE_ERRORS = (RedisError, OSError)
UNLINK_CHUNK = 1000


def chain_key(task_id: str) -> str:
    return f"chain:{task_id}"


def members_key(task_id: str) -> str:
    return f"members:{task_id}"


class CacheResult(StrEnum):
    HIT = "hit"
    MISS = "miss"
    BYPASS = "bypass"  # Redis failed or the circuit is open


class CircuitBreaker:
    """Skips Redis for ``reset_seconds`` after ``failure_threshold`` consecutive
    failures, so an outage does not add a timeout to every request. After the
    pause, calls are allowed again; the first failure reopens the circuit."""

    def __init__(
        self,
        failure_threshold: int,
        reset_seconds: float,
        clock: Callable[[], float] = time.monotonic,
    ):
        self._threshold = failure_threshold
        self._reset_seconds = reset_seconds
        self._clock = clock
        self._failures = 0
        self._opened_at: float | None = None

    @property
    def is_open(self) -> bool:
        return self._opened_at is not None

    def allow(self) -> bool:
        if self._opened_at is None:
            return True
        return self._clock() - self._opened_at >= self._reset_seconds

    def record_success(self) -> None:
        if self._opened_at is not None:
            logger.info("redis circuit closed")
        self._failures = 0
        self._opened_at = None

    def record_failure(self, error: BaseException) -> None:
        self._failures += 1
        if self._opened_at is not None:
            # A trial call after the pause failed: start a new pause.
            self._opened_at = self._clock()
        elif self._failures >= self._threshold:
            self._opened_at = self._clock()
            logger.warning(
                "redis circuit opened",
                extra={"error": repr(error), "pause_seconds": self._reset_seconds},
            )


class ChainCache:
    def __init__(self, client: redis.Redis, ttl_seconds: int, breaker: CircuitBreaker):
        self._redis = client
        self._ttl = ttl_seconds
        self._breaker = breaker

    async def get(self, task_id: str) -> tuple[DependencyChain | None, CacheResult]:
        if not self._breaker.allow():
            return None, CacheResult.BYPASS
        try:
            raw = await self._redis.get(chain_key(task_id))
        except CACHE_ERRORS as error:
            self._breaker.record_failure(error)
            return None, CacheResult.BYPASS
        self._breaker.record_success()
        if raw is None:
            return None, CacheResult.MISS
        try:
            return DependencyChain.model_validate_json(raw), CacheResult.HIT
        except ValidationError:
            logger.warning("unreadable cache entry ignored", extra={"task_id": task_id})
            return None, CacheResult.MISS

    async def set(self, chain: DependencyChain) -> None:
        """Best effort. Only call this with a complete chain.

        Atomic (MULTI/EXEC): an invalidation can never run between storing the
        chain and registering it under its members, so it cannot miss the entry.
        """
        if not self._breaker.allow():
            return
        pipe = self._redis.pipeline(transaction=True)
        pipe.set(chain_key(chain.task_id), chain.model_dump_json(), ex=self._ttl)
        for dependency in chain.dependencies:
            pipe.sadd(members_key(dependency.id), chain.task_id)
            pipe.expire(members_key(dependency.id), self._ttl)
        try:
            await pipe.execute()
        except CACHE_ERRORS as error:
            self._breaker.record_failure(error)
            return
        self._breaker.record_success()

    async def invalidate(self, task_ids: Iterable[str]) -> bool:
        """Drop the cached chain of each task, and every cached chain that contains it.

        Returns False if Redis could not be reached; the TTL then bounds staleness.
        """
        ids = list(task_ids)
        if not ids:
            return True
        if not self._breaker.allow():
            logger.warning("cache invalidation skipped, circuit open", extra={"tasks": len(ids)})
            return False
        try:
            pipe = self._redis.pipeline(transaction=False)
            for task_id in ids:
                pipe.smembers(members_key(task_id))
            dependents = await pipe.execute()
            keys = {chain_key(t) for t in ids} | {members_key(t) for t in ids}
            keys |= {chain_key(m) for group in dependents for m in group}
            # UNLINK frees memory in the background, and chunking keeps each
            # command short even when a root has very many cached descendants.
            ordered = sorted(keys)
            for start in range(0, len(ordered), UNLINK_CHUNK):
                await self._redis.unlink(*ordered[start : start + UNLINK_CHUNK])
        except CACHE_ERRORS as error:
            self._breaker.record_failure(error)
            logger.warning(
                "cache invalidation failed", extra={"tasks": len(ids), "error": repr(error)}
            )
            return False
        self._breaker.record_success()
        return True
