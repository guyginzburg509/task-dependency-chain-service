import logging

import fakeredis
import pytest
from redis.exceptions import ConnectionError as RedisConnectionError

from app.cache import (
    UNLINK_CHUNK,
    CacheResult,
    ChainCache,
    CircuitBreaker,
    chain_key,
    members_key,
)
from app.models import ChainStatus, DependencyChain, Task

TTL = 60


def make_chain(task_id, *ancestor_ids):
    deps = [Task(id=a, title=a, parent_task_id=None) for a in ancestor_ids]
    return DependencyChain(task_id=task_id, status=ChainStatus.COMPLETE, dependencies=deps)


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class BrokenRedis:
    """Every call fails as if Redis were down."""

    def __init__(self):
        self.calls = 0

    async def get(self, *_):
        self.calls += 1
        raise RedisConnectionError("down")

    async def unlink(self, *_):
        raise RedisConnectionError("down")

    def pipeline(self, transaction=False):
        return BrokenPipeline(self)


class BrokenPipeline:
    def __init__(self, owner):
        self._owner = owner

    def __getattr__(self, _name):
        return lambda *args, **kwargs: None

    async def execute(self):
        self._owner.calls += 1
        raise RedisConnectionError("down")


@pytest.fixture
def redis_client():
    return fakeredis.FakeAsyncRedis(decode_responses=True)


@pytest.fixture
def cache(redis_client):
    return ChainCache(redis_client, TTL, CircuitBreaker(3, 30))


# ---------- ChainCache with a working Redis ----------


async def test_get_miss(cache):
    assert await cache.get("X") == (None, CacheResult.MISS)


async def test_set_then_get_hit(cache):
    chain = make_chain("C", "B", "A")
    await cache.set(chain)
    assert await cache.get("C") == (chain, CacheResult.HIT)


async def test_set_records_membership_and_ttl(cache, redis_client):
    await cache.set(make_chain("C", "B", "A"))
    assert await redis_client.smembers(members_key("A")) == {"C"}
    assert await redis_client.smembers(members_key("B")) == {"C"}
    assert 0 < await redis_client.ttl(chain_key("C")) <= TTL
    assert 0 < await redis_client.ttl(members_key("A")) <= TTL


async def test_unreadable_entry_is_a_miss(cache, redis_client, caplog):
    await redis_client.set(chain_key("X"), "{not valid")
    assert await cache.get("X") == (None, CacheResult.MISS)
    assert "unreadable cache entry ignored" in caplog.text


async def test_invalidate_removes_own_chain_and_every_chain_containing_the_task(
    cache, redis_client
):
    await cache.set(make_chain("C", "B", "A"))
    await cache.set(make_chain("B", "A"))
    await cache.set(make_chain("Z", "Y"))

    assert await cache.invalidate(["A"]) is True

    assert await redis_client.exists(chain_key("C"), chain_key("B"), members_key("A")) == 0
    assert await redis_client.exists(chain_key("Z")) == 1


async def test_invalidate_nothing_is_a_no_op(cache):
    assert await cache.invalidate([]) is True


# ---------- Redis failures ----------


async def test_get_failure_is_a_bypass_and_opens_the_circuit(caplog):
    broken = BrokenRedis()
    cache = ChainCache(broken, TTL, CircuitBreaker(2, 30, clock=Clock()))
    caplog.set_level(logging.WARNING)

    assert await cache.get("X") == (None, CacheResult.BYPASS)
    assert await cache.get("X") == (None, CacheResult.BYPASS)
    assert "redis circuit opened" in caplog.text

    # While open, Redis is not called at all.
    assert await cache.get("X") == (None, CacheResult.BYPASS)
    assert broken.calls == 2


async def test_set_failure_is_swallowed():
    broken = BrokenRedis()
    cache = ChainCache(broken, TTL, CircuitBreaker(1, 30, clock=Clock()))
    await cache.set(make_chain("B", "A"))
    assert broken.calls == 1
    await cache.set(make_chain("B", "A"))  # circuit open: skipped
    assert broken.calls == 1


async def test_invalidate_failure_returns_false(caplog):
    cache = ChainCache(BrokenRedis(), TTL, CircuitBreaker(5, 30, clock=Clock()))
    assert await cache.invalidate(["A"]) is False
    assert "cache invalidation failed" in caplog.text


async def test_invalidate_with_open_circuit_is_skipped(caplog):
    cache = ChainCache(BrokenRedis(), TTL, CircuitBreaker(1, 30, clock=Clock()))
    await cache.get("X")  # opens the circuit
    assert await cache.invalidate(["A"]) is False
    assert "cache invalidation skipped" in caplog.text


# ---------- CircuitBreaker ----------


def test_breaker_opens_after_threshold_and_retries_after_pause(caplog):
    caplog.set_level(logging.INFO)
    clock = Clock()
    breaker = CircuitBreaker(failure_threshold=2, reset_seconds=30, clock=clock)
    error = RuntimeError("x")

    breaker.record_failure(error)
    assert breaker.allow() and not breaker.is_open
    breaker.record_failure(error)
    assert breaker.is_open and not breaker.allow()

    clock.now = 30
    assert breaker.allow()  # trial call allowed after the pause
    breaker.record_failure(error)  # trial failed: new pause from now
    assert not breaker.allow()

    clock.now = 60
    assert breaker.allow()
    breaker.record_success()
    assert not breaker.is_open and breaker.allow()
    assert "redis circuit closed" in caplog.text


def test_success_on_a_closed_breaker_resets_the_count():
    breaker = CircuitBreaker(failure_threshold=2, reset_seconds=30, clock=Clock())
    breaker.record_failure(RuntimeError())
    breaker.record_success()
    breaker.record_failure(RuntimeError())
    assert not breaker.is_open


async def test_invalidating_a_task_with_many_cached_dependents_removes_them_all(
    cache, redis_client
):
    dependents = 2 * UNLINK_CHUNK + 1  # forces several UNLINK commands
    for i in range(dependents):
        await cache.set(make_chain(f"T{i}", "A"))
    assert await redis_client.scard(members_key("A")) == dependents

    assert await cache.invalidate(["A"]) is True
    assert await redis_client.dbsize() == 0
