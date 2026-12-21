"""Smoke test for "responsive as projects grow": a 10,000-deep chain inside a
collection of 100,000 tasks. It guards against regressions (for example a
lost index or a per-hop query); it is not a load test."""

import random
import statistics
import time

import pytest

from app.cache import ChainCache, CircuitBreaker
from app.models import ChainStatus
from app.repository import TaskRepository
from app.service import DependencyService

DEPTH = 10_000
OTHER_TASKS = 90_000
UNCACHED_P95_BUDGET_S = 2.0  # measured ~0.8s on a laptop; a per-hop query would take many seconds
CACHED_P95_BUDGET_S = 0.2


def p95(samples):
    return statistics.quantiles(samples, n=20)[-1]


@pytest.mark.perf
async def test_deep_chain_in_a_large_collection(mongo_db, redis_client):
    rng = random.Random(42)
    deep = [
        {"id": f"d{i}", "title": f"Task {i}", "parent_task_id": f"d{i - 1}" if i else None}
        for i in range(DEPTH)
    ]
    other = [
        {
            "id": f"o{i}",
            "title": f"Other {i}",
            "parent_task_id": f"o{rng.randrange(i)}" if i else None,
        }
        for i in range(OTHER_TASKS)
    ]
    repository = TaskRepository(mongo_db["tasks"])
    await repository.ensure_indexes()
    await mongo_db["tasks"].insert_many(deep + other, ordered=False)

    cache = ChainCache(redis_client, 60, CircuitBreaker(3, 30))
    service = DependencyService(repository, cache, max_depth=DEPTH)
    leaf = f"d{DEPTH - 1}"

    uncached = []
    for _ in range(10):
        await redis_client.flushdb()
        start = time.perf_counter()
        chain = await service.get_chain(leaf)
        uncached.append(time.perf_counter() - start)
    assert chain.status is ChainStatus.COMPLETE and len(chain.dependencies) == DEPTH - 1

    cached = []
    for _ in range(10):
        start = time.perf_counter()
        await service.get_chain(leaf)
        cached.append(time.perf_counter() - start)

    print(f"\nuncached p95={p95(uncached):.3f}s cached p95={p95(cached):.3f}s")
    assert p95(uncached) < UNCACHED_P95_BUDGET_S
    assert p95(cached) < CACHED_P95_BUDGET_S
