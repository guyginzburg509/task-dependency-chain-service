import pytest
from pymongo.errors import ServerSelectionTimeoutError

from app.models import ChainStatus, DependencyChain
from app.service import DependencyService
from tests.fakes import FakeCache, FakeRepository, doc


def service(repo, cache=None, max_depth=10):
    return DependencyService(repo, cache or FakeCache(), max_depth)


async def test_unknown_task_returns_none():
    assert await service(FakeRepository()).get_chain("nope") is None


async def test_complete_chain_is_computed_and_cached(caplog):
    cache = FakeCache()
    repo = FakeRepository([doc("A"), doc("B", "A")])
    chain = await service(repo, cache).get_chain("B")
    assert chain.status is ChainStatus.COMPLETE
    assert [t.id for t in chain.dependencies] == ["A"]
    assert cache.stored == [chain]
    assert "chain resolved" in caplog.text


async def test_cache_hit_skips_the_repository():
    cached = DependencyChain(task_id="B", status=ChainStatus.COMPLETE, dependencies=[])
    repo = FakeRepository([doc("B")])
    chain = await service(repo, FakeCache({"B": cached})).get_chain("B")
    assert chain == cached and repo.ancestor_calls == 0


@pytest.mark.parametrize(
    ("docs", "task_id", "status"),
    [
        ([doc("F", "D")], "F", ChainStatus.INCOMPLETE),
        ([doc("A", "B"), doc("B", "A")], "A", ChainStatus.CYCLE_DETECTED),
        ([doc("A"), doc("B", "A"), doc("C", "B")], "C", ChainStatus.TRUNCATED),
    ],
)
async def test_only_complete_chains_are_cached(docs, task_id, status):
    cache = FakeCache()
    chain = await service(FakeRepository(docs), cache, max_depth=1).get_chain(task_id)
    assert chain.status is status and cache.stored == []


async def test_cycle_is_logged_as_a_warning(caplog):
    await service(FakeRepository([doc("A", "A")])).get_chain("A")
    assert "cycle detected in dependency data" in caplog.text


async def test_store_errors_propagate():
    repo = FakeRepository(error=ServerSelectionTimeoutError("down"))
    with pytest.raises(ServerSelectionTimeoutError):
        await service(repo).get_chain("A")
